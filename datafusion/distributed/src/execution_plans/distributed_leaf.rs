use crate::DistributedTaskContext;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, Statistics, exec_err, not_impl_err, plan_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::equivalence::calculate_union;
use datafusion::physical_expr_common::metrics::MetricsSet;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, StatisticsArgs,
};
use std::fmt::Formatter;
use std::sync::Arc;

/// Represents a leaf node ready to be distributed across N tasks, where the variant of the node
/// belonging to each task is stored in a `Vec` of N positions.
///
/// While sending this plan over the wire to a remote worker, only the appropriate variant is sent.
///
/// This [ExecutionPlan] implementation is typically returned by
/// [crate::TaskEstimator::scale_up_leaf_node], which will be called for scaling up a node for
/// distribution. The process typically looks like this:
///
/// 1. The distributed planner calls [crate::TaskEstimator::scale_up_leaf_node] providing a leaf
///    node and the amount of tasks in which it should be distributed:
///
/// ```text
/// ┌──────────────┐
/// │DataSourceExec│ + 3 tasks
/// └──────────────┘
/// ```
///
/// 2. The [crate::TaskEstimator] implementation, either user provided or a default one, returns
///    a [DistributedLeafExec] adhering to this task count:
///
/// ```text
/// ┌────────────────────────────────────────────────┐
/// │              DistributedLeafExec               │
/// │                                                │
/// │┌──────────────┐┌──────────────┐┌──────────────┐│
/// ││DataSourceExec││DataSourceExec││DataSourceExec││
/// ││  for task 0  ││  for task 1  ││  for task 2  ││
/// │└──────────────┘└──────────────┘└──────────────┘│
/// └────────────────────────────────────────────────┘
/// ```
///
/// 3. The [crate::DistributedExec] node, upon being executed, will send the different variants of
///    the leaf node to the respective workers, instead of sending the full [DistributedLeafExec]:
///
/// ```text
/// ┌──────────────────┐┌──────────────────┐┌──────────────────┐
/// │     Worker 0     ││     Worker 1     ││     Worker 2     │
/// │                  ││                  ││                  │
/// │       ...        ││       ...        ││       ...        │
/// │                  ││                  ││                  │
/// │ ┌──────────────┐ ││ ┌──────────────┐ ││ ┌──────────────┐ │
/// │ │   SomeExec   │ ││ │   SomeExec   │ ││ │   SomeExec   │ │
/// │ │              │ ││ │              │ ││ │              │ │
/// │ └──────────────┘ ││ └──────────────┘ ││ └──────────────┘ │
/// │ ┌──────────────┐ ││ ┌──────────────┐ ││ ┌──────────────┐ │
/// │ │DataSourceExec│ ││ │DataSourceExec│ ││ │DataSourceExec│ │
/// │ │  for task 0  │ ││ │  for task 1  │ ││ │  for task 2  │ │
/// │ └──────────────┘ ││ └──────────────┘ ││ └──────────────┘ │
/// └──────────────────┘└──────────────────┘└──────────────────┘
/// ```
///
/// This way, the different workers get to execute different versions of the same plan, each
/// handling its own range of non-overlapping data.
///
/// Note that every variant in `variants` must agree on the same schema and partition count with
/// every other variant, but variants are **not** required to match the partition count of the
/// `original` leaf plan. Variants can scale their partition count higher or lower as needed for
/// worker execution.
#[derive(Debug)]
pub struct DistributedLeafExec {
    pub(crate) original: Arc<dyn ExecutionPlan>,
    pub(crate) properties: Arc<PlanProperties>,
    pub(crate) variants: Vec<Arc<dyn ExecutionPlan>>,
    pub(crate) preserves_range_layout: bool,
}

impl DistributedLeafExec {
    /// Builds a new [DistributedLeafExec] based on the provided original plan and its per-task
    /// variants.
    ///
    /// Every variant must expose the same schema and partition count as every other variant.
    /// Variants do not need to match the partition count of the `original` plan.
    pub fn try_new(
        original: Arc<dyn ExecutionPlan>,
        variants: impl IntoIterator<Item = Arc<dyn ExecutionPlan>>,
    ) -> Result<Self> {
        let mut first_properties: Option<Arc<PlanProperties>> = None;
        let mut variant_eq_properties = Vec::new();
        let variants = variants
            .into_iter()
            .map(|plan| {
                let plan_properties = plan.properties();
                if let Some(prev) = &first_properties {
                    let prev_partition_count = prev.partitioning.partition_count();
                    let new_partition_count = plan_properties.partitioning.partition_count();
                    if prev_partition_count != new_partition_count {
                        return plan_err!("Different partition count where provided in two different variants of DistributedLeafExec: {prev_partition_count} vs {new_partition_count}");
                    }

                    let prev_schema = prev.eq_properties.schema();
                    let new_schema = plan_properties.eq_properties.schema();
                    if prev_schema != new_schema {
                        return plan_err!("Different schemas where provided in two different variants of DistributedLeafExec: {prev_schema:?} vs {new_schema:?}");
                    }
                } else {
                    first_properties = Some(Arc::clone(plan_properties));
                }

                variant_eq_properties.push(plan_properties.eq_properties.clone());
                Ok(plan)
            })
            .collect::<Result<Vec<_>>>()?;

        let Some(first_properties) = first_properties else {
            return plan_err!("Empty list of variants was provided to DistributedLeafExec");
        };

        let schema = Arc::clone(first_properties.eq_properties.schema());
        let mut eq_properties = calculate_union(variant_eq_properties, schema)?;
        if variants.len() > 1 {
            // Per-task constants downgraded to Heterogeneous by `calculate_union` do not hold
            // across tasks and can otherwise cause downstream SortExec nodes to elide keys from
            // their output_ordering during ChildrenPropertiesMode::Recompute.
            eq_properties.clear_per_partition_constants();
        }
        let mut properties = first_properties.as_ref().clone();
        properties.set_eq_properties(eq_properties);
        let properties = Arc::new(properties);

        Ok(Self {
            original,
            properties,
            variants,
            preserves_range_layout: false,
        })
    }

    /// Marks that `variants` distribute `original`'s range partitions contiguously across tasks
    /// using [crate::common::RangePartitionLayout].
    ///
    /// NOTE: Exposed temporarily for custom `ScaleUpLeafNodeHandler` implementations on DataFusion 56.
    /// This API is unstable and is likely to be deprecated or replaced after DataFusion 57 (#986).
    #[doc(hidden)]
    pub fn with_preserves_range_layout(mut self) -> Self {
        self.preserves_range_layout = true;
        self
    }

    /// The plan this leaf was built from (the leaf passed to
    /// [crate::TaskEstimator::scale_up_leaf_node]). Useful for recognising which `DistributedLeafExec`
    /// you are looking at — e.g. by downcasting it to your own leaf type — before inspecting its
    /// [DistributedLeafExec::variants].
    pub fn original(&self) -> &Arc<dyn ExecutionPlan> {
        &self.original
    }

    /// The per-task variants, in task order: `variants()[i]` is the plan sent to task `i`. Useful
    /// for inspecting per-task information (e.g. data locality) when assigning tasks to workers
    /// via [crate::RouteTaskHandler].
    pub fn variants(&self) -> &[Arc<dyn ExecutionPlan>] {
        &self.variants
    }

    /// Returns the variant belonging to provided task index.
    pub(crate) fn to_task_specialized(&self, task_i: usize) -> Arc<dyn ExecutionPlan> {
        Arc::clone(&self.variants[task_i])
    }
}

impl DisplayAs for DistributedLeafExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "DistributedLeafExec: ")?;
        self.original.fmt_as(t, f)
    }
}

impl ExecutionPlan for DistributedLeafExec {
    fn name(&self) -> &str {
        "DistributedLeafExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.original.apply_expressions(f)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return not_impl_err!("DistributedLeafExec does not accept children");
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let d_ctx = DistributedTaskContext::from_ctx(&context);
        if d_ctx.task_count == 1 {
            return self.original.execute(partition, context);
        }

        let Some(plan) = self.variants.get(d_ctx.task_index) else {
            return exec_err!(
                "Task index {} out of range for a per_task vector of length {}",
                d_ctx.task_index,
                self.variants.len()
            );
        };

        plan.execute(partition, context)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.original.metrics()
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        // `original` is deliberately hidden from `children()` so this remains a distributed leaf.
        // It is itself a leaf, so its statistics do not require child inputs.
        self.original.statistics_from_inputs(&[], args)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::plans::TestPlanBuilder;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::ScalarValue;
    use datafusion::common::tree_node::TreeNode;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::equivalence::AcrossPartitions;
    use datafusion::physical_expr::expressions::BinaryExpr;
    use datafusion::physical_expr::expressions::{Column, Literal};
    use datafusion::physical_expr::{
        ConstExpr, EquivalenceProperties, LexOrdering, Partitioning, PhysicalSortExpr,
    };
    use datafusion::physical_plan::EmptyRecordBatchStream;
    use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::sorts::sort::SortExec;

    #[tokio::test]
    async fn exposes_original_leaf_expressions() -> Result<()> {
        let plan = TestPlanBuilder::new()
            .physical_plan(r#"SELECT * FROM weather WHERE "MinTemp" > 20"#)
            .await;
        let mut original = None;
        plan.apply(|node| {
            if node.children().is_empty() {
                original = Some(Arc::clone(node));
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let original = original.expect("physical plan has a leaf");
        let leaf = DistributedLeafExec::try_new(Arc::clone(&original), [original])?;

        let mut expression_count = 0;
        leaf.apply_expressions(&mut |_| {
            expression_count += 1;
            Ok(TreeNodeRecursion::Continue)
        })?;

        assert!(expression_count > 0);
        Ok(())
    }

    #[derive(Debug)]
    struct StaticPropertiesExec {
        properties: Arc<PlanProperties>,
    }

    impl StaticPropertiesExec {
        fn plan(eq_properties: EquivalenceProperties) -> Arc<dyn ExecutionPlan> {
            Arc::new(Self {
                properties: Arc::new(PlanProperties::new(
                    eq_properties,
                    Partitioning::UnknownPartitioning(1),
                    EmissionType::Incremental,
                    Boundedness::Bounded,
                )),
            })
        }
    }

    impl DisplayAs for StaticPropertiesExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
            write!(f, "StaticPropertiesExec")
        }
    }

    impl ExecutionPlan for StaticPropertiesExec {
        fn name(&self) -> &str {
            "StaticPropertiesExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            if !children.is_empty() {
                return not_impl_err!("StaticPropertiesExec does not accept children");
            }
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            Ok(Box::pin(EmptyRecordBatchStream::new(self.schema())))
        }
    }

    #[test]
    fn unions_equivalence_properties_across_variants() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("service", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
        ]));
        let key_col: Arc<dyn PhysicalExpr> = Arc::new(Column::new("key", 0));
        let service_col: Arc<dyn PhysicalExpr> = Arc::new(Column::new("service", 1));
        let ts_col: Arc<dyn PhysicalExpr> = Arc::new(Column::new("ts", 2));

        let original = StaticPropertiesExec::plan(EquivalenceProperties::new(Arc::clone(&schema)));

        // Task 0 has key='A' and service='log', sorted by [ts]; task 1 has key='B' and
        // service='log', sorted by [ts].
        let mut eq0 = EquivalenceProperties::new(Arc::clone(&schema));
        eq0.add_constants([
            ConstExpr::new(
                Arc::clone(&key_col),
                AcrossPartitions::Uniform(Some(ScalarValue::from("A"))),
            ),
            ConstExpr::new(
                Arc::clone(&service_col),
                AcrossPartitions::Uniform(Some(ScalarValue::from("log"))),
            ),
        ])?;
        eq0.add_ordering([PhysicalSortExpr::new_default(Arc::clone(&ts_col))]);

        let mut eq1 = EquivalenceProperties::new(Arc::clone(&schema));
        eq1.add_constants([
            ConstExpr::new(
                Arc::clone(&key_col),
                AcrossPartitions::Uniform(Some(ScalarValue::from("B"))),
            ),
            ConstExpr::new(
                Arc::clone(&service_col),
                AcrossPartitions::Uniform(Some(ScalarValue::from("log"))),
            ),
        ])?;
        eq1.add_ordering([PhysicalSortExpr::new_default(Arc::clone(&ts_col))]);

        let leaf = Arc::new(DistributedLeafExec::try_new(
            Arc::clone(&original),
            [
                StaticPropertiesExec::plan(eq0.clone()),
                StaticPropertiesExec::plan(eq1),
            ],
        )?);

        // Per-task key constants must not leak across tasks, while shared constants do.
        assert_eq!(
            leaf.properties()
                .eq_properties
                .eq_group()
                .is_expr_constant(&key_col),
            None
        );
        assert_eq!(
            leaf.properties()
                .eq_properties
                .eq_group()
                .is_expr_constant(&service_col),
            Some(AcrossPartitions::Uniform(Some(ScalarValue::from("log"))))
        );

        // Downstream SortExec must keep `key` in its output ordering instead of stripping it.
        let sort_exprs = LexOrdering::new(vec![
            PhysicalSortExpr::new_default(Arc::clone(&key_col)),
            PhysicalSortExpr::new_default(Arc::clone(&ts_col)),
        ])
        .unwrap();
        let sort = SortExec::new(sort_exprs.clone(), leaf as Arc<dyn ExecutionPlan>);
        assert_eq!(sort.properties().output_ordering(), Some(&sort_exprs));

        // When task 0 has a single constant key (sorted by [ts]) and task 1 has multiple keys
        // (sorted by [key, ts]), the union drops the constant and preserves [key, ts].
        let mut eq_multi = EquivalenceProperties::new(Arc::clone(&schema));
        eq_multi.add_ordering(sort_exprs.clone());
        let filter_expr: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::clone(&service_col),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::from("log"))),
        ));
        let multi_variant = Arc::new(FilterExec::try_new(
            filter_expr,
            StaticPropertiesExec::plan(eq_multi),
        )?) as Arc<dyn ExecutionPlan>;
        let mixed_leaf = DistributedLeafExec::try_new(
            original,
            [StaticPropertiesExec::plan(eq0), multi_variant],
        )?;
        assert_eq!(
            mixed_leaf
                .properties()
                .eq_properties
                .eq_group()
                .is_expr_constant(&key_col),
            None
        );
        assert_eq!(mixed_leaf.properties().output_ordering(), Some(&sort_exprs));
        Ok(())
    }
}
