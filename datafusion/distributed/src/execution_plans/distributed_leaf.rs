use crate::DistributedTaskContext;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, Statistics, exec_err, not_impl_err, plan_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::equivalence::GroupingEquivalenceClass;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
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
        let mut properties = None;
        let variants = variants
            .into_iter()
            .map(|plan| {
                let plan_properties = plan.properties();
                let Some(prev) = &properties else {
                    properties = Some(Arc::clone(plan_properties));
                    return Ok(plan);
                };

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

                let prev_output_ordering = prev.output_ordering();
                let new_output_ordering = plan_properties.output_ordering();
                if prev_output_ordering != new_output_ordering {
                    return plan_err!("Different output orderings where provided in two different variants of DistributedLeafExec: {prev_output_ordering:?} vs {new_output_ordering:?}");
                }

                if !grouping_properties_match(
                    &prev.eq_properties,
                    &plan_properties.eq_properties,
                )? {
                    return plan_err!(
                        "Different grouping properties where provided in two different variants of DistributedLeafExec: {:?} vs {:?}",
                        prev.eq_properties.geq_class(),
                        plan_properties.eq_properties.geq_class()
                    );
                }

                Ok(plan)
            })
            .collect::<Result<Vec<_>>>()?;

        let Some(properties) = properties else {
            return plan_err!("Empty list of variants was provided to DistributedLeafExec");
        };

        Ok(Self {
            original,
            properties,
            variants,
        })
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

fn grouping_properties_match(
    lhs: &EquivalenceProperties,
    rhs: &EquivalenceProperties,
) -> Result<bool> {
    fn all_satisfied_by(
        groupings: &GroupingEquivalenceClass,
        properties: &EquivalenceProperties,
    ) -> Result<bool> {
        for grouping in groupings.iter() {
            if !properties.grouping_satisfy(grouping.iter().cloned())? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    let lhs_normalized = lhs.normalized_geq_class();
    let rhs_normalized = rhs.normalized_geq_class();
    Ok(all_satisfied_by(lhs.geq_class(), rhs)?
        && all_satisfied_by(rhs.geq_class(), lhs)?
        && all_satisfied_by(&lhs_normalized, rhs)?
        && all_satisfied_by(&rhs_normalized, lhs)?)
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
    use datafusion::common::tree_node::TreeNode;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
    use datafusion::physical_plan::ExecutionPlanProperties;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::test::TestMemoryExec;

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

    #[test]
    fn rejects_variants_with_different_grouping_properties() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let grouped = TestMemoryExec::try_new(&[vec![]], Arc::clone(&schema), None)?
            .try_with_grouping_information(vec![vec![Arc::new(Column::new("a", 0))]])?;
        let grouped = Arc::new(grouped) as Arc<dyn ExecutionPlan>;
        let ungrouped =
            Arc::new(TestMemoryExec::try_new(&[vec![]], schema, None)?) as Arc<dyn ExecutionPlan>;

        let err =
            DistributedLeafExec::try_new(Arc::clone(&grouped), [Arc::clone(&grouped), ungrouped])
                .unwrap_err();

        assert!(
            err.to_string()
                .contains("Different grouping properties where provided")
        );
        Ok(())
    }

    #[test]
    fn rejects_variants_with_different_normalized_grouping_properties() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let grouped = TestMemoryExec::try_new(&[vec![]], schema, None)?
            .try_with_grouping_information(vec![vec![
                Arc::new(Column::new("a", 0)),
                Arc::new(Column::new("b", 1)),
            ]])?;
        let grouped = Arc::new(grouped) as Arc<dyn ExecutionPlan>;
        let grouped_with_constant = Arc::new(FilterExec::try_new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("b", 1)),
                Operator::Eq,
                lit(1_i64),
            )),
            Arc::clone(&grouped),
        )?) as Arc<dyn ExecutionPlan>;

        assert_eq!(
            grouped.equivalence_properties().geq_class(),
            grouped_with_constant.equivalence_properties().geq_class()
        );
        assert_ne!(
            grouped.equivalence_properties().normalized_geq_class(),
            grouped_with_constant
                .equivalence_properties()
                .normalized_geq_class()
        );

        let err =
            DistributedLeafExec::try_new(Arc::clone(&grouped), [grouped, grouped_with_constant])
                .unwrap_err();

        assert!(
            err.to_string()
                .contains("Different grouping properties where provided")
        );
        Ok(())
    }

    #[test]
    fn rejects_variants_with_different_raw_grouping_properties() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let grouped_by_a_and_b = TestMemoryExec::try_new(&[vec![]], Arc::clone(&schema), None)?
            .try_with_grouping_information(vec![vec![
                Arc::new(Column::new("a", 0)),
                Arc::new(Column::new("b", 1)),
            ]])?;
        let grouped_by_a_and_b = Arc::new(grouped_by_a_and_b) as Arc<dyn ExecutionPlan>;
        let grouped_by_a_with_constant_b = Arc::new(FilterExec::try_new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("b", 1)),
                Operator::Eq,
                lit(1_i64),
            )),
            Arc::clone(&grouped_by_a_and_b),
        )?) as Arc<dyn ExecutionPlan>;
        let grouped_by_a = TestMemoryExec::try_new(&[vec![]], schema, None)?
            .try_with_grouping_information(vec![vec![Arc::new(Column::new("a", 0))]])?;
        let grouped_by_a = Arc::new(grouped_by_a) as Arc<dyn ExecutionPlan>;

        assert_ne!(
            grouped_by_a_with_constant_b
                .equivalence_properties()
                .geq_class(),
            grouped_by_a.equivalence_properties().geq_class()
        );
        assert_eq!(
            grouped_by_a_with_constant_b
                .equivalence_properties()
                .normalized_geq_class(),
            grouped_by_a.equivalence_properties().normalized_geq_class()
        );

        let err = DistributedLeafExec::try_new(
            Arc::clone(&grouped_by_a_with_constant_b),
            [grouped_by_a_with_constant_b, grouped_by_a],
        )
        .unwrap_err();

        assert!(
            err.to_string()
                .contains("Different grouping properties where provided")
        );
        Ok(())
    }
}
