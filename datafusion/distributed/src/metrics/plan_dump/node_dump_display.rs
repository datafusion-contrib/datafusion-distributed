use crate::execution_plans::{BroadcastExec, ChildrenIsolatorUnionExec, SamplerExec};
use crate::metrics::plan_dump::plan_dump_generation::one_line;
use crate::{NetworkBroadcastExec, NetworkCoalesceExec, NetworkShuffleExec};
use datafusion::common::{NullEquality, Result};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::{DataSource, DataSourceExec};
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::aggregates::{AggregateExec, GroupClusteringMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{
    HashJoinExec, NestedLoopJoinExec, PiecewiseMergeJoinExec, SortMergeJoinExec,
    SymmetricHashJoinExec,
};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::scalar_subquery::ScalarSubqueryExec;
use datafusion::physical_plan::sorts::partial_sort::PartialSortExec;
use datafusion::physical_plan::sorts::partitioned_topk::{PartitionedTopKExec, WindowFnKind};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::windows::BoundedWindowAggExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use std::borrow::Cow;
use std::fmt::Write;

/// How each node of a plan is displayed in a plan dump, for example to redact sensitive values or
/// format custom operators.
///
/// Multiple implementations can be registered on
/// [`GeneratePlanDumpOptions`](crate::GeneratePlanDumpOptions); they run in order until one
/// returns `Ok(Some(_))`, falling back to `plan.name()` if all return `Ok(None)`.
pub trait NodeDumpDisplay: Send + Sync {
    /// The line `plan` is displayed with, which must start with the node's name, or `None` to
    /// delegate to the next registered display.
    fn display<'a>(&'a self, plan: &'a dyn ExecutionPlan) -> Result<Option<Cow<'a, str>>>;
}

/// The node as `EXPLAIN` displays it in one line, without file lists.
#[derive(Debug, Default, Clone, Copy)]
pub struct FullNodeDumpDisplay;

impl NodeDumpDisplay for FullNodeDumpDisplay {
    fn display<'a>(&'a self, plan: &'a dyn ExecutionPlan) -> Result<Option<Cow<'a, str>>> {
        Ok(Some(Cow::Owned(one_line(plan))))
    }
}

impl<F> NodeDumpDisplay for F
where
    F: Fn(&dyn ExecutionPlan) -> Result<Option<String>> + Send + Sync,
{
    fn display<'a>(&'a self, plan: &'a dyn ExecutionPlan) -> Result<Option<Cow<'a, str>>> {
        Ok(self(plan)?.map(Cow::Owned))
    }
}

/// Displays only each node's name and minimal structural metadata—such as join mode and type,
/// aggregation mode, partitioning kind, and limits—without any expressions, literals, column
/// names, table names, or file paths.
///
/// Unknown nodes fail closed to just their name (and do not fall through to displays behind it),
/// making plan dumps safe from leaking PII or query data. Push custom [NodeDumpDisplay]
/// implementations in front of it to format application-specific nodes.
#[derive(Debug, Default, Clone, Copy)]
pub struct MinimalNodeDumpDisplay;

impl NodeDumpDisplay for MinimalNodeDumpDisplay {
    fn display<'a>(&'a self, plan: &'a dyn ExecutionPlan) -> Result<Option<Cow<'a, str>>> {
        if let Some(exec) = plan.downcast_ref::<AggregateExec>() {
            let mut out = format!("AggregateExec: mode={:?}", exec.mode());
            if let Some(config) = exec.limit_options() {
                let _ = write!(out, ", lim=[{}]", config.limit);
            }
            if *exec.group_clustering_mode() != GroupClusteringMode::None {
                let _ = write!(
                    out,
                    ", group_clustering_mode={:?}",
                    exec.group_clustering_mode()
                );
            }
            return Ok(Some(Cow::Owned(out)));
        }
        if let Some(exec) = plan.downcast_ref::<HashJoinExec>() {
            let mut out = format!(
                "HashJoinExec: mode={:?}, join_type={:?}",
                exec.partition_mode(),
                exec.join_type()
            );
            if exec.null_equality() == NullEquality::NullEqualsNull {
                out.push_str(", NullsEqual: true");
            }
            if let Some(fetch) = exec.fetch() {
                let _ = write!(out, ", fetch={fetch}");
            }
            return Ok(Some(Cow::Owned(out)));
        }
        if let Some(exec) = plan.downcast_ref::<NestedLoopJoinExec>() {
            return Ok(Some(Cow::Owned(format!(
                "NestedLoopJoinExec: join_type={:?}",
                exec.join_type()
            ))));
        }
        if let Some(exec) = plan.downcast_ref::<SortMergeJoinExec>() {
            let mut out = format!("SortMergeJoinExec: join_type={:?}", exec.join_type());
            if exec.null_equality() == NullEquality::NullEqualsNull {
                out.push_str(", NullsEqual: true");
            }
            return Ok(Some(Cow::Owned(out)));
        }
        if let Some(exec) = plan.downcast_ref::<PiecewiseMergeJoinExec>() {
            return Ok(Some(Cow::Owned(format!(
                "PiecewiseMergeJoinExec: operator={:?}, join_type={:?}",
                exec.operator, exec.join_type
            ))));
        }
        if let Some(exec) = plan.downcast_ref::<SymmetricHashJoinExec>() {
            return Ok(Some(Cow::Owned(format!(
                "SymmetricHashJoinExec: join_type={:?}",
                exec.join_type()
            ))));
        }
        if let Some(exec) = plan.downcast_ref::<RepartitionExec>() {
            let output_partitions = exec.partitioning().partition_count();
            let partitioning = match exec.partitioning() {
                Partitioning::RoundRobinBatch(_) => format!("RoundRobinBatch({output_partitions})"),
                Partitioning::Hash(_, _) => format!("Hash({output_partitions})"),
                Partitioning::Range(_) => format!("Range({output_partitions})"),
                Partitioning::UnknownPartitioning(_) => {
                    format!("UnknownPartitioning({output_partitions})")
                }
            };
            let input_partitions = exec.input().output_partitioning().partition_count();
            let mut out = format!(
                "RepartitionExec: partitioning={partitioning}, input_partitions={input_partitions}"
            );
            if exec.preserve_order() {
                out.push_str(", preserve_order=true");
            } else if input_partitions <= 1 && exec.input().output_ordering().is_some() {
                out.push_str(", maintains_sort_order=true");
            }
            return Ok(Some(Cow::Owned(out)));
        }
        if let Some(exec) = plan.downcast_ref::<SortExec>() {
            let mut out = String::from("SortExec: ");
            if let Some(fetch) = exec.fetch() {
                let _ = write!(out, "TopK(fetch={fetch}), ");
            }
            let _ = write!(
                out,
                "preserve_partitioning=[{}]",
                exec.preserve_partitioning()
            );
            return Ok(Some(Cow::Owned(out)));
        }
        if let Some(exec) = plan.downcast_ref::<PartialSortExec>() {
            let mut out = String::from("PartialSortExec: ");
            if let Some(fetch) = exec.fetch() {
                let _ = write!(out, "TopK(fetch={fetch}), ");
            }
            let _ = write!(
                out,
                "common_prefix_length=[{}]",
                exec.common_prefix_length()
            );
            return Ok(Some(Cow::Owned(out)));
        }
        if let Some(exec) = plan.downcast_ref::<SortPreservingMergeExec>() {
            return Ok(Some(match exec.fetch() {
                Some(fetch) => Cow::Owned(format!("SortPreservingMergeExec: fetch={fetch}")),
                None => Cow::Borrowed("SortPreservingMergeExec"),
            }));
        }
        if let Some(exec) = plan.downcast_ref::<PartitionedTopKExec>() {
            let kind = match exec.fn_kind() {
                WindowFnKind::RowNumber => "row_number",
                WindowFnKind::Rank => "rank",
                WindowFnKind::DenseRank => "dense_rank",
            };
            return Ok(Some(Cow::Owned(format!(
                "PartitionedTopKExec: fn={kind}, fetch={}",
                exec.fetch()
            ))));
        }
        if let Some(exec) = plan.downcast_ref::<BoundedWindowAggExec>() {
            return Ok(Some(Cow::Owned(format!(
                "BoundedWindowAggExec: mode=[{:?}]",
                exec.input_order_mode
            ))));
        }
        if let Some(exec) = plan.downcast_ref::<FilterExec>() {
            return Ok(Some(match exec.fetch() {
                Some(fetch) => Cow::Owned(format!("FilterExec: fetch={fetch}")),
                None => Cow::Borrowed("FilterExec"),
            }));
        }
        if let Some(exec) = plan.downcast_ref::<DataSourceExec>() {
            let source = exec.data_source();
            if let Some(config) = source.downcast_ref::<FileScanConfig>() {
                let groups = config.file_groups.len();
                let label = if groups == 1 { "group" } else { "groups" };
                let mut out = format!("DataSourceExec: file_groups={{{groups} {label}}}");
                if let Some(limit) = config.limit {
                    let _ = write!(out, ", limit={limit}");
                }
                let _ = write!(out, ", file_type={}", config.file_source().file_type());
                return Ok(Some(Cow::Owned(out)));
            }
            if let Some(config) = source.downcast_ref::<MemorySourceConfig>() {
                let partitions = config.partitions();
                let mut out = format!("DataSourceExec: partitions={}", partitions.len());
                if config.show_sizes() {
                    let sizes: Vec<usize> = partitions.iter().map(Vec::len).collect();
                    let _ = write!(out, ", partition_sizes={sizes:?}");
                }
                if let Some(fetch) = config.fetch() {
                    let _ = write!(out, ", fetch={fetch}");
                }
                return Ok(Some(Cow::Owned(out)));
            }
            return Ok(Some(Cow::Borrowed(exec.name())));
        }
        // NetworkShuffleExec's DisplayAs includes `sort_exprs` (column names), so format only its
        // stage, partition count and task count while keeping the `[Stage N] => ...:` header.
        if let Some(exec) = plan.downcast_ref::<NetworkShuffleExec>() {
            return Ok(Some(Cow::Owned(format!(
                "[Stage {}] => NetworkShuffleExec: output_partitions={}, input_tasks={}",
                exec.input_stage.num(),
                exec.properties().output_partitioning().partition_count(),
                exec.input_stage.task_count(),
            ))));
        }
        // These nodes print only structural counts, stage numbers, or child indices.
        if plan.is::<GlobalLimitExec>()
            || plan.is::<LocalLimitExec>()
            || plan.is::<CoalescePartitionsExec>()
            || plan.is::<ScalarSubqueryExec>()
            || plan.is::<NetworkCoalesceExec>()
            || plan.is::<NetworkBroadcastExec>()
            || plan.is::<BroadcastExec>()
            || plan.is::<SamplerExec>()
            || plan.is::<ChildrenIsolatorUnionExec>()
        {
            return Ok(Some(Cow::Owned(one_line(plan))));
        }
        Ok(Some(Cow::Borrowed(plan.name())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Schema;
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::execution::TaskContext;
    use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
    use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion::physical_plan::{
        DisplayAs, DisplayFormatType, PlanProperties, SendableRecordBatchStream,
    };
    use std::fmt::Formatter;
    use std::sync::Arc;

    #[test]
    fn minimal_display_fails_closed_for_unknown_nodes() {
        let plan = SecretCustomExec::new();
        assert_eq!(
            MinimalNodeDumpDisplay.display(&plan).unwrap().as_deref(),
            Some("SecretCustomExec")
        );
    }

    #[derive(Debug)]
    struct SecretCustomExec {
        properties: Arc<PlanProperties>,
    }

    impl SecretCustomExec {
        fn new() -> Self {
            Self {
                properties: Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(Arc::new(Schema::empty())),
                    Partitioning::UnknownPartitioning(1),
                    EmissionType::Incremental,
                    Boundedness::Bounded,
                )),
            }
        }
    }

    impl DisplayAs for SecretCustomExec {
        fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
            write!(f, "SecretCustomExec: email=alice@corp.com, name=John Smith")
        }
    }

    impl ExecutionPlan for SecretCustomExec {
        fn name(&self) -> &'static str {
            "SecretCustomExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn apply_expressions(
            &self,
            _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            _: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(&self, _: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
            unimplemented!()
        }
    }
}
