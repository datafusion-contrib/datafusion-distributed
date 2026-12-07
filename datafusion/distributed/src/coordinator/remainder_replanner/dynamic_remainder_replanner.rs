use crate::TaskCountAnnotation;
use crate::coordinator::remainder_replanner::RemainderReplannerMetrics;
use crate::coordinator::remainder_replanner::join_swap::swap_joins;
use crate::distributed_planner::{AnnotationHashMap, RemainderReplanner};
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::combine_partial_final_agg::CombinePartialFinalAggregate;
use datafusion::physical_optimizer::ensure_requirements::EnsureRequirements;
use datafusion::physical_optimizer::output_requirements::OutputRequirements;
use datafusion::physical_optimizer::update_aggr_exprs::OptimizeAggregateOrder;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::union::{InterleaveExec, UnionExec};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::prelude::SessionConfig;
use std::sync::Arc;

/// Decides the joins whose inputs are already built stages with their runtime statistics, and
/// re-runs the physical optimizer rules that the new join shapes might need.
pub(crate) struct DynamicRemainderReplanner {
    pub(crate) metrics: RemainderReplannerMetrics,
}

impl DynamicRemainderReplanner {
    pub(crate) fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            metrics: RemainderReplannerMetrics::new(metrics),
        }
    }
}

impl RemainderReplanner for DynamicRemainderReplanner {
    fn replan(
        &self,
        mut plan: Arc<dyn ExecutionPlan>,
        annotations: &mut AnnotationHashMap<TaskCountAnnotation>,
        cfg: &SessionConfig,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let config = cfg.options();
        let _timer = self.metrics.elapsed_compute.timer();
        let original = Arc::clone(&plan);
        plan = OutputRequirements::new_add_mode().optimize(plan, config)?;
        plan = interleaves_to_unions(plan)?.data;
        let result = swap_joins(plan, annotations, cfg)?;
        plan = match result.transformed {
            true => result.data,
            false => return Ok(original),
        };
        self.metrics.joins_swapped.add(1);
        plan = EnsureRequirements::new().optimize(plan, config)?;
        plan = CombinePartialFinalAggregate::new().optimize(plan, config)?;
        plan = OptimizeAggregateOrder::new().optimize(plan, config)?;
        plan = OutputRequirements::new_remove_mode().optimize(plan, config)?;
        if plan.output_partitioning().partition_count() > 1 {
            plan = Arc::new(CoalescePartitionsExec::new(plan));
        }

        Ok(plan)
    }
}

/// Replaces every [InterleaveExec] with a [UnionExec]. Reordering joins can change the output
/// partitioning of a union's children, which an [InterleaveExec] rejects when rebuilt, as it needs
/// them identically hash partitioned. [EnsureRequirements] turns the unions back into
/// [InterleaveExec]s where their children still allow it.
fn interleaves_to_unions(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    plan.transform_up(|plan| {
        if !plan.is::<InterleaveExec>() {
            return Ok(Transformed::no(plan));
        }
        Ok(Transformed::yes(UnionExec::try_new(
            plan.children().into_iter().cloned().collect(),
        )?))
    })
}
