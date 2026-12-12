use crate::distributed_planner::{
    FragmentationControlFlow, FragmentationResult, PendingNetworkBoundaryExec,
    is_left_broadcast_safe,
};
use crate::{BroadcastExec, DistributedConfig, NetworkBoundaryExt};
use datafusion::common::Result;
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::prelude::SessionConfig;
use std::sync::Arc;

/// Leaves the probe side of a join alone while its build side has pending stages.
///
/// When the remainder replanner can turn a partitioned join into a broadcast join, it decides so
/// once the build side is built, from its runtime statistics. If the probe side was walked in the
/// meantime, its hash repartition already is a shuffle stage, and the most a broadcast can do is
/// turning it into a round-robin shuffle. Left alone, the probe side is not a stage yet when the
/// join is decided, so a broadcast join can drop its hash repartition and keep the probe side in
/// the join's stage:
///
/// ```text
/// HashJoinExec: Partitioned               HashJoinExec: CollectLeft
/// ├─ Pending(Stage 1)            ──>      ├─ CoalescePartitionsExec
/// └─ RepartitionExec: Hash([b.k])         │  └─ [Stage 1] NetworkBroadcastExec
///    └─ DataSourceExec: b                 └─ DataSourceExec: b
/// ```
///
/// A join that stays partitioned gets its probe side delimited by the next walk, which starts it
/// later than if it had been walked along with its build side.
///
/// Deferring holds back the whole probe side until the build side is built. That only pays off
/// when a broadcast can fold the probe side into the join's stage. When the probe side has stages
/// of its own that no broadcast can remove, like the shuffle of an aggregation or a window, they
/// would form a chain that only starts once the build side's chain is done, so it is walked right
/// away instead:
///
/// ```text
/// HashJoinExec: Partitioned
/// ├─ Pending(Stage 3)                          // <- build side, still building
/// └─ RepartitionExec: Hash([b.k])              // <- walked right away, not deferred
///    └─ AggregateExec: FinalPartitioned
///       └─ RepartitionExec: Hash([b.k])        // <- a stage no broadcast can remove
///          └─ AggregateExec: Partial
///             └─ DataSourceExec: b
/// ```
pub(crate) struct JoinDeferralControlFlow;

impl FragmentationControlFlow for JoinDeferralControlFlow {
    fn walk_children<'a>(
        &self,
        parent: &'a Arc<dyn ExecutionPlan>,
        walk_child: &mut dyn FnMut(&'a Arc<dyn ExecutionPlan>) -> Result<FragmentationResult>,
        cfg: &SessionConfig,
    ) -> Result<Vec<FragmentationResult>> {
        let Some(join) = parent.downcast_ref::<HashJoinExec>() else {
            return parent.children().into_iter().map(walk_child).collect();
        };

        let build_side = walk_child(join.left())?;

        // If the build side still has pending stages, there's a chance that once they resolve
        // we realize that we are good with having this join be a broadcast, in which case we are
        // good to omit a shuffle on the probe side, so we prefer to defer it.
        let probe_side = if build_side.has_pending_stages() && defers_probe_side(join, cfg)? {
            FragmentationResult::not_transformed(Arc::clone(join.right()))
        } else {
            walk_child(join.right())?
        };

        Ok(vec![build_side, probe_side])
    }
}

fn defers_probe_side(join: &HashJoinExec, cfg: &SessionConfig) -> Result<bool> {
    let Some(probe) = join
        .right()
        .downcast_ref::<RepartitionExec>()
        .filter(|r| matches!(r.partitioning(), Partitioning::Hash(_, _)))
    else {
        return Ok(false);
    };
    let d_cfg = DistributedConfig::from_session_config(cfg)?;
    Ok(cfg.options().optimizer.join_reordering
        && can_go_from_partitioned_to_broadcast(join, d_cfg)
        && !has_irreducible_stage(probe.input(), d_cfg))
}

/// Whether the remainder replanner can turn `plan` into a broadcast join, which drops the hash
/// repartitions of its inputs.
fn can_go_from_partitioned_to_broadcast(join: &HashJoinExec, d_cfg: &DistributedConfig) -> bool {
    d_cfg.broadcast_joins
        && join.mode == PartitionMode::Partitioned
        && !join.null_aware
        && is_left_broadcast_safe(join.join_type())
}

/// Whether `plan` holds a stage boundary that stays a stage whatever joins become broadcasts: a
/// hash repartition that is not a join input, a coalesce or merge that is not a broadcast join's
/// build side, or a stage that was already delimited.
fn has_irreducible_stage(plan: &Arc<dyn ExecutionPlan>, d_cfg: &DistributedConfig) -> bool {
    if plan.is_network_boundary()
        || plan.is::<PendingNetworkBoundaryExec>()
        || plan.is::<SortPreservingMergeExec>()
        || (plan.is::<CoalescePartitionsExec>()
            && !plan
                .children()
                .first()
                .is_some_and(|c| c.is::<BroadcastExec>()))
    {
        return true;
    }
    let is_join_input_parent = plan
        .downcast_ref::<HashJoinExec>()
        .is_some_and(|join| can_go_from_partitioned_to_broadcast(join, d_cfg));
    plan.children().into_iter().any(|child| {
        let is_hash_repartition = child
            .downcast_ref::<RepartitionExec>()
            .is_some_and(|r| matches!(r.partitioning(), Partitioning::Hash(_, _)));
        (is_hash_repartition && !is_join_input_parent) || has_irreducible_stage(child, d_cfg)
    })
}
