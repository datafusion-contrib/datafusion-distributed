use crate::distributed_planner::fragmenter::annotation_hash_map::AnnotationHashMap;
use crate::events::ScaleUpLeafNodeHandlers;
use crate::execution_plans::{ChildrenIsolatorUnionExec, ShuffleMode};
use crate::{
    DistributedConfig, NetworkBoundaryExt, NetworkShuffleExec, ScaleUpLeafNodeEvent,
    TaskCountAnnotation,
};
use datafusion::common::tree_node::TreeNodeRecursion::Continue;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Result, internal_err};
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions};
use datafusion::prelude::SessionConfig;
use std::num::NonZeroUsize;
use std::sync::Arc;

/// Records the final `task_count` of a stage on every one of its nodes, walking `plan` top-down
/// until the network boundaries reading from the stages below it:
///
/// ```text
/// RepartitionExec: Hash([k])                // <- top of the stage, gets T
/// └─ AggregateExec: Partial                 // <- gets T
///    └─ HashJoinExec: CollectLeft           // <- gets T
///       ├─ [Stage 1] NetworkBroadcastExec   // <- gets T, the walk doesn't go into Stage 1
///       │  └─ BroadcastExec
///       │     └─ DataSourceExec: a
///       └─ DataSourceExec: b                // <- leaf, scaled up for T tasks
/// ```
///
/// - **Leaves**: the [ScaleUpLeafNodeHandlers] can return a scaled-up replacement, like a
///   `DataSourceExec` with its file groups split across `task_count` tasks. Every node in the
///   returned subtree gets `task_count`.
/// - **Network boundaries**: they get `task_count` and the walk doesn't go into them. A direct
///   [NetworkShuffleExec] whose fan-out (`task_count` × partitions) reaches
///   `two_step_shuffle_fanout_threshold` becomes a two-phase salted shuffle, with a
///   `RepartitionExec` above it.
/// - **`ChildrenIsolatorUnionExec`s**: `task_count` is split among the children, and each child
///   is sealed with its own share, since each one runs isolated in its own subset of tasks.
/// - **Everything else**: gets `task_count`, and is rebuilt if any of its children changed.
pub(crate) fn seal_task_counts(
    plan: Arc<dyn ExecutionPlan>,
    task_count: TaskCountAnnotation,
    annotations: &mut AnnotationHashMap<TaskCountAnnotation>,
    session_config: &SessionConfig,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let task_count = task_count.into_sealed();
    if plan.is_network_boundary() {
        if let Some(shuffle) = plan.downcast_ref::<NetworkShuffleExec>()
            && matches!(shuffle.mode, ShuffleMode::Direct)
            // Salting only applies to hash partitioning: a round-robin shuffle (e.g. the probe
            // side of a join switched to broadcast at runtime) stays direct.
            && matches!(shuffle.producer_partitioning, Partitioning::Hash(_, _))
        {
            let d_cfg = DistributedConfig::from_session_config(session_config)?;
            let consumer_partitions = shuffle.producer_partitioning.partition_count();
            // now that task_count is the final reconciled consumer count,
            // decide whether TwoPhase mode is warranted.
            if task_count.as_usize() * consumer_partitions
                >= d_cfg.two_step_shuffle_fanout_threshold
            {
                let consumer_repartition = Arc::new(
                    RepartitionExec::try_new(
                        annotations.with(Arc::new(shuffle.to_two_phase_salted()), task_count),
                        shuffle.producer_partitioning.clone(),
                    )?
                    // Delegate ordering checks to with_preserve_order using the ordering
                    // advertised by NetworkShuffleExec. calling these method here does not
                    // necessarily mean that we are always going to be preserving order,
                    // we will just if there's any ordering exposed by the
                    // NetworkShuffleExec below.
                    .with_preserve_order(),
                ) as Arc<dyn ExecutionPlan>;
                let plan = annotations.with(consumer_repartition, task_count);
                return Ok(Transformed::yes(plan));
            }
        }
        // Just annotate the network boundary and stop recursion here.
        Ok(Transformed::no(annotations.with(plan, task_count)))
    } else if plan.children().is_empty() {
        let ev = ScaleUpLeafNodeEvent {
            plan: &plan,
            task_count: task_count.as_usize(),
            session_config,
        };
        match ScaleUpLeafNodeHandlers::handle(ev) {
            None => Ok(Transformed::no(annotations.with(plan, task_count))),
            Some(response) => {
                // The scaled up subtree may contain more than 1 node.
                let scaled_up = response?.plan;
                scaled_up.apply(|plan| {
                    annotations.set(plan, task_count);
                    Ok(Continue)
                })?;
                Ok(Transformed::yes(annotations.with(scaled_up, task_count)))
            }
        }
    } else if let Some(c_i_union) = plan.downcast_ref::<ChildrenIsolatorUnionExec>() {
        // Propagating through ChildrenIsolatorUnionExec is not that easy, each child will
        // be executed in its own task, and therefore, they will act as if they were in executing
        // in a non-distributed context. The ChildrenIsolatorUnionExec itself will make sure to
        // determine which children to run and which to exclude depending on the task index in
        // which it's running.
        //
        // Soft counts determine each child's relative share. Exact counts impose a specific
        // amount of tasks in which a child needs to run on, which allows multiple children with
        // a low soft load to be collocated in the same task even if the exact count is higher.
        let c_i_union = ChildrenIsolatorUnionExec::from_children_and_annotations(
            c_i_union.children.clone(),
            c_i_union.child_annotations.clone(),
            task_count.as_usize(),
        )?;
        let mut new_children = Vec::with_capacity(c_i_union.children.len());

        let children_and_task_count = c_i_union
            .children()
            .into_iter()
            .zip(c_i_union.child_task_counts());
        for (child, child_task_count) in children_and_task_count {
            // This child's allocation is already resolved; the parent's minimum
            // applies to the union's outer slots, not to each isolated child.
            let Some(exact) = NonZeroUsize::new(child_task_count) else {
                return internal_err!("Child task allocation cannot be zero");
            };
            let task_count = TaskCountAnnotation::exact(exact, task_count.soft);
            new_children.push(seal_task_counts(
                Arc::clone(child),
                task_count,
                annotations,
                session_config,
            )?);
        }
        let mut c_i_union = Arc::new(c_i_union) as Arc<dyn ExecutionPlan>;
        if new_children.iter().any(|v| v.transformed) {
            c_i_union = c_i_union.replace_children(
                new_children.into_iter().map(|v| v.data).collect(),
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?;
        }
        Ok(Transformed::yes(annotations.with(c_i_union, task_count)))
    } else {
        let new_children = plan
            .children()
            .into_iter()
            .map(|child| {
                seal_task_counts(Arc::clone(child), task_count, annotations, session_config)
            })
            .collect::<Result<Vec<_>>>()?;

        if new_children.iter().any(|v| v.transformed) {
            let plan = plan.replace_children(
                new_children.into_iter().map(|v| v.data).collect(),
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?;
            Ok(Transformed::yes(annotations.with(plan, task_count)))
        } else {
            Ok(Transformed::no(annotations.with(plan, task_count)))
        }
    }
}
