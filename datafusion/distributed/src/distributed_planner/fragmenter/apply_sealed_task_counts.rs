use crate::distributed_planner::fragmenter::InjectNetworkBoundaryContext;
use crate::events::{ScaleUpLeafNodeEvent, ScaleUpLeafNodeHandlers, TaskCountAnnotation};
use crate::execution_plans::{ChildrenIsolatorUnionExec, ShuffleMode};
use crate::{DistributedTaskContext, NetworkBoundaryExt, NetworkShuffleExec};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, internal_err};
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions};
use std::num::NonZeroUsize;
use std::sync::Arc;

/// Walks `plan` top-down and records the given `task_count` for every node up until the next
/// network boundary, scaling leaves and rebuilding intermediate nodes as needed.
///
/// ```text
///       ┌────────────────────┐
///       │  RepartitionExec   │   ← top of the just-delimited stage;
///       │    (Hash, ...)     │     record T on this node
///       └────────┬───────────┘
///                │   recurse with T
///       ┌────────▼───────────┐
///       │   AggregateExec    │   ← record T, recurse
///       │     (Partial)      │
///       └────────┬───────────┘
///                │
///       ┌────────▼───────────┐
///       │   DataSourceExec   │   ← leaf: scale-up via TaskEstimator;
///       └────────────────────┘     every node in the wrapper subtree
///                                  also records T
/// ```
///
/// Per-case behaviour:
///
/// - **Leaves**: ask the [TaskEstimator] for an optional scaled-up replacement (e.g. expanding a
///   `DataSourceExec`'s file groups by `task_count`). Every node in the returned subtree is
///   recorded with `task_count`.
/// - **Network boundaries**: don't descend into the boundary's input plan (it lives in another
///   stage). Instead, rescale the boundary's input via [network_boundary_scale_input] using the
///   *consumer* partition and task counts of this side of the boundary, and stitch the rescaled
///   stage back in via [NetworkBoundary::with_input_stage].
/// - **`ChildrenIsolatorUnionExec`s**: finalize the placeholder's task map and recurse into each
///   child with the allocated task count. Each child runs isolated in its own subset of tasks.
/// - **Everything else**: recurse into children with the same `task_count`, then rebuild the
///   node with the rebuilt children.
impl InjectNetworkBoundaryContext<'_> {
    pub(crate) fn propagate_task_count_until_network_boundaries(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        task_count: TaskCountAnnotation,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let task_count = task_count.into_sealed();
        // Remote network boundaries have no children, but still need shuffle preparation.
        if plan.children().is_empty() && !plan.is_network_boundary() {
            let ev = ScaleUpLeafNodeEvent {
                plan,
                task_count: task_count.as_usize(),
                session_config: self.cfg,
            };
            match ScaleUpLeafNodeHandlers::handle(ev) {
                None => Ok(self.plan_with_task_count(Arc::clone(plan), task_count)),
                Some(response) => {
                    // The scaled up subtree may contain more than 1 node.
                    let scaled_up = response?.plan;
                    scaled_up.apply(|plan| {
                        self.set_task_count(plan, task_count);
                        Ok(TreeNodeRecursion::Continue)
                    })?;
                    Ok(self.plan_with_task_count(scaled_up, task_count))
                }
            }

        // Handle network boundaries.
        } else if plan.is_network_boundary() {
            if let Some(shuffle) = plan.downcast_ref::<NetworkShuffleExec>()
                && matches!(shuffle.mode, ShuffleMode::Direct)
            {
                if matches!(shuffle.producer_partitioning, Partitioning::Range(_)) {
                    // Like DistributedLeafExec, advertise task 0's local view during planning.
                    // Each consumer gets its own range slice when the stage is sent to workers.
                    let shuffle = shuffle.to_task_specialized(DistributedTaskContext {
                        task_count: task_count.as_usize(),
                        task_index: 0,
                    })?;
                    return Ok(self.plan_with_task_count(Arc::new(shuffle), task_count));
                }
                let consumer_partitions = shuffle.producer_partitioning.partition_count();
                // now that task_count is the final reconciled consumer count,
                // decide whether TwoPhase mode is warranted.
                if task_count.as_usize() * consumer_partitions
                    >= self.d_cfg.two_step_shuffle_fanout_threshold
                {
                    let two_phase_shuffle: Arc<dyn ExecutionPlan> =
                        Arc::new(shuffle.to_two_phase_salted());
                    self.set_task_count(&two_phase_shuffle, task_count);
                    let consumer_repartition = Arc::new(
                        RepartitionExec::try_new(
                            two_phase_shuffle,
                            shuffle.producer_partitioning.clone(),
                        )?
                        // Delegate ordering checks to with_preserve_order using the ordering
                        // advertised by NetworkShuffleExec. calling these method here does not
                        // necessarily mean that we are always going to be preserving order,
                        // we will just if there's any ordering exposed by the
                        // NetworkShuffleExec below.
                        .with_preserve_order(),
                    ) as Arc<dyn ExecutionPlan>;
                    return Ok(self.plan_with_task_count(consumer_repartition, task_count));
                }
            }
            // Just annotate the network boundary and stop recursion here.
            Ok(self.plan_with_task_count(Arc::clone(plan), task_count))

        // Finalize a pre-inserted ChildrenIsolatorUnionExec.
        } else if plan.is::<ChildrenIsolatorUnionExec>() {
            // Propagating through ChildrenIsolatorUnionExec is not that easy, each child will
            // be executed in its own task, and therefore, they will act as if they were in executing
            // in a non-distributed context. The ChildrenIsolatorUnionExec itself will make sure to
            // determine which children to run and which to exclude depending on the task index in
            // which it's running.
            //
            // Soft counts determine each child's relative share. Exact counts impose a specific
            // amount of tasks in which a child needs to run on, which allows multiple children with
            // a low soft load to be collocated in the same task even if the exact count is higher.
            let children = plan.children();
            let c_i_union = ChildrenIsolatorUnionExec::from_children_and_annotations(
                children.iter().map(|v| Arc::clone(v)),
                children
                    .iter()
                    .map(|v| self.task_count(v))
                    .collect::<Result<Vec<_>>>()?,
                task_count.as_usize(),
            )?;
            let mut new_children = Vec::with_capacity(children.len());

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
                new_children
                    .push(self.propagate_task_count_until_network_boundaries(child, task_count)?);
            }
            let c_i_union = Arc::new(c_i_union).replace_children(
                new_children,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?;
            Ok(self.plan_with_task_count(c_i_union, task_count))

        // Handle middle nodes.
        } else {
            let mut new_children = Vec::with_capacity(plan.children().len());
            for child in plan.children() {
                new_children
                    .push(self.propagate_task_count_until_network_boundaries(child, task_count)?);
            }
            let plan = Arc::clone(plan).replace_children(
                new_children,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?;
            Ok(self.plan_with_task_count(plan, task_count))
        }
    }
}
