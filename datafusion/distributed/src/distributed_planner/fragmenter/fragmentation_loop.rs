use crate::distributed_planner::fragmenter::annotation_hash_map::AnnotationHashMap;
use crate::distributed_planner::fragmenter::apply_desired_task_count_handlers::apply_desired_task_count_handlers;
use crate::distributed_planner::fragmenter::pending_network_boundary::PendingNetworkBoundaryContext;
use crate::distributed_planner::fragmenter::seal_task_counts::seal_task_counts;
use crate::distributed_planner::fragmenter::{NetworkBoundaryBuilder, PendingNetworkBoundaryExec};
use crate::distributed_planner::insert_broadcast::is_left_broadcast_safe;
use crate::events::{DesiredTaskCountEvent, TaskCountAnnotation, TaskCountRestriction};
use crate::execution_plans::ChildrenIsolatorUnionExec;
use crate::worker_resolver::WorkerResolverExtension;
use crate::{
    BroadcastExec, DistributedConfig, NetworkBoundaryExt, NetworkBroadcastExec,
    NetworkCoalesceExec, NetworkShuffleExec, WorkerResolver,
};
use datafusion::common::{JoinType, Result, internal_err, plan_err};
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode,
};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions};
use datafusion::prelude::SessionConfig;
use futures::FutureExt;
use std::any::TypeId;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use uuid::Uuid;

/// Splits `plan` into stages by injecting [NetworkShuffleExec], [NetworkBroadcastExec] and
/// [NetworkCoalesceExec] nodes wherever a stage boundary is needed. Apart from these boundaries
/// and leaves scaled up for their task count, the returned plan has the same shape as the input.
///
/// Task counts are recorded in an [AnnotationHashMap] keyed by node pointer, not in the plan
/// itself. Task counts pre-assigned by user-defined handlers are recorded before each walk.
///
/// # The fragmentation loop
///
/// This algorithm relies on synchronous passes interleaved with asynchronous waits in which stages
/// get resolved one by one. The loop looks like this:
///
/// ```text
/// loop {
///     // Does a pass placing new `PendingNetworkBoundaryExec` nodes synchronously in those
///     // outer-most places of the plan in which a network boundary must be delimited.
///     fragmentation_pass()
///
///     // Each `PendingNetworkBoundaryExec` holds a reference to a spawned tokio task that makes
///     // progress in resolving the network boundary. "Resolving a network boundary" == "sampling
///     // it for runtime stats".
///     wait_for_first_pending_nb_resolved().await
///
///     // Replaces all the resolved `PendingNetworkBoundaryExec` by their final `Network*Exec`
///     // network boundary, properly delimiting a stage.
///     pending_nb_resolution_pass()
/// }
/// ```
///
/// Take this plan, with two joins and three scans. Each hash `RepartitionExec` needs a network
/// shuffle above it, and the `SortPreservingMergeExec` needs a network coalesce below it:
///
/// ```text
/// SortPreservingMergeExec
/// └─ SortExec
///    └─ AggregateExec: FinalPartitioned
///       └─ RepartitionExec: Hash([k])
///          └─ AggregateExec: Partial
///             └─ HashJoinExec: Partitioned        // <- (a ⋈ b) ⋈ c
///                ├─ RepartitionExec: Hash([ab.k])
///                │  └─ HashJoinExec: Partitioned  // <- a ⋈ b
///                │     ├─ RepartitionExec: Hash([a.k])
///                │     │  └─ DataSourceExec: a
///                │     └─ RepartitionExec: Hash([b.k])
///                │        └─ DataSourceExec: b
///                └─ RepartitionExec: Hash([c.k])
///                   └─ DataSourceExec: c
/// ```
///
/// **Walk 1.** The walk goes down to the leaves and back up. Right above each hash repartition
/// over a scan, it delimits a stage: the stage's subtree is replaced by a
/// [PendingNetworkBoundaryExec], and the stage starts building in the background. With dynamic
/// task count, building it means picking its task count, sending it to workers and sampling its
/// output, which takes a while. The three scans start building in parallel. Both joins have inputs
/// that are still pending, so nothing above them can be delimited yet, and the walk stops there:
///
/// ```text
/// SortPreservingMergeExec                          ┐
/// └─ SortExec                                      │
///    └─ AggregateExec: FinalPartitioned            │ // remainder: the part of the
///       └─ RepartitionExec: Hash([k])              │ // plan not in any stage yet
///          └─ AggregateExec: Partial               │
///             └─ HashJoinExec                      │ // <- stops, its inputs are pending
///                ├─ RepartitionExec: Hash([ab.k])  │
///                │  └─ HashJoinExec                ┘ // <- stops, its inputs are pending
///                │     ├─ Pending(Stage 1)
///                │     └─ Pending(Stage 2)
///                └─ Pending(Stage 3)
///
/// Pending(Stage 1) ── // sending plan to remote workers... collecting samples...
/// └─ RepartitionExec: Hash([a.k])
///    └─ DataSourceExec: a
///
/// Pending(Stage 2) ── // sending plan to remote workers... collecting samples...
/// └─ RepartitionExec: Hash([b.k])
///    └─ DataSourceExec: b
///
/// Pending(Stage 3) ── // sending plan to remote workers... collecting samples...
/// └─ RepartitionExec: Hash([c.k])
///    └─ DataSourceExec: c
/// ```
///
/// **Walk 2.** The loop waits until any pending stage is ready. Say `b` is the smallest and Stage
/// 2 finishes first. Its pending node is swapped for a real network boundary, which reads from the
/// stage now running on its workers, and a new walk starts. Both joins still have a pending input,
/// so this walk stops at the same places:
///
/// ```text
/// SortPreservingMergeExec                               ┐
/// └─ SortExec                                           │
///    └─ AggregateExec: FinalPartitioned                 │ // remainder: the part of the
///       └─ RepartitionExec: Hash([k])                   │ // plan not in any stage yet
///          └─ AggregateExec: Partial                    │
///             └─ HashJoinExec                           │ // <- stops, its inputs are pending
///                ├─ RepartitionExec: Hash([ab.k])       │
///                │  └─ HashJoinExec                     ┘ // <- still stops, Stage 1 is pending
///                │     ├─ Pending(Stage 1)
///                │     └─ [Stage 2] NetworkShuffleExec  ── // just formed, running on its workers
///                │        └─ RepartitionExec: Hash([b.k])
///                │           └─ DataSourceExec: b
///                └─ Pending(Stage 3)
///
/// Pending(Stage 1) ── // collecting samples...
/// └─ RepartitionExec: Hash([a.k])
///    └─ DataSourceExec: a
///
/// Pending(Stage 3) ── // collecting samples...
/// └─ RepartitionExec: Hash([c.k])
///    └─ DataSourceExec: c
/// ```
///
/// **Walk 3.** The loop waits again until any pending stage is ready. This time it's Stage 1,
/// while `c` is big and Stage 3 is still sampling. Stage 1's pending node is swapped for a real
/// network boundary just like Stage 2's was, and a new walk starts. Both inputs of `a ⋈ b` are
/// real network boundaries now, so this walk goes past that join and delimits Stage 4 at the hash
/// repartition above it, without waiting for Stage 3. Stage 4 reads from Stages 1 and 2, so its
/// builder uses their sampled statistics to pick its own task count. The top join still has
/// pending inputs on both sides:
///
/// ```text
/// SortPreservingMergeExec                ┐
/// └─ SortExec                            │
///    └─ AggregateExec: FinalPartitioned  │ // remainder
///       └─ RepartitionExec: Hash([k])    │
///          └─ AggregateExec: Partial     │
///             └─ HashJoinExec            ┘ // <- stops, its inputs are pending
///                ├─ Pending(Stage 4)
///                └─ Pending(Stage 3)
///
/// Pending(Stage 4) ── // reading runtime stats of Stages 1 and 2... sending plan to remote workers...
/// └─ RepartitionExec: Hash([ab.k])
///    └─ HashJoinExec
///       ├─ [Stage 1] NetworkShuffleExec  ── // just formed, running on its workers
///       │  └─ RepartitionExec: Hash([a.k])
///       │     └─ DataSourceExec: a
///       └─ [Stage 2] NetworkShuffleExec
///          └─ RepartitionExec: Hash([b.k])
///             └─ DataSourceExec: b
///
/// Pending(Stage 3) ── // still collecting samples...
/// └─ RepartitionExec: Hash([c.k])
///    └─ DataSourceExec: c
/// ```
///
/// **Walk 4.** Once Stages 3 and 4 are both ready, the walk goes past the top join and delimits
/// Stage 5 at the hash repartition above the partial aggregate. If one of them finishes well
/// before the other, there's one more walk in between that stops at the top join again:
///
/// ```text
/// SortPreservingMergeExec                ┐
/// └─ SortExec                            │ // remainder
///    └─ AggregateExec: FinalPartitioned  ┘ // <- stops, its input is pending
///       └─ Pending(Stage 5)
///
/// Pending(Stage 5) ── // reading runtime stats of Stages 3 and 4... sending plan to remote workers...
/// └─ RepartitionExec: Hash([k])
///    └─ AggregateExec: Partial
///       └─ HashJoinExec
///          ├─ [Stage 4] NetworkShuffleExec
///          │  └─ RepartitionExec: Hash([ab.k])
///          │     └─ HashJoinExec
///          │        ├─ [Stage 1] NetworkShuffleExec
///          │        │  └─ RepartitionExec: Hash([a.k])
///          │        │     └─ DataSourceExec: a
///          │        └─ [Stage 2] NetworkShuffleExec
///          │           └─ RepartitionExec: Hash([b.k])
///          │              └─ DataSourceExec: b
///          └─ [Stage 3] NetworkShuffleExec
///             └─ RepartitionExec: Hash([c.k])
///                └─ DataSourceExec: c
/// ```
///
/// **Walks 5 and 6.** When Stage 5 is ready, the walk climbs to the `SortPreservingMergeExec` and
/// delimits Stage 6 below it. When that one is ready, the last walk finds nothing pending, closes
/// the head stage that runs on the coordinator, and the loop returns:
///
/// ```text
/// SortPreservingMergeExec                                           ── // head stage
/// └─ [Stage 6] NetworkCoalesceExec                                  ┐
///    └─ SortExec                                                    │ // Stage 6
///       └─ AggregateExec: FinalPartitioned                          ┘
///          └─ [Stage 5] NetworkShuffleExec                          ┐
///             └─ RepartitionExec: Hash([k])                         │
///                └─ AggregateExec: Partial                          │ // Stage 5
///                   └─ HashJoinExec                                 ┘
///                      ├─ [Stage 4] NetworkShuffleExec              ┐
///                      │  └─ RepartitionExec: Hash([ab.k])          │ // Stage 4
///                      │     └─ HashJoinExec                        ┘
///                      │        ├─ [Stage 1] NetworkShuffleExec     ┐
///                      │        │  └─ RepartitionExec: Hash([a.k])  │ // Stage 1
///                      │        │     └─ DataSourceExec: a          ┘
///                      │        └─ [Stage 2] NetworkShuffleExec     ┐
///                      │           └─ RepartitionExec: Hash([b.k])  │ // Stage 2
///                      │              └─ DataSourceExec: b          ┘
///                      └─ [Stage 3] NetworkShuffleExec              ┐
///                         └─ RepartitionExec: Hash([c.k])           │ // Stage 3
///                            └─ DataSourceExec: c                   ┘
/// ```
///
/// Builders that finish on their first poll, like the cardinality-based one used for static
/// planning, have their pending node swapped right away within the same walk, so static planning
/// delimits every stage in a single walk.
///
/// # Replanning the remainder
///
/// Every time stages finish building, the `remainder_replanner` gets a chance to reshape the part
/// of the plan that was not delimited into a stage yet, before the next walk goes over it.
pub(crate) async fn fragmentation_loop(
    mut plan: Arc<dyn ExecutionPlan>,
    remainder_replanner: impl RemainderReplanner,
    control_flow: impl FragmentationControlFlow,
    nb_builder: impl NetworkBoundaryBuilder + Send + Sync + 'static,
    session_cfg: &SessionConfig,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut ctx = FragmentationContext {
        cfg: session_cfg,
        d_cfg: DistributedConfig::from_session_config(session_cfg)?,
        nb_builder: Arc::new(nb_builder),
        annotations: AnnotationHashMap::default(),
        query_id: Uuid::new_v4(),
        stage_id: &AtomicUsize::new(1),
        max_tasks: max_tasks(session_cfg)?,
    };

    loop {
        apply_desired_task_count_handlers(&plan, &mut ctx.annotations, session_cfg).await?;

        let result = fragmentation_pass(plan, None, &control_flow, &mut ctx)?;
        plan = result.plan;
        if result.pending_stages.is_empty() {
            return Ok(plan);
        }

        let futures = result.pending_stages.iter().map(|v| v.wait().boxed());
        futures::future::select_all(futures).await;

        plan = pending_nb_resolution_pass(plan, &mut ctx.annotations)?.plan;

        plan = remainder_replanner.replan(plan, &mut ctx.annotations, ctx.cfg)?;
    }
}

/// Reshapes the part of the plan that was not delimited into stages yet, every time
/// [fragmentation_loop] finishes waiting for stages to build.
pub(crate) trait RemainderReplanner: Send + Sync {
    /// Returns the replanned `plan`. Implementations must keep `annotations` up to date for any
    /// network boundary they replace.
    fn replan(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        annotations: &mut AnnotationHashMap<TaskCountAnnotation>,
        cfg: &SessionConfig,
    ) -> Result<Arc<dyn ExecutionPlan>>;
}

/// Leaves the remainder as it is, for planning without remainder replanning, where there is no
/// runtime information to replan with.
pub(crate) struct NoopRemainderReplanner;

impl RemainderReplanner for NoopRemainderReplanner {
    fn replan(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &mut AnnotationHashMap<TaskCountAnnotation>,
        _: &SessionConfig,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(plan)
    }
}

/// Decides which inputs the walk of [fragmentation_loop] leaves for a later walk.
pub(crate) trait FragmentationControlFlow: Send + Sync {
    /// Whether the input of `parent` at `index` is left as it is in this walk, to be walked again
    /// once the stages pending below its earlier siblings are built.
    ///
    /// Only asked once an earlier sibling has left pending stages in the current walk: an input
    /// with nothing pending before it is always walked, so that every walk makes progress.
    ///
    /// `parent` is the node as it was before this walk. In `inputs`, the ones before `index` are
    /// already walked, while the one at `index` and the later ones are still the original inputs.
    fn defers_input(
        &self,
        parent: &Arc<dyn ExecutionPlan>,
        inputs: &[Arc<dyn ExecutionPlan>],
        index: usize,
        cfg: &SessionConfig,
    ) -> Result<bool>;
}

/// Walks every input right away, for planning without remainder replanning, where nothing could
/// benefit from walking an input later.
pub(crate) struct NoopFragmentationControlFlow;

impl FragmentationControlFlow for NoopFragmentationControlFlow {
    fn defers_input(
        &self,
        _: &Arc<dyn ExecutionPlan>,
        _: &[Arc<dyn ExecutionPlan>],
        _: usize,
        _: &SessionConfig,
    ) -> Result<bool> {
        Ok(false)
    }
}

pub(crate) struct FragmentationContext<'a> {
    cfg: &'a SessionConfig,
    d_cfg: &'a DistributedConfig,
    query_id: Uuid,
    nb_builder: Arc<dyn NetworkBoundaryBuilder + Send + Sync>,
    annotations: AnnotationHashMap<TaskCountAnnotation>,
    stage_id: &'a AtomicUsize,
    max_tasks: usize,
}

struct FragmentationResult {
    plan: Arc<dyn ExecutionPlan>,
    transformed: bool,
    pending_stages: Vec<Arc<PendingNetworkBoundaryExec>>,
}

impl FragmentationResult {
    fn new(plan: Arc<dyn ExecutionPlan>, transformed: bool) -> Self {
        Self {
            plan: Arc::clone(&plan),
            transformed,
            pending_stages: match Arc::downcast::<PendingNetworkBoundaryExec>(plan) {
                Ok(v) => vec![v],
                Err(_) => vec![],
            },
        }
    }

    fn not_transformed(plan: Arc<dyn ExecutionPlan>) -> Self {
        Self::new(plan, false)
    }

    fn transformed(plan: Arc<dyn ExecutionPlan>) -> Self {
        Self::new(plan, true)
    }

    fn with_pending_stages(mut self, pending_stages: Vec<Arc<PendingNetworkBoundaryExec>>) -> Self {
        self.pending_stages = pending_stages;
        self
    }
}

/// One walk of [fragmentation_loop]. The returned pending stages are the ones it left in the plan:
/// when there are none, every stage is delimited.
///
/// The walk doesn't go into network boundaries, since their stages are already formed. It climbs
/// from them with the task count their builder picked, and delimits the next stage. Here, with
/// Stages 1 and 2 already formed:
///
/// ```text
/// // before the walk
/// SortPreservingMergeExec
/// └─ SortExec
///    └─ AggregateExec: FinalPartitioned
///       └─ RepartitionExec: Hash([k])            // <- delimits Stage 3 right above it
///          └─ AggregateExec: Partial
///             └─ HashJoinExec                    // <- reconciles the task counts of both inputs
///                ├─ [Stage 1] NetworkShuffleExec // <- climbs from here, without going in
///                │  └─ RepartitionExec: Hash([a.k])
///                │     └─ DataSourceExec: a
///                └─ [Stage 2] NetworkShuffleExec // <- climbs from here, without going in
///                   └─ RepartitionExec: Hash([b.k])
///                      └─ DataSourceExec: b
///
/// // after the walk
/// SortPreservingMergeExec                 ┐
/// └─ SortExec                             │ // remainder
///    └─ AggregateExec: FinalPartitioned   ┘ // <- stops, its input is pending
///       └─ Pending(Stage 3)
///
/// Pending(Stage 3) ── // building...
/// └─ RepartitionExec: Hash([k])
///    └─ AggregateExec: Partial
///       └─ HashJoinExec
///          ├─ [Stage 1] NetworkShuffleExec
///          │  └─ RepartitionExec: Hash([a.k])
///          │     └─ DataSourceExec: a
///          └─ [Stage 2] NetworkShuffleExec
///             └─ RepartitionExec: Hash([b.k])
///                └─ DataSourceExec: b
/// ```
///
/// WARNING: unless a pending stage is below it, every node this returns must have its task count
/// recorded in the annotations, since its parent reconciles its own task count from it.
fn fragmentation_pass(
    mut plan: Arc<dyn ExecutionPlan>,
    parent: Option<&Arc<dyn ExecutionPlan>>,
    control_flow: &dyn FragmentationControlFlow,
    nb_ctx: &mut FragmentationContext<'_>,
) -> Result<FragmentationResult> {
    if plan.is_network_boundary() || plan.is::<PendingNetworkBoundaryExec>() {
        return Ok(FragmentationResult::not_transformed(plan));
    }

    let broadcast_joins_enabled = nb_ctx.d_cfg.broadcast_joins;

    let mut processed_children = plan.children().into_iter().cloned().collect::<Vec<_>>();
    let mut any_children_transformed = false;
    let mut pending_stages = vec![];
    for (i, child) in plan.children().into_iter().enumerate() {
        if !pending_stages.is_empty()
            && control_flow.defers_input(&plan, &processed_children, i, nb_ctx.cfg)?
        {
            // Left as it is for a later walk, see [FragmentationControlFlow].
            continue;
        }
        let result = fragmentation_pass(Arc::clone(child), Some(&plan), control_flow, nb_ctx)?;
        any_children_transformed |= result.transformed;
        pending_stages.extend(result.pending_stages);
        processed_children[i] = result.plan;
    }

    if any_children_transformed {
        let prev_tc = nb_ctx.annotations.get(&plan);
        plan = plan.replace_children(
            processed_children.clone(),
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        if let Some(tc) = prev_tc {
            nb_ctx.annotations.set(&plan, *tc)
        }
    }
    // If there are pending stages, then no more stages can be created for now, as they would
    // depend on stages that are pending.
    if !pending_stages.is_empty() {
        return Ok(FragmentationResult::transformed(plan).with_pending_stages(pending_stages));
    }

    let ev = DesiredTaskCountEvent {
        plan: &plan,
        session_config: nb_ctx.cfg,
    };

    let mut task_count = if plan.children().is_empty() {
        // Leaf task counts were already recorded by [apply_desired_task_count_handlers] before
        // the first walk.
        *nb_ctx
            .annotations
            .get(ev.plan)
            .unwrap_or(&TaskCountAnnotation::exact(NonZeroUsize::MIN, 0.0))
    } else if let Some(c_i_union) = plan.downcast_ref::<ChildrenIsolatorUnionExec>() {
        // In ChildrenIsolatorUnionExec, load estimates are summed because all the children are
        // executed concurrently. The largest child exact count or inherited minimum sets
        // the union's minimum task count.
        let mut load: f64 = 0.0;
        let mut min: Option<NonZeroUsize> = None;
        let mut processed_children_annotations = Vec::with_capacity(processed_children.len());
        for child in &processed_children {
            let child_count = nb_ctx.annotations.try_get(child)?;
            processed_children_annotations.push(*child_count);
            load += match child_count.restriction {
                TaskCountRestriction::Exact(count) => child_count.soft.min(count.get() as f64),
                _ => child_count
                    .get_max()
                    .map_or(child_count.soft, |m| child_count.soft.min(m.get() as f64)),
            };
            if let Some(count) = child_count.get_min() {
                min = Some(min.map_or(count, |current| current.max(count)));
            }
        }
        // Exact children cannot use more tasks than their combined counts. A flexible child
        // can absorb additional tasks, so it leaves the upper bound unlimited.
        //
        // Max could be set as the sum of the child maxes, but we don't do that here to allow the
        // union to potentially scale up to meet the needs of a larger sibling
        let task_count = match min {
            Some(value) => TaskCountAnnotation::min(value, load),
            None => TaskCountAnnotation::soft(load),
        };
        if c_i_union.child_annotations != processed_children_annotations {
            // Store the children's task counts in the union itself without changing its split or
            // output partitioning yet; the real split happens later in [seal_task_counts] once the
            // stage's final task count is known.
            plan = Arc::new(c_i_union.with_child_annotations(processed_children_annotations)?);
            // The union was rebuilt, so the parent must pick up the new node.
            any_children_transformed = true;
        }
        task_count
    } else if let Some(node) = plan.downcast_ref::<HashJoinExec>()
        && node.mode == PartitionMode::CollectLeft
        && (!broadcast_joins_enabled
            || node.null_aware
            || !is_left_broadcast_safe(node.join_type()))
    {
        // A CollectLeft join collects its entire build side in every task, so it can only run in
        // a multi-task stage when [insert_broadcast_execs] broadcast the build side. That is not
        // possible when broadcast joins are disabled, nor for null-aware anti joins, whose
        // NULL-existence checks live in process-local shared state that cannot span tasks in any
        // orientation. Most other build-side-emitting join types were already rewritten to Partitioned
        // by [normalize_collect_joins], so they never reach this arm. `!is_left_broadcast_safe()`
        // captures any remaining types that were not rewritten (for instance, cases where both
        // sides have one output partition).
        let mut task_count = TaskCountAnnotation::exact(NonZeroUsize::MIN, 0.0);
        for processed_child in &processed_children {
            task_count = task_count.merge(*nb_ctx.annotations.try_get(processed_child)?)?
        }
        task_count
    } else if let Some(node) = plan.downcast_ref::<NestedLoopJoinExec>()
        && (!broadcast_joins_enabled
            || node.join_type() == &JoinType::Full
            || !is_left_broadcast_safe(node.join_type()))
    {
        // A NestedLoopJoin always collects its entire left side in every task, so it also needs
        // its build side broadcast to run in a multi-task stage. Full joins emit unmatched rows
        // from both sides, which needs global match knowledge that cannot span tasks, so they
        // always run in a single task. Most other build-side-emitting join types were already swapped
        // to probe-side-emitting ones by [normalize_collect_joins]. `!is_left_broadcast_safe()`
        // captures any remaining types that were not rewritten (for instance, cases where both
        // sides have one output partition).
        let mut task_count = TaskCountAnnotation::exact(NonZeroUsize::MIN, 0.0);
        for processed_child in &processed_children {
            task_count = task_count.merge(*nb_ctx.annotations.try_get(processed_child)?)?
        }
        task_count
    } else if plan.is::<CrossJoinExec>() && !broadcast_joins_enabled {
        // A CrossJoin also collects its entire left side in every task. It is always safe to
        // broadcast (it emits only pair rows), so it is only restricted to a single task when
        // broadcasts are unavailable.
        let mut task_count = TaskCountAnnotation::exact(NonZeroUsize::MIN, 0.0);
        for processed_child in &processed_children {
            task_count = task_count.merge(*nb_ctx.annotations.try_get(processed_child)?)?
        }
        task_count
    } else {
        let mut task_count = *nb_ctx
            .annotations
            .get(ev.plan)
            .unwrap_or(&TaskCountAnnotation::soft(0.0));
        for processed_child in &processed_children {
            task_count = task_count.merge(*nb_ctx.annotations.try_get(processed_child)?)?
        }
        task_count
    };

    // Cap the reconciled task count by the configured max-per-stage budget.
    let max_tasks = nb_ctx.max_tasks;
    if let Some(min) = task_count.get_min()
        && max_tasks < min.get()
    {
        return plan_err!(
            "Cannot assign a required task count of {min}, the max task slots available are {max_tasks}"
        );
    }
    task_count.soft = task_count.soft.min(max_tasks as f64);

    // Upon reaching a hash repartition, we need to introduce a network shuffle right above it.
    if let Some(r_exec) = plan.downcast_ref::<RepartitionExec>()
        && matches!(r_exec.partitioning(), Partitioning::Hash(_, _))
        && !parent.is_some_and(|v| v.is_network_boundary())
    {
        let pending_nb = PendingNetworkBoundaryExec::new(
            Arc::clone(&nb_ctx.nb_builder),
            PendingNetworkBoundaryContext {
                query_id: nb_ctx.query_id,
                stage_id: nb_ctx.stage_id.fetch_add(1, Ordering::Acquire),
                propagated_task_count: task_count,
                plan: nb_ctx.annotations.with(plan, task_count),
                nb_type: TypeId::of::<NetworkShuffleExec>(),
                session_config: nb_ctx.cfg.clone(),
            },
        );
        // If the builder already completed, this turns it into its network boundary right away.
        Ok(FragmentationResult {
            transformed: true,
            ..pending_nb_resolution_pass(Arc::new(pending_nb), &mut nb_ctx.annotations)?
        })
    }
    // Upon reaching a broadcast, we need to introduce a network broadcast right above it.
    else if let Some(_b_exec) = plan.downcast_ref::<BroadcastExec>()
        && !parent.is_some_and(|v| v.is_network_boundary())
    {
        let pending_nb = PendingNetworkBoundaryExec::new(
            Arc::clone(&nb_ctx.nb_builder),
            PendingNetworkBoundaryContext {
                query_id: nb_ctx.query_id,
                stage_id: nb_ctx.stage_id.fetch_add(1, Ordering::Acquire),
                propagated_task_count: task_count,
                plan: nb_ctx.annotations.with(plan, task_count),
                nb_type: TypeId::of::<NetworkBroadcastExec>(),
                session_config: nb_ctx.cfg.clone(),
            },
        );
        // If the builder already completed, this turns it into its network boundary right away.
        Ok(FragmentationResult {
            transformed: true,
            ..pending_nb_resolution_pass(Arc::new(pending_nb), &mut nb_ctx.annotations)?
        })
    }
    // If the parent of the current node is either a `CoalescePartitionsExec` or a
    // `SortPreservingMergeExec`, a network boundary below it is necessary.
    else if let Some(parent) = parent
        && (parent.is::<CoalescePartitionsExec>() || parent.is::<SortPreservingMergeExec>())
        && !plan.is_network_boundary()
    {
        let pending_nb = PendingNetworkBoundaryExec::new(
            Arc::clone(&nb_ctx.nb_builder),
            PendingNetworkBoundaryContext {
                query_id: nb_ctx.query_id,
                stage_id: nb_ctx.stage_id.fetch_add(1, Ordering::Acquire),
                propagated_task_count: task_count,
                plan: nb_ctx.annotations.with(plan, task_count),
                nb_type: TypeId::of::<NetworkCoalesceExec>(),
                session_config: nb_ctx.cfg.clone(),
            },
        );
        // If the builder already completed, this turns it into its network boundary right away.
        Ok(FragmentationResult {
            transformed: true,
            ..pending_nb_resolution_pass(Arc::new(pending_nb), &mut nb_ctx.annotations)?
        })
    } else if parent.is_none() {
        // We've just finished walking the head stage's subplan. Run a final propagation so
        // every node in the head stage (which never crossed a stage boundary on the way up)
        // gets its task count recorded.
        let transformed = seal_task_counts(plan, task_count, &mut nb_ctx.annotations, nb_ctx.cfg)?;
        Ok(FragmentationResult::new(
            transformed.data,
            transformed.transformed,
        ))
    } else {
        // If this is not the root node, and it's also not a network boundary, then we don't need
        // to do anything else.
        let plan = nb_ctx.annotations.with(plan, task_count);
        Ok(FragmentationResult::new(plan, any_children_transformed))
    }
}

/// Swaps every [PendingNetworkBoundaryExec] whose stage is ready for its network boundary,
/// annotated with the task count its builder picked for the stage above. Pending nodes that are
/// still building stay as they are:
///
/// ```text
/// // before
/// SortPreservingMergeExec
/// └─ SortExec
///    └─ AggregateExec: FinalPartitioned
///       └─ RepartitionExec: Hash([k])
///          └─ AggregateExec: Partial
///             └─ HashJoinExec
///                ├─ Pending(Stage 1)
///                └─ Pending(Stage 2)
///
/// Pending(Stage 1) ── // ready
/// └─ RepartitionExec: Hash([a.k])
///    └─ DataSourceExec: a
///
/// Pending(Stage 2) ── // building...
/// └─ RepartitionExec: Hash([b.k])
///    └─ DataSourceExec: b
///
/// // after
/// SortPreservingMergeExec
/// └─ SortExec
///    └─ AggregateExec: FinalPartitioned
///       └─ RepartitionExec: Hash([k])
///          └─ AggregateExec: Partial
///             └─ HashJoinExec                    // <- rebuilt with its new child, like every
///                ├─ [Stage 1] NetworkShuffleExec //    ancestor, keeping its annotation
///                │  └─ RepartitionExec: Hash([a.k])
///                │     └─ DataSourceExec: a
///                └─ Pending(Stage 2)
///
/// Pending(Stage 2) ── // building...
/// └─ RepartitionExec: Hash([b.k])
///    └─ DataSourceExec: b
/// ```
///
/// [fragmentation_pass] also runs it on every pending node right after creating it, so the ones
/// whose builder finished on its first poll are swapped within the same walk.
fn pending_nb_resolution_pass(
    plan: Arc<dyn ExecutionPlan>,
    annotations: &mut AnnotationHashMap<TaskCountAnnotation>,
) -> Result<FragmentationResult> {
    if let Some(pending_nb) = plan.downcast_ref::<PendingNetworkBoundaryExec>() {
        let nb_result = match pending_nb.ready() {
            Some(nb_result) => nb_result?,
            None => return Ok(FragmentationResult::not_transformed(plan)),
        };
        let input_stage = nb_result.input_stage;
        let properties = nb_result.input_properties;
        let consumer_task_count = nb_result.consumer_task_count;
        annotations.extend(nb_result.annotations);

        return if pending_nb.is::<NetworkShuffleExec>() {
            let nb = Arc::new(NetworkShuffleExec::from_stage(input_stage, properties)) as _;
            annotations.set(&nb, consumer_task_count);
            Ok(FragmentationResult::transformed(nb))
        } else if pending_nb.is::<NetworkBroadcastExec>() {
            let nb = Arc::new(NetworkBroadcastExec::from_stage(input_stage, properties)) as _;
            annotations.set(&nb, consumer_task_count);
            Ok(FragmentationResult::transformed(nb))
        } else if pending_nb.is::<NetworkCoalesceExec>() {
            let nb = Arc::new(NetworkCoalesceExec::try_from_stage(
                input_stage,
                properties,
                1,
            )?) as _;
            annotations.set(&nb, consumer_task_count);
            Ok(FragmentationResult::transformed(nb))
        } else {
            internal_err!("Unknown network boundary type")
        };
    }

    // Stages are only delimited once nothing below them is pending, so there is nothing to
    // resolve inside a network boundary.
    if plan.is_network_boundary() {
        return Ok(FragmentationResult::not_transformed(plan));
    }

    let mut new_children = Vec::with_capacity(plan.children().len());
    let mut any_transformed = false;
    for child in plan.children() {
        let result = pending_nb_resolution_pass(Arc::clone(child), annotations)?;
        any_transformed |= result.transformed;
        new_children.push(result.plan);
    }
    if !any_transformed {
        return Ok(FragmentationResult::not_transformed(plan));
    }

    // The rebuilt node is a new pointer, so it needs to keep the annotation of the node it
    // replaces, like task counts pre-assigned by user-defined handlers.
    let prev_tc = annotations.get(&plan).copied();
    let plan = plan.replace_children(
        new_children,
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    Ok(FragmentationResult::transformed(match prev_tc {
        Some(tc) => annotations.with(plan, tc),
        None => plan,
    }))
}

pub(crate) fn max_tasks(session_config: &SessionConfig) -> Result<usize> {
    let d_cfg = DistributedConfig::from_session_config(session_config)?;
    let worker_resolver = session_config.get_extension::<WorkerResolverExtension>();
    let max_tasks = match (d_cfg.max_tasks_per_stage, &worker_resolver) {
        (0, Some(resolver)) => resolver.0.get_urls()?.len().max(1),
        // With no workers to count, a stage's tasks are what its data asks for.
        (0, None) => usize::MAX,
        (v, _) => v,
    };
    Ok(max_tasks)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::distributed_planner::cardinality_based_network_boundary_builder::CardinalityBasedNetworkBoundaryBuilder;
    use crate::distributed_planner::insert_broadcast::insert_broadcast_execs;
    use crate::distributed_planner::insert_children_isolator_union::insert_children_isolator_unions;
    use crate::distributed_planner::normalize_collect_joins::normalize_collect_joins;
    use crate::test_utils::plans::{TestPlanBuilder, build_side_one_desired_task_count_handler};
    use crate::{DesiredTaskCountEvent, DesiredTaskCountEventResponse, assert_snapshot};
    use datafusion::catalog::memory::DataSourceExec;
    use datafusion::datasource::physical_plan::FileScanConfig;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use std::num::NonZeroUsize;
    /* schema for the "weather" table

     MinTemp [type=DOUBLE] [repetitiontype=OPTIONAL]
     MaxTemp [type=DOUBLE] [repetitiontype=OPTIONAL]
     Rainfall [type=DOUBLE] [repetitiontype=OPTIONAL]
     Evaporation [type=DOUBLE] [repetitiontype=OPTIONAL]
     Sunshine [type=BYTE_ARRAY] [convertedtype=UTF8] [repetitiontype=OPTIONAL]
     WindGustDir [type=BYTE_ARRAY] [convertedtype=UTF8] [repetitiontype=OPTIONAL]
     WindGustSpeed [type=BYTE_ARRAY] [convertedtype=UTF8] [repetitiontype=OPTIONAL]
     WindDir9am [type=BYTE_ARRAY] [convertedtype=UTF8] [repetitiontype=OPTIONAL]
     WindDir3pm [type=BYTE_ARRAY] [convertedtype=UTF8] [repetitiontype=OPTIONAL]
     WindSpeed9am [type=BYTE_ARRAY] [convertedtype=UTF8] [repetitiontype=OPTIONAL]
     WindSpeed3pm [type=INT64] [convertedtype=INT_64] [repetitiontype=OPTIONAL]
     Humidity9am [type=INT64] [convertedtype=INT_64] [repetitiontype=OPTIONAL]
     Humidity3pm [type=INT64] [convertedtype=INT_64] [repetitiontype=OPTIONAL]
     Pressure9am [type=DOUBLE] [repetitiontype=OPTIONAL]
     Pressure3pm [type=DOUBLE] [repetitiontype=OPTIONAL]
     Cloud9am [type=INT64] [convertedtype=INT_64] [repetitiontype=OPTIONAL]
     Cloud3pm [type=INT64] [convertedtype=INT_64] [repetitiontype=OPTIONAL]
     Temp9am [type=DOUBLE] [repetitiontype=OPTIONAL]
     Temp3pm [type=DOUBLE] [repetitiontype=OPTIONAL]
     RainToday [type=BYTE_ARRAY] [convertedtype=UTF8] [repetitiontype=OPTIONAL]
     RISK_MM [type=DOUBLE] [repetitiontype=OPTIONAL]
     RainTomorrow [type=BYTE_ARRAY] [convertedtype=UTF8] [repetitiontype=OPTIONAL]
    */

    #[tokio::test]
    async fn test_select_all() {
        let query = r#"
        SELECT * FROM weather
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(false);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @"DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4")
    }

    #[tokio::test]
    async fn test_aggregation() {
        let query = r#"
        SELECT count(*), "RainToday" FROM weather GROUP BY "RainToday" ORDER BY count(*)
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            .distributed_cardinality_effect_task_scale_factor(1.5)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(false);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        SortPreservingMergeExec: task_count=TaskCountAnnotation: soft=2.67, exact=1
          NetworkCoalesceExec: task_count=TaskCountAnnotation: soft=2.67, exact=1
            ProjectionExec: task_count=TaskCountAnnotation: soft=2.67, exact=3
              SortExec: task_count=TaskCountAnnotation: soft=2.67, exact=3
                AggregateExec: task_count=TaskCountAnnotation: soft=2.67, exact=3
                  NetworkShuffleExec: task_count=TaskCountAnnotation: soft=2.67, exact=3
                    RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=4.00, exact=4
                      AggregateExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                        DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
        ")
    }

    #[tokio::test]
    async fn test_left_join() {
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp" FROM weather a LEFT JOIN weather b ON a."RainToday" = b."RainToday"
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(false);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        HashJoinExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          NetworkShuffleExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
            RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=4.00, exact=4
              DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          NetworkShuffleExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
            RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=4.00, exact=4
              DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
        ")
    }

    #[tokio::test]
    async fn test_left_join_distributed() {
        let query = r#"
        WITH a AS (
            SELECT
                AVG("MinTemp") as "MinTemp",
                "RainTomorrow"
            FROM weather
            WHERE "RainToday" = 'yes'
            GROUP BY "RainTomorrow"
        ), b AS (
            SELECT
                AVG("MaxTemp") as "MaxTemp",
                "RainTomorrow"
            FROM weather
            WHERE "RainToday" = 'no'
            GROUP BY "RainTomorrow"
        )
        SELECT
            a."MinTemp",
            b."MaxTemp"
        FROM a
        LEFT JOIN b
        ON a."RainTomorrow" = b."RainTomorrow"
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            .distributed_cardinality_effect_task_scale_factor(1.5)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(false);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        HashJoinExec: task_count=TaskCountAnnotation: soft=1.19, exact=2
          NetworkShuffleExec: task_count=TaskCountAnnotation: soft=1.19, exact=2
            RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=1.78, exact=2
              ProjectionExec: task_count=TaskCountAnnotation: soft=1.78, exact=2
                AggregateExec: task_count=TaskCountAnnotation: soft=1.78, exact=2
                  NetworkShuffleExec: task_count=TaskCountAnnotation: soft=1.78, exact=2
                    RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=4.00, exact=4
                      AggregateExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                        FilterExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                          RepartitionExec(RoundRobinBatch): task_count=TaskCountAnnotation: soft=4.00, exact=4
                            DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          NetworkShuffleExec: task_count=TaskCountAnnotation: soft=1.19, exact=2
            RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=1.78, exact=2
              ProjectionExec: task_count=TaskCountAnnotation: soft=1.78, exact=2
                AggregateExec: task_count=TaskCountAnnotation: soft=1.78, exact=2
                  NetworkShuffleExec: task_count=TaskCountAnnotation: soft=1.78, exact=2
                    RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=4.00, exact=4
                      AggregateExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                        FilterExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                          RepartitionExec(RoundRobinBatch): task_count=TaskCountAnnotation: soft=4.00, exact=4
                            DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
        ")
    }

    // TODO: should be changed once broadcasting is done more intelligently and not behind a
    // feature flag.
    #[tokio::test]
    async fn test_inner_join() {
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp" FROM weather a INNER JOIN weather b ON a."RainToday" = b."RainToday"
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(false);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        HashJoinExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
          CoalescePartitionsExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
            NetworkCoalesceExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
              DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
        ")
    }

    #[tokio::test]
    async fn test_distinct() {
        let query = r#"
        SELECT DISTINCT "RainToday" FROM weather
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            .distributed_cardinality_effect_task_scale_factor(1.5)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(false);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        AggregateExec: task_count=TaskCountAnnotation: soft=2.67, exact=3
          NetworkShuffleExec: task_count=TaskCountAnnotation: soft=2.67, exact=3
            RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=4.00, exact=4
              AggregateExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
        ")
    }

    #[tokio::test]
    async fn test_union_all() {
        let query = r#"
        SELECT "MinTemp" FROM weather WHERE "RainToday" = 'yes'
        UNION ALL
        SELECT "MaxTemp" FROM weather WHERE "RainToday" = 'no'
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(false);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        ChildrenIsolatorUnionExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          FilterExec: task_count=TaskCountAnnotation: soft=4.00, exact=2
            RepartitionExec(RoundRobinBatch): task_count=TaskCountAnnotation: soft=4.00, exact=2
              DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=2
          ProjectionExec: task_count=TaskCountAnnotation: soft=4.00, exact=2
            FilterExec: task_count=TaskCountAnnotation: soft=4.00, exact=2
              RepartitionExec(RoundRobinBatch): task_count=TaskCountAnnotation: soft=4.00, exact=2
                DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=2
        ")
    }

    #[tokio::test]
    async fn test_union_all_zero_task_count_leaves() {
        let query = r#"
        SELECT * FROM (VALUES (1))
        UNION ALL
        SELECT * FROM (VALUES (2))
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            .distributed_planner(false)
            .broadcast_joins(false)
            .desired_task_count_handler(zero_leaf_desired_task_count_handler);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        // Two 0.0 leaf hints remain neutral; resolving the task count still gives one task.
        assert_snapshot!(annotated, @r"
        ChildrenIsolatorUnionExec: task_count=TaskCountAnnotation: soft=0.00, exact=1
          DataSourceExec: task_count=TaskCountAnnotation: soft=0.00, exact=1
          DataSourceExec: task_count=TaskCountAnnotation: soft=0.00, exact=1
        ")
    }

    #[tokio::test]
    async fn test_subquery() {
        let query = r#"
        SELECT * FROM (
            SELECT "MinTemp", "MaxTemp" FROM weather WHERE "RainToday" = 'yes'
        ) AS subquery WHERE "MinTemp" > 5
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(false);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        FilterExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          RepartitionExec(RoundRobinBatch): task_count=TaskCountAnnotation: soft=4.00, exact=4
            DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
        ")
    }

    #[tokio::test]
    async fn test_window_function() {
        let query = r#"
        SELECT "MinTemp", ROW_NUMBER() OVER (PARTITION BY "RainToday" ORDER BY "MinTemp") as rn
        FROM weather
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(false);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        ProjectionExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          BoundedWindowAggExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
            SortExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
              NetworkShuffleExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=4.00, exact=4
                  DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
        ")
    }

    #[tokio::test]
    async fn test_children_isolator_union() {
        let query = r#"
        SELECT "MinTemp" FROM weather WHERE "RainToday" = 'yes'
        UNION ALL
        SELECT "MaxTemp" FROM weather WHERE "RainToday" = 'no'
        UNION ALL
        SELECT "Rainfall" FROM weather WHERE "RainTomorrow" = 'yes'
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(false);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        ChildrenIsolatorUnionExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          FilterExec: task_count=TaskCountAnnotation: soft=4.00, exact=2
            RepartitionExec(RoundRobinBatch): task_count=TaskCountAnnotation: soft=4.00, exact=2
              DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=2
          ProjectionExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
            FilterExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
              RepartitionExec(RoundRobinBatch): task_count=TaskCountAnnotation: soft=4.00, exact=1
                DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
          ProjectionExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
            FilterExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
              RepartitionExec(RoundRobinBatch): task_count=TaskCountAnnotation: soft=4.00, exact=1
                DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
        ")
    }

    #[tokio::test]
    async fn test_fractional_union_hints_are_added_before_rounding() {
        let query = r#"
        SELECT * FROM (VALUES (1))
        UNION ALL
        SELECT * FROM (VALUES (2))
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            .distributed_planner(false)
            .broadcast_joins(false)
            .desired_task_count_handler(fractional_leaf_desired_task_count_handler);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        ChildrenIsolatorUnionExec: task_count=TaskCountAnnotation: soft=0.80, exact=1
          DataSourceExec: task_count=TaskCountAnnotation: soft=0.80, exact=1
          DataSourceExec: task_count=TaskCountAnnotation: soft=0.80, exact=1
        ")
    }

    #[tokio::test]
    async fn test_fractional_union_hints_survive_shuffles() {
        let query = r#"
        SELECT DISTINCT "RainToday" FROM weather
        UNION ALL
        SELECT DISTINCT "RainTomorrow" FROM weather
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            .distributed_cardinality_effect_task_scale_factor(1.5)
            .distributed_planner(false)
            .broadcast_joins(false)
            .desired_task_count_handler(fractional_leaf_desired_task_count_handler);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        ChildrenIsolatorUnionExec: task_count=TaskCountAnnotation: soft=0.53, exact=1
          AggregateExec: task_count=TaskCountAnnotation: soft=0.53, exact=1
            NetworkShuffleExec: task_count=TaskCountAnnotation: soft=0.53, exact=1
              RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=0.40, exact=1
                AggregateExec: task_count=TaskCountAnnotation: soft=0.40, exact=1
                  DistributedLeafExec: task_count=TaskCountAnnotation: soft=0.40, exact=1
          ProjectionExec: task_count=TaskCountAnnotation: soft=0.53, exact=1
            AggregateExec: task_count=TaskCountAnnotation: soft=0.53, exact=1
              NetworkShuffleExec: task_count=TaskCountAnnotation: soft=0.53, exact=1
                RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=0.40, exact=1
                  AggregateExec: task_count=TaskCountAnnotation: soft=0.40, exact=1
                    DistributedLeafExec: task_count=TaskCountAnnotation: soft=0.40, exact=1
        ");
    }

    #[tokio::test]
    async fn test_intermediate_task_estimator() {
        let query = r#"
        SELECT DISTINCT "RainToday" FROM weather
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(false)
            .desired_task_count_handler(repartition_max_one_desired_task_count_handler);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        AggregateExec: task_count=TaskCountAnnotation: soft=1.00, exact=1
          NetworkShuffleExec: task_count=TaskCountAnnotation: soft=1.00, exact=1
            RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=4.00, exact=1
              AggregateExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
                DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
        ")
    }

    #[tokio::test]
    async fn test_union_all_limited_by_intermediate_estimator() {
        let query = r#"
        SELECT "MinTemp" FROM weather WHERE "RainToday" = 'yes'
        UNION ALL
        SELECT "MaxTemp" FROM weather WHERE "RainToday" = 'no'
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(false)
            .desired_task_count_handler(repartition_max_one_desired_task_count_handler);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        ChildrenIsolatorUnionExec: task_count=TaskCountAnnotation: soft=2.00, exact=2
          FilterExec: task_count=TaskCountAnnotation: soft=2.00, exact=1
            RepartitionExec(RoundRobinBatch): task_count=TaskCountAnnotation: soft=2.00, exact=1
              DistributedLeafExec: task_count=TaskCountAnnotation: soft=2.00, exact=1
          ProjectionExec: task_count=TaskCountAnnotation: soft=2.00, exact=1
            FilterExec: task_count=TaskCountAnnotation: soft=2.00, exact=1
              RepartitionExec(RoundRobinBatch): task_count=TaskCountAnnotation: soft=2.00, exact=1
                DistributedLeafExec: task_count=TaskCountAnnotation: soft=2.00, exact=1
        ")
    }

    #[tokio::test]
    async fn test_nested_union_all() {
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            .distributed_planner(false)
            .broadcast_joins(true)
            .desired_task_count_handler(|ev: DesiredTaskCountEvent| {
                let scan = ev.plan.downcast_ref::<DataSourceExec>()?;
                let config = scan.data_source().downcast_ref::<FileScanConfig>()?;
                // UNION aliases can be pushed into scans; inspect the source column.
                let is_sibling = config.file_source.projection()?.iter().any(|expr| {
                    expr.expr
                        .downcast_ref::<Column>()
                        .is_some_and(|col| col.name() == "Rainfall")
                });
                Some(Ok(if is_sibling {
                    DesiredTaskCountEventResponse::soft(4.0)
                } else {
                    DesiredTaskCountEventResponse::exact(
                        NonZeroUsize::new(2).expect("2 is nonzero"),
                        0.0,
                    )
                }))
            });

        // CROSS JOIN prevents union flattening. Broadcasting its VALUES input keeps
        // both unions in the same stage (unlike DISTINCT, which inserts a shuffle).
        // The inner union's min(2) propagates through the cross join to the outer
        // union. Its children keep their exact(2), even when the outer union's proportional
        // allocation would otherwise give the inner union only one task.
        let nested_query = r#"
            SELECT v FROM (VALUES (1), (2)) AS copies(n) CROSS JOIN (
                SELECT "MinTemp" AS v FROM weather
                UNION ALL
                SELECT "MaxTemp" AS v FROM weather
            ) AS inner_union
            UNION ALL
            SELECT "Rainfall" FROM weather
        "#;
        let annotated = annotate_test_plan(test_plan_builder, nested_query).await;
        assert_snapshot!(annotated, @r"
        ChildrenIsolatorUnionExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          CrossJoinExec: task_count=TaskCountAnnotation: soft=4.00, exact=2
            CoalescePartitionsExec: task_count=TaskCountAnnotation: soft=4.00, exact=2
              NetworkBroadcastExec: task_count=TaskCountAnnotation: soft=4.00, exact=2
                BroadcastExec: task_count=TaskCountAnnotation: soft=0.00, exact=1
                  DataSourceExec: task_count=TaskCountAnnotation: soft=0.00, exact=1
            ChildrenIsolatorUnionExec: task_count=TaskCountAnnotation: soft=4.00, exact=2
              DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=2
              DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=2
          DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
        ");
    }

    #[tokio::test]
    async fn test_union_exact_children_keep_exact_counts() {
        let query = r#"
        SELECT "MinTemp" FROM weather WHERE "RainToday" = 'yes'
        UNION ALL
        SELECT "MaxTemp" FROM weather WHERE "RainToday" = 'no'
        UNION ALL
        SELECT "Rainfall" FROM weather WHERE "RainTomorrow" = 'yes'
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(false)
            .desired_task_count_handler(repartition_max_one_desired_task_count_handler);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        ChildrenIsolatorUnionExec: task_count=TaskCountAnnotation: soft=3.00, exact=3
          FilterExec: task_count=TaskCountAnnotation: soft=3.00, exact=1
            RepartitionExec(RoundRobinBatch): task_count=TaskCountAnnotation: soft=3.00, exact=1
              DistributedLeafExec: task_count=TaskCountAnnotation: soft=3.00, exact=1
          ProjectionExec: task_count=TaskCountAnnotation: soft=3.00, exact=1
            FilterExec: task_count=TaskCountAnnotation: soft=3.00, exact=1
              RepartitionExec(RoundRobinBatch): task_count=TaskCountAnnotation: soft=3.00, exact=1
                DistributedLeafExec: task_count=TaskCountAnnotation: soft=3.00, exact=1
          ProjectionExec: task_count=TaskCountAnnotation: soft=3.00, exact=1
            FilterExec: task_count=TaskCountAnnotation: soft=3.00, exact=1
              RepartitionExec(RoundRobinBatch): task_count=TaskCountAnnotation: soft=3.00, exact=1
                DistributedLeafExec: task_count=TaskCountAnnotation: soft=3.00, exact=1
        ")
    }

    #[tokio::test]
    async fn test_broadcast_join_annotation() {
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM weather a INNER JOIN weather b
        ON a."RainToday" = b."RainToday"
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(true);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        HashJoinExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          CoalescePartitionsExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
            NetworkBroadcastExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
              BroadcastExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
        ")
    }

    #[tokio::test]
    async fn test_broadcast_datasource_as_build_child() {
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM weather a INNER JOIN weather b
        ON a."RainToday" = b."RainToday"
        "#;

        let physical_plan_string = TestPlanBuilder::new()
            .target_partitions(1)
            .num_workers(4)
            .build()
            .await
            .physical_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_string, @"
        HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@0, MaxTemp@2]
          DataSourceExec: file_groups={1 group: [[/testdata/weather/result-000000.parquet, /testdata/weather/result-000001.parquet, /testdata/weather/result-000002.parquet]]}, projection=[MinTemp, RainToday], file_type=parquet
          DataSourceExec: file_groups={1 group: [[/testdata/weather/result-000000.parquet, /testdata/weather/result-000001.parquet, /testdata/weather/result-000002.parquet]]}, projection=[MaxTemp, RainToday], file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
        ");

        // With target_partitions=1, there is no CoalescePartitionsExec initially
        // With broadcast, should create one and insert BroadcastExec below it
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(1)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(true);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert!(annotated.contains("Broadcast"));
        assert_snapshot!(annotated, @r"
        HashJoinExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          CoalescePartitionsExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
            NetworkBroadcastExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
              BroadcastExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
        ");
    }

    #[tokio::test]
    async fn test_broadcast_one_to_many() {
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM weather a INNER JOIN weather b
        ON a."RainToday" = b."RainToday"
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(3)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(true)
            .desired_task_count_handler(build_side_one_desired_task_count_handler);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        HashJoinExec: task_count=TaskCountAnnotation: soft=3.00, exact=3
          CoalescePartitionsExec: task_count=TaskCountAnnotation: soft=3.00, exact=3
            NetworkBroadcastExec: task_count=TaskCountAnnotation: soft=3.00, exact=3
              BroadcastExec: task_count=TaskCountAnnotation: soft=0.00, exact=1
                DistributedLeafExec: task_count=TaskCountAnnotation: soft=0.00, exact=1
          DistributedLeafExec: task_count=TaskCountAnnotation: soft=3.00, exact=3
        ");
    }

    #[tokio::test]
    async fn test_broadcast_build_coalesce_caps_join_stage() {
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM weather a INNER JOIN weather b
        ON a."RainToday" = b."RainToday"
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(3)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(true)
            .desired_task_count_handler(broadcast_build_coalesce_max_desired_task_count_handler);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        HashJoinExec: task_count=TaskCountAnnotation: soft=3.00, exact=1
          CoalescePartitionsExec: task_count=TaskCountAnnotation: soft=3.00, exact=1
            NetworkBroadcastExec: task_count=TaskCountAnnotation: soft=3.00, exact=1
              BroadcastExec: task_count=TaskCountAnnotation: soft=3.00, exact=3
                DistributedLeafExec: task_count=TaskCountAnnotation: soft=3.00, exact=3
          DistributedLeafExec: task_count=TaskCountAnnotation: soft=3.00, exact=1
        ");
    }

    #[tokio::test]
    async fn test_null_aware_anti_join_caps_join_stage() {
        // NOT IN over nullable columns produces a null-aware anti join, whose NULL-existence
        // checks live in process-local shared state, so even with broadcast joins enabled the
        // join stage is capped to a single task.
        let query = r#"
        SELECT "MinTemp" FROM weather
        WHERE "RainToday" NOT IN (SELECT "RainTomorrow" FROM weather)
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(true);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        HashJoinExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
          CoalescePartitionsExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
            NetworkCoalesceExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
              DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
        ");
    }

    #[tokio::test]
    async fn test_nested_loop_inner_join_broadcast() {
        // Inner joins emit only probe-driven rows, so the left side can be broadcast and
        // the join can run in a multi-task stage.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM weather a INNER JOIN weather b
        ON a."MinTemp" < b."MaxTemp"
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(true);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        NestedLoopJoinExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          CoalescePartitionsExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
            NetworkBroadcastExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
              BroadcastExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
        ");
    }

    #[tokio::test]
    async fn test_nested_loop_full_join_caps_join_stage() {
        // A Full nested loop join emits unmatched rows from both sides, which requires global
        // match knowledge, so even with broadcast joins enabled the join stage is capped to a
        // single task.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM weather a FULL JOIN weather b
        ON a."MinTemp" < b."MaxTemp"
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(true);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        NestedLoopJoinExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
          CoalescePartitionsExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
            NetworkCoalesceExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
              DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
        ");
    }

    #[tokio::test]
    async fn test_cross_join_without_broadcasts_caps_join_stage() {
        // A CrossJoin collects its entire left side in every task. It is always safe to
        // broadcast, so it is only capped to a single task when broadcast joins are disabled.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM weather a CROSS JOIN weather b
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(false);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        CrossJoinExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
          CoalescePartitionsExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
            NetworkCoalesceExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
              DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
        ");
    }

    #[tokio::test]
    async fn test_broadcast_disabled_default() {
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM weather a INNER JOIN weather b
        ON a."RainToday" = b."RainToday"
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(false);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        // With broadcast disabled, no broadcast annotation should appear
        assert!(!annotated.contains("Broadcast"));
        assert_snapshot!(annotated, @r"
        HashJoinExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
          CoalescePartitionsExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
            NetworkCoalesceExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
              DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
        ")
    }

    #[tokio::test]
    async fn test_broadcast_multi_join_chain() {
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp", c."Rainfall"
        FROM weather a
        INNER JOIN weather b ON a."RainToday" = b."RainToday"
        INNER JOIN weather c ON b."RainToday" = c."RainToday"
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(true);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        HashJoinExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          CoalescePartitionsExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
            NetworkBroadcastExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
              BroadcastExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                HashJoinExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                  CoalescePartitionsExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                    NetworkBroadcastExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                      BroadcastExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                        DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                  DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
        ")
    }

    #[tokio::test]
    async fn test_broadcast_union_children_isolator_annotation() {
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM weather a INNER JOIN weather b
        ON a."RainToday" = b."RainToday"
        UNION ALL
        SELECT a."MinTemp", b."MaxTemp"
        FROM weather a INNER JOIN weather b
        ON a."RainToday" = b."RainToday"
        UNION ALL
        SELECT a."MinTemp", b."MaxTemp"
        FROM weather a INNER JOIN weather b
        ON a."RainToday" = b."RainToday"
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            // annotate_test_plan wants this as false so its s a single node plan
            .distributed_planner(false)
            .broadcast_joins(true)
            .distributed_children_isolator_unions(true);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        // With ChildrenIsolatorUnionExec, each broadcast task_count should be limited to their
        // context.
        assert_snapshot!(annotated, @r"
        ChildrenIsolatorUnionExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          HashJoinExec: task_count=TaskCountAnnotation: soft=4.00, exact=2
            CoalescePartitionsExec: task_count=TaskCountAnnotation: soft=4.00, exact=2
              NetworkBroadcastExec: task_count=TaskCountAnnotation: soft=4.00, exact=2
                BroadcastExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                  DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
            DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=2
          HashJoinExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
            CoalescePartitionsExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
              NetworkBroadcastExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
                BroadcastExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                  DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
            DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
          HashJoinExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
            CoalescePartitionsExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
              NetworkBroadcastExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
                BroadcastExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
                  DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
            DistributedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
        ");
    }

    #[tokio::test]
    async fn test_salted_shuffle_aggregation() {
        let query = r#"
        SELECT count(*), "RainToday" FROM weather GROUP BY "RainToday"
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(16)
            .num_workers(20)
            .distributed_planner(false)
            .broadcast_joins(false);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        ProjectionExec: task_count=TaskCountAnnotation: soft=20.00, exact=20
          AggregateExec: task_count=TaskCountAnnotation: soft=20.00, exact=20
            RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=20.00, exact=20
              NetworkShuffleExec: task_count=TaskCountAnnotation: soft=20.00, exact=20
                RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=20.00, exact=20
                  AggregateExec: task_count=TaskCountAnnotation: soft=20.00, exact=20
                    DistributedLeafExec: task_count=TaskCountAnnotation: soft=20.00, exact=20
        ");
    }

    #[tokio::test]
    async fn test_salted_shuffle_join() {
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp" FROM weather a LEFT JOIN weather b ON a."RainToday" = b."RainToday"
        "#;
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(16)
            .num_workers(20)
            .distributed_planner(false)
            .broadcast_joins(false);
        let annotated = annotate_test_plan(test_plan_builder, query).await;
        assert_snapshot!(annotated, @r"
        HashJoinExec: task_count=TaskCountAnnotation: soft=20.00, exact=20
          RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=20.00, exact=20
            NetworkShuffleExec: task_count=TaskCountAnnotation: soft=20.00, exact=20
              RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=20.00, exact=20
                DistributedLeafExec: task_count=TaskCountAnnotation: soft=20.00, exact=20
          RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=20.00, exact=20
            NetworkShuffleExec: task_count=TaskCountAnnotation: soft=20.00, exact=20
              RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=20.00, exact=20
                DistributedLeafExec: task_count=TaskCountAnnotation: soft=20.00, exact=20
        ");
    }

    fn repartition_max_one_desired_task_count_handler(
        ev: DesiredTaskCountEvent,
    ) -> Option<Result<DesiredTaskCountEventResponse>> {
        ev.plan.downcast_ref::<RepartitionExec>()?;
        Some(Ok(DesiredTaskCountEventResponse::exactly_one()))
    }

    fn fractional_leaf_desired_task_count_handler(
        ev: DesiredTaskCountEvent,
    ) -> Option<Result<DesiredTaskCountEventResponse>> {
        ev.plan
            .children()
            .is_empty()
            .then(|| Ok(DesiredTaskCountEventResponse::soft(0.4)))
    }

    fn zero_leaf_desired_task_count_handler(
        ev: DesiredTaskCountEvent,
    ) -> Option<Result<DesiredTaskCountEventResponse>> {
        ev.plan
            .children()
            .is_empty()
            .then(|| Ok(DesiredTaskCountEventResponse::soft(0.0)))
    }

    fn broadcast_build_coalesce_max_desired_task_count_handler(
        ev: DesiredTaskCountEvent,
    ) -> Option<Result<DesiredTaskCountEventResponse>> {
        ev.plan
            .downcast_ref::<CoalescePartitionsExec>()?
            .input()
            .downcast_ref::<BroadcastExec>()?;
        Some(Ok(DesiredTaskCountEventResponse::exactly_one()))
    }

    async fn annotate_test_plan(test_plan_builder: TestPlanBuilder, query: &str) -> String {
        let test_plan = test_plan_builder.build().await;
        let plan = test_plan.physical_plan(query).await;
        let session_config = test_plan.get_ctx().copied_config();

        let plan = normalize_collect_joins(plan, session_config.options())
            .expect("failed to normalize collect joins");
        let plan = insert_broadcast_execs(plan, session_config.options())
            .expect("failed to insert broadcasts");
        let mut plan = insert_children_isolator_unions(plan, session_config.options())
            .expect("failed to insert children isolator unions");
        let mut network_boundaries_ctx = FragmentationContext {
            cfg: &session_config,
            d_cfg: DistributedConfig::from_config_options(session_config.options()).unwrap(),
            annotations: AnnotationHashMap::default(),
            query_id: Uuid::new_v4(),
            stage_id: &AtomicUsize::new(1),
            max_tasks: max_tasks(&session_config).unwrap(),
            nb_builder: Arc::new(CardinalityBasedNetworkBoundaryBuilder),
        };

        // TODO: we keep copy-pasting code from fragmentation_pass here. Find a way of not
        //  doing this any more.

        loop {
            apply_desired_task_count_handlers(
                &plan,
                &mut network_boundaries_ctx.annotations,
                &session_config,
            )
            .await
            .expect("failed to assign user defined task counts");

            let result = fragmentation_pass(
                plan,
                None,
                &NoopFragmentationControlFlow,
                &mut network_boundaries_ctx,
            )
            .unwrap();
            plan = result.plan;
            if result.pending_stages.is_empty() {
                return debug_annotated(&plan, 0, &network_boundaries_ctx);
            }

            let futures = result.pending_stages.iter().map(|v| v.wait().boxed());
            futures::future::select_all(futures).await;

            plan = pending_nb_resolution_pass(plan, &mut network_boundaries_ctx.annotations)
                .unwrap()
                .plan;
        }
    }

    fn debug_annotated(
        plan: &Arc<dyn ExecutionPlan>,
        indent: usize,
        ctx: &FragmentationContext,
    ) -> String {
        let mut result = format!(
            "{}{}: task_count={}\n",
            "  ".repeat(indent),
            if let Some(plan) = plan.downcast_ref::<RepartitionExec>() {
                format!(
                    "{}({})",
                    plan.name(),
                    match plan.partitioning() {
                        Partitioning::RoundRobinBatch(_) => "RoundRobinBatch",
                        Partitioning::Hash(_, _) => "Hash",
                        Partitioning::Range(_) => "Range",
                        Partitioning::UnknownPartitioning(_) => "UnknownPartitioning",
                    }
                )
            } else {
                plan.name().to_string()
            },
            match ctx.annotations.get(plan) {
                Some(v) => format!("{v:?}"),
                None => "missing".to_string(),
            }
        );
        for child in plan.children() {
            result += &debug_annotated(child, indent + 1, ctx);
        }
        result
    }
}
