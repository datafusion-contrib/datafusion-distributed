use crate::distributed_planner::fragmenter::apply_desired_task_count_handlers::assign_user_defined_task_counts;
use crate::distributed_planner::insert_broadcast::is_left_broadcast_safe;
use crate::events::{DesiredTaskCountEvent, TaskCountAnnotation, TaskCountRestriction};
use crate::execution_plans::ChildrenIsolatorUnionExec;
use crate::stage::LocalStage;
use crate::worker_resolver::WorkerResolverExtension;
use crate::{
    BroadcastExec, DistributedConfig, NetworkBoundaryExt, NetworkBroadcastExec,
    NetworkCoalesceExec, NetworkShuffleExec, Stage,
};
use async_trait::async_trait;
use datafusion::common::{HashMap, JoinType, Result, plan_err};
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode,
};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, Distribution, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    ReplaceChildrenOptions,
};
use datafusion::prelude::SessionConfig;
use std::any::TypeId;
use std::num::NonZeroUsize;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use uuid::Uuid;

/// Walks an [ExecutionPlan] and injects [NetworkShuffleExec], [NetworkBroadcastExec], and
/// [NetworkCoalesceExec] nodes wherever a stage boundary is needed. The returned plan has the
/// same shape as the input except for these inserted boundary nodes.
///
/// Per-node task counts are recorded in a side map on the [InjectNetworkBoundaryContext] (keyed by
/// plan-pointer identity) rather than mutated into the plan itself. Later passes look them up via
/// [InjectNetworkBoundaryContext::task_count].
///
/// # The three-phase loop
///
/// For every stage in the plan we run the same three phases. The bottom-up walk drives them:
/// it climbs the plan, and each time it discovers that the current node would need a network
/// boundary below itself, it pauses and runs phases 2 and 3 to "close" the stage that's just
/// been delimited, then resumes climbing into the next stage above.
///
/// ## Phase 1 — bottom-up walk, until a stage gets delimited
///
/// - Starting from the leaves, we climb the plan, asking the [TaskEstimator] for a task count
///   at each leaf and merging children's task counts at each inner node.
/// - We keep going until the current node is one that requires a network boundary **above it**
///   (e.g. currently a hash `RepartitionExec` (→ shuffle), a `BroadcastExec` (→ broadcast), or any
///   other node whose parent is `CoalescePartitionsExec` / `SortPreservingMergeExec` (→ coalesce).
/// - At that moment, that node and the subtree underneath it form the stage we've just delimited;
///   the boundary will be injected above it in Phase 3.
///
/// ```text
///                ▲
///                │   (climbing up...)
///                │
///                ╴   ⋯ a boundary will be injected on this edge in Phase 3 ⋯
///                │
///       ┌────────┴───────────┐   ← climb stops here.
///       │   RepartitionExec  │     This node tops the producer
///       │     (Hash, ...)    │     stage we just delimited.
///       └────────▲───────────┘
///                │
///       ┌────────┴───────────┐
///       │    AggregateExec   │
///       │      (Partial)     │
///       └────────▲───────────┘
///                │
///       ┌────────┴───────────┐
///       │    DataSourceExec  │   ← TaskEstimator returned Desired(3)
///       └────────────────────┘
///
///   children's task counts merge on the way up → reconciled value = T.
/// ```
///
/// ## Phase 2 — top-down propagation through the stage we just delimited
///
/// - Starting from the input of the boundary we're about to inject, we do a top-down walk over the
///   just delimited stage.
/// - The `T` task count reconciled from phase 1 is assigned to every node in the stage during
///   this top-down walk.
/// - Leaves go through [TaskEstimator::scale_up_leaf_node] which is called using `T` as the
///   `task_count` argument. The default file-scan estimator wraps the leaf in a
///   [DistributedLeafExec] that holds one per-task variant for each of the `T` tasks; the
///   wrapper is transparent to network boundaries (it reports the same partition count as the
///   original) and is replaced by its per-task variant in the task spawner before serialisation.
/// - If the walk meets a network boundary that was already injected by an earlier iteration of this
///   loop, it does **not** descend into it — that subtree belongs to a previously-formed stage and
///   has already been finalised.
///
/// ```text
///   ┌─────────────────────────────┐
///   │     RepartitionExec(Hash)   │  ← root of the stage we just delimited
///   └──────────────┬──────────────┘
///                  │  propagate T down
///                  ▼
///   ┌─────────────────────────────┐
///   │       AggregateExec         │  ← task count := T
///   │         (Partial)           │
///   └──────────────┬──────────────┘
///                  │
///                  ▼
///   ┌─────────────────────────────┐
///   │    DistributedLeafExec      │  ← wraps DataSourceExec; this is replaced
///   │      (DataSourceExec)       │    with the per-task variant before sending
///   └─────────────────────────────┘    to workers
/// ```
///
/// ## Phase 3 — inject the boundary and seed the next stage's starting task count
///
/// - Now we wrap the producer stage in the appropriate `Network*Exec` node and decide the task
///   count above the boundary — i.e. the starting task count for the next stage up.
/// - We compute a scale factor from the cardinality effects of the producer-stage nodes
///   and apply it as `ceil(T_producer × sf)`.
/// - That becomes the new node's recorded task count and feeds back into Phase 1 for the next stage.
///
/// ```text
///                       ▲
///                       │   bottom-up walk resumes;
///                       │   reconciled with siblings → Phase 1 for the next stage
///                       │
///         ┌─────────────┴────────────┐
///         │   NetworkShuffleExec     │  ← task count = ceil(T_producer × sf)
///         └─────────────▲────────────┘
///                       │
///         ┌─────────────┴────────────┐
///         │ producer stage as input  │  ← entire subtree, every node already
///         │      (LocalStage)        │     has its task count recorded by Phase 2
///         └──────────────────────────┘
/// ```
///
/// # Exit condition
///
/// When the bottom-up walk reaches the root, there is no parent that could trigger another
/// boundary injection, so the head stage is closed by running one final Phase 2 pass over
/// the whole plan. This guarantees every node (including head-stage nodes that never sat
/// directly above a boundary) has a task count recorded.
pub(crate) async fn inject_network_boundaries(
    plan: Arc<dyn ExecutionPlan>,
    nb_builder: impl NetworkBoundaryBuilder + Send + Sync,
    session_cfg: &SessionConfig,
) -> Result<Arc<dyn ExecutionPlan>> {
    let ctx = InjectNetworkBoundaryContext {
        cfg: session_cfg,
        d_cfg: DistributedConfig::from_session_config(session_cfg)?,
        worker_resolver: WorkerResolverExtension::from_session_config(session_cfg),
        nb_builder: &nb_builder,
        task_counts: &Mutex::new(HashMap::new()),
        query_id: Uuid::new_v4(),
        stage_id: &AtomicUsize::new(1),
    };
    assign_user_defined_task_counts(&plan, &ctx).await?;

    _inject_network_boundaries(plan, None, &ctx).await
}

type ConcurrentHashMap<K, V> = Mutex<HashMap<K, V>>;
/// Concurrent hashmap used for annotation [ExecutionPlan]s based on their pointer address.
/// A [Weak] reference to the original annotated [ExecutionPlan] is stored as value, otherwise,
/// if the baking [Arc] is dropped, there's a chance the compiler decides to reuse it for some other
/// new [Arc], leaving an invalid entry in the [ConcurrentHashMap]. By storing a [Weak] reference,
/// we make sure the pointer address is not reused by the compiler for some other [Arc].
type AnnotationHashMap = ConcurrentHashMap<usize, (TaskCountAnnotation, Weak<dyn ExecutionPlan>)>;

#[derive(Clone)]
pub(crate) struct InjectNetworkBoundaryContext<'a> {
    pub(crate) d_cfg: &'a DistributedConfig,

    pub(super) cfg: &'a SessionConfig,
    worker_resolver: Arc<WorkerResolverExtension>,
    nb_builder: &'a (dyn NetworkBoundaryBuilder + Send + Sync),
    task_counts: &'a AnnotationHashMap,
    query_id: Uuid,
    stage_id: &'a AtomicUsize,
}

impl<'a> InjectNetworkBoundaryContext<'a> {
    pub(crate) fn max_tasks(&self) -> Result<usize> {
        Ok(match self.d_cfg.max_tasks_per_stage {
            0 => self.worker_resolver.0.get_urls()?.len().max(1),
            v => v,
        })
    }

    pub(super) fn set_task_count(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        task_count: TaskCountAnnotation,
    ) {
        self.task_counts
            .lock()
            .expect("task counts mutex poisoned")
            .insert(plan_ptr_key(plan), (task_count, Arc::downgrade(plan)));
    }

    pub(super) fn plan_with_task_count(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        task_count: TaskCountAnnotation,
    ) -> Arc<dyn ExecutionPlan> {
        self.set_task_count(&plan, task_count);
        plan
    }

    pub(crate) fn task_count(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<TaskCountAnnotation> {
        let lock = self.task_counts.lock().expect("task counts mutex poisoned");
        let Some((task_count, _)) = lock.get(&plan_ptr_key(plan)) else {
            return plan_err!(
                "Missing task count for node {}. This is a bug in Distributed DataFusion's planner, please report it.",
                plan.name()
            );
        };
        Ok(*task_count)
    }

    pub(crate) fn task_count_opt(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
    ) -> Option<TaskCountAnnotation> {
        let lock = self.task_counts.lock().expect("task counts mutex poisoned");
        let (task_count, _) = lock.get(&plan_ptr_key(plan))?;
        Some(*task_count)
    }

    fn fetch_add_stage_id(&self) -> usize {
        self.stage_id.fetch_add(1, Ordering::Acquire)
    }
}

/// Identity key for a plan node. The pointer is only used as a hash-map key, never dereferenced,
/// so casting it to `usize` is safe and makes the key `Send + Sync`.
fn plan_ptr_key(plan: &Arc<dyn ExecutionPlan>) -> usize {
    Arc::as_ptr(plan) as *const () as usize
}

/// Returns true when every leaf of `plan` within the current stage is a [NetworkBroadcastExec],
/// meaning every task in this stage sees the complete, identical input on this edge.
fn is_stage_broadcast_input(plan: &dyn ExecutionPlan) -> bool {
    if plan.is::<NetworkBroadcastExec>() {
        return true;
    }
    if plan.is_network_boundary() {
        return false;
    }
    let children = plan.children();
    !children.is_empty()
        && children
            .iter()
            .all(|child| is_stage_broadcast_input(child.as_ref()))
}

fn triggers_network_coalesce(parent: &dyn ExecutionPlan) -> bool {
    parent.is::<CoalescePartitionsExec>() || parent.is::<SortPreservingMergeExec>()
}

/// Returns true when every leaf of `plan` within the current stage is a [NetworkShuffleExec] or
/// [NetworkBroadcastExec], with at least one [NetworkShuffleExec]. A 1-partition `Hash` only
/// distributes keys across tasks when backed by a shuffle boundary whose upstream `RepartitionExec`
/// scales with the consumer task count.
fn is_stage_hash_shuffled_input(plan: &dyn ExecutionPlan) -> bool {
    fn walk(plan: &dyn ExecutionPlan, saw_shuffle: &mut bool) -> bool {
        if plan.is::<NetworkShuffleExec>() {
            *saw_shuffle = true;
            return true;
        }
        if plan.is::<NetworkBroadcastExec>() {
            return true;
        }
        if plan.is_network_boundary() {
            return false;
        }
        let children = plan.children();
        !children.is_empty()
            && children
                .iter()
                .all(|child| walk(child.as_ref(), saw_shuffle))
    }
    let mut saw_shuffle = false;
    walk(plan, &mut saw_shuffle) && saw_shuffle
}

fn satisfies_key_distribution_across_tasks(
    child: &dyn ExecutionPlan,
    dist: &Distribution,
    allow_subset: bool,
) -> bool {
    match child.output_partitioning() {
        // When `partition_count() > 1`, local `EnforceDistribution` already verified key
        // compatibility (including subset and monotonic-transform checks) without hitting
        // the single-partition shortcut.
        Partitioning::Hash(_, 2..) => true,
        Partitioning::Range(range) => range.partition_count() > 1,
        // A 1-partition Hash (from a `NetworkShuffleExec` with `target_partitions = 1`)
        // only distributes keys across tasks if it is backed by a shuffle boundary and its
        // hash keys actually satisfy `dist` rather than passing via the `partition_count() == 1`
        // shortcut.
        Partitioning::Hash(exprs, 1) => {
            is_stage_hash_shuffled_input(child)
                && Partitioning::Hash(exprs.clone(), 2)
                    .satisfaction(dist, child.equivalence_properties(), allow_subset)
                    .is_satisfied()
        }
        Partitioning::Hash(_, 0)
        | Partitioning::RoundRobinBatch(_)
        | Partitioning::UnknownPartitioning(_) => false,
    }
}

/// Returns true when `plan` cannot safely be replicated across multiple tasks in the same stage:
/// - a child requires `SinglePartition` without a broadcast boundary satisfying it across tasks,
/// - a child requires `KeyPartitioned`/`HashPartitioned` without key-based partitioning across
///   tasks (for example, when DataFusion's local `EnforceDistribution` skipped a shuffle because
///   a leaf had 1 partition, yet scaling the leaf across workers would split keys without
///   shuffling), or
/// - `plan` absorbed a global `fetch()` on a single output partition (with no fetch-bearing
///   coalesce/merge parent above it enforcing the global limit across tasks).
fn requires_single_task(plan: &dyn ExecutionPlan, parent: Option<&dyn ExecutionPlan>) -> bool {
    let parent_enforces_fetch =
        parent.is_some_and(|p| triggers_network_coalesce(p) && p.fetch().is_some());
    if plan.fetch().is_some()
        && plan.output_partitioning().partition_count() <= 1
        && !parent_enforces_fetch
    {
        return true;
    }
    let reqs = plan.input_distribution_requirements();
    let allow_subset = !reqs.is_co_partitioned();
    reqs.per_child_distributions()
        .zip(plan.children())
        .any(|(dist, child)| match dist {
            Distribution::SinglePartition => !is_stage_broadcast_input(child.as_ref()),
            #[allow(deprecated)]
            Distribution::KeyPartitioned(_) | Distribution::HashPartitioned(_) => {
                !satisfies_key_distribution_across_tasks(child.as_ref(), dist, allow_subset)
            }
            Distribution::UnspecifiedDistribution => false,
        })
}

/// WARNING: every return statement in this function must funnel through
/// [InjectNetworkBoundaryContext::plan_with_task_count]
/// (or [InjectNetworkBoundaryContext::set_task_count] on the way through) so the returned node has
/// a recorded task count. Callers downstream depend on this invariant.
async fn _inject_network_boundaries(
    plan: Arc<dyn ExecutionPlan>,
    parent: Option<&Arc<dyn ExecutionPlan>>,
    nb_ctx: &InjectNetworkBoundaryContext<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let broadcast_joins_enabled = nb_ctx.d_cfg.broadcast_joins;

    let mut futures = Vec::with_capacity(plan.children().len());
    for child in plan.children() {
        let child = Arc::clone(child);
        futures.push(Box::pin(_inject_network_boundaries(
            child,
            Some(&plan),
            nb_ctx,
        )));
    }
    let processed_children = futures::future::try_join_all(futures).await?;

    let ev = DesiredTaskCountEvent {
        plan: &plan,
        session_config: nb_ctx.cfg,
    };

    let mut task_count = if plan.children().is_empty() {
        // Task counts for leaf nodes where already set by [assign_leaf_task_counts] as a prior
        // step to network boundary injection.
        nb_ctx
            .task_count_opt(ev.plan)
            .unwrap_or(TaskCountAnnotation::exact(NonZeroUsize::MIN, 0.0))
    } else if plan.is::<ChildrenIsolatorUnionExec>() {
        // In ChildrenIsolatorUnionExec, load estimates are summed because all the children are
        // executed concurrently. The largest child exact count or inherited minimum sets
        // the union's minimum task count.
        let mut load: f64 = 0.0;
        let mut min: Option<NonZeroUsize> = None;
        for child in &processed_children {
            let child_count = nb_ctx.task_count(child)?;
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
        match min {
            Some(value) => TaskCountAnnotation::min(value, load),
            None => TaskCountAnnotation::soft(load),
        }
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
            task_count = task_count.merge(nb_ctx.task_count(processed_child)?)?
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
            task_count = task_count.merge(nb_ctx.task_count(processed_child)?)?
        }
        task_count
    } else if plan.is::<CrossJoinExec>() && !broadcast_joins_enabled {
        // A CrossJoin also collects its entire left side in every task. It is always safe to
        // broadcast (it emits only pair rows), so it is only restricted to a single task when
        // broadcasts are unavailable.
        let mut task_count = TaskCountAnnotation::exact(NonZeroUsize::MIN, 0.0);
        for processed_child in &processed_children {
            task_count = task_count.merge(nb_ctx.task_count(processed_child)?)?
        }
        task_count
    } else {
        let mut task_count = nb_ctx
            .task_count_opt(ev.plan)
            .unwrap_or(TaskCountAnnotation::soft(0.0));
        for processed_child in &processed_children {
            task_count = task_count.merge(nb_ctx.task_count(processed_child)?)?
        }
        task_count
    };

    let plan = plan.replace_children(
        processed_children,
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    if requires_single_task(plan.as_ref(), parent.map(Arc::as_ref)) {
        task_count = task_count.merge(TaskCountAnnotation::exact(NonZeroUsize::MIN, 0.0))?;
    }
    // Cap the reconciled task count by the configured max-per-stage budget.
    let max_tasks = nb_ctx.max_tasks()?;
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
    {
        let input_stage = LocalStage {
            query_id: nb_ctx.query_id,
            num: nb_ctx.fetch_add_stage_id(),
            plan: nb_ctx.plan_with_task_count(plan, task_count),
            tasks: task_count.as_usize(),
            metrics_set: Default::default(),
        };
        let result = nb_ctx
            .nb_builder
            .build(input_stage, TypeId::of::<NetworkShuffleExec>(), nb_ctx)
            .await?;
        let shuffle = Arc::new(NetworkShuffleExec::from_stage(
            result.input_stage,
            result.input_properties,
        ));
        Ok(nb_ctx.plan_with_task_count(shuffle, result.consumer_task_count))
    }
    // Upon reaching a broadcast, we need to introduce a network broadcast right above it.
    else if let Some(_b_exec) = plan.downcast_ref::<BroadcastExec>() {
        let input_stage = LocalStage {
            query_id: nb_ctx.query_id,
            num: nb_ctx.fetch_add_stage_id(),
            plan: nb_ctx.plan_with_task_count(plan, task_count),
            tasks: task_count.as_usize(),
            metrics_set: Default::default(),
        };
        let result = nb_ctx
            .nb_builder
            .build(input_stage, TypeId::of::<NetworkBroadcastExec>(), nb_ctx)
            .await?;
        let nb = Arc::new(NetworkBroadcastExec::from_stage(
            result.input_stage,
            result.input_properties,
        ));
        Ok(nb_ctx.plan_with_task_count(nb, result.consumer_task_count))
    }
    // If the parent of the current node is either a `CoalescePartitionsExec` or a
    // `SortPreservingMergeExec`, a network boundary below it is necessary.
    else if let Some(parent) = parent
        && triggers_network_coalesce(parent.as_ref())
    {
        let input_stage = LocalStage {
            query_id: nb_ctx.query_id,
            num: nb_ctx.fetch_add_stage_id(),
            plan: nb_ctx.plan_with_task_count(plan, task_count),
            tasks: task_count.as_usize(),
            metrics_set: Default::default(),
        };
        let result = nb_ctx
            .nb_builder
            .build(input_stage, TypeId::of::<NetworkCoalesceExec>(), nb_ctx)
            .await?;
        if result.consumer_task_count.restriction != TaskCountRestriction::Exact(NonZeroUsize::MIN)
        {
            return plan_err!("A NetworkCoalesceExec must return an exact task count of 1");
        }
        // The parent that triggered this branch is a `CoalescePartitionsExec` or
        // `SortPreservingMergeExec`, both of which fold all partitions into one — so the
        // stage above this boundary must run in exactly one task.
        let nb = Arc::new(NetworkCoalesceExec::try_from_stage(
            result.input_stage,
            result.input_properties,
            1,
        )?);
        Ok(nb_ctx.plan_with_task_count(nb, result.consumer_task_count))
    } else if parent.is_none() {
        // We've just finished walking the head stage's subplan. Run a final propagation so
        // every node in the head stage (which never crossed a stage boundary on the way up)
        // gets its task count recorded.
        nb_ctx.propagate_task_count_until_network_boundaries(&plan, task_count)
    } else {
        // If this is not the root node, and it's also not a network boundary, then we don't need
        // to do anything else.
        Ok(nb_ctx.plan_with_task_count(plan, task_count))
    }
}

/// Result returned by [NetworkBoundaryBuilder] implementations upon delimiting a new stage inside
/// [inject_network_boundaries].
pub(crate) struct NetworkBoundaryBuilderResult {
    /// The starting [TaskCountAnnotation] the [crate::NetworkBoundary] will be annotated with.
    /// This is just a starting point, and it might need to be reconciled with the task count
    /// annotations from other nodes.
    pub(crate) consumer_task_count: TaskCountAnnotation,
    /// The input [Stage] that will be attached to the [crate::NetworkBoundary] belonging to the
    /// stage above.
    pub(crate) input_stage: Stage,
    /// Properties (most importantly, the output partitioning) of the input stage as it will
    /// actually execute. This information might not be present in the `input_stage` field, as it
    /// might be in [Stage::Remote] state because it was already sent for execution.
    pub(crate) input_properties: Arc<PlanProperties>,
}

#[async_trait]
pub(crate) trait NetworkBoundaryBuilder {
    async fn build<'a>(
        &'a self,
        input_stage: LocalStage,
        nb_type: TypeId,
        nb_ctx: &'a InjectNetworkBoundaryContext<'a>,
    ) -> Result<NetworkBoundaryBuilderResult>;
}

#[async_trait]
impl<T, F> NetworkBoundaryBuilder for T
where
    T: Fn(LocalStage, TypeId, &InjectNetworkBoundaryContext) -> Result<F>,
    T: Send + Sync,
    F: Future<Output = Result<NetworkBoundaryBuilderResult>>,
    F: Send,
{
    async fn build<'a>(
        &'a self,
        input_stage: LocalStage,
        nb_type: TypeId,
        nb_ctx: &'a InjectNetworkBoundaryContext<'a>,
    ) -> Result<NetworkBoundaryBuilderResult> {
        self(input_stage, nb_type, nb_ctx)?.await
    }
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
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::catalog::memory::DataSourceExec;
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::common::{ScalarValue, SplitPoint};
    use datafusion::datasource::physical_plan::FileScanConfig;
    use datafusion::execution::TaskContext;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{
        EquivalenceProperties, LexOrdering, PhysicalExpr, PhysicalSortExpr, RangePartitioning,
    };
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion::physical_plan::{DisplayAs, DisplayFormatType, SendableRecordBatchStream};
    use std::fmt;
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

    #[tokio::test]
    async fn test_single_partition_custom_node_caps_stage_to_one_task() {
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            .distributed_planner(false)
            .desired_task_count_handler(four_task_leaf_desired_task_count_handler);
        let plan = Arc::new(
            CustomExec::new(single_partition_leaf())
                .with_distribution(Distribution::SinglePartition),
        );
        let annotated = annotate_physical_plan(test_plan_builder, plan).await;
        assert_snapshot!(annotated, @r"
        CustomExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
          EmptyExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
        ");
    }

    #[tokio::test]
    async fn test_key_partitioned_unpartitioned_child_caps_stage_to_one_task() {
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            .distributed_planner(false)
            .desired_task_count_handler(four_task_leaf_desired_task_count_handler);
        let key: Vec<Arc<dyn PhysicalExpr>> = vec![Arc::new(Column::new("k", 0))];
        let plan = Arc::new(
            CustomExec::new(single_partition_leaf())
                .with_distribution(Distribution::KeyPartitioned(key)),
        );
        let annotated = annotate_physical_plan(test_plan_builder, plan).await;
        assert_snapshot!(annotated, @r"
        CustomExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
          EmptyExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
        ");
    }

    #[tokio::test]
    async fn test_key_partitioned_range_child_scales() {
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            .distributed_planner(false)
            .desired_task_count_handler(four_task_leaf_desired_task_count_handler);
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let range = RangePartitioning::try_new(
            LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::clone(&key))]).unwrap(),
            vec![SplitPoint::new(vec![ScalarValue::Int64(Some(10))])],
        )
        .unwrap();
        let leaf: Arc<dyn ExecutionPlan> = Arc::new(PartitionedLeafExec::new(
            two_column_schema(),
            Partitioning::Range(range),
        ));
        let plan = Arc::new(
            CustomExec::new(leaf).with_distribution(Distribution::KeyPartitioned(vec![key])),
        );
        let annotated = annotate_physical_plan(test_plan_builder, plan).await;
        assert_snapshot!(annotated, @r"
        CustomExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          PartitionedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
        ");
    }

    #[tokio::test]
    async fn test_key_partitioned_single_partition_range_child_caps_stage_to_one_task() {
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            .distributed_planner(false)
            .desired_task_count_handler(four_task_leaf_desired_task_count_handler);
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let range = RangePartitioning::try_new(
            LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::clone(&key))]).unwrap(),
            vec![],
        )
        .unwrap();
        let leaf: Arc<dyn ExecutionPlan> = Arc::new(PartitionedLeafExec::new(
            two_column_schema(),
            Partitioning::Range(range),
        ));
        let plan = Arc::new(
            CustomExec::new(leaf).with_distribution(Distribution::KeyPartitioned(vec![key])),
        );
        let annotated = annotate_physical_plan(test_plan_builder, plan).await;
        assert_snapshot!(annotated, @r"
        CustomExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
          PartitionedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
        ");
    }

    #[tokio::test]
    async fn test_key_partitioned_matching_single_partition_shuffle_scales() {
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(1)
            .num_workers(4)
            .distributed_planner(false)
            .desired_task_count_handler(four_task_leaf_desired_task_count_handler);
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let shuffle = Arc::new(
            RepartitionExec::try_new(
                single_partition_leaf(),
                Partitioning::Hash(vec![Arc::clone(&key)], 1),
            )
            .unwrap(),
        );
        let plan = Arc::new(
            CustomExec::new(shuffle).with_distribution(Distribution::KeyPartitioned(vec![key])),
        );
        let annotated = annotate_physical_plan(test_plan_builder, plan).await;
        assert_snapshot!(annotated, @r"
        CustomExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
          NetworkShuffleExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
            RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=4.00, exact=4
              EmptyExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
        ");
    }

    #[tokio::test]
    async fn test_key_partitioned_mismatched_single_partition_shuffle_caps_stage_to_one_task() {
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(1)
            .num_workers(4)
            .distributed_planner(false)
            .desired_task_count_handler(four_task_leaf_desired_task_count_handler);
        let shuffle_key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let required_key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("v", 1));
        let shuffle = Arc::new(
            RepartitionExec::try_new(
                single_partition_leaf(),
                Partitioning::Hash(vec![shuffle_key], 1),
            )
            .unwrap(),
        );
        let plan = Arc::new(
            CustomExec::new(shuffle)
                .with_distribution(Distribution::KeyPartitioned(vec![required_key])),
        );
        let annotated = annotate_physical_plan(test_plan_builder, plan).await;
        assert_snapshot!(annotated, @r"
        CustomExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
          NetworkShuffleExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
            RepartitionExec(Hash): task_count=TaskCountAnnotation: soft=4.00, exact=4
              EmptyExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
        ");
    }

    #[tokio::test]
    async fn test_key_partitioned_unshuffled_single_partition_hash_leaf_caps_stage_to_one_task() {
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(1)
            .num_workers(4)
            .distributed_planner(false)
            .desired_task_count_handler(four_task_leaf_desired_task_count_handler);
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let leaf: Arc<dyn ExecutionPlan> = Arc::new(PartitionedLeafExec::new(
            two_column_schema(),
            Partitioning::Hash(vec![Arc::clone(&key)], 1),
        ));
        let plan = Arc::new(
            CustomExec::new(leaf).with_distribution(Distribution::KeyPartitioned(vec![key])),
        );
        let annotated = annotate_physical_plan(test_plan_builder, plan).await;
        assert_snapshot!(annotated, @r"
        CustomExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
          PartitionedLeafExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
        ");
    }

    #[tokio::test]
    async fn test_absorbed_fetch_on_single_partition_caps_stage_to_one_task() {
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            .distributed_planner(false)
            .desired_task_count_handler(four_task_leaf_desired_task_count_handler);
        let plan = Arc::new(CustomExec::new(single_partition_leaf()).with_fetch(5));
        let annotated = annotate_physical_plan(test_plan_builder, plan).await;
        assert_snapshot!(annotated, @r"
        CustomExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
          EmptyExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
        ");
    }

    #[tokio::test]
    async fn test_fetch_under_fetch_bearing_coalesce_scales_child_stage() {
        let test_plan_builder = TestPlanBuilder::new()
            .target_partitions(4)
            .num_workers(4)
            .distributed_planner(false)
            .desired_task_count_handler(four_task_leaf_desired_task_count_handler);
        let inner = Arc::new(CustomExec::new(single_partition_leaf()).with_fetch(5));
        let plan = Arc::new(CoalescePartitionsExec::new(inner).with_fetch(Some(5)));
        let annotated = annotate_physical_plan(test_plan_builder, plan).await;
        assert_snapshot!(annotated, @r"
        CoalescePartitionsExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
          NetworkCoalesceExec: task_count=TaskCountAnnotation: soft=4.00, exact=1
            CustomExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
              EmptyExec: task_count=TaskCountAnnotation: soft=4.00, exact=4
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

    fn four_task_leaf_desired_task_count_handler(
        ev: DesiredTaskCountEvent,
    ) -> Option<Result<DesiredTaskCountEventResponse>> {
        ev.plan
            .children()
            .is_empty()
            .then(|| Ok(DesiredTaskCountEventResponse::soft(4.0)))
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
        let plan = insert_children_isolator_unions(plan, session_config.options())
            .expect("failed to insert children isolator unions");
        annotate_plan(&session_config, plan).await
    }

    async fn annotate_physical_plan(
        test_plan_builder: TestPlanBuilder,
        plan: Arc<dyn ExecutionPlan>,
    ) -> String {
        let test_plan = test_plan_builder.build().await;
        let session_config = test_plan.get_ctx().copied_config();
        annotate_plan(&session_config, plan).await
    }

    async fn annotate_plan(session_config: &SessionConfig, plan: Arc<dyn ExecutionPlan>) -> String {
        let network_boundaries_ctx = InjectNetworkBoundaryContext {
            cfg: session_config,
            d_cfg: DistributedConfig::from_config_options(session_config.options()).unwrap(),
            worker_resolver: WorkerResolverExtension::from_session_config(session_config),
            task_counts: &Mutex::new(HashMap::new()),
            query_id: Uuid::new_v4(),
            stage_id: &AtomicUsize::new(1),
            nb_builder: &CardinalityBasedNetworkBoundaryBuilder,
        };

        assign_user_defined_task_counts(&plan, &network_boundaries_ctx)
            .await
            .expect("failed to assign user defined task counts");

        let annotated = _inject_network_boundaries(plan, None, &network_boundaries_ctx)
            .await
            .expect("failed to annotate plan");
        debug_annotated(&annotated, 0, &network_boundaries_ctx)
    }

    fn debug_annotated(
        plan: &Arc<dyn ExecutionPlan>,
        indent: usize,
        ctx: &InjectNetworkBoundaryContext,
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
            match ctx.task_count(plan) {
                Ok(v) => format!("{v:?}"),
                Err(_) => "missing".to_string(),
            }
        );
        for child in plan.children() {
            result += &debug_annotated(child, indent + 1, ctx);
        }
        result
    }

    fn two_column_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]))
    }

    fn single_partition_leaf() -> Arc<dyn ExecutionPlan> {
        Arc::new(EmptyExec::new(two_column_schema()))
    }

    #[derive(Debug)]
    struct PartitionedLeafExec {
        props: Arc<PlanProperties>,
    }

    impl PartitionedLeafExec {
        fn new(schema: Arc<Schema>, partitioning: Partitioning) -> Self {
            Self {
                props: Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(schema),
                    partitioning,
                    EmissionType::Incremental,
                    Boundedness::Bounded,
                )),
            }
        }
    }

    impl DisplayAs for PartitionedLeafExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("PartitionedLeafExec")
        }
    }

    impl ExecutionPlan for PartitionedLeafExec {
        fn name(&self) -> &str {
            "PartitionedLeafExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.props
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            unimplemented!()
        }
    }

    #[derive(Debug)]
    struct CustomExec {
        input: Arc<dyn ExecutionPlan>,
        required: Distribution,
        fetch: Option<usize>,
        props: Arc<PlanProperties>,
    }

    impl CustomExec {
        fn new(input: Arc<dyn ExecutionPlan>) -> Self {
            let props = Arc::clone(input.properties());
            Self {
                input,
                required: Distribution::UnspecifiedDistribution,
                fetch: None,
                props,
            }
        }

        fn with_distribution(mut self, required: Distribution) -> Self {
            self.required = required;
            self
        }

        fn with_fetch(mut self, fetch: usize) -> Self {
            self.fetch = Some(fetch);
            self
        }
    }

    impl DisplayAs for CustomExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("CustomExec")
        }
    }

    impl ExecutionPlan for CustomExec {
        fn name(&self) -> &str {
            "CustomExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.props
        }

        fn required_input_distribution(&self) -> Vec<Distribution> {
            vec![self.required.clone()]
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.input]
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            let mut next =
                Self::new(Arc::clone(&children[0])).with_distribution(self.required.clone());
            next.fetch = self.fetch;
            Ok(Arc::new(next))
        }

        fn fetch(&self) -> Option<usize> {
            self.fetch
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            unimplemented!()
        }
    }
}
