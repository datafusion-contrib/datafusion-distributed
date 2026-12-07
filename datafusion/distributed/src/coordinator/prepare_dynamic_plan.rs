use crate::common::TreeNodeExt;
use crate::coordinator::distributed::PreparedPlan;
use crate::coordinator::query_coordinator::QueryCoordinator;
use crate::distributed_planner::{
    AnnotationHashMap, FragmentationControlFlow, NetworkBoundaryBuilder,
    NetworkBoundaryBuilderResult, PendingNetworkBoundaryContext, PendingNetworkBoundaryExec,
    ProducerHead, RemainderReplanner, calculate_cost, fragmentation_loop, is_left_broadcast_safe,
    max_tasks, seal_task_counts,
};
use crate::dynamic_filtering::{
    discover_dynamic_filter_consumers, discover_dynamic_filter_producers,
    is_remote_dynamic_filtering_enabled,
};
use crate::execution_plans::SamplerExec;
use crate::stage::{LocalStage, RemoteStage, RemoteStageCoordinatorInfo};
use crate::statistics::SamplingTopology;
use crate::{
    BroadcastExec, BytesCounterMetric, DistributedConfig, NetworkBoundaryExt, NetworkBroadcastExec,
    NetworkCoalesceExec, NetworkShuffleExec, RuntimeStatistics, Stage, TaskCountAnnotation,
};
use async_trait::async_trait;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{HashSet, Result, internal_err, plan_err};
use datafusion::physical_expr::Partitioning;
use datafusion::physical_expr::expressions::{DynamicFilterPhysicalExpr, lit};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::combine_partial_final_agg::CombinePartialFinalAggregate;
use datafusion::physical_optimizer::ensure_requirements::EnsureRequirements;
use datafusion::physical_optimizer::output_requirements::OutputRequirements;
use datafusion::physical_optimizer::update_aggr_exprs::OptimizeAggregateOrder;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, HashJoinExecBuilder, NestedLoopJoinExec, PartitionMode,
};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::{InterleaveExec, UnionExec};
use datafusion::physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, ExecutionPlanProperties, ReplaceChildrenOptions,
    StatisticsArgs, StatisticsContext,
};
use datafusion::prelude::SessionConfig;
use futures::future::try_join_all;
use std::any::TypeId;
use std::num::NonZeroUsize;
use std::sync::Arc;

pub(super) async fn prepare_dynamic_plan(
    query_coordinator: &Arc<QueryCoordinator>,
    base_plan: &Arc<dyn ExecutionPlan>,
) -> Result<PreparedPlan> {
    let head_stage = fragmentation_loop(
        Arc::clone(base_plan),
        DynamicRemainderReplanner {
            query_coordinator: Arc::clone(query_coordinator),
        },
        DynamicFragmentationControlFlow,
        DynamicPlanBuilder {
            query_coordinator: Arc::clone(query_coordinator),
        },
        query_coordinator.session_config(),
    )
    .await?;

    let plan_for_viz =
        Arc::clone(&head_stage).transform_down_with_task_count(1, |plan, task_count| {
            let Some(nb) = plan.as_network_boundary() else {
                return Ok(Transformed::no(plan));
            };
            let input_stage = nb.input_stage();
            let Stage::Remote(RemoteStage {
                coordinator_info: Some(coord_info),
                ..
            }) = input_stage
            else {
                return Ok(Transformed::no(plan));
            };
            let nb = nb.with_input_stage(Stage::Local(LocalStage {
                query_id: input_stage.query_id(),
                num: input_stage.num(),
                plan: nb
                    .producer_head(task_count)?
                    .insert(Arc::clone(&coord_info.stage_plan))?,
                tasks: input_stage.task_count(),
                metrics_set: coord_info.metrics.clone_inner(),
            }))?;
            Ok(Transformed::yes(nb))
        })?;

    Ok(PreparedPlan {
        plan_for_viz: plan_for_viz.data,
        head_stage,
    })
}

struct DynamicPlanBuilder {
    query_coordinator: Arc<QueryCoordinator>,
}

#[async_trait]
impl NetworkBoundaryBuilder for DynamicPlanBuilder {
    async fn build(
        &self,
        ctx: PendingNetworkBoundaryContext,
    ) -> Result<NetworkBoundaryBuilderResult> {
        let metrics = ExecutionPlanMetricsSet::default();

        all_remote_stages_below_sampled(&ctx.plan).await?;

        // At this point, plan has two kind of leaf nodes:
        // - The ones that naturally do not read from any children, like DataSourceExec
        // - Network boundaries whose Stage was set to Stage::Remote by a previous iteration
        //   of this same function.
        // Both types of leaf nodes contain very valuable and accurate statistics that are used
        // here for computing an estimation of the compute cost (measured in bytes):
        // - DataSourceExec (or natural leaf nodes) contain stats pulled directly from their
        //   data source, like parquet files.
        // - Network boundaries contain statistics collected from runtime information, gathered
        //   by the SamplerExec injected by this same function, or estimated from the plan of
        //   their stage if it's not sampled.
        let cost = calculate_cost(&ctx.plan)?;
        metrics.register(BytesCounterMetric::new_metric(
            "cpu_cost",
            *cost.cpu.get_value().unwrap_or(&0),
        ));
        metrics.register(BytesCounterMetric::new_metric(
            "memory_cost",
            *cost.memory.get_value().unwrap_or(&0),
        ));
        metrics.register(BytesCounterMetric::new_metric(
            "network_cost",
            *cost.network.get_value().unwrap_or(&0),
        ));
        let d_cfg = DistributedConfig::from_session_config(&ctx.session_config)?;
        let compute_based_task_count = *cost.cpu.get_value().unwrap_or(&0) as f64
            / d_cfg.dynamic_bytes_per_partition.max(1) as f64
            / ctx.plan.output_partitioning().partition_count().max(1) as f64;
        let mut compute_based_task_count =
            compute_based_task_count.min(max_tasks(&ctx.session_config)? as f64);
        if let Partitioning::Range(range) = ProducerHead::strip(&ctx.plan).output_partitioning() {
            // Cap only the adaptive byte heuristic (not a hard TaskCountRestriction::Max) so
            // byte-based estimates don't spawn empty tasks beyond the stage's range count, while
            // still allowing sibling nodes or user handlers to request more tasks if needed.
            compute_based_task_count = compute_based_task_count.min(range.partition_count() as f64);
        }
        let task_count = ctx
            .propagated_task_count
            .merge(TaskCountAnnotation::soft(compute_based_task_count))?;

        // Propagate the final task_count inferred based on runtime statistics and compute cost.
        // Here is where leaf nodes are scaled up by ScaleUpLeafNodeHandler, and the
        // plan is finally left ready for distribution.
        let mut annotations = AnnotationHashMap::default();
        let transformed =
            seal_task_counts(ctx.plan, task_count, &mut annotations, &ctx.session_config)?;
        let plan = transformed.data;

        // In order to infer the compute cost of the stage above this one, here a sampler is
        // injected to gather runtime statistics. Sampling runs the stage right away, before
        // the stage above is planned, so a stage reading dynamic filters produced above it is
        // not sampled, as it would read its input before those filters exist. It runs once the
        // stage above pulls from it, and that stage is planned with its estimated statistics.
        let no_dyn_filters = !consumes_remote_dynamic_filters(&plan, &ctx.session_config)?;
        let is_coalesced_stage = ctx.nb_type == TypeId::of::<NetworkCoalesceExec>();
        let (plan, sampler_injected) = match no_dyn_filters {
            true => (ProducerHead::insert_sampler(plan)?, true),
            false => (plan, false),
        };

        let task_count = task_count.as_usize();

        let stage_coordinator =
            self.query_coordinator
                .stage_coordinator(&plan, ctx.query_id, ctx.stage_id, task_count);

        let worker_connection_result = stage_coordinator.connect_to_workers().await?;

        let mut runtime_stats = RuntimeStatistics::default();

        if sampler_injected && !is_coalesced_stage {
            runtime_stats.start_sampling(
                futures::stream::select_all(worker_connection_result.per_task_load_info_streams),
                SamplingTopology {
                    n_cols: plan.schema().fields.len(),
                    partition_count: match find_sampler(&plan) {
                        Some(sampler) => sampler.properties().partitioning.partition_count(),
                        None => return plan_err!("Could not find recently inserted sampler"),
                    },
                    task_count,
                },
                estimated_driver_path_leaf_rows(&plan),
                d_cfg.dynamic_bytes_ready_sample_percentage,
                metrics.clone(),
            )?
        };

        // The replanner decides the joins reading from this stage as soon as the stage is handed
        // back, using its statistics. Holding it back until they are sampled makes those decisions
        // use runtime statistics instead of estimates.
        if d_cfg.dynamic_plan_remainder_replanning {
            runtime_stats.resolved().await?;
        }

        // Capture the output partitioning of the rescaled input plan, wrapped in a sampler if the
        // stage is sampled, before the plan is moved into the returned stage's coordinator info.
        let input_properties = Arc::clone(plan.properties());
        Ok(NetworkBoundaryBuilderResult {
            consumer_task_count: match ctx.nb_type == TypeId::of::<NetworkCoalesceExec>() {
                true => TaskCountAnnotation::exact(NonZeroUsize::MIN, 0.0),
                // returning Desired(0) here is our way to tell the planner that we don't care
                // about the task count assigned to the network boundary in the consumer stage,
                // and we don't want it to affect other task count decisions. A 0.0 hint does
                // not mask smaller fractional values via max-merge, and does not inflate
                // UNION sums when this boundary sits under a child of a
                // ChildrenIsolatorUnionExec.
                false => TaskCountAnnotation::soft(0.0),
            },
            input_stage: Stage::Remote(RemoteStage {
                query_id: ctx.query_id,
                num: ctx.stage_id,
                workers: worker_connection_result.per_task_worker_locations,
                runtime_stats: Arc::new(runtime_stats),
                coordinator_info: Some(RemoteStageCoordinatorInfo {
                    stage_plan: plan,
                    metrics,
                }),
            }),
            input_properties,
            annotations,
        })
    }
}

fn estimated_driver_path_leaf_rows(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    let mut total_rows = None;
    let _ = plan.apply_driver_path(None, |plan, _ctx| {
        if plan.children().is_empty() {
            let stats = StatisticsContext::new().compute(plan.as_ref(), &StatisticsArgs::new())?;
            if let Some(num_rows) = stats.num_rows.get_value() {
                if let Some(total_rows) = &mut total_rows {
                    *total_rows += *num_rows;
                } else {
                    total_rows = Some(*num_rows);
                };
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    total_rows
}

fn find_sampler(plan: &Arc<dyn ExecutionPlan>) -> Option<&SamplerExec> {
    let mut sampler = None;
    plan.apply(|plan| {
        if let Some(node) = plan.downcast_ref::<SamplerExec>() {
            sampler = Some(node);
            return Ok(TreeNodeRecursion::Stop);
        };
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("Cannot fail");
    sampler
}

async fn all_remote_stages_below_sampled(plan: &Arc<dyn ExecutionPlan>) -> Result<()> {
    let mut futures = vec![];
    let _ = plan.apply(|plan| {
        let Some(nb) = plan.as_network_boundary() else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let Stage::Remote(remote) = nb.input_stage() else {
            return Ok(TreeNodeRecursion::Continue);
        };
        futures.push(remote.runtime_stats.resolved());
        Ok(TreeNodeRecursion::Continue)
    });
    try_join_all(futures).await?;
    Ok(())
}

/// Whether `plan` reads dynamic filters produced outside of it, which only reach it from a
/// producer in a stage above, through the coordinator.
fn consumes_remote_dynamic_filters(
    plan: &Arc<dyn ExecutionPlan>,
    session_config: &SessionConfig,
) -> Result<bool> {
    if !is_remote_dynamic_filtering_enabled(session_config)? {
        return Ok(false);
    }
    let produced: HashSet<_> = discover_dynamic_filter_producers(plan)?
        .into_iter()
        .map(|producer| producer.id)
        .collect();
    // A complete filter gets no more updates, like the one a swapped join dropped.
    Ok(discover_dynamic_filter_consumers(plan)?
        .iter()
        .any(|consumer| !produced.contains(&consumer.id) && !consumer.expression.is_complete()))
}

/// Decides the joins whose inputs are already built stages with their runtime statistics, and
/// re-runs the physical optimizer rules that the new join shapes might need.
struct DynamicRemainderReplanner {
    query_coordinator: Arc<QueryCoordinator>,
}

impl RemainderReplanner for DynamicRemainderReplanner {
    fn replan(
        &self,
        mut plan: Arc<dyn ExecutionPlan>,
        annotations: &mut AnnotationHashMap<TaskCountAnnotation>,
        cfg: &SessionConfig,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let config = cfg.options();
        if !DistributedConfig::from_config_options(config)?.dynamic_plan_remainder_replanning {
            return Ok(plan);
        }
        let _timer = self
            .query_coordinator
            .coordinator_to_worker_metrics
            .remainder_replanning_elapsed_compute
            .timer();
        let original = Arc::clone(&plan);
        plan = OutputRequirements::new_add_mode().optimize(plan, config)?;
        plan = interleaves_to_unions(plan)?.data;
        let result = reorder_joins(plan, annotations, cfg)?;
        if !result.transformed {
            return Ok(original);
        }
        self.query_coordinator
            .coordinator_to_worker_metrics
            .remainder_replanning_joins_swapped
            .add(1);
        plan = result.data;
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
struct DynamicFragmentationControlFlow;

impl FragmentationControlFlow for DynamicFragmentationControlFlow {
    fn defers_input(
        &self,
        parent: &Arc<dyn ExecutionPlan>,
        _: &[Arc<dyn ExecutionPlan>],
        index: usize,
        cfg: &SessionConfig,
    ) -> Result<bool> {
        // The probe side is the second input of a HashJoinExec.
        Ok(index == 1 && defers_probe_side(parent, cfg)?)
    }
}

fn defers_probe_side(plan: &Arc<dyn ExecutionPlan>, cfg: &SessionConfig) -> Result<bool> {
    let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
        return Ok(false);
    };
    let Some(probe) = join
        .right()
        .downcast_ref::<RepartitionExec>()
        .filter(|r| matches!(r.partitioning(), Partitioning::Hash(_, _)))
    else {
        return Ok(false);
    };
    let d_cfg = DistributedConfig::from_session_config(cfg)?;
    Ok(d_cfg.dynamic_plan_remainder_replanning
        && cfg.options().optimizer.join_reordering
        && can_become_broadcast(plan, d_cfg)
        && !has_irreducible_stage(probe.input(), d_cfg))
}

/// Whether the remainder replanner can turn `plan` into a broadcast join, which drops the hash
/// repartitions of its inputs.
fn can_become_broadcast(plan: &Arc<dyn ExecutionPlan>, d_cfg: &DistributedConfig) -> bool {
    plan.downcast_ref::<HashJoinExec>().is_some_and(|join| {
        d_cfg.broadcast_joins
            && join.mode == PartitionMode::Partitioned
            && !join.null_aware
            && is_left_broadcast_safe(join.join_type())
    })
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
    let is_join_input_parent = can_become_broadcast(plan, d_cfg);
    plan.children().into_iter().any(|child| {
        let is_hash_repartition = child
            .downcast_ref::<RepartitionExec>()
            .is_some_and(|r| matches!(r.partitioning(), Partitioning::Hash(_, _)));
        (is_hash_repartition && !is_join_input_parent) || has_irreducible_stage(child, d_cfg)
    })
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

fn reorder_joins(
    plan: Arc<dyn ExecutionPlan>,
    annotations: &mut AnnotationHashMap<TaskCountAnnotation>,
    cfg: &SessionConfig,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let options = cfg.options();
    // With join reordering disabled, joins keep both their input order and their mode.
    if !options.optimizer.join_reordering {
        return Ok(Transformed::no(plan));
    }
    let d_cfg = DistributedConfig::from_config_options(options)?;
    plan.transform_up(|plan| {
        // A join reading from a stage that is still being built cannot be decided yet, as that
        // stage only has estimated statistics. It's decided in a later replanning, once all the
        // stages it reads from are built, with the runtime statistics of the ones that are
        // sampled.
        if is_join(&plan) && plan.exists(|plan| Ok(plan.is::<PendingNetworkBoundaryExec>()))? {
            return Ok(Transformed::no(plan));
        }

        if let Some(join) = plan.downcast_ref::<HashJoinExec>()
            && !join.null_aware
        {
            let should_swap =
                // Does the join type supports swapping sides?
                join.join_type.supports_swap()
                // Given that it can swap, is it worth it based on stats?
                && should_swap(join.left(), join.right(), d_cfg)?;

            // If we want to swap this join, and it has a dynamic filter, we need to drop it.
            let no_filter_join = (should_swap && !join.dynamic_expressions_produced().is_empty())
                .then(|| without_dynamic_filter(join))
                .transpose()?;
            let join = no_filter_join.as_ref().unwrap_or(join);

            // The build side is the left input, which after a swap is the current right input.
            let (candidate_build, candidate_probe, join_type_after_swap) = match should_swap {
                true => (join.right(), join.left(), join.join_type().swap()),
                false => (join.left(), join.right(), *join.join_type()),
            };

            let supports_broadcast =
                d_cfg.broadcast_joins && is_left_broadcast_safe(&join_type_after_swap);

            // Whether the join ends up in CollectLeft mode (true) or Partitioned mode (false).
            let should_broadcast = match supports_broadcast {
                // - With broadcast support, the sizes of both sides decide (see [should_broadcast]).
                true => should_broadcast(join, candidate_build, candidate_probe, d_cfg)?,
                // - Without it, no new broadcast can be introduced: an unswapped CollectLeft join
                //   keeps the build side it was already planned with, and any other join ends up
                //   Partitioned.
                false => !should_swap && join.partition_mode() == &PartitionMode::CollectLeft,
            };

            match (join.partition_mode(), should_swap, should_broadcast) {
                (PartitionMode::Partitioned, /*swap*/ true, /*broadcast*/ true) => {
                    hash_join_partitioned_to_broadcast_swapped(join, annotations)
                }
                (PartitionMode::Partitioned, /*swap*/ true, /*broadcast*/ false) => {
                    hash_join_partitioned_swapped(join)
                }
                (PartitionMode::Partitioned, /*swap*/ false, /*broadcast*/ true) => {
                    hash_join_partitioned_to_broadcast(join, annotations)
                }
                (PartitionMode::Partitioned, /*swap*/ false, /*broadcast*/ false) => {
                    Ok(Transformed::no(plan))
                }
                (PartitionMode::CollectLeft, /*swap*/ true, /*broadcast*/ true) => {
                    hash_join_broadcast_swapped(join, annotations, cfg)
                }
                (PartitionMode::CollectLeft, /*swap*/ true, /*broadcast*/ false) => {
                    hash_join_broadcast_to_partitioned_swapped(join, annotations, cfg)
                }
                (PartitionMode::CollectLeft, /*swap*/ false, /*broadcast*/ true) => {
                    Ok(Transformed::no(plan))
                }
                (PartitionMode::CollectLeft, /*swap*/ false, /*broadcast*/ false) => {
                    hash_join_broadcast_to_partitioned(join, annotations, cfg)
                }
                (PartitionMode::Auto, _, _) => plan_err!(
                    "Found a HashJoinExec in PartitionMode::Auto during plan remainder replanning."
                ),
            }
        } else if let Some(join) = plan.downcast_ref::<NestedLoopJoinExec>() {
            let supports_swap =
                join.dynamic_expressions_produced().is_empty() && join.join_type().supports_swap();

            let should_swap = supports_swap && should_swap(join.left(), join.right(), d_cfg)?;

            match should_swap {
                /*swap*/ true => nested_loop_join_broadcast_swapped(join, annotations, cfg),
                /*swap*/ false => Ok(Transformed::no(plan)),
            }
        } else if let Some(join) = plan.downcast_ref::<CrossJoinExec>() {
            match should_swap(join.left(), join.right(), d_cfg)? {
                /*swap*/ true => cross_join_broadcast_swapped(join, annotations, cfg),
                /*swap*/ false => Ok(Transformed::no(plan)),
            }
        } else {
            Ok(Transformed::no(plan))
        }
    })
}

/// Drops the dynamic filter `join` produces, which [HashJoinExec::swap_inputs] requires: the
/// filter is completed as `true`, so that its consumers stop waiting for it, and the join is
/// rebuilt without it.
fn without_dynamic_filter(join: &HashJoinExec) -> Result<HashJoinExec> {
    for filter in join.dynamic_expressions_produced() {
        if let Some(filter) = filter.downcast_ref::<DynamicFilterPhysicalExpr>() {
            filter.update(lit(true))?;
            filter.mark_complete();
        }
    }
    HashJoinExecBuilder::new(
        Arc::clone(join.left()),
        Arc::clone(join.right()),
        join.on().to_vec(),
        *join.join_type(),
    )
    .with_filter(join.filter().cloned())
    .with_projection_ref(join.projection.clone())
    .with_partition_mode(*join.partition_mode())
    .with_null_equality(join.null_equality())
    .with_null_aware(join.null_aware)
    .with_fetch(join.fetch())
    .build()
}

fn is_join(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.is::<HashJoinExec>() || plan.is::<NestedLoopJoinExec>() || plan.is::<CrossJoinExec>()
}

/// Strips the hash [RepartitionExec] heading a join input that is not a stage yet. That input
/// would have become a shuffle stage, which a broadcast join doesn't need: its build side is
/// broadcast, and its probe side can stay in the join's stage. The fragmentation loop leaves
/// partitioned joins' probe sides like this until their build sides are built.
fn without_undelimited_hash_repartition(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    if let Some(repartition) = plan.downcast_ref::<RepartitionExec>()
        && matches!(repartition.partitioning(), Partitioning::Hash(_, _))
    {
        return Arc::clone(repartition.input());
    }
    plan
}

fn hash_join_partitioned_to_broadcast_swapped(
    join: &HashJoinExec,
    annotations: &mut AnnotationHashMap<TaskCountAnnotation>,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    // Partitioned -> Swapped Broadcasted
    //
    // - The probe side needs to go to the build side, and it needs to go from shuffle to broadcast.
    // - The build side needs to go to the probe side and:
    //   - If it was a hash shuffle, it needs to go to a round-robin shuffle
    //   - If everything below was already co-partitioned, it can stay like that

    // The swapped join might be below a ProjectionExec that restores the original column order.
    let (projection, plan) = join
        .swap_inputs(PartitionMode::CollectLeft)?
        .split_head::<ProjectionExec>();
    let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
        return internal_err!(
            "Expected a HashJoinExec after swapping the join inputs, got {}",
            plan.name()
        );
    };

    // New probe side (old build side)
    let mut right = Arc::clone(join.right());

    if let Some(shuffle) = right.downcast_ref::<NetworkShuffleExec>() {
        // hash shuffle -> round-robin shuffle
        let rr_shuffle = Arc::new(shuffle.to_round_robin_shuffle()) as _;
        annotations.set(&rr_shuffle, *annotations.try_get(&right)?);
        right = rr_shuffle;
    } else {
        // no partitioning -> stay the same, no specific partitioning is required.
    };

    // New build side (old probe side)
    let left = Arc::clone(join.left());
    let (coalesce, mut left) = left.split_head::<CoalescePartitionsExec>();

    if let Some(shuffle) = left.downcast_ref::<NetworkShuffleExec>() {
        // hash-shuffle -> broadcast
        let broadcast = Arc::new(shuffle.try_to_broadcast()?) as _;
        annotations.set(&broadcast, *annotations.try_get(&left)?);
        left = broadcast;
        left = coalesce.reattach(left)?;
    } else {
        // no partitioning -> new BroadcastExec that will eventually be wired to
        // a NetworkBroadcastExec.
        let left_input = without_undelimited_hash_repartition(left);
        left = coalesce.reattach(Arc::new(BroadcastExec::new(left_input, 1)))?;
    };

    let plan = plan.replace_children(
        vec![left, right],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    Ok(Transformed::yes(projection.reattach(plan)?))
}

fn hash_join_partitioned_swapped(
    join: &HashJoinExec,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    // Partitioned -> Swapped Partitioned
    //
    // The join needs to stay partitioned, but their inputs need to be swapped.
    // This is easy to do, as both sides already expose the appropriate partitioning.
    let join_or_proj = join.swap_inputs(PartitionMode::Partitioned)?;
    Ok(Transformed::yes(join_or_proj))
}

fn hash_join_partitioned_to_broadcast(
    join: &HashJoinExec,
    annotations: &mut AnnotationHashMap<TaskCountAnnotation>,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    // Partitioned -> Broadcasted (no swap)
    //
    // - The probe side needs to:
    //   - If it was a hash shuffle, it needs to go to a round-robin shuffle
    //   - If everything below was already co-partitioned, it can stay like that
    // - The build side needs to go from shuffle to broadcast.

    // Probe side (does not swap)
    let mut right = Arc::clone(join.right());
    if let Some(shuffle) = right.downcast_ref::<NetworkShuffleExec>() {
        // hash shuffle -> round-robin shuffle
        let rr_shuffle = Arc::new(shuffle.to_round_robin_shuffle()) as _;
        annotations.set(&rr_shuffle, *annotations.try_get(&right)?);
        right = rr_shuffle;
    } else {
        // not a stage yet -> no shuffle at all, the probe side stays in the join's stage.
        right = without_undelimited_hash_repartition(right);
    };

    // Build side (does not swap)
    let left = Arc::clone(join.left());
    let (coalesce, mut left) = left.split_head::<CoalescePartitionsExec>();

    if let Some(shuffle) = left.downcast_ref::<NetworkShuffleExec>() {
        // hash shuffle -> round-robin shuffle
        let broadcast = Arc::new(shuffle.try_to_broadcast()?) as _;
        annotations.set(&broadcast, *annotations.try_get(&left)?);
        left = broadcast;
        left = coalesce.reattach(left)?;
    } else {
        // no partitioning -> new BroadcastExec that will eventually be wired to
        // a NetworkBroadcastExec.
        left = coalesce.reattach(Arc::new(BroadcastExec::new(left, 1)))?;
    };

    let join = join
        .builder()
        .with_partition_mode(PartitionMode::CollectLeft)
        .with_new_children(vec![left, right])?
        .build()?;
    Ok(Transformed::yes(Arc::new(join)))
}

fn hash_join_broadcast_swapped(
    join: &HashJoinExec,
    annotations: &mut AnnotationHashMap<TaskCountAnnotation>,
    cfg: &SessionConfig,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    // Broadcast -> Swapped Broadcast
    //
    // - The probe side needs to go to the build side, and we need to inject a new broadcast
    //   network boundary right there.
    // - The build side needs to go to the probe side, but it had already started executing in
    //   broadcast mode, so we need to set it to round-robin shuffle.

    // The swapped join might be below a ProjectionExec that restores the original column order.
    let (projection, plan) = join
        .swap_inputs(PartitionMode::CollectLeft)?
        .split_head::<ProjectionExec>();
    let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
        return internal_err!(
            "Expected a HashJoinExec after swapping the join inputs, got {}",
            plan.name()
        );
    };

    let target_partitions = cfg.options().execution.target_partitions;

    // New probe side (old build side)
    let right = Arc::clone(join.right());
    let (_coalesce, mut right) = right.split_head::<CoalescePartitionsExec>();
    if let Some(broadcast) = right.downcast_ref::<NetworkBroadcastExec>() {
        // broadcast -> round-robin shuffle
        let rr_shuffle = Arc::new(broadcast.to_round_robin_shuffle(target_partitions)) as _;
        annotations.set(&rr_shuffle, *annotations.try_get(&right)?);
        right = rr_shuffle;
    } else {
        // no partitioning -> stay the same, no specific partitioning is required.
    };

    // New build side (old probe side)
    let left = Arc::clone(join.left());
    let (coalesce, mut left) = left.split_head::<CoalescePartitionsExec>();

    if let Some(shuffle) = left.downcast_ref::<NetworkShuffleExec>() {
        // any shuffle -> broadcast
        let broadcast = Arc::new(shuffle.try_to_broadcast()?) as _;
        annotations.set(&broadcast, *annotations.try_get(&left)?);
        left = broadcast;
        left = coalesce.reattach(left)?;
    } else {
        // no partitioning -> new BroadcastExec that will eventually be wired to
        // a NetworkBroadcastExec.
        left = coalesce.reattach(Arc::new(BroadcastExec::new(left, 1)))?;
    };

    let plan = plan.replace_children(
        vec![left, right],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    Ok(Transformed::yes(projection.reattach(plan)?))
}

fn hash_join_broadcast_to_partitioned_swapped(
    join: &HashJoinExec,
    annotations: &mut AnnotationHashMap<TaskCountAnnotation>,
    cfg: &SessionConfig,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    // Broadcast -> Swapped Partitioned
    //
    // - The probe side needs to go to the build side, and in needs to move to a hash shuffle.
    // - The build side needs to go to the probe side, and it needs to swap from broadcast to
    //   shuffle.

    // The swapped join might be below a ProjectionExec that restores the original column order.
    let (projection, plan) = join
        .swap_inputs(PartitionMode::Partitioned)?
        .split_head::<ProjectionExec>();
    let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
        return internal_err!(
            "Expected a HashJoinExec after swapping the join inputs, got {}",
            plan.name()
        );
    };

    let target_partitions = cfg.options().execution.target_partitions;

    // New probe side (old build side)
    let right = Arc::clone(join.right());
    let right_keys = join.on().iter().map(|(_, r)| Arc::clone(r)).collect();
    let (_coalesce, mut right) = right.split_head::<CoalescePartitionsExec>();
    if let Some(broadcast) = right.downcast_ref::<NetworkBroadcastExec>() {
        // broadcast -> hash shuffle
        let rr_shuffle = Arc::new(broadcast.to_hash_shuffle(right_keys, target_partitions)) as _;
        annotations.set(&rr_shuffle, *annotations.try_get(&right)?);
        right = rr_shuffle;
    } else {
        // no partitioning -> new RepartitionExec that will eventually be wired
        // to a NetworkShuffleExec.
        let partitioning = Partitioning::Hash(right_keys, target_partitions);
        right = Arc::new(RepartitionExec::try_new(right, partitioning)?);
    };

    // New build side (old probe side)
    let mut left = Arc::clone(join.left());
    let left_keys = join.on().iter().map(|(l, _)| Arc::clone(l)).collect();
    if let Some(broadcast) = left.downcast_ref::<NetworkBroadcastExec>() {
        // broadcast -> hash shuffle
        let h_shuffle = Arc::new(broadcast.to_hash_shuffle(left_keys, target_partitions)) as _;
        annotations.set(&h_shuffle, *annotations.try_get(&left)?);
        left = h_shuffle;
    } else if let Some(shuffle) = left.downcast_ref::<NetworkShuffleExec>() {
        // any shuffle, like a round-robin one left by an earlier swap -> hash shuffle
        let h_shuffle = Arc::new(shuffle.to_hash_shuffle(left_keys)) as _;
        annotations.set(&h_shuffle, *annotations.try_get(&left)?);
        left = h_shuffle;
    } else {
        // no partitioning -> new RepartitionExec that will eventually be wired
        // to a NetworkShuffleExec.
        let partitioning = Partitioning::Hash(left_keys, target_partitions);
        left = Arc::new(RepartitionExec::try_new(left, partitioning)?);
    };

    let plan = plan.replace_children(
        vec![left, right],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    Ok(Transformed::yes(projection.reattach(plan)?))
}

fn hash_join_broadcast_to_partitioned(
    join: &HashJoinExec,
    annotations: &mut AnnotationHashMap<TaskCountAnnotation>,
    cfg: &SessionConfig,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    // Broadcast -> Partitioned (no swap)
    //
    // - The probe side needs to move to a hash shuffle, regardless of what it was.
    // - The build side needs to go from broadcast to shuffle.
    let target_partitions = cfg.options().execution.target_partitions;

    // Probe side (does not swap)
    let mut right = Arc::clone(join.right());
    let right_keys = join.on().iter().map(|(_, r)| Arc::clone(r)).collect();
    if let Some(shuffle) = right.downcast_ref::<NetworkShuffleExec>() {
        // any shuffle -> hash shuffle (over join on right keys)
        let h_shuffle = Arc::new(shuffle.to_hash_shuffle(right_keys)) as _;
        annotations.set(&h_shuffle, *annotations.try_get(&right)?);
        right = h_shuffle;
    } else {
        // no partitioning -> RepartitionExec (over join on left keys) that will
        // eventually be wired to a NetworkShuffleExec
        let partitioning = Partitioning::Hash(right_keys, target_partitions);
        right = Arc::new(RepartitionExec::try_new(right, partitioning)?);
    };

    // Build side (does not swap)
    let left = Arc::clone(join.left());
    let (_coalesce, mut left) = left.split_head::<CoalescePartitionsExec>();
    let left_keys = join.on().iter().map(|(l, _)| Arc::clone(l)).collect();
    if let Some(shuffle) = left.downcast_ref::<NetworkBroadcastExec>() {
        // broadcast -> hash shuffle (over join on left keys)
        let h_shuffle = Arc::new(shuffle.to_hash_shuffle(left_keys, target_partitions)) as _;
        annotations.set(&h_shuffle, *annotations.try_get(&left)?);
        left = h_shuffle;
    } else {
        // no partitioning -> RepartitionExec (over join on left keys) that will
        // eventually be wired to a NetworkShuffleExec
        let partitioning = Partitioning::Hash(left_keys, target_partitions);
        left = Arc::new(RepartitionExec::try_new(left, partitioning)?);
    };

    let join = join
        .builder()
        .with_partition_mode(PartitionMode::Partitioned)
        .with_new_children(vec![left, right])?
        .build()?;
    Ok(Transformed::yes(Arc::new(join)))
}

fn nested_loop_join_broadcast_swapped(
    join: &NestedLoopJoinExec,
    annotations: &mut AnnotationHashMap<TaskCountAnnotation>,
    cfg: &SessionConfig,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    // Broadcast -> Swapped Broadcast
    //
    // - The probe side needs to go to the build side, and we need to inject a new broadcast
    //   network boundary right there.
    // - The build side needs to go to the probe side, but it had already started executing in
    //   broadcast mode, so we need to set it to round-robin shuffle.

    // The swapped join might be below a ProjectionExec that restores the original column order.
    let (projection, plan) = join.swap_inputs()?.split_head::<ProjectionExec>();
    let Some(join) = plan.downcast_ref::<NestedLoopJoinExec>() else {
        return internal_err!(
            "Expected a NestedLoopJoinExec after swapping the join inputs, got {}",
            plan.name()
        );
    };

    let target_partitions = cfg.options().execution.target_partitions;

    // New probe side (old build side)
    let right = Arc::clone(join.right());
    let (_coalesce, mut right) = right.split_head::<CoalescePartitionsExec>();
    if let Some(broadcast) = right.downcast_ref::<NetworkBroadcastExec>() {
        // broadcast -> round-robin shuffle
        let rr_shuffle = Arc::new(broadcast.to_round_robin_shuffle(target_partitions)) as _;
        annotations.set(&rr_shuffle, *annotations.try_get(&right)?);
        right = rr_shuffle;
    } else {
        // no partitioning -> stay the same, no specific partitioning is required.
    };

    // New build side (old probe side)
    let left = Arc::clone(join.left());
    let (coalesce, mut left) = left.split_head::<CoalescePartitionsExec>();

    if let Some(shuffle) = left.downcast_ref::<NetworkShuffleExec>() {
        // any shuffle -> broadcast
        let broadcast = Arc::new(shuffle.try_to_broadcast()?) as _;
        annotations.set(&broadcast, *annotations.try_get(&left)?);
        left = broadcast;
        left = coalesce.reattach(left)?;
    } else {
        // no partitioning -> new BroadcastExec that will eventually be wired to
        // a NetworkBroadcastExec.
        left = coalesce.reattach(Arc::new(BroadcastExec::new(left, 1)))?;
    };

    let plan = plan.replace_children(
        vec![left, right],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    Ok(Transformed::yes(projection.reattach(plan)?))
}

fn cross_join_broadcast_swapped(
    join: &CrossJoinExec,
    annotations: &mut AnnotationHashMap<TaskCountAnnotation>,
    cfg: &SessionConfig,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    // Broadcast -> Swapped Broadcast
    //
    // - The probe side needs to go to the build side, and we need to inject a new broadcast
    //   network boundary right there.
    // - The build side needs to go to the probe side, but it had already started executing in
    //   broadcast mode, so we need to set it to round-robin shuffle.

    // The swapped join might be below a ProjectionExec that restores the original column order.
    let (projection, plan) = join.swap_inputs()?.split_head::<ProjectionExec>();
    let Some(join) = plan.downcast_ref::<CrossJoinExec>() else {
        return internal_err!(
            "Expected a CrossJoinExec after swapping the join inputs, got {}",
            plan.name()
        );
    };

    let target_partitions = cfg.options().execution.target_partitions;

    // New probe side (old build side)
    let right = Arc::clone(join.right());
    let (_coalesce, mut right) = right.split_head::<CoalescePartitionsExec>();
    if let Some(broadcast) = right.downcast_ref::<NetworkBroadcastExec>() {
        // broadcast -> round-robin shuffle
        let rr_shuffle = Arc::new(broadcast.to_round_robin_shuffle(target_partitions)) as _;
        annotations.set(&rr_shuffle, *annotations.try_get(&right)?);
        right = rr_shuffle;
    } else {
        // no partitioning -> stay the same, no specific partitioning is required.
    };

    // New build side (old probe side)
    let left = Arc::clone(join.left());
    let (coalesce, mut left) = left.split_head::<CoalescePartitionsExec>();

    if let Some(shuffle) = left.downcast_ref::<NetworkShuffleExec>() {
        // any shuffle -> broadcast
        let broadcast = Arc::new(shuffle.try_to_broadcast()?) as _;
        annotations.set(&broadcast, *annotations.try_get(&left)?);
        left = broadcast;
        left = coalesce.reattach(left)?;
    } else {
        // no partitioning -> new BroadcastExec that will eventually be wired to
        // a NetworkBroadcastExec.
        left = coalesce.reattach(Arc::new(BroadcastExec::new(left, 1)))?;
    };

    let plan = plan.replace_children(
        vec![left, right],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    Ok(Transformed::yes(projection.reattach(plan)?))
}

/// Decides whether the join's build side should be broadcast, which needs it to be:
/// - below [DistributedConfig::dynamic_broadcast_join_threshold_bytes] and
///   [DistributedConfig::dynamic_broadcast_join_threshold_rows], as every consumer task holds a
///   full copy of it and builds its whole hash table.
/// - for a join that is currently partitioned, at least
///   [DistributedConfig::dynamic_broadcast_join_min_probe_ratio] times smaller than the probe
///   side, as replicating it to every consumer task only pays off over shuffling both sides if
///   the probe side is much bigger. A join that already broadcasts keeps doing so, as making it
///   partitioned would need to shuffle its probe side too.
///
/// Without statistics for the build side, the join keeps its current mode.
fn should_broadcast(
    join: &HashJoinExec,
    candidate_build: &Arc<dyn ExecutionPlan>,
    candidate_probe: &Arc<dyn ExecutionPlan>,
    config: &DistributedConfig,
) -> Result<bool> {
    let build_stats =
        StatisticsContext::new().compute(&**candidate_build, &StatisticsArgs::new())?;

    let Some(build_bytes) = build_stats.total_byte_size.get_value() else {
        return Ok(join.partition_mode() == &PartitionMode::CollectLeft);
    };
    if *build_bytes >= config.dynamic_broadcast_join_threshold_bytes {
        return Ok(false);
    }
    if build_stats
        .num_rows
        .get_value()
        .is_some_and(|rows| *rows >= config.dynamic_broadcast_join_threshold_rows)
    {
        return Ok(false);
    }
    if join.partition_mode() != &PartitionMode::Partitioned {
        return Ok(true);
    }

    let probe_stats =
        StatisticsContext::new().compute(&**candidate_probe, &StatisticsArgs::new())?;
    let ratio = config.dynamic_broadcast_join_min_probe_ratio;
    // Compare bytes, falling back to rows when the probe side's size is unknown, as it is for
    // join outputs. Without either, the probe side is assumed to be big enough.
    let probe_is_big_enough = match (
        probe_stats.total_byte_size.get_value(),
        build_stats.num_rows.get_value(),
        probe_stats.num_rows.get_value(),
    ) {
        (Some(probe_bytes), _, _) => *probe_bytes as f64 >= ratio * *build_bytes as f64,
        (None, Some(build_rows), Some(probe_rows)) => {
            *probe_rows as f64 >= ratio * *build_rows as f64
        }
        _ => true,
    };
    Ok(probe_is_big_enough)
}

fn should_swap(
    left: &Arc<dyn ExecutionPlan>,
    right: &Arc<dyn ExecutionPlan>,
    config: &DistributedConfig,
) -> Result<bool> {
    let left_stats = StatisticsContext::new().compute(&**left, &StatisticsArgs::new())?;
    let right_stats = StatisticsContext::new().compute(&**right, &StatisticsArgs::new())?;

    let apply_ratio = |r: &usize| (*r as f64 * config.dynamic_join_swap_min_probe_ratio) as usize;

    // First compare total_byte_size, then fall back to num_rows if byte
    // sizes are unavailable.
    match (
        left_stats.total_byte_size.get_value(),
        right_stats.total_byte_size.get_value(),
    ) {
        (Some(l), Some(r)) => Ok(*l > apply_ratio(r)),
        _ => match (
            left_stats.num_rows.get_value(),
            right_stats.num_rows.get_value(),
        ) {
            (Some(l), Some(r)) => Ok(*l > apply_ratio(r)),
            _ => Ok(false),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::assert_snapshot;
    use crate::test_utils::plans::TestPlanBuilder;

    #[tokio::test]
    async fn partitioned_to_partitioned_swapped_join_reordering() -> Result<()> {
        // Both `abs(...)` filters are opaque to statistics, so both sides get the same estimate
        // statically. At runtime, `a` keeps all 366 rows while `b` keeps only 33.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM (SELECT * FROM weather WHERE abs("Rainfall") >= 0) a
        LEFT JOIN (SELECT * FROM weather WHERE abs("Rainfall") > 5) b
          ON a."RainToday" = b."RainToday"
        ORDER BY a."MinTemp", b."MaxTemp"
        "#;

        let (non_dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 3] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
            SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
              HashJoinExec: mode=Partitioned, join_type=Left, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@0, MaxTemp@2]
                [Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                  RepartitionExec: partitioning=Hash([RainToday@1], 12), input_partitions=4
                    FilterExec: abs(Rainfall@1) >= 0, projection=[MinTemp@0, RainToday@2]
                      RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                        DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) >= 0
                [Stage 2] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                  RepartitionExec: partitioning=Hash([RainToday@1], 12), input_partitions=4
                    FilterExec: abs(Rainfall@1) > 5, projection=[MaxTemp@0, RainToday@2]
                      RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                        DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MaxTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) > 5
        ");

        // Note how the two sides of the join are swapped:
        // - static: projection=[MinTemp@0, MaxTemp@2]
        // - adaptive: projection=[MinTemp@2, MaxTemp@0]
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 3] => NetworkCoalesceExec: output_partitions=4, input_tasks=1
            SamplerExec: partitions=4
              SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
                HashJoinExec: mode=Partitioned, join_type=Right, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@2, MaxTemp@0]
                  [Stage 2] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                    RepartitionExec: partitioning=Hash([RainToday@1], 4), input_partitions=4
                      SamplerExec: partitions=4
                        FilterExec: abs(Rainfall@1) > 5, projection=[MaxTemp@0, RainToday@2]
                          RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                            DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MaxTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) > 5
                  [Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                    RepartitionExec: partitioning=Hash([RainToday@1], 4), input_partitions=4
                      SamplerExec: partitions=4
                        FilterExec: abs(Rainfall@1) >= 0, projection=[MinTemp@0, RainToday@2]
                          RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                            DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) >= 0
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }

    #[tokio::test]
    async fn dynamic_join_reordering_aggregation_becomes_build_side() -> Result<()> {
        let query = r#"
        SELECT a."MinTemp", b.cnt
        FROM weather a
        JOIN (SELECT "RainToday", count(*) AS cnt FROM weather GROUP BY "RainToday") b
          ON a."RainToday" = b."RainToday"
        ORDER BY a."MinTemp", b.cnt
        "#;

        // Statically, the aggregation output is not known to be small, so the full weather scan
        // is kept as the build side.
        let (non_dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1024)
            .hash_join_single_partition_threshold_rows(10)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, cnt@1 ASC NULLS LAST]
          [Stage 3] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
            SortExec: expr=[MinTemp@0 ASC NULLS LAST, cnt@1 ASC NULLS LAST], preserve_partitioning=[true]
              HashJoinExec: mode=Partitioned, join_type=Inner, on=[(RainToday@1, RainToday@0)], projection=[MinTemp@0, cnt@3]
                [Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                  RepartitionExec: partitioning=Hash([RainToday@1], 12), input_partitions=3
                    DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, RainToday], file_type=parquet
                ProjectionExec: expr=[RainToday@0 as RainToday, count(Int64(1))@1 as cnt]
                  AggregateExec: mode=FinalPartitioned, gby=[RainToday@0 as RainToday], aggr=[count(Int64(1))]
                    [Stage 2] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                      RepartitionExec: partitioning=Hash([RainToday@0], 12), input_partitions=3
                        AggregateExec: mode=Partial, gby=[RainToday@0 as RainToday], aggr=[count(Int64(1))]
                          DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[RainToday], file_type=parquet
        ");

        // At runtime, the aggregation yields a handful of rows, so it becomes the build side.
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1024)
            .hash_join_single_partition_threshold_rows(10)
            .dynamic_filters(false)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, cnt@1 ASC NULLS LAST]
          [Stage 4] => NetworkCoalesceExec: output_partitions=4, input_tasks=1
            SamplerExec: partitions=4
              SortExec: expr=[MinTemp@0 ASC NULLS LAST, cnt@1 ASC NULLS LAST], preserve_partitioning=[true]
                HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(RainToday@0, RainToday@1)], projection=[MinTemp@2, cnt@1]
                  CoalescePartitionsExec
                    [Stage 3] => NetworkBroadcastExec: partitions_per_consumer=4, stage_partitions=4, input_tasks=1
                      BroadcastExec: input_partitions=4, consumer_tasks=1, output_partitions=4
                        SamplerExec: partitions=4
                          ProjectionExec: expr=[RainToday@0 as RainToday, count(Int64(1))@1 as cnt]
                            AggregateExec: mode=FinalPartitioned, gby=[RainToday@0 as RainToday], aggr=[count(Int64(1))]
                              [Stage 2] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                                RepartitionExec: partitioning=Hash([RainToday@0], 4), input_partitions=3
                                  SamplerExec: partitions=3
                                    AggregateExec: mode=Partial, gby=[RainToday@0 as RainToday], aggr=[count(Int64(1))]
                                      DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[RainToday], file_type=parquet
                  [Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                    RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                      SamplerExec: partitions=3
                        DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, RainToday], file_type=parquet
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }

    #[tokio::test]
    async fn dynamic_join_reordering_shuffled_scan_becomes_broadcast_build_side() -> Result<()> {
        // `abs(...)` filters are opaque to statistics, so both sides get the same estimate
        // statically. At runtime, `a` keeps all 366 rows while `b` keeps only 3.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM (SELECT * FROM weather WHERE abs("Rainfall") >= 0) a
        JOIN (SELECT * FROM weather WHERE abs("Rainfall") > 20) b
          ON a."RainToday" = b."RainToday"
        ORDER BY a."MinTemp", b."MaxTemp"
        "#;

        // Statically, neither side is known to be small, so both are hash shuffled.
        let (non_dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1024)
            .hash_join_single_partition_threshold_rows(10)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 3] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
            SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
              HashJoinExec: mode=Partitioned, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@0, MaxTemp@2]
                [Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                  RepartitionExec: partitioning=Hash([RainToday@1], 12), input_partitions=4
                    FilterExec: abs(Rainfall@1) >= 0, projection=[MinTemp@0, RainToday@2]
                      RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                        DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) >= 0
                [Stage 2] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                  RepartitionExec: partitioning=Hash([RainToday@1], 12), input_partitions=4
                    FilterExec: abs(Rainfall@1) > 20, projection=[MaxTemp@0, RainToday@2]
                      RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                        DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MaxTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) > 20
        ");

        // At runtime, `b` is tiny and its stage is already a plain shuffle right under the join,
        // so the join swaps and that shuffle is read as a broadcast instead.
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1024)
            .hash_join_single_partition_threshold_rows(10)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 3] => NetworkCoalesceExec: output_partitions=4, input_tasks=1
            SamplerExec: partitions=4
              SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
                HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@2, MaxTemp@0]
                  CoalescePartitionsExec
                    [Stage 2] => NetworkBroadcastExec: partitions_per_consumer=4, stage_partitions=4, input_tasks=3
                      BroadcastExec: input_partitions=4, consumer_tasks=1, output_partitions=4
                        SamplerExec: partitions=4
                          FilterExec: abs(Rainfall@1) > 20, projection=[MaxTemp@0, RainToday@2]
                            RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                              DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MaxTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) > 20
                  [Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                    RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=4
                      SamplerExec: partitions=4
                        FilterExec: abs(Rainfall@1) >= 0, projection=[MinTemp@0, RainToday@2]
                          RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                            DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) >= 0
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }

    #[tokio::test]
    async fn dynamic_join_reordering_shuffled_scan_broadcasts_without_swap() -> Result<()> {
        // `abs(...)` filters are opaque to statistics, so both sides get the same estimate
        // statically. At runtime, `a` keeps only 3 rows while `b` keeps all 366.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM (SELECT * FROM weather WHERE abs("Rainfall") > 20) a
        JOIN (SELECT * FROM weather WHERE abs("Rainfall") >= 0) b
          ON a."RainToday" = b."RainToday"
        ORDER BY a."MinTemp", b."MaxTemp"
        "#;

        // Statically, neither side is known to be small, so both are hash shuffled.
        let (non_dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1024)
            .hash_join_single_partition_threshold_rows(10)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 3] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
            SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
              HashJoinExec: mode=Partitioned, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@0, MaxTemp@2]
                [Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                  RepartitionExec: partitioning=Hash([RainToday@1], 12), input_partitions=4
                    FilterExec: abs(Rainfall@1) > 20, projection=[MinTemp@0, RainToday@2]
                      RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                        DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) > 20
                [Stage 2] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                  RepartitionExec: partitioning=Hash([RainToday@1], 12), input_partitions=4
                    FilterExec: abs(Rainfall@1) >= 0, projection=[MaxTemp@0, RainToday@2]
                      RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                        DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MaxTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) >= 0
        ");

        // At runtime, `a` is tiny and already the build side, so the join keeps its input order
        // and only switches to broadcasting `a`'s shuffle.
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1024)
            .hash_join_single_partition_threshold_rows(10)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 2] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
            SamplerExec: partitions=4
              SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
                HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@0, MaxTemp@2]
                  CoalescePartitionsExec
                    [Stage 1] => NetworkBroadcastExec: partitions_per_consumer=4, stage_partitions=12, input_tasks=3
                      BroadcastExec: input_partitions=4, consumer_tasks=3, output_partitions=12
                        SamplerExec: partitions=4
                          FilterExec: abs(Rainfall@1) > 20, projection=[MinTemp@0, RainToday@2]
                            RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                              DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) > 20
                  FilterExec: abs(Rainfall@1) >= 0, projection=[MaxTemp@0, RainToday@2]
                    RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                      DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MaxTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) >= 0
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }

    #[tokio::test]
    async fn dynamic_join_reordering_reverts_swap_after_sampling_probe_side() -> Result<()> {
        // `b`'s filter is estimated from column statistics, while `a`'s `abs(...)` filter is opaque
        // and gets a default selectivity. At runtime, `a` keeps all 366 rows and `b` keeps 218.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM (SELECT * FROM weather WHERE abs("Rainfall") >= 0) a
        JOIN (SELECT * FROM weather WHERE "MinTemp" > 5) b
          ON a."RainToday" = b."RainToday"
        ORDER BY a."MinTemp", b."MaxTemp"
        "#;

        // Statically, `b` is estimated smaller, so it is broadcast and `a` is probed in the join's
        // stage.
        let (non_dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1_000_000)
            .hash_join_single_partition_threshold_rows(1_000)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 2] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
            SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
              HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@2, MaxTemp@0]
                CoalescePartitionsExec
                  [Stage 1] => NetworkBroadcastExec: partitions_per_consumer=4, stage_partitions=12, input_tasks=3
                    BroadcastExec: input_partitions=4, consumer_tasks=3, output_partitions=12
                      FilterExec: MinTemp@0 > 5, projection=[MaxTemp@1, RainToday@2]
                        RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                          DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, MaxTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 5, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 5, required_guarantees=[]
                FilterExec: abs(Rainfall@1) >= 0, projection=[MinTemp@0, RainToday@2]
                  RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                    DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) >= 0
        ");

        // At runtime, `b`'s sampled size is first compared against `a`'s static estimate, so the
        // join swaps and `a` is moved into its own broadcast stage (Stage 2). Once `a` is sampled
        // it turns out bigger, so the join swaps back: `b` is broadcast again and `a`'s stage is
        // read as a round-robin shuffle.
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1_000_000)
            .hash_join_single_partition_threshold_rows(1_000)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 2] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
            SamplerExec: partitions=4
              SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
                HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@2, MaxTemp@0]
                  CoalescePartitionsExec
                    [Stage 1] => NetworkBroadcastExec: partitions_per_consumer=4, stage_partitions=12, input_tasks=3
                      BroadcastExec: input_partitions=4, consumer_tasks=3, output_partitions=12
                        SamplerExec: partitions=4
                          FilterExec: MinTemp@0 > 5, projection=[MaxTemp@1, RainToday@2]
                            RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                              DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, MaxTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 5, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 5, required_guarantees=[]
                  FilterExec: abs(Rainfall@1) >= 0, projection=[MinTemp@0, RainToday@2]
                    RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                      DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) >= 0
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }

    #[tokio::test]
    async fn dynamic_join_reordering_swaps_broadcast_to_smaller_probe_side() -> Result<()> {
        // `b`'s filter is estimated from column statistics, while `a`'s `abs(...)` filter is opaque
        // and gets a default selectivity. At runtime, `a` keeps only 3 rows and `b` keeps 218.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM (SELECT * FROM weather WHERE abs("Rainfall") > 20) a
        JOIN (SELECT * FROM weather WHERE "MinTemp" > 5) b
          ON a."RainToday" = b."RainToday"
        ORDER BY a."MinTemp", b."MaxTemp"
        "#;

        // Statically, `b` is estimated smaller, so it is broadcast and `a` is probed in the join's
        // stage.
        let (non_dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1_000_000)
            .hash_join_single_partition_threshold_rows(1_000)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 2] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
            SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
              HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@2, MaxTemp@0]
                CoalescePartitionsExec
                  [Stage 1] => NetworkBroadcastExec: partitions_per_consumer=4, stage_partitions=12, input_tasks=3
                    BroadcastExec: input_partitions=4, consumer_tasks=3, output_partitions=12
                      FilterExec: MinTemp@0 > 5, projection=[MaxTemp@1, RainToday@2]
                        RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                          DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, MaxTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 5, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 5, required_guarantees=[]
                FilterExec: abs(Rainfall@1) > 20, projection=[MinTemp@0, RainToday@2]
                  RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                    DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) > 20
        ");

        // At runtime, `b` turns out bigger than `a`, so the join swaps: `a` is moved into its own
        // broadcast stage and `b`'s already dispatched stage is read as a round-robin shuffle.
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1_000_000)
            .hash_join_single_partition_threshold_rows(1_000)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        // The swap can be verified by looking at projection=[MinTemp@0, MaxTemp@2] vs the test above (projection=[MinTemp@2, MaxTemp@0])
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 2] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
            SamplerExec: partitions=4
              SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
                HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@2, MaxTemp@0]
                  CoalescePartitionsExec
                    [Stage 1] => NetworkBroadcastExec: partitions_per_consumer=4, stage_partitions=12, input_tasks=3
                      BroadcastExec: input_partitions=4, consumer_tasks=3, output_partitions=12
                        SamplerExec: partitions=4
                          FilterExec: MinTemp@0 > 5, projection=[MaxTemp@1, RainToday@2]
                            RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                              DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, MaxTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 5, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 5, required_guarantees=[]
                  FilterExec: abs(Rainfall@1) > 20, projection=[MinTemp@0, RainToday@2]
                    RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                      DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) > 20
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }

    #[tokio::test]
    async fn dynamic_join_reordering_broadcast_becomes_partitioned_and_swaps() -> Result<()> {
        // `b`'s filter is estimated from column statistics, while `a`'s `abs(...)` filter is opaque
        // and gets a default selectivity. At runtime, `a` keeps 33 rows and `b` keeps 218.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM (SELECT * FROM weather WHERE abs("Rainfall") > 5) a
        JOIN (SELECT * FROM weather WHERE "MinTemp" > 5) b
          ON a."RainToday" = b."RainToday"
        ORDER BY a."MinTemp", b."MaxTemp"
        "#;

        // Statically, `b` is estimated below the row threshold, so it is broadcast and `a` is
        // probed in the join's stage.
        let (non_dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(50)
            .hash_join_single_partition_threshold_rows(50)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 2] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
            SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
              HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@2, MaxTemp@0]
                CoalescePartitionsExec
                  [Stage 1] => NetworkBroadcastExec: partitions_per_consumer=4, stage_partitions=12, input_tasks=3
                    BroadcastExec: input_partitions=4, consumer_tasks=3, output_partitions=12
                      FilterExec: MinTemp@0 > 5, projection=[MaxTemp@1, RainToday@2]
                        RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                          DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, MaxTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 5, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 5, required_guarantees=[]
                FilterExec: abs(Rainfall@1) > 5, projection=[MinTemp@0, RainToday@2]
                  RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                    DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) > 5
        ");

        // At runtime, `b` turns out bigger than `a`'s estimate, which is itself above the row
        // threshold, so the join swaps into a partitioned join: `a` becomes the hash shuffled build
        // side and `b`'s already dispatched stage is read as a hash shuffle on the probe side.
        // Once sampled, `a` is still smaller than `b` but above the byte threshold, so the join
        // stays swapped and partitioned.
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(50)
            .hash_join_single_partition_threshold_rows(50)
            .distributed_dynamic_broadcast_join_threshold_bytes(50)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 3] => NetworkCoalesceExec: output_partitions=4, input_tasks=1
            SamplerExec: partitions=4
              SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
                HashJoinExec: mode=Partitioned, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@0, MaxTemp@2]
                  [Stage 2] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                    RepartitionExec: partitioning=Hash([RainToday@1], 4), input_partitions=4
                      SamplerExec: partitions=4
                        FilterExec: abs(Rainfall@1) > 5, projection=[MinTemp@0, RainToday@2]
                          RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                            DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) > 5
                  [Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                    RepartitionExec: partitioning=Hash([RainToday@1], 4), input_partitions=4
                      SamplerExec: partitions=4
                        FilterExec: MinTemp@0 > 5, projection=[MaxTemp@1, RainToday@2]
                          RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                            DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, MaxTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 5, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 5, required_guarantees=[]
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }

    #[tokio::test]
    async fn dynamic_join_reordering_broadcast_becomes_partitioned_without_swap() -> Result<()> {
        // `b`'s filter is estimated from column statistics, while `a` is a full scan with exact
        // statistics. At runtime, `a` keeps all 366 rows and `b` keeps 218.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM weather a
        JOIN (SELECT * FROM weather WHERE "MinTemp" > 5) b
          ON a."RainToday" = b."RainToday"
        ORDER BY a."MinTemp", b."MaxTemp"
        "#;

        // Statically, `b` is estimated below the byte threshold, so it is broadcast and `a` is
        // probed in the join's stage.
        let (non_dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1_000)
            .hash_join_single_partition_threshold_rows(1_000)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 2] => NetworkCoalesceExec: output_partitions=9, input_tasks=3
            SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
              HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@2, MaxTemp@0]
                CoalescePartitionsExec
                  [Stage 1] => NetworkBroadcastExec: partitions_per_consumer=4, stage_partitions=12, input_tasks=3
                    BroadcastExec: input_partitions=4, consumer_tasks=3, output_partitions=12
                      FilterExec: MinTemp@0 > 5, projection=[MaxTemp@1, RainToday@2]
                        RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                          DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, MaxTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 5, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 5, required_guarantees=[]
                DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, RainToday], file_type=parquet
        ");

        // At runtime, `b` turns out above the byte threshold but still smaller than `a`, so the join
        // keeps its input order and becomes partitioned: `b`'s already dispatched broadcast stage is
        // read as a hash shuffle, and `a` is hash shuffled on the same keys.
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .distributed_dynamic_broadcast_join_threshold_bytes(1_000)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 3] => NetworkCoalesceExec: output_partitions=4, input_tasks=1
            SamplerExec: partitions=4
              SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
                HashJoinExec: mode=Partitioned, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@2, MaxTemp@0]
                  [Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                    RepartitionExec: partitioning=Hash([RainToday@1], 4), input_partitions=4
                      SamplerExec: partitions=4
                        FilterExec: MinTemp@0 > 5, projection=[MaxTemp@1, RainToday@2]
                          RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                            DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, MaxTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 5, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 5, required_guarantees=[]
                  [Stage 2] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                    RepartitionExec: partitioning=Hash([RainToday@1], 4), input_partitions=3
                      SamplerExec: partitions=3
                        DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, RainToday], file_type=parquet
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }

    #[tokio::test]
    async fn dynamic_join_reordering_swaps_nested_loop_join_to_smaller_build_side() -> Result<()> {
        // The non-equi condition plans a nested loop join. `b`'s filter is estimated from column
        // statistics, while `a`'s `abs(...)` filter is opaque and gets a default selectivity. At
        // runtime, `a` keeps only 3 rows and `b` keeps 218.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM (SELECT * FROM weather WHERE abs("Rainfall") > 20) a
        JOIN (SELECT * FROM weather WHERE "MinTemp" > 5) b
          ON a."MinTemp" < b."MaxTemp"
        ORDER BY a."MinTemp", b."MaxTemp"
        "#;

        // Statically, `b` is estimated smaller, so it is broadcast and `a` is probed in the join's
        // stage.
        let (non_dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 2] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
            ProjectionExec: expr=[MinTemp@1 as MinTemp, MaxTemp@0 as MaxTemp]
              SortExec: expr=[MinTemp@1 ASC NULLS LAST, MaxTemp@0 ASC NULLS LAST], preserve_partitioning=[true]
                NestedLoopJoinExec: join_type=Inner, filter=MinTemp@0 < MaxTemp@1
                  CoalescePartitionsExec
                    [Stage 1] => NetworkBroadcastExec: partitions_per_consumer=4, stage_partitions=12, input_tasks=3
                      BroadcastExec: input_partitions=4, consumer_tasks=3, output_partitions=12
                        FilterExec: MinTemp@0 > 5, projection=[MaxTemp@1]
                          RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                            DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, MaxTemp], file_type=parquet, predicate=MinTemp@0 > 5, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 5, required_guarantees=[]
                  FilterExec: abs(Rainfall@1) > 20, projection=[MinTemp@0]
                    RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                      DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall], file_type=parquet, predicate=abs(Rainfall@2) > 20
        ");

        // At runtime, `b` turns out bigger than `a`, so the join swaps: `a` is moved into its own
        // broadcast stage and `b`'s already dispatched stage is read as a round-robin shuffle.
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 2] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
            SamplerExec: partitions=4
              ProjectionExec: expr=[MinTemp@1 as MinTemp, MaxTemp@0 as MaxTemp]
                SortExec: expr=[MinTemp@1 ASC NULLS LAST, MaxTemp@0 ASC NULLS LAST], preserve_partitioning=[true]
                  NestedLoopJoinExec: join_type=Inner, filter=MinTemp@0 < MaxTemp@1
                    CoalescePartitionsExec
                      [Stage 1] => NetworkBroadcastExec: partitions_per_consumer=4, stage_partitions=12, input_tasks=3
                        BroadcastExec: input_partitions=4, consumer_tasks=3, output_partitions=12
                          SamplerExec: partitions=4
                            FilterExec: MinTemp@0 > 5, projection=[MaxTemp@1]
                              RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                                DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, MaxTemp], file_type=parquet, predicate=MinTemp@0 > 5, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 5, required_guarantees=[]
                    FilterExec: abs(Rainfall@1) > 20, projection=[MinTemp@0]
                      RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                        DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall], file_type=parquet, predicate=abs(Rainfall@2) > 20
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }

    #[tokio::test]
    async fn dynamic_join_reordering_swaps_cross_join_to_smaller_build_side() -> Result<()> {
        // `b`'s filter is estimated from column statistics, while `a`'s `abs(...)` filter is opaque
        // and gets a default selectivity. At runtime, `a` keeps only 3 rows and `b` keeps 218.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM (SELECT * FROM weather WHERE abs("Rainfall") > 20) a
        CROSS JOIN (SELECT * FROM weather WHERE "MinTemp" > 5) b
        ORDER BY a."MinTemp", b."MaxTemp"
        "#;

        // Statically, `b` is estimated smaller, so it is broadcast and `a` is probed in the join's
        // stage.
        let (non_dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 2] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
            ProjectionExec: expr=[MinTemp@1 as MinTemp, MaxTemp@0 as MaxTemp]
              SortExec: expr=[MinTemp@1 ASC NULLS LAST, MaxTemp@0 ASC NULLS LAST], preserve_partitioning=[true]
                CrossJoinExec
                  CoalescePartitionsExec
                    [Stage 1] => NetworkBroadcastExec: partitions_per_consumer=4, stage_partitions=12, input_tasks=3
                      BroadcastExec: input_partitions=4, consumer_tasks=3, output_partitions=12
                        FilterExec: MinTemp@0 > 5, projection=[MaxTemp@1]
                          RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                            DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, MaxTemp], file_type=parquet, predicate=MinTemp@0 > 5, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 5, required_guarantees=[]
                  FilterExec: abs(Rainfall@1) > 20, projection=[MinTemp@0]
                    RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                      DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall], file_type=parquet, predicate=abs(Rainfall@2) > 20
        ");

        // At runtime, `b` turns out bigger than `a`, so the join swaps: `a` is moved into its own
        // broadcast stage and `b`'s already dispatched stage is read as a round-robin shuffle.
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 2] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
            SamplerExec: partitions=4
              ProjectionExec: expr=[MinTemp@1 as MinTemp, MaxTemp@0 as MaxTemp]
                SortExec: expr=[MinTemp@1 ASC NULLS LAST, MaxTemp@0 ASC NULLS LAST], preserve_partitioning=[true]
                  CrossJoinExec
                    CoalescePartitionsExec
                      [Stage 1] => NetworkBroadcastExec: partitions_per_consumer=4, stage_partitions=12, input_tasks=3
                        BroadcastExec: input_partitions=4, consumer_tasks=3, output_partitions=12
                          SamplerExec: partitions=4
                            FilterExec: MinTemp@0 > 5, projection=[MaxTemp@1]
                              RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                                DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, MaxTemp], file_type=parquet, predicate=MinTemp@0 > 5, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 5, required_guarantees=[]
                    FilterExec: abs(Rainfall@1) > 20, projection=[MinTemp@0]
                      RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                        DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall], file_type=parquet, predicate=abs(Rainfall@2) > 20
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }

    #[tokio::test]
    async fn dynamic_join_reordering_broadcasts_shuffled_scan_with_fewer_partitions() -> Result<()>
    {
        // Both sides scan the whole table, so statically neither is known to be small and both
        // are hash shuffled straight from their 3-file scans, with no round-robin in between.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM weather a
        JOIN weather b
          ON a."RainToday" = b."RainToday"
        ORDER BY a."MinTemp", b."MaxTemp"
        "#;

        let (non_dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1024)
            .hash_join_single_partition_threshold_rows(10)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 3] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
            SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
              HashJoinExec: mode=Partitioned, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@0, MaxTemp@2]
                [Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                  RepartitionExec: partitioning=Hash([RainToday@1], 12), input_partitions=3
                    DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, RainToday], file_type=parquet
                [Stage 2] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                  RepartitionExec: partitioning=Hash([RainToday@1], 12), input_partitions=3
                    DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MaxTemp, RainToday], file_type=parquet
        ");

        // At runtime, `a` is below the broadcast threshold, so its already dispatched hash shuffle
        // stage is read as a broadcast. That stage has 3 partitions per task, one per file, while
        // the shuffle it was read through had 4.
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1024)
            .hash_join_single_partition_threshold_rows(10)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            // Both sides are about the same size, so lift the probe-to-build ratio that would
            // otherwise keep this join partitioned.
            .distributed_dynamic_broadcast_join_min_probe_ratio(0.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 2] => NetworkCoalesceExec: output_partitions=9, input_tasks=3
            SamplerExec: partitions=3
              SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
                HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@0, MaxTemp@2]
                  CoalescePartitionsExec
                    [Stage 1] => NetworkBroadcastExec: partitions_per_consumer=3, stage_partitions=9, input_tasks=3
                      BroadcastExec: input_partitions=3, consumer_tasks=3, output_partitions=9
                        SamplerExec: partitions=3
                          DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, RainToday], file_type=parquet
                  DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MaxTemp, RainToday], file_type=parquet
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }

    #[tokio::test]
    async fn dynamic_join_reordering_broadcasts_shuffled_scan_with_fewer_partitions_to_many_tasks()
    -> Result<()> {
        // Same scenario as above, but the join stage runs in several tasks, so every task reads
        // its own copy of the broadcast build side.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM weather a
        JOIN weather b
          ON a."RainToday" = b."RainToday"
        ORDER BY a."MinTemp", b."MaxTemp"
        "#;

        let (non_dynamic, _) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1024)
            .hash_join_single_partition_threshold_rows(10)
            .executed_plan_as_string(query)
            .await;

        // A small bytes per partition budget makes the join stage run in 3 tasks. Each of them
        // needs to read the 3 partitions below the build stage's head, not the 4 its shuffle had.
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1024)
            .hash_join_single_partition_threshold_rows(10)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            .distributed_dynamic_bytes_per_partition(16)
            // Both sides are about the same size, so lift the probe-to-build ratio that would
            // otherwise keep this join partitioned.
            .distributed_dynamic_broadcast_join_min_probe_ratio(0.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 2] => NetworkCoalesceExec: output_partitions=9, input_tasks=3
            SamplerExec: partitions=3
              SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
                HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@0, MaxTemp@2]
                  CoalescePartitionsExec
                    [Stage 1] => NetworkBroadcastExec: partitions_per_consumer=3, stage_partitions=9, input_tasks=3
                      BroadcastExec: input_partitions=3, consumer_tasks=3, output_partitions=9
                        SamplerExec: partitions=3
                          DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, RainToday], file_type=parquet
                  DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MaxTemp, RainToday], file_type=parquet
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }

    #[tokio::test]
    async fn dynamic_join_reordering_disabled_keeps_broadcast_join() -> Result<()> {
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM weather a
        JOIN (SELECT * FROM weather WHERE "MinTemp" > 5) b
          ON a."RainToday" = b."RainToday"
        ORDER BY a."MinTemp", b."MaxTemp"
        "#;

        // Statically, join reordering is disabled, so `a` stays as the build side and is broadcast.
        let (non_dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .join_reordering(false)
            .hash_join_single_partition_threshold(1_000)
            .hash_join_single_partition_threshold_rows(1_000)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 2] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
            SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
              HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@0, MaxTemp@2]
                CoalescePartitionsExec
                  [Stage 1] => NetworkBroadcastExec: partitions_per_consumer=3, stage_partitions=9, input_tasks=3
                    BroadcastExec: input_partitions=3, consumer_tasks=3, output_partitions=9
                      DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, RainToday], file_type=parquet
                FilterExec: MinTemp@0 > 5, projection=[MaxTemp@1, RainToday@2]
                  RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                    DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, MaxTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 5, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 5, required_guarantees=[]
        ");

        // With join reordering disabled, the replanner must leave the broadcast join as it is.
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .join_reordering(false)
            .hash_join_single_partition_threshold(1_000)
            .hash_join_single_partition_threshold_rows(1_000)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 2] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
            SamplerExec: partitions=4
              SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
                HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@0, MaxTemp@2]
                  CoalescePartitionsExec
                    [Stage 1] => NetworkBroadcastExec: partitions_per_consumer=3, stage_partitions=9, input_tasks=3
                      BroadcastExec: input_partitions=3, consumer_tasks=3, output_partitions=9
                        SamplerExec: partitions=3
                          DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, RainToday], file_type=parquet
                  FilterExec: MinTemp@0 > 5, projection=[MaxTemp@1, RainToday@2]
                    RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                      DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, MaxTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 5, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 5, required_guarantees=[]
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }

    #[tokio::test]
    async fn dynamic_join_reordering_without_broadcast_joins_keeps_collect_left_join() -> Result<()>
    {
        // `b`'s filter is estimated from column statistics, so statically it is known to be small.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM weather a
        JOIN (SELECT * FROM weather WHERE "MinTemp" > 5) b
          ON a."RainToday" = b."RainToday"
        ORDER BY a."MinTemp", b."MaxTemp"
        "#;

        // Statically, `b` is below the byte threshold, so the join collects it into a single task.
        let (non_dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(false)
            .hash_join_single_partition_threshold(1_000)
            .hash_join_single_partition_threshold_rows(1_000)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
            HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@2, MaxTemp@0]
              CoalescePartitionsExec
                [Stage 1] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
                  FilterExec: MinTemp@0 > 5, projection=[MaxTemp@1, RainToday@2]
                    RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                      DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, MaxTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 5, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 5, required_guarantees=[]
              DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, RainToday], file_type=parquet
        ");

        // At runtime, `b` is still small, so the replanner must not turn the join into a
        // partitioned one just because broadcasting is disabled.
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(false)
            .hash_join_single_partition_threshold(1_000)
            .hash_join_single_partition_threshold_rows(1_000)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 2] => NetworkCoalesceExec: output_partitions=3, input_tasks=1
            SamplerExec: partitions=3
              SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
                HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@2, MaxTemp@0]
                  CoalescePartitionsExec
                    [Stage 1] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
                      SamplerExec: partitions=4
                        FilterExec: MinTemp@0 > 5, projection=[MaxTemp@1, RainToday@2]
                          RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                            DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, MaxTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 5, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 5, required_guarantees=[]
                  DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, RainToday], file_type=parquet
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }

    #[tokio::test]
    async fn dynamic_join_reordering_keeps_partitioned_join_when_probe_side_is_not_much_bigger()
    -> Result<()> {
        // Both sides scan the whole table, so statically neither is known to be small and the
        // join is partitioned.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM weather a
        JOIN weather b
          ON a."RainToday" = b."RainToday"
        ORDER BY a."MinTemp", b."MaxTemp"
        "#;

        let (non_dynamic, _) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1024)
            .hash_join_single_partition_threshold_rows(10)
            .executed_plan_as_string(query)
            .await;

        // At runtime, `a` is well below the broadcast threshold, but `b` is about as big, not 3
        // times bigger, so the join stays partitioned instead of broadcasting `a`.
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1024)
            .hash_join_single_partition_threshold_rows(10)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            .distributed_dynamic_broadcast_join_min_probe_ratio(3.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 3] => NetworkCoalesceExec: output_partitions=4, input_tasks=1
            SamplerExec: partitions=4
              SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
                HashJoinExec: mode=Partitioned, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@0, MaxTemp@2]
                  [Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                    RepartitionExec: partitioning=Hash([RainToday@1], 4), input_partitions=3
                      SamplerExec: partitions=3
                        DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, RainToday], file_type=parquet
                  [Stage 2] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                    RepartitionExec: partitioning=Hash([RainToday@1], 4), input_partitions=3
                      SamplerExec: partitions=3
                        DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MaxTemp, RainToday], file_type=parquet
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }

    #[tokio::test]
    async fn dynamic_join_reordering_rehashes_round_robin_shuffle_without_an_extra_stage()
    -> Result<()> {
        // `b`'s filter is estimated from column statistics, while `a`'s `abs(...)` filter is opaque
        // and gets a default selectivity. At runtime, `a` keeps all 366 rows and `b` keeps 218.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp"
        FROM (SELECT * FROM weather WHERE abs("Rainfall") >= 0) a
        JOIN (SELECT * FROM weather WHERE "MinTemp" > 5) b
          ON a."RainToday" = b."RainToday"
        ORDER BY a."MinTemp", b."MaxTemp"
        "#;

        let (non_dynamic, _) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1_000_000)
            .hash_join_single_partition_threshold_rows(1_000)
            .executed_plan_as_string(query)
            .await;

        // At runtime, `b`'s sampled size is first compared against `a`'s static estimate, so the
        // join swaps: `b`'s broadcast stage is read as a round-robin shuffle and `a` is moved into
        // its own broadcast stage. Once `a` is sampled it turns out bigger than `b`, and `b` is
        // above the broadcast threshold, so the join swaps back into a partitioned join. `b`'s
        // round-robin shuffle is read as a hash shuffle, without a new stage re-shuffling it.
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1_000_000)
            .hash_join_single_partition_threshold_rows(1_000)
            .distributed_dynamic_broadcast_join_threshold_bytes(2_000)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST]
          [Stage 3] => NetworkCoalesceExec: output_partitions=4, input_tasks=1
            SamplerExec: partitions=4
              SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST], preserve_partitioning=[true]
                HashJoinExec: mode=Partitioned, join_type=Inner, on=[(RainToday@1, RainToday@1)], projection=[MinTemp@2, MaxTemp@0]
                  [Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                    RepartitionExec: partitioning=Hash([RainToday@1], 4), input_partitions=4
                      SamplerExec: partitions=4
                        FilterExec: MinTemp@0 > 5, projection=[MaxTemp@1, RainToday@2]
                          RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                            DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, MaxTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 5, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 5, required_guarantees=[]
                  [Stage 2] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                    RepartitionExec: partitioning=Hash([RainToday@1], 4), input_partitions=4
                      SamplerExec: partitions=4
                        FilterExec: abs(Rainfall@1) >= 0, projection=[MinTemp@0, RainToday@2]
                          RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                            DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) >= 0
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }

    #[tokio::test]
    async fn dynamic_join_reordering_swap_leaves_the_joins_below_it_untouched() -> Result<()> {
        // `a` and `b` are both full of opaque `abs(...)` filters with the same estimate, while `c`
        // keeps only 3 rows at runtime.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp", c."Rainfall"
        FROM (SELECT * FROM weather WHERE abs("Rainfall") >= 0) a
        JOIN (SELECT * FROM weather WHERE abs("Rainfall") >= 0) b
          ON a."RainToday" = b."RainToday"
        JOIN (SELECT * FROM weather WHERE abs("Rainfall") > 20) c
          ON b."RainToday" = c."RainToday" AND b."MinTemp" = c."MinTemp"
        ORDER BY 1, 2, 3
        "#;

        let (non_dynamic, _) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1024)
            .hash_join_single_partition_threshold_rows(10)
            .executed_plan_as_string(query)
            .await;

        // At runtime, the outer join swaps while the join between `a` and `b` is still part of
        // its input. Only the outer join is rewritten: the inner join keeps reading its inputs
        // as they were, with no extra stages relaying them.
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1024)
            .hash_join_single_partition_threshold_rows(10)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST, Rainfall@2 ASC NULLS LAST]
          [Stage 4] => NetworkCoalesceExec: output_partitions=4, input_tasks=1
            SamplerExec: partitions=4
              SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST, Rainfall@2 ASC NULLS LAST], preserve_partitioning=[true]
                HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(RainToday@2, RainToday@3), (MinTemp@0, MinTemp@1)], projection=[MinTemp@3, MaxTemp@5, Rainfall@1]
                  CoalescePartitionsExec
                    [Stage 2] => NetworkBroadcastExec: partitions_per_consumer=4, stage_partitions=4, input_tasks=3
                      BroadcastExec: input_partitions=4, consumer_tasks=1, output_partitions=4
                        SamplerExec: partitions=4
                          FilterExec: abs(Rainfall@1) > 20
                            RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                              DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) > 20
                  HashJoinExec: mode=Partitioned, join_type=Inner, on=[(RainToday@2, RainToday@1)], projection=[MinTemp@3, MinTemp@0, MaxTemp@1, RainToday@2]
                    [Stage 3] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                      RepartitionExec: partitioning=Hash([RainToday@2], 4), input_partitions=4
                        SamplerExec: partitions=4
                          FilterExec: abs(Rainfall@2) >= 0, projection=[MinTemp@0, MaxTemp@1, RainToday@3]
                            RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                              DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, MaxTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) >= 0
                    [Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                      RepartitionExec: partitioning=Hash([RainToday@1], 4), input_partitions=4
                        SamplerExec: partitions=4
                          FilterExec: abs(Rainfall@1) >= 0, projection=[MinTemp@0, RainToday@2]
                            RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=3
                              DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) >= 0
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }

    #[tokio::test]
    async fn dynamic_join_reordering_keeps_the_task_count_of_scans_repartitioned_again()
    -> Result<()> {
        // Same scenario as [dynamic_join_reordering_swap_leaves_the_joins_below_it_untouched], but
        // with `repartition_file_min_size` low enough for the weather files to be split into byte
        // ranges. Every time the replanner swaps a join it runs `EnsureRequirements` again, which
        // splits the scans that were not delimited into a stage yet once more, into the same
        // ranges but as new nodes.
        let query = r#"
        SELECT a."MinTemp", b."MaxTemp", c."Rainfall"
        FROM (SELECT * FROM weather WHERE abs("Rainfall") >= 0) a
        JOIN (SELECT * FROM weather WHERE abs("Rainfall") >= 0) b
          ON a."RainToday" = b."RainToday"
        JOIN (SELECT * FROM weather WHERE abs("Rainfall") > 20) c
          ON b."RainToday" = c."RainToday" AND b."MinTemp" = c."MinTemp"
        ORDER BY 1, 2, 3
        "#;

        let (non_dynamic, _) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1024)
            .hash_join_single_partition_threshold_rows(10)
            .repartition_file_min_size(0)
            .executed_plan_as_string(query)
            .await;

        // The scans of `b` and `c` are split again by the replanner, and still run in 3 tasks,
        // like the scan of `a` that was already delimited into Stage 1.
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(1024)
            .hash_join_single_partition_threshold_rows(10)
            .repartition_file_min_size(0)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST, Rainfall@2 ASC NULLS LAST]
          [Stage 4] => NetworkCoalesceExec: output_partitions=4, input_tasks=1
            SamplerExec: partitions=4
              SortExec: expr=[MinTemp@0 ASC NULLS LAST, MaxTemp@1 ASC NULLS LAST, Rainfall@2 ASC NULLS LAST], preserve_partitioning=[true]
                HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(RainToday@2, RainToday@3), (MinTemp@0, MinTemp@1)], projection=[MinTemp@3, MaxTemp@5, Rainfall@1]
                  CoalescePartitionsExec
                    [Stage 2] => NetworkBroadcastExec: partitions_per_consumer=4, stage_partitions=4, input_tasks=3
                      BroadcastExec: input_partitions=4, consumer_tasks=1, output_partitions=4
                        SamplerExec: partitions=4
                          FilterExec: abs(Rainfall@1) > 20
                            DistributedLeafExec: DataSourceExec: file_groups={4 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MinTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) > 20
                  HashJoinExec: mode=Partitioned, join_type=Inner, on=[(RainToday@2, RainToday@1)], projection=[MinTemp@3, MinTemp@0, MaxTemp@1, RainToday@2]
                    [Stage 3] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                      RepartitionExec: partitioning=Hash([RainToday@2], 4), input_partitions=4
                        SamplerExec: partitions=4
                          FilterExec: abs(Rainfall@2) >= 0, projection=[MinTemp@0, MaxTemp@1, RainToday@3]
                            DistributedLeafExec: DataSourceExec: file_groups={4 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MinTemp, MaxTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) >= 0
                    [Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                      RepartitionExec: partitioning=Hash([RainToday@1], 4), input_partitions=4
                        SamplerExec: partitions=4
                          FilterExec: abs(Rainfall@1) >= 0, projection=[MinTemp@0, RainToday@2]
                            DistributedLeafExec: DataSourceExec: file_groups={4 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MinTemp, Rainfall, RainToday], file_type=parquet, predicate=abs(Rainfall@2) >= 0
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }

    #[tokio::test]
    async fn dynamic_join_reordering_walks_an_aggregated_probe_side_along_with_its_build_side()
    -> Result<()> {
        // Both join inputs are aggregations, so each one has a shuffle stage of its own that no
        // broadcast join can remove.
        let query = r#"
        SELECT a."MinTemp", b.cnt
        FROM (SELECT "RainToday", "MinTemp" FROM weather GROUP BY "RainToday", "MinTemp") a
        JOIN (SELECT "RainToday", "MaxTemp", count(*) AS cnt FROM weather GROUP BY "RainToday", "MaxTemp") b
          ON a."RainToday" = b."RainToday"
        ORDER BY 1, 2
        "#;

        let (non_dynamic, _) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(0)
            .hash_join_single_partition_threshold_rows(0)
            .executed_plan_as_string(query)
            .await;

        // The join stays partitioned, as nothing is small enough to broadcast. Holding back `b`
        // until `a` is built could not have folded `b`'s aggregation into the join's stage, so
        // `b`'s partial aggregation (Stage 2) is delimited in the same walk as `a`'s (Stage 1),
        // instead of only after `a`'s final aggregation (Stage 3).
        let (dynamic, physical_plan_ascii) = TestPlanBuilder::default()
            .dynamic_filters(false)
            .broadcast_joins(true)
            .hash_join_single_partition_threshold(0)
            .hash_join_single_partition_threshold_rows(0)
            .distributed_dynamic_broadcast_join_threshold_bytes(1)
            .distributed_dynamic_task_count(true)
            .distributed_dynamic_bytes_ready_sample_percentage(1.0)
            .distributed_dynamic_plan_remainder_replanning(true)
            .executed_plan_as_string(query)
            .await;
        assert_snapshot!(physical_plan_ascii, @r"
        SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, cnt@1 ASC NULLS LAST]
          [Stage 5] => NetworkCoalesceExec: output_partitions=4, input_tasks=1
            SamplerExec: partitions=4
              SortExec: expr=[MinTemp@0 ASC NULLS LAST, cnt@1 ASC NULLS LAST], preserve_partitioning=[true]
                HashJoinExec: mode=Partitioned, join_type=Inner, on=[(RainToday@0, RainToday@0)], projection=[MinTemp@1, cnt@3]
                  [Stage 3] => NetworkShuffleExec: output_partitions=4, input_tasks=1
                    RepartitionExec: partitioning=Hash([RainToday@0], 4), input_partitions=4
                      SamplerExec: partitions=4
                        AggregateExec: mode=FinalPartitioned, gby=[RainToday@0 as RainToday, MinTemp@1 as MinTemp], aggr=[]
                          [Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                            RepartitionExec: partitioning=Hash([RainToday@0, MinTemp@1], 4), input_partitions=3
                              SamplerExec: partitions=3
                                AggregateExec: mode=Partial, gby=[RainToday@1 as RainToday, MinTemp@0 as MinTemp], aggr=[]
                                  DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MinTemp, RainToday], file_type=parquet
                  [Stage 4] => NetworkShuffleExec: output_partitions=4, input_tasks=1
                    RepartitionExec: partitioning=Hash([RainToday@0], 4), input_partitions=4
                      SamplerExec: partitions=4
                        ProjectionExec: expr=[RainToday@0 as RainToday, count(Int64(1))@2 as cnt]
                          AggregateExec: mode=FinalPartitioned, gby=[RainToday@0 as RainToday, MaxTemp@1 as MaxTemp], aggr=[count(Int64(1))]
                            [Stage 2] => NetworkShuffleExec: output_partitions=4, input_tasks=3
                              RepartitionExec: partitioning=Hash([RainToday@0, MaxTemp@1], 4), input_partitions=3
                                SamplerExec: partitions=3
                                  AggregateExec: mode=Partial, gby=[RainToday@1 as RainToday, MaxTemp@0 as MaxTemp], aggr=[count(Int64(1))]
                                    DistributedLeafExec: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[MaxTemp, RainToday], file_type=parquet
        ");

        assert_eq!(non_dynamic, dynamic);

        Ok(())
    }
}
