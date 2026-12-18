use crate::common::TreeNodeExt;
use crate::coordinator::distributed::PreparedPlan;
use crate::coordinator::query_coordinator::QueryCoordinator;
use crate::coordinator::remainder_replanner::{DynamicRemainderReplanner, JoinDeferralControlFlow};
use crate::distributed_planner::{
    AnnotationHashMap, NetworkBoundaryBuilder, NetworkBoundaryBuilderResult,
    NoopFragmentationControlFlow, NoopRemainderReplanner, PendingNetworkBoundaryContext,
    ProducerHead, calculate_cost, fragmentation_loop, max_tasks, seal_task_counts,
};
use crate::dynamic_filtering::{
    discover_dynamic_filter_consumers, discover_dynamic_filter_producers,
    is_remote_dynamic_filtering_enabled,
};
use crate::execution_plans::SamplerExec;
use crate::stage::{LocalStage, RemoteStage, RemoteStageCoordinatorInfo};
use crate::statistics::SamplingTopology;
use crate::{
    BytesCounterMetric, DistributedConfig, NetworkBoundaryExt, NetworkCoalesceExec,
    RuntimeStatistics, Stage, TaskCountAnnotation,
};
use async_trait::async_trait;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{HashSet, Result, plan_err};
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, StatisticsArgs, StatisticsContext,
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
    let d_cfg = DistributedConfig::from_session_config(query_coordinator.session_config())?;

    let dynamic_plan_builder = DynamicPlanBuilder {
        query_coordinator: Arc::clone(query_coordinator),
    };

    let head_stage = match d_cfg.dynamic_plan_remainder_replanning {
        true => {
            fragmentation_loop(
                Arc::clone(base_plan),
                DynamicRemainderReplanner::new(&query_coordinator.metrics),
                JoinDeferralControlFlow,
                dynamic_plan_builder,
                query_coordinator.session_config(),
            )
            .await?
        }
        false => {
            fragmentation_loop(
                Arc::clone(base_plan),
                NoopRemainderReplanner,
                NoopFragmentationControlFlow,
                dynamic_plan_builder,
                query_coordinator.session_config(),
            )
            .await?
        }
    };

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
