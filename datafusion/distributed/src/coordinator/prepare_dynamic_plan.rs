use crate::common::TreeNodeExt;
use crate::coordinator::distributed::PreparedPlan;
use crate::coordinator::query_coordinator::QueryCoordinator;
use crate::distributed_planner::{
    AnnotationHashMap, NetworkBoundaryBuilder, NetworkBoundaryBuilderResult,
    PendingNetworkBoundaryContext, ProducerHead, calculate_cost, fragmentation_loop, max_tasks,
    seal_task_counts,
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
use datafusion::common::{Result, plan_err};
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, StatisticsArgs, StatisticsContext,
};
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
        //   by the SamplerExec injected by this same function.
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

        // In order to infer the compute the cost of the stage above this one, here a sampler
        // is injected to gather runtime statistics.
        let plan = ProducerHead::insert_sampler(plan)?;

        let task_count = task_count.as_usize();

        let stage_coordinator =
            self.query_coordinator
                .stage_coordinator(&plan, ctx.query_id, ctx.stage_id, task_count);

        let worker_connection_result = stage_coordinator.connect_to_workers().await?;

        let mut runtime_stats = RuntimeStatistics::default();

        if ctx.nb_type != TypeId::of::<NetworkCoalesceExec>() {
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

        // Capture the output partitioning of the (rescaled, sampler-wrapped) input plan
        // before it's moved into the returned stage's coordinator info.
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

pub(crate) async fn all_remote_stages_below_sampled(plan: &Arc<dyn ExecutionPlan>) -> Result<()> {
    let mut futures = vec![];
    let _ = plan.apply(|plan| {
        let Some(nb) = plan.as_network_boundary() else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let Stage::Remote(remote) = nb.input_stage() else {
            return Ok(TreeNodeRecursion::Continue);
        };
        // Coalesce stages are never sampled, so their statistics never resolve.
        if plan.is::<NetworkCoalesceExec>() {
            return Ok(TreeNodeRecursion::Continue);
        }
        futures.push(remote.runtime_stats.resolved());
        Ok(TreeNodeRecursion::Continue)
    });
    try_join_all(futures).await?;
    Ok(())
}
