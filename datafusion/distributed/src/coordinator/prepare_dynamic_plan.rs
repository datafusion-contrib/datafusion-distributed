use crate::common::TreeNodeExt;
use crate::coordinator::distributed::PreparedPlan;
use crate::coordinator::query_coordinator::QueryCoordinator;
use crate::distributed_planner::{
    InjectNetworkBoundaryContext, NetworkBoundaryBuilder, NetworkBoundaryBuilderResult,
    ProducerHead, calculate_cost, inject_network_boundaries, stage_range_target,
    verified_global_range_properties,
};
use crate::execution_plans::SamplerExec;
use crate::stage::{LocalStage, RemoteStage};
use crate::statistics::SamplingTopology;
use crate::{
    BytesCounterMetric, CoordinatorToWorkerMsg, NetworkBoundaryExt, NetworkCoalesceExec,
    RuntimeStatistics, Stage, TaskCountAnnotation,
};
use async_trait::async_trait;
use dashmap::DashMap;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, exec_err, plan_err};
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, StatisticsArgs, StatisticsContext,
};
use futures::future::try_join_all;
use std::any::TypeId;
use std::num::NonZeroUsize;
use std::sync::Arc;
use tokio_stream::wrappers::UnboundedReceiverStream;

pub(super) async fn prepare_dynamic_plan(
    query_coordinator: &Arc<QueryCoordinator>,
    base_plan: &Arc<dyn ExecutionPlan>,
) -> Result<PreparedPlan> {
    let plans_for_viz = PlanReconstructor::default();

    let head_stage = inject_network_boundaries(
        Arc::clone(base_plan),
        DynamicPlanBuilder {
            query_coordinator,
            plans_for_viz: &plans_for_viz,
        },
        query_coordinator.session_config(),
    )
    .await?;

    Ok(PreparedPlan {
        plan_for_viz: plans_for_viz.reconstruct(&head_stage)?,
        head_stage,
    })
}

struct DynamicPlanBuilder<'a> {
    query_coordinator: &'a Arc<QueryCoordinator>,
    plans_for_viz: &'a PlanReconstructor,
}

#[async_trait]
impl NetworkBoundaryBuilder for DynamicPlanBuilder<'_> {
    async fn build<'a>(
        &'a self,
        mut input_stage: LocalStage,
        nb_type: TypeId,
        nb_ctx: &'a InjectNetworkBoundaryContext<'a>,
    ) -> Result<NetworkBoundaryBuilderResult> {
        let metrics = ExecutionPlanMetricsSet::default();

        all_remote_stages_below_sampled(&input_stage.plan).await?;

        // At this point, input_stage.plan has two kind of leaf nodes:
        // - The ones that naturally do not read from any children, like DataSourceExec
        // - Network boundaries whose Stage was set to Stage::Remote by a previous iteration
        //   of this same function.
        // Both types of leaf nodes contain very valuable and accurate statistics that are used
        // here for computing an estimation of the compute cost (measured in bytes):
        // - DataSourceExec (or natural leaf nodes) contain stats pulled directly from their
        //   data source, like parquet files.
        // - Network boundaries contain statistics collected from runtime information, gathered
        //   by the SamplerExec injected by this same function.
        let cost = calculate_cost(&input_stage.plan)?;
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
        let compute_based_task_count = *cost.cpu.get_value().unwrap_or(&0) as f64
            / nb_ctx.d_cfg.dynamic_bytes_per_partition.max(1) as f64
            / input_stage
                .plan
                .output_partitioning()
                .partition_count()
                .max(1) as f64;
        let mut compute_based_task_count = compute_based_task_count.min(nb_ctx.max_tasks()? as f64);
        let range_source = stage_range_target(&input_stage.plan);
        if let Partitioning::Range(range) = range_source.output_partitioning() {
            // Don't let adaptive byte heuristics spawn empty tasks beyond the stage's range count.
            compute_based_task_count = compute_based_task_count.min(range.partition_count() as f64);
        }
        let task_count = nb_ctx
            .task_count(&input_stage.plan)?
            .merge(TaskCountAnnotation::soft(compute_based_task_count))?;

        // Propagate the final task_count inferred based on runtime statistics and compute cost.
        // Here is where leaf nodes are scaled up by ScaleUpLeafNodeHandler, and the
        // plan is finally left ready for distribution.
        let pre_scale_plan = Arc::clone(&input_stage.plan);
        input_stage.plan =
            nb_ctx.propagate_task_count_until_network_boundaries(&input_stage.plan, task_count)?;
        input_stage.tasks = task_count.as_usize();
        let global_range_properties =
            verified_global_range_properties(&pre_scale_plan, &input_stage.plan, input_stage.tasks);
        // In order to infer the compute the cost of the stage above this one, here a sampler
        // is injected to gather runtime statistics.
        input_stage.plan = ProducerHead::insert_sampler(input_stage.plan)?;

        let mut load_info_rxs = Vec::with_capacity(input_stage.tasks);

        let mut stage_coordinator = self.query_coordinator.stage_coordinator(
            &input_stage.plan,
            input_stage.query_id,
            input_stage.num,
            input_stage.tasks,
        );

        let mut futures = Vec::with_capacity(input_stage.tasks);
        for task_i in 0..input_stage.tasks {
            futures.push(stage_coordinator.init_bidirectional_stream(task_i));
        }
        let results = futures::future::try_join_all(futures).await?;

        let mut workers = Vec::with_capacity(input_stage.tasks);
        for (task_i, (url, worker_tx, worker_rx_stream)) in results.into_iter().enumerate() {
            workers.push(url);
            load_info_rxs.push({
                let rx = stage_coordinator.worker_to_coordinator_task(task_i, worker_rx_stream);
                UnboundedReceiverStream::new(rx)
            });
            let _ = worker_tx.send(CoordinatorToWorkerMsg::KickOffSampling);
            stage_coordinator.coordinator_to_worker_task(task_i, worker_tx)?;
        }
        stage_coordinator.seal_dynamic_filter_stage()?;

        let mut runtime_stats = RuntimeStatistics::default();

        if nb_type != TypeId::of::<NetworkCoalesceExec>() {
            runtime_stats.start_sampling(
                futures::stream::select_all(load_info_rxs),
                SamplingTopology {
                    n_cols: input_stage.plan.schema().fields.len(),
                    partition_count: match find_sampler(&input_stage.plan) {
                        Some(sampler) => sampler.properties().partitioning.partition_count(),
                        None => return plan_err!("Could not find recently inserted sampler"),
                    },
                    task_count: input_stage.tasks,
                },
                estimated_driver_path_leaf_rows(&input_stage.plan),
                nb_ctx.d_cfg.dynamic_bytes_ready_sample_percentage,
                metrics.clone(),
            )?
        };

        // Capture the output partitioning of the (rescaled, sampler-wrapped) input plan
        // before it's moved: the returned stage is remote and carries no plan to read it
        // back from.
        let input_properties = Arc::clone(input_stage.plan.properties());
        self.plans_for_viz
            .insert(input_stage.num, input_stage.plan, metrics);
        Ok(NetworkBoundaryBuilderResult {
            consumer_task_count: match nb_type == TypeId::of::<NetworkCoalesceExec>() {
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
                query_id: input_stage.query_id,
                num: input_stage.num,
                workers,
                runtime_stats: Arc::new(runtime_stats),
            }),
            input_properties,
            global_range_properties,
        })
    }
}

/// Reconstructs the plan dynamically as stages get transitioned to Remote and get sent to the
/// respective workers.
///
/// As the [prepare_dynamic_plan] function recurses and progressively sends the plan to workers, the
/// original plan gets modified, and subplans belong to the different [Stage]s get lost as they get
/// transitioned to [Stage::Remote].
///
/// This struct is in charge of tracking the [prepare_dynamic_plan] process and storing the final
/// version of all the subplans so that it can be reconstructed into a fully blown plan for
/// visualization purposes.
#[derive(Default)]
struct PlanReconstructor {
    stage_map: DashMap<usize, (Arc<dyn ExecutionPlan>, ExecutionPlanMetricsSet)>,
}

impl PlanReconstructor {
    fn insert(
        &self,
        stage: usize,
        plan: Arc<dyn ExecutionPlan>,
        metrics_set: ExecutionPlanMetricsSet,
    ) {
        self.stage_map.insert(stage, (plan, metrics_set));
    }

    fn reconstruct(&self, head_stage: &Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let head_stage = Arc::clone(head_stage);
        let reconstructed = head_stage.transform_down_with_task_count(1, |plan, tc| {
            let Some(nb) = plan.as_network_boundary() else {
                return Ok(Transformed::no(plan));
            };
            let input_stage = nb.input_stage();
            let Some((_, entry)) = self.stage_map.remove(&input_stage.num()) else {
                return exec_err!(
                    "Failed to retrieve plan for stage {} for visualization purposes",
                    input_stage.num()
                );
            };
            let (plan_for_viz, metrics_set) = entry;

            let plan_for_viz = nb.producer_head(tc)?.insert(plan_for_viz)?;

            let nb = nb.with_input_stage(Stage::Local(LocalStage {
                query_id: input_stage.query_id(),
                num: input_stage.num(),
                plan: plan_for_viz,
                tasks: input_stage.task_count(),
                metrics_set: metrics_set.clone_inner(),
            }))?;

            Ok(Transformed::yes(nb))
        })?;
        Ok(reconstructed.data)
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
