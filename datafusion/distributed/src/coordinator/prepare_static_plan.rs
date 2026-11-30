use crate::common::TreeNodeExt;
use crate::coordinator::distributed::PreparedPlan;
use crate::coordinator::query_coordinator::QueryCoordinator;
use crate::stage::RemoteStage;
use crate::{NetworkBoundaryExt, RuntimeStatistics, Stage};
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Result, exec_err};
use datafusion::physical_plan::ExecutionPlan;
use std::sync::Arc;

/// Prepares the distributed plan for execution, which implies:
/// 1. Perform some worker URL assignation, choosing either:
///    - The workers selected by the user's [crate::RouteTaskHandler].
///    - Randomly otherwise
/// 2. Sending the sliced subplans to the assigned URLs. For each URL assigned to a task, a
///    network call feeding the subplan is necessary.
/// 3. In each network boundary, set the input plan to `None`. That way, network boundaries
///    become nodes without children and traversing them will not go further down in.
/// 4. Spawn a background task per worker that waits for the worker to finish and collects
///    its metrics into [DistributedExec::task_metrics] via the coordinator channel.
pub(super) async fn prepare_static_plan(
    query_coordinator: &QueryCoordinator,
    base_plan: &Arc<dyn ExecutionPlan>,
) -> Result<PreparedPlan> {
    let prepared = Arc::clone(base_plan).transform_up_async(async |plan| {
        // The following logic is just applied on network boundaries.
        let Some(nb) = plan.as_network_boundary() else {
            return Ok(Transformed::no(plan));
        };

        let stage = nb.input_stage();
        let Some(stage_plan) = stage.local_plan() else {
            return exec_err!("Input stage from network boundary was not in Local state");
        };
        let mut stage_coordinator = query_coordinator.stage_coordinator(
            stage_plan,
            stage.query_id(),
            stage.num(),
            stage.task_count(),
        );
        let mut futures = Vec::with_capacity(stage.task_count());
        for task_i in 0..stage.task_count() {
            futures.push(stage_coordinator.init_bidirectional_stream(task_i));
        }
        let results = futures::future::try_join_all(futures).await?;

        let mut workers = Vec::with_capacity(stage.task_count());
        for (task_i, (url, worker_tx, worker_stream)) in results.into_iter().enumerate() {
            workers.push(url);
            stage_coordinator.worker_to_coordinator_task(task_i, worker_stream);
            stage_coordinator.coordinator_to_worker_task(task_i, worker_tx)?;
        }
        stage_coordinator.seal_dynamic_filter_stage()?;
        Ok(Transformed::yes(nb.with_input_stage(Stage::Remote(
            RemoteStage {
                query_id: stage.query_id(),
                num: stage.num(),
                workers,
                runtime_stats: Arc::new(RuntimeStatistics::default()),
                snapshot: Some(Arc::clone(stage_plan)),
            },
        ))?))
    });
    Ok(PreparedPlan {
        head_stage: prepared.await?.data,
        // If the plan was statically planned, the base plan is the same one that will be used for
        // visualization.
        plan_for_viz: Arc::clone(base_plan),
    })
}
