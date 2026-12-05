use crate::distributed_planner::fragmenter::annotation_hash_map::AnnotationHashMap;
use crate::{NetworkBoundary, Stage, TaskCountAnnotation};
use async_trait::async_trait;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, SharedResult, Statistics, exec_datafusion_err};
use datafusion::common::{exec_err, plan_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, StatisticsArgs, StatisticsContext,
};
use datafusion::prelude::SessionConfig;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use std::any::TypeId;
use std::fmt::Formatter;
use std::sync::Arc;
use uuid::Uuid;

/// Placeholder for a network boundary whose input stage is still being built by a
/// [NetworkBoundaryBuilder]. Like a network boundary with a remote stage, it exposes no children:
/// its plan already belongs to a stage, so nothing outside it should rewrite it.
#[derive(Debug)]
pub struct PendingNetworkBoundaryExec {
    stage_id: usize,
    nb_type: TypeId,
    plan: Arc<dyn ExecutionPlan>,

    result: Shared<BoxFuture<'static, SharedResult<NetworkBoundaryBuilderResult>>>,
    _task: Option<Arc<SpawnedTask<()>>>,
}

pub(crate) struct PendingNetworkBoundaryContext {
    pub(crate) query_id: Uuid,
    pub(crate) stage_id: usize,
    pub(crate) propagated_task_count: TaskCountAnnotation,
    pub(crate) plan: Arc<dyn ExecutionPlan>,
    pub(crate) nb_type: TypeId,
    pub(crate) session_config: SessionConfig,
}

impl PendingNetworkBoundaryExec {
    /// Starts building the stage. Builders that don't need to wait on anything, like the
    /// cardinality-based one used for static planning, complete on their first poll, and their
    /// result is returned right away so the stage is delimited within the same walk, without
    /// spawning a task or waiting for another pass.
    pub(crate) fn new(
        nb_builder: Arc<dyn NetworkBoundaryBuilder + Send + Sync>,
        ctx: PendingNetworkBoundaryContext,
    ) -> PendingNetworkBoundaryExec {
        let stage_id = ctx.stage_id;
        let nb_type = ctx.nb_type;
        let plan = Arc::clone(&ctx.plan);

        let mut future = async move { nb_builder.build(ctx).await }.boxed();

        if let Some(nb_result) = (&mut future).now_or_never() {
            Self {
                stage_id,
                nb_type,
                plan,
                result: async move { nb_result.map_err(Arc::new) }.boxed().shared(),
                _task: None,
            }
        } else {
            let (tx, rx) = tokio::sync::oneshot::channel();
            Self {
                stage_id,
                nb_type,
                plan,
                result: async move {
                    let Ok(recv) = rx.await else {
                        // The sender is only dropped without sending if the task building the
                        // stage panicked or was aborted before finishing.
                        return Err(Arc::new(exec_datafusion_err!(
                            "The task building stage {stage_id} stopped before finishing, either because it panicked or because it was aborted"
                        )));
                    };
                    recv
                }
                .boxed()
                .shared(),
                _task: Some(Arc::new(SpawnedTask::spawn(async move {
                    // TODO: what about cancellation.
                    let nb_result = future.await;
                    let _ = tx.send(nb_result.map_err(Arc::new));
                }))),
            }
        }
    }

    pub(crate) fn wait(&self) -> impl Future<Output = ()> + Send + 'static {
        let result = self.result.clone();
        async move {
            let _ = result.await;
        }
    }

    pub(crate) fn ready(&self) -> Option<Result<NetworkBoundaryBuilderResult>> {
        let result = self.result.clone().now_or_never()?;
        Some(result.map_err(DataFusionError::Shared))
    }

    pub(crate) fn is<T: NetworkBoundary>(&self) -> bool {
        self.nb_type == TypeId::of::<T>()
    }
}

impl DisplayAs for PendingNetworkBoundaryExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "PendingNetworkBoundaryExec: stage_id={} type={:?}",
            self.stage_id, self.nb_type
        )
    }
}

impl ExecutionPlan for PendingNetworkBoundaryExec {
    fn name(&self) -> &str {
        "PendingNetworkBoundaryExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.plan.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return plan_err!("PendingNetworkBoundaryExec cannot accept children");
        }
        Ok(self)
    }

    fn execute(&self, _: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        exec_err!("PendingNetworkBoundaryExec is not executable")
    }

    fn statistics_from_inputs(
        &self,
        _: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        StatisticsContext::new().compute(self.plan.as_ref(), args)
    }
}

/// Result returned by [NetworkBoundaryBuilder] implementations for a stage delimited by
/// [fragmentation_loop](fn@super::fragmentation_loop).
#[derive(Clone)]
pub(crate) struct NetworkBoundaryBuilderResult {
    /// The starting [TaskCountAnnotation] the [crate::NetworkBoundary] will be annotated with.
    /// This is just a starting point, and it might need to be reconciled with the task count
    /// annotations from other nodes.
    pub(crate) consumer_task_count: TaskCountAnnotation,
    /// Task count annotations for all the plans present in the provided `input_stage`. This is
    /// typically the result of task count propagation.
    pub(crate) annotations: AnnotationHashMap<TaskCountAnnotation>,
    /// The input [Stage] that will be attached to the [crate::NetworkBoundary] belonging to the
    /// stage above.
    pub(crate) input_stage: Stage,
    /// Properties (most importantly, the output partitioning) of the input stage as it will
    /// actually execute. This information might not be present in the `input_stage` field, as it
    /// might be in [Stage::Remote] state because it was already sent for execution.
    pub(crate) input_properties: Arc<PlanProperties>,
}

/// Builds a stage delimited by [fragmentation_loop](fn@super::fragmentation_loop): seals the task
/// count of every node in it, and picks the starting task count of the stage that reads from it.
/// The cardinality-based builder does it right away from the plan alone, the dynamic one first
/// sends the stage to workers and samples its output.
#[async_trait]
pub(crate) trait NetworkBoundaryBuilder {
    async fn build(
        &self,
        ctx: PendingNetworkBoundaryContext,
    ) -> Result<NetworkBoundaryBuilderResult>;
}
