#[cfg(all(feature = "integration", test))]
mod tests {
    use async_trait::async_trait;
    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
    use datafusion::common::{assert_contains, exec_err};
    use datafusion::error::DataFusionError;
    use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
    use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
    use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
        execute_stream,
    };
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion_distributed::test_utils::localhost::start_localhost_context;
    use datafusion_distributed::test_utils::mock_exec::MockExec;
    use datafusion_distributed::test_utils::parquet::register_parquet_tables;
    use datafusion_distributed::test_utils::routing::UrlEmitterRouteTaskHandler;
    use datafusion_distributed::{
        DefaultSessionBuilder, DistributedConfig, DistributedExec, DistributedExt, RouteTaskEvent,
        RouteTaskEventResponse, RouteTaskHandler, WorkerQueryContext, ok_or_some_err,
    };
    use datafusion_proto::physical_plan::{
        PhysicalExtensionCodec, PhysicalProtoConverterExtension,
    };
    use datafusion_proto::protobuf::proto_error;
    use futures::{FutureExt, StreamExt, TryStreamExt, stream};
    use prost::Message;
    use std::error::Error;
    use std::fmt::Formatter;
    use std::future::pending;
    use std::sync::Arc;
    use std::time::Duration;
    use test_case::test_case;
    use tokio::sync::Notify;
    use tokio::time::timeout;
    use url::Url;

    #[tokio::test]
    async fn test_error_propagation() -> Result<(), Box<dyn Error>> {
        async fn build_state(ctx: WorkerQueryContext) -> Result<SessionState, DataFusionError> {
            Ok(ctx
                .builder
                .with_distributed_user_codec(ErrorThrowingExecCodec)
                .build())
        }

        let (mut ctx, _guard, _) = start_localhost_context(3, build_state).await;
        ctx.set_distributed_user_codec(ErrorThrowingExecCodec);

        let query = r#"SELECT "MinTemp" FROM weather WHERE "MinTemp" > 20.0"#;

        register_parquet_tables(&ctx).await?;
        let df = ctx.sql(query).await?;
        let plan = df.create_physical_plan().await?;

        // Wrap leaf nodes with ErrorThrowingExec to test error propagation
        let transformed = plan.transform_up(|plan| {
            if plan.children().is_empty() {
                return Ok(Transformed::yes(Arc::new(ErrorThrowingExec::new(
                    plan,
                    "something failed",
                ))));
            }
            Ok(Transformed::no(plan))
        })?;
        let plan = transformed.data;

        let stream = execute_stream(plan, ctx.task_ctx())?;

        let Err(err) = stream.try_collect::<Vec<_>>().await else {
            panic!("Should have failed")
        };
        assert_eq!(
            DataFusionError::Execution("something failed".to_string()).to_string(),
            err.to_string()
        );

        Ok(())
    }

    #[test_case(false; "static_planner")]
    #[test_case(true; "adaptive_planner")]
    #[tokio::test]
    async fn worker_channel_error_fails_query(adaptive: bool) -> Result<(), Box<dyn Error>> {
        let (ctx, _guard, _) = start_localhost_context(2, DefaultSessionBuilder).await;
        let ctx = ctx
            .with_distributed_dynamic_task_count(adaptive)?
            .with_distributed_route_task_handler(FailingWorkerChannel);
        register_parquet_tables(&ctx).await?;
        let query = ctx
            .sql(r#"SELECT "MinTemp" FROM weather WHERE "MinTemp" > 20.0"#)
            .await?;
        let error = timeout(Duration::from_secs(5), query.collect())
            .await?
            .expect_err("worker channel error must fail the query");
        assert_contains!(error.to_string(), "injected worker channel error");
        Ok(())
    }

    /// Task 0 of every stage fails to route while the remaining tasks never get routed. The
    /// query must fail with the routing error instead of waiting for the pending tasks.
    #[test_case(false; "static_planner")]
    #[test_case(true; "adaptive_planner")]
    #[tokio::test]
    async fn routing_error_fails_query_despite_pending_routes(
        adaptive: bool,
    ) -> Result<(), Box<dyn Error>> {
        let (ctx, _guard, _) = start_localhost_context(2, DefaultSessionBuilder).await;
        let ctx = ctx
            .with_distributed_dynamic_task_count(adaptive)?
            .with_distributed_route_task_handler(FirstTaskFailsOthersPend);
        register_parquet_tables(&ctx).await?;
        let query = ctx
            .sql(r#"SELECT "MinTemp" FROM weather WHERE "MinTemp" > 20.0"#)
            .await?;
        let error = timeout(Duration::from_secs(5), query.collect())
            .await?
            .expect_err("routing error must fail the query");
        assert_contains!(error.to_string(), "injected routing error");
        Ok(())
    }

    /// Every task is routed without dialing its worker, so the coordinator->worker channel is
    /// never created. The query must fail with that setup error rather than reporting the task
    /// as never assigned to a worker.
    #[test_case(false; "static_planner")]
    #[test_case(true; "adaptive_planner")]
    #[tokio::test]
    async fn routing_without_dialing_fails_query_with_setup_error(
        adaptive: bool,
    ) -> Result<(), Box<dyn Error>> {
        let (ctx, _guard, _) = start_localhost_context(2, DefaultSessionBuilder).await;
        let ctx = ctx
            .with_distributed_dynamic_task_count(adaptive)?
            .with_distributed_route_task_handler(RespondsWithoutDialing);
        register_parquet_tables(&ctx).await?;
        let query = ctx
            .sql(r#"SELECT "MinTemp" FROM weather WHERE "MinTemp" > 20.0"#)
            .await?;
        let error = timeout(Duration::from_secs(5), query.collect())
            .await?
            .expect_err("setup error must fail the query");
        assert_contains!(
            error.to_string(),
            "No coordinator->worker channel was created"
        );
        Ok(())
    }

    /// The head stage yields one row and then fails. The output is read only once
    /// the head stage has yielded the failure, so the row is already waiting in
    /// `DistributedExec`'s output channel. A pending first read makes the next read
    /// check the forwarding task's result before that channel: the case in which a
    /// failure returned from the task overtook the row.
    ///
    /// `DistributedExec` wraps a `MockExec` head stage rather than a planned query, so
    /// that the test controls when the head stage fails relative to the reads.
    #[tokio::test]
    async fn head_stage_error_follows_buffered_row() -> Result<(), Box<dyn Error>> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let row = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )?;
        let failed = Arc::new(Notify::new());
        let head = MockExec::new(vec![Ok(row), exec_err!("late failure")], schema)
            .with_use_task(false)
            .with_error_notify(Arc::clone(&failed));
        let config =
            SessionConfig::new().with_distributed_option_extension(DistributedConfig::default());
        let task_ctx = SessionContext::new_with_config(config).task_ctx();
        let mut output = DistributedExec::new(Arc::new(head)).execute(0, task_ctx)?;

        assert!(output.next().now_or_never().is_none());
        failed.notified().await;

        let first = output.next().await.expect("the row")?;
        assert_eq!(first.num_rows(), 1);
        let failure = output.next().await.expect("the failure").unwrap_err();
        assert_contains!(failure.to_string(), "late failure");
        Ok(())
    }

    struct FailingWorkerChannel;

    #[async_trait]
    impl RouteTaskHandler for FailingWorkerChannel {
        async fn handle(
            &self,
            event: RouteTaskEvent<'_>,
        ) -> Option<Result<RouteTaskEventResponse, DataFusionError>> {
            let mut response = ok_or_some_err!(UrlEmitterRouteTaskHandler.handle(event).await?);
            response.worker_to_coordinator_stream =
                stream::once(async { exec_err!("injected worker channel error") })
                    .chain(response.worker_to_coordinator_stream)
                    .boxed();
            Some(Ok(response))
        }
    }

    struct RespondsWithoutDialing;

    #[async_trait]
    impl RouteTaskHandler for RespondsWithoutDialing {
        async fn handle(
            &self,
            _event: RouteTaskEvent<'_>,
        ) -> Option<Result<RouteTaskEventResponse, DataFusionError>> {
            Some(Ok(RouteTaskEventResponse {
                url: Url::parse("http://localhost:1").unwrap(),
                worker_to_coordinator_stream: stream::empty().boxed(),
            }))
        }
    }

    struct FirstTaskFailsOthersPend;

    #[async_trait]
    impl RouteTaskHandler for FirstTaskFailsOthersPend {
        async fn handle(
            &self,
            event: RouteTaskEvent<'_>,
        ) -> Option<Result<RouteTaskEventResponse, DataFusionError>> {
            if event.task_key.task_number == 0 {
                return Some(exec_err!("injected routing error"));
            }
            pending().await
        }
    }

    /// A custom execution plan that wraps a child but always throws an error.
    /// This tests that errors are properly propagated in distributed execution.
    #[derive(Debug)]
    pub struct ErrorThrowingExec {
        msg: String,
        plan_properties: Arc<PlanProperties>,
        child: Arc<dyn ExecutionPlan>,
    }

    impl ErrorThrowingExec {
        fn new(child: Arc<dyn ExecutionPlan>, msg: &str) -> Self {
            let plan_properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(child.schema()),
                child.output_partitioning().clone(),
                EmissionType::Incremental,
                Boundedness::Bounded,
            ));
            Self {
                msg: msg.to_string(),
                plan_properties,
                child,
            }
        }
    }

    impl DisplayAs for ErrorThrowingExec {
        fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
            write!(f, "ErrorThrowingExec")
        }
    }

    impl ExecutionPlan for ErrorThrowingExec {
        fn name(&self) -> &str {
            "ErrorThrowingExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.plan_properties
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.child]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(
                &Arc<dyn PhysicalExpr>,
            ) -> datafusion::common::Result<TreeNodeRecursion>,
        ) -> datafusion::common::Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(ErrorThrowingExec::new(
                children[0].clone(),
                &self.msg,
            )))
        }

        fn execute(
            &self,
            _: usize,
            _: Arc<TaskContext>,
        ) -> datafusion::common::Result<SendableRecordBatchStream> {
            // Return a stream that immediately fails with the configured error message
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.schema(),
                stream::iter(vec![Err(DataFusionError::Execution(self.msg.clone()))]),
            )))
        }
    }

    #[derive(Debug)]
    struct ErrorThrowingExecCodec;

    #[derive(Clone, PartialEq, ::prost::Message)]
    struct ErrorThrowingExecProto {
        #[prost(string, tag = "1")]
        msg: String,
    }

    impl PhysicalExtensionCodec for ErrorThrowingExecCodec {
        fn try_decode(
            &self,
            buf: &[u8],
            inputs: &[Arc<dyn ExecutionPlan>],
            _ctx: &TaskContext,
            _proto_converter: &dyn PhysicalProtoConverterExtension,
        ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
            let node =
                ErrorThrowingExecProto::decode(buf).map_err(|err| proto_error(format!("{err}")))?;

            if inputs.len() != 1 {
                return Err(proto_error(format!(
                    "ErrorThrowingExec expects exactly one child, got {}",
                    inputs.len()
                )));
            }

            Ok(Arc::new(ErrorThrowingExec::new(
                inputs[0].clone(),
                &node.msg,
            )))
        }

        fn try_encode(
            &self,
            node: Arc<dyn ExecutionPlan>,
            buf: &mut Vec<u8>,
            _proto_converter: &dyn PhysicalProtoConverterExtension,
        ) -> datafusion::common::Result<()> {
            let Some(plan) = node.downcast_ref::<ErrorThrowingExec>() else {
                return Err(proto_error(format!(
                    "Expected plan to be of type ErrorThrowingExec, but was {}",
                    node.name()
                )));
            };
            ErrorThrowingExecProto {
                msg: plan.msg.clone(),
            }
            .encode(buf)
            .map_err(|err| proto_error(format!("{err}")))
        }
    }
}
