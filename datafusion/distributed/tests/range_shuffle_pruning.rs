#[cfg(all(feature = "integration", test))]
mod tests {
    use async_trait::async_trait;
    use datafusion::arrow::datatypes::DataType;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::catalog::memory::DataSourceExec;
    use datafusion::common::Result;
    use datafusion::datasource::file_format::parquet::ParquetFormat;
    use datafusion::datasource::listing::{
        ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
    };
    use datafusion::execution::TaskContext;
    use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
    use datafusion::physical_plan::{ExecutionPlanProperties, collect};
    use datafusion::prelude::SessionContext;
    use datafusion_distributed::grpc::DefaultChannelResolver;
    use datafusion_distributed::test_utils::localhost::start_localhost_context;
    use datafusion_distributed::test_utils::parquet::RangeJoinFixture;
    use datafusion_distributed::{
        ChannelResolver, CoordinatorToWorkerMsg, DefaultSessionBuilder, DesiredTaskCountEvent,
        DesiredTaskCountEventResponse, DistributedExt, DistributedTaskContext, ExecuteTaskRequest,
        GetWorkerInfoRequest, GetWorkerInfoResponse, MappedWorkerSessionBuilderExt, RouteTaskEvent,
        RouteTaskEventResponse, RouteTaskHandler, SetPlanRequest, TaskFinishedEvent,
        TaskFinishedEventResponse, TaskOutcome, WorkerChannel, WorkerSessionBuilder,
        WorkerToCoordinatorMsg, assert_snapshot, ok_or_some_err,
    };
    use futures::stream::BoxStream;
    use http::HeaderMap;
    use std::num::NonZeroUsize;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::time::{sleep, timeout};
    use url::Url;

    #[tokio::test]
    async fn range_shuffle_prunes_disjoint_producer_tasks() -> Result<()> {
        let fixture = RangeJoinFixture::try_new()?;
        let recorder = ShuffleRpcRecorder::default();
        let (ctx, _workers, _) =
            start_localhost_context(6, recorder.worker_session_builder()).await;
        let ctx = ctx
            .with_distributed_desired_task_count_handler(|event: DesiredTaskCountEvent| {
                if !event.plan.is::<DataSourceExec>() {
                    return None;
                }
                let tasks = if event.plan.schema().index_of("d_dkey").is_ok() {
                    2usize
                } else {
                    4
                };
                Some(Ok(DesiredTaskCountEventResponse::soft(tasks)))
            })
            .with_distributed_route_task_handler(StageDisjointRouter(2))
            .with_distributed_dynamic_task_count(false)?;
        {
            let state = ctx.state_ref();
            let mut state = state.write();
            let options = state.config_mut().options_mut();
            options.execution.target_partitions = 2;
            options.optimizer.hash_join_single_partition_threshold = 0;
            options.optimizer.hash_join_single_partition_threshold_rows = 0;
            options.set(
                "datafusion.optimizer.enable_dynamic_filter_pushdown",
                "false",
            )?;
        }
        // Stage 1 (dim): t0 owns (-inf, E), t1 owns [E, +inf).
        // Stage 2 (fact): t0=[A,B], t1=[C,pad], t2=[D,pad], t3=[pad,E].
        // Disjoint pairs (t0..t2 -> s1.t1, and t3 -> s1.t0) must not be contacted.
        fixture
            .register_table(&ctx, "dim", "d_dkey", "*.parquet", &["C", "E"], vec![])
            .await?;
        fixture
            .register_table(
                &ctx,
                "fact",
                "f_dkey",
                "*.parquet",
                &["B", "C", "D", "E"],
                vec![],
            )
            .await?;

        let query = r#"
            SELECT d.d_dkey AS key, COUNT(*) AS matched_rows
            FROM dim d JOIN fact f ON d.d_dkey = f.f_dkey
            GROUP BY d.d_dkey
            ORDER BY key
        "#;
        let plan = ctx.sql(query).await?.create_physical_plan().await?;
        let actual = timeout(
            Duration::from_secs(30),
            collect(Arc::clone(&plan), ctx.task_ctx()),
        )
        .await
        .expect("pruned range join should finish")?;
        let actual = pretty_format_batches(&actual)?;
        assert_snapshot!(actual, @"
        +-----+--------------+
        | key | matched_rows |
        +-----+--------------+
        | A   | 42           |
        | B   | 42           |
        | C   | 42           |
        | D   | 18           |
        | E   | 42           |
        +-----+--------------+
        ");

        assert_snapshot!(recorder.stage_rpcs(1), @"
        consumer t0 -> stage 1 t0 partitions=[0, 2)
        consumer t1 -> stage 1 t0 partitions=[2, 3)
        consumer t2 -> stage 1 t0 partitions=[3, 4)
        consumer t3 -> stage 1 t1 partitions=[0, 1)
        ");
        let outcomes = recorder.wait_for_outcomes(6).await;
        assert_snapshot!(outcomes, @"
        stage 1 t0: Succeeded (Range([d_dkey@0 ASC NULLS LAST], [(B), (C), (D)], 4))
        stage 1 t1: Succeeded (Range([d_dkey@0 ASC NULLS LAST], [], 1))
        stage 2 t0: Succeeded (Range([key@0 ASC NULLS LAST], [(B)], 2))
        stage 2 t1: Succeeded (Range([key@0 ASC NULLS LAST], [(D)], 2))
        stage 2 t2: Succeeded (Range([key@0 ASC NULLS LAST], [(E)], 2))
        stage 2 t3: Succeeded (Range([key@0 ASC NULLS LAST], [(E)], 2))
        ");
        Ok(())
    }

    #[tokio::test]
    async fn adaptive_range_shuffle_prunes_partial_overlap_and_drains_empty_producer() -> Result<()>
    {
        let fixture = RangeJoinFixture::try_new()?;
        let recorder = ShuffleRpcRecorder::default();
        let (ctx, _workers, _) =
            start_localhost_context(6, recorder.worker_session_builder()).await;
        let ctx = ctx
            .with_distributed_desired_task_count_handler(|event: DesiredTaskCountEvent| {
                if !event.plan.is::<DataSourceExec>() {
                    return None;
                }
                // Four dim tasks on three ranges leave Stage 1 task 3 empty.
                let tasks = if event.plan.schema().index_of("d_dkey").is_ok() {
                    4usize
                } else {
                    2
                };
                Some(Ok(DesiredTaskCountEventResponse::exact(
                    NonZeroUsize::new(tasks).unwrap(),
                    tasks,
                )))
            })
            .with_distributed_route_task_handler(StageDisjointRouter(4))
            .with_distributed_dynamic_task_count(true)?
            .with_distributed_dynamic_bytes_per_partition(1)?;
        {
            let state = ctx.state_ref();
            let mut state = state.write();
            let options = state.config_mut().options_mut();
            options.execution.target_partitions = 2;
            options.optimizer.hash_join_single_partition_threshold = 0;
            options.optimizer.hash_join_single_partition_threshold_rows = 0;
            options.set(
                "datafusion.optimizer.enable_dynamic_filter_pushdown",
                "true",
            )?;
        }
        // Stage 1 (dim): t0=(-inf, C), t1=[C, E), t2=[E, +inf), t3=empty.
        // Stage 2 (fact): t0=(-inf, D), t1=[D, +inf).
        // t0 overlaps s1.t0, s1.t1 and drains empty s1.t3 (skipping s1.t2).
        // t1 overlaps s1.t1, s1.t2 (skipping s1.t0 and s1.t3).
        fixture
            .register_table(&ctx, "dim", "d_dkey", "*0.parquet", &["C", "E"], vec![])
            .await?;
        fixture
            .register_table(&ctx, "fact", "f_dkey", "*0.parquet", &["D"], vec![])
            .await?;

        let query = r#"
            SELECT d.d_dkey AS key, COUNT(*) AS matched_rows, MAX(f.value) AS max_value
            FROM dim d JOIN fact f ON d.d_dkey = f.f_dkey
            GROUP BY d.d_dkey
            ORDER BY key
        "#;
        let plan = ctx.sql(query).await?.create_physical_plan().await?;
        let actual = timeout(
            Duration::from_secs(30),
            collect(Arc::clone(&plan), ctx.task_ctx()),
        )
        .await
        .expect("adaptive pruned range join should finish")?;
        let actual = pretty_format_batches(&actual)?;
        assert_snapshot!(actual, @"
        +-----+--------------+-----------+
        | key | matched_rows | max_value |
        +-----+--------------+-----------+
        | A   | 7            | 150.0     |
        | B   | 7            | 120.0     |
        | C   | 7            | 380.2     |
        | D   | 3            | 72.1      |
        | E   | 7            | 150.0     |
        +-----+--------------+-----------+
        ");

        assert_snapshot!(recorder.stage_rpcs(1), @"
        consumer t0 -> stage 1 t0 partitions=[0, 1)
        consumer t0 -> stage 1 t1 partitions=[0, 1)
        consumer t0 -> stage 1 t3 partitions=[0, 1)
        consumer t1 -> stage 1 t1 partitions=[1, 2)
        consumer t1 -> stage 1 t2 partitions=[0, 1)
        ");
        let outcomes = recorder.wait_for_outcomes(6).await;
        assert_snapshot!(outcomes, @"
        stage 1 t0: Succeeded (Range([d_dkey@0 ASC NULLS LAST], [], 1))
        stage 1 t1: Succeeded (Range([d_dkey@0 ASC NULLS LAST], [(D)], 2))
        stage 1 t2: Succeeded (Range([d_dkey@0 ASC NULLS LAST], [], 1))
        stage 1 t3: Succeeded (Range([d_dkey@0 ASC NULLS LAST], [], 1))
        stage 2 t0: Succeeded (Range([key@0 ASC NULLS LAST], [], 1))
        stage 2 t1: Succeeded (Range([key@0 ASC NULLS LAST], [], 1))
        ");
        Ok(())
    }

    #[tokio::test]
    async fn non_range_producer_input_keeps_all_to_all_shuffle() -> Result<()> {
        let fixture = RangeJoinFixture::try_new()?;
        let recorder = ShuffleRpcRecorder::default();
        let (ctx, _workers, _) =
            start_localhost_context(6, recorder.worker_session_builder()).await;
        let ctx = ctx
            .with_distributed_desired_task_count_handler(|event: DesiredTaskCountEvent| {
                if !event.plan.is::<DataSourceExec>() {
                    return None;
                }
                let tasks = if event.plan.schema().index_of("d_dkey").is_ok() {
                    2usize
                } else {
                    4
                };
                Some(Ok(DesiredTaskCountEventResponse::soft(tasks)))
            })
            .with_distributed_route_task_handler(StageDisjointRouter(2))
            .with_distributed_dynamic_task_count(false)?;
        {
            let state = ctx.state_ref();
            let mut state = state.write();
            let options = state.config_mut().options_mut();
            options.execution.target_partitions = 2;
            options.optimizer.hash_join_single_partition_threshold = 0;
            options.optimizer.hash_join_single_partition_threshold_rows = 0;
            options.set(
                "datafusion.optimizer.enable_dynamic_filter_pushdown",
                "false",
            )?;
        }
        // dim declares no output range partitioning, so every Stage 2 task must still
        // fetch from both Stage 1 tasks.
        register_unpartitioned_dim(&fixture, &ctx).await?;
        fixture
            .register_table(
                &ctx,
                "fact",
                "f_dkey",
                "*.parquet",
                &["B", "C", "D", "E"],
                vec![],
            )
            .await?;

        let query = r#"
            SELECT d.d_dkey AS key, COUNT(*) AS matched_rows
            FROM dim d JOIN fact f ON d.d_dkey = f.f_dkey
            GROUP BY d.d_dkey
            ORDER BY key
        "#;
        let plan = ctx.sql(query).await?.create_physical_plan().await?;
        let actual = timeout(
            Duration::from_secs(30),
            collect(Arc::clone(&plan), ctx.task_ctx()),
        )
        .await
        .expect("unpruned range join should finish")?;
        let actual = pretty_format_batches(&actual)?;
        assert_snapshot!(actual, @"
        +-----+--------------+
        | key | matched_rows |
        +-----+--------------+
        | A   | 42           |
        | B   | 42           |
        | C   | 42           |
        | D   | 18           |
        | E   | 42           |
        +-----+--------------+
        ");

        assert_snapshot!(recorder.stage_rpcs(1), @"
        consumer t0 -> stage 1 t0 partitions=[0, 2)
        consumer t0 -> stage 1 t1 partitions=[0, 2)
        consumer t1 -> stage 1 t0 partitions=[2, 3)
        consumer t1 -> stage 1 t1 partitions=[2, 3)
        consumer t2 -> stage 1 t0 partitions=[3, 4)
        consumer t2 -> stage 1 t1 partitions=[3, 4)
        consumer t3 -> stage 1 t0 partitions=[4, 5)
        consumer t3 -> stage 1 t1 partitions=[4, 5)
        ");
        Ok(())
    }

    /// Places Stage 1 and Stage 2 on disjoint worker URLs so every worker-to-worker
    /// shuffle request traverses the channel resolver rather than a local short-circuit.
    struct StageDisjointRouter(usize);

    #[async_trait]
    impl RouteTaskHandler for StageDisjointRouter {
        async fn handle(&self, ev: RouteTaskEvent<'_>) -> Option<Result<RouteTaskEventResponse>> {
            let urls = ok_or_some_err!(ev.worker_resolver.get_urls());
            let offset = if ev.task_key.stage_id == 1 { 0 } else { self.0 };
            let url = urls.get(offset + ev.task_key.task_number)?.clone();
            Some(ev.dialer.dial(url).await)
        }
    }

    async fn register_unpartitioned_dim(
        fixture: &RangeJoinFixture,
        ctx: &SessionContext,
    ) -> Result<()> {
        let options = ListingOptions::new(Arc::new(ParquetFormat::default()))
            .with_table_partition_cols(vec![("d_dkey".to_string(), DataType::Utf8)]);
        let config = ListingTableConfig::new(ListingTableUrl::parse(
            fixture.table_url("dim", "*.parquet"),
        )?)
        .with_listing_options(options)
        .infer_schema(&ctx.state())
        .await?;
        ctx.register_table("dim", Arc::new(ListingTable::try_new(config)?))?;
        Ok(())
    }

    #[derive(Clone, Default)]
    struct ShuffleRpcRecorder {
        rpcs: Arc<Mutex<Vec<(usize, String)>>>,
        outcomes: Arc<Mutex<Vec<String>>>,
    }

    impl ShuffleRpcRecorder {
        fn worker_session_builder(&self) -> impl WorkerSessionBuilder + Clone + use<> {
            let resolver = RecordingChannelResolver {
                inner: DefaultChannelResolver::default(),
                rpcs: Arc::clone(&self.rpcs),
            };
            let outcomes = Arc::clone(&self.outcomes);
            DefaultSessionBuilder.map(move |builder| {
                let resolver = resolver.clone();
                let outcomes = Arc::clone(&outcomes);
                Ok(builder
                    .with_distributed_channel_resolver(resolver)
                    .with_distributed_task_finished_handler(move |ev: TaskFinishedEvent<'_>| {
                        let outcome = match ev.outcome {
                            TaskOutcome::Succeeded => "Succeeded".to_string(),
                            TaskOutcome::Failed(err) => format!("Failed: {err}"),
                            TaskOutcome::Incomplete => "Incomplete".to_string(),
                            other => format!("{other:?}"),
                        };
                        outcomes.lock().unwrap().push(format!(
                            "stage {} t{}: {outcome} ({})",
                            ev.task_key.stage_id,
                            ev.task_key.task_number,
                            ev.plan.output_partitioning(),
                        ));
                        Ok(TaskFinishedEventResponse::new(MetricsSet::new()))
                    })
                    .build())
            })
        }

        fn stage_rpcs(&self, stage_id: usize) -> String {
            let mut lines = self
                .rpcs
                .lock()
                .unwrap()
                .iter()
                .filter(|(stage, _)| *stage == stage_id)
                .map(|(_, line)| line.clone())
                .collect::<Vec<_>>();
            lines.sort();
            lines.join("\n")
        }

        async fn wait_for_outcomes(&self, expected: usize) -> String {
            timeout(Duration::from_secs(10), async {
                while self.outcomes.lock().unwrap().len() < expected {
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("timed out waiting for TaskFinishedHandler events");
            let mut lines = self.outcomes.lock().unwrap().clone();
            lines.sort();
            lines.join("\n")
        }
    }

    #[derive(Clone)]
    struct RecordingChannelResolver {
        inner: DefaultChannelResolver,
        rpcs: Arc<Mutex<Vec<(usize, String)>>>,
    }

    #[async_trait]
    impl ChannelResolver for RecordingChannelResolver {
        async fn get_worker_client_for_url(&self, url: &Url) -> Result<Box<dyn WorkerChannel>> {
            let inner = self.inner.get_worker_client_for_url(url).await?;
            Ok(Box::new(RecordingWorkerChannel {
                inner,
                rpcs: Arc::clone(&self.rpcs),
            }))
        }
    }

    struct RecordingWorkerChannel {
        inner: Box<dyn WorkerChannel>,
        rpcs: Arc<Mutex<Vec<(usize, String)>>>,
    }

    #[async_trait]
    impl WorkerChannel for RecordingWorkerChannel {
        async fn coordinator_channel(
            &mut self,
            headers: HeaderMap,
            set_plan_request: SetPlanRequest,
            c2w_stream: BoxStream<'static, CoordinatorToWorkerMsg>,
            metrics: ExecutionPlanMetricsSet,
            task_ctx: &Arc<TaskContext>,
        ) -> Result<BoxStream<'static, Result<WorkerToCoordinatorMsg>>> {
            self.inner
                .coordinator_channel(headers, set_plan_request, c2w_stream, metrics, task_ctx)
                .await
        }

        async fn execute_task(
            &mut self,
            headers: HeaderMap,
            request: ExecuteTaskRequest,
            metrics: ExecutionPlanMetricsSet,
            task_ctx: &Arc<TaskContext>,
        ) -> Result<Vec<BoxStream<'static, Result<RecordBatch>>>> {
            let consumer_task = DistributedTaskContext::from_ctx(task_ctx).task_index;
            self.rpcs.lock().unwrap().push((
                request.task_key.stage_id,
                format!(
                    "consumer t{consumer_task} -> stage {} t{} partitions=[{}, {})",
                    request.task_key.stage_id,
                    request.task_key.task_number,
                    request.target_partition_start,
                    request.target_partition_end,
                ),
            ));
            self.inner
                .execute_task(headers, request, metrics, task_ctx)
                .await
        }

        async fn get_worker_info(
            &mut self,
            request: GetWorkerInfoRequest,
        ) -> Result<GetWorkerInfoResponse> {
            self.inner.get_worker_info(request).await
        }
    }
}
