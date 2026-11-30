use crate::codec::roundtrip_pb;
use crate::common::{TreeNodeExt, now_ns, task_ctx_with_extension};
use crate::config_extension_ext::get_config_extension_propagation_headers;
use crate::coordinator::DynamicFilterRegistry;
use crate::coordinator::Store;
use crate::coordinator::dynamic_filter_registry::HEAD_TASK_KEY;
use crate::coordinator::latency_metric::LatencyMetric;
use crate::coordinator::spawner::Spawner;
use crate::dynamic_filtering::{
    discover_dynamic_filter_consumers, is_local_dynamic_filtering_enabled,
    is_remote_dynamic_filtering_enabled,
    maybe_roundtrip_plan_to_sever_in_memory_dynamic_filter_relationships,
    produced_dynamic_filter_streams,
};
use crate::events::{RouteTaskEvent, RouteTaskEventResponse, RouteTaskHandlers};
use crate::execution_plans::{ChildrenIsolatorUnionExec, DistributedLeafExec, SamplerExec};
use crate::passthrough_headers::get_passthrough_headers;
use crate::work_unit_feed::WorkUnitFeedRegistry;
use crate::work_unit_feed::{build_work_unit_batch_msg, set_work_unit_send_time};
use crate::worker_resolver::WorkerResolverExtension;
use crate::{
    CoordinatorToWorkerDialer, CoordinatorToWorkerMsg, DISTRIBUTED_DATAFUSION_TASK_ID_LABEL,
    DistributedTaskContext, DistributedWorkUnitFeedContext, LoadInfo, LocalWorkerContext,
    MaybeEncoded, NetworkBoundaryExt, SetPlanRequest, TaskCompletedDynamicFilters, TaskKey,
    TaskMetrics, WorkUnitFeedDeclaration, WorkerToCoordinatorMsg, get_distributed_channel_resolver,
};
use async_trait::async_trait;
use datafusion::common::format::MetricCategory;
use datafusion::common::instant::Instant;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{
    DataFusionError, HashSet, Result, exec_datafusion_err, internal_datafusion_err, internal_err,
};
use datafusion::execution::TaskContext;
use datafusion::physical_expr_common::metrics::{
    ExecutionPlanMetricsSet, Label, MetricBuilder, MetricValue, Time,
};
use datafusion::physical_plan::metrics::{Count, Gauge};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;
use datafusion::physical_plan::{ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions};
use datafusion::prelude::SessionConfig;
use futures::future::try_join_all;
use futures::{StreamExt, TryStreamExt};
use http::HeaderMap;
use std::sync::{Arc, LazyLock, Mutex};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::oneshot;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_util::sync::CancellationToken;
use url::Url;
use uuid::Uuid;

/// How many [crate::WorkUnitMsg] messages are allowed to be chunked synchronously together in order to
/// send fewer bigger [crate::WorkUnitMsg] batches over the wire, reducing the overhead of sending many
/// small batches. See [StreamExt::ready_chunks] docs for more details about how chunking works.
const WORK_UNIT_FEED_CHUNK_SIZE: usize = 256;

/// Manages communication between coordinator and workers for a single query.
///
/// The [QueryCoordinator]'s lifetime is scoped to a single query , and will instantiate independent
/// [StageCoordinator] scoped to each individual stage.
pub(super) struct QueryCoordinator {
    task_ctx: Arc<TaskContext>,
    metrics: ExecutionPlanMetricsSet,
    pub(super) coordinator_to_worker_metrics: CoordinatorToWorkerMetrics,
    metrics_store: Option<Arc<Store<TaskMetrics>>>,
    completed_dynamic_filter_store: Option<Arc<Store<TaskCompletedDynamicFilters>>>,
    dynamic_filter_registry: Arc<DynamicFilterRegistry>,
    pub(super) spawner: Spawner,
}

impl QueryCoordinator {
    /// Builds a new [QueryCoordinator] scoped to a query.
    pub(super) fn new(
        task_ctx: Arc<TaskContext>,
        metrics_set: &ExecutionPlanMetricsSet,
        metrics_store: Option<Arc<Store<TaskMetrics>>>,
        completed_dynamic_filter_store: Option<Arc<Store<TaskCompletedDynamicFilters>>>,
        output: &mut RecordBatchReceiverStreamBuilder,
    ) -> Self {
        let spawner = Spawner::new(output);
        Self {
            task_ctx,
            metrics: metrics_set.clone(),
            metrics_store,
            completed_dynamic_filter_store,
            dynamic_filter_registry: Arc::new(DynamicFilterRegistry::new(
                metrics_set,
                spawner.query_finished(),
            )),
            coordinator_to_worker_metrics: CoordinatorToWorkerMetrics::new(metrics_set),
            spawner,
        }
    }

    /// Builds a new [StageCoordinator] that will manage coordinator-worker connections for the given
    /// stage.
    pub(super) fn stage_coordinator<'a>(
        &'a self,
        plan: &'a Arc<dyn ExecutionPlan>,
        query_id: Uuid,
        stage_id: usize,
        task_count: usize,
    ) -> StageCoordinator<'a> {
        StageCoordinator {
            plan,
            query_id,
            stage_id,
            task_count,
            task_ctx: &self.task_ctx,
            metrics_set: &self.metrics,
            metrics: &self.coordinator_to_worker_metrics,
            metrics_store: &self.metrics_store,
            completed_dynamic_filter_store: &self.completed_dynamic_filter_store,
            dynamic_filter_registry: &self.dynamic_filter_registry,
            spawner: &self.spawner,
        }
    }

    /// Returns the [SessionConfig] for the current query.
    pub(super) fn session_config(&self) -> &SessionConfig {
        self.task_ctx.session_config()
    }

    /// Registers head-stage dynamic-filter producers and spawns coordinator-local watchers that
    /// forward their updates into [`DynamicFilterRegistry`] for remote worker consumers.
    pub(super) fn start_head_stage_dynamic_filters(
        &self,
        head_stage: &Arc<dyn ExecutionPlan>,
    ) -> Result<()> {
        if !is_remote_dynamic_filtering_enabled(self.task_ctx.session_config())? {
            return Ok(());
        }
        let remote_producer_ids = self
            .dynamic_filter_registry
            .register_head_stage(head_stage)?;
        if remote_producer_ids.is_empty() {
            return Ok(());
        }
        let mut updates = produced_dynamic_filter_streams(
            head_stage,
            &remote_producer_ids,
            self.spawner.query_finished(),
        )?;
        let dynamic_filter_registry = Arc::clone(&self.dynamic_filter_registry);
        let task_ctx = Arc::clone(&self.task_ctx);
        self.spawner.spawn(async move {
            while let Some(filter) = updates.next().await {
                dynamic_filter_registry.record_dynamic_filter_update(
                    HEAD_TASK_KEY,
                    filter,
                    &task_ctx,
                )?;
            }
            Ok(())
        });
        Ok(())
    }
}

/// Manages all the coordinator->worker and worker->coordinator comms that happen during the
/// execution of an individual Stage. As this struct is scoped per Stage, it will handle the
/// connection to N workers, where N is the number of tasks of the managed Stage.
///
/// This struct is responsible for:
/// - Building tasks that communicate a serialized plan to multiple workers for further execution.
/// - Building tasks that stream partition feeds from local [WorkUnitFeedExec] nodes to their
///   remote counterparts.
pub(super) struct StageCoordinator<'a> {
    plan: &'a Arc<dyn ExecutionPlan>,
    query_id: Uuid,
    stage_id: usize,
    task_count: usize,
    task_ctx: &'a Arc<TaskContext>,
    metrics_set: &'a ExecutionPlanMetricsSet,
    metrics: &'a CoordinatorToWorkerMetrics,
    metrics_store: &'a Option<Arc<Store<TaskMetrics>>>,
    completed_dynamic_filter_store: &'a Option<Arc<Store<TaskCompletedDynamicFilters>>>,
    dynamic_filter_registry: &'a Arc<DynamicFilterRegistry>,
    spawner: &'a Spawner,
}

pub(super) struct WorkerConnectionResult {
    pub(super) per_task_worker_locations: Vec<Url>,
    pub(super) per_task_load_info_streams: Vec<UnboundedReceiverStream<LoadInfo>>,
}

impl<'a> StageCoordinator<'a> {
    /// Initializes the connection to all the workers that will execute each task of the managed
    /// stage, returning:
    /// - The URLs of the workers to which a successful connection was established.
    /// - The incoming worker->coordinator [LoadInfo] stream for each established connection.
    pub(super) async fn connect_to_workers(&self) -> Result<WorkerConnectionResult> {
        self.register_work_unit_feed_dynamic_filters()?;

        let mut worker_url_rxs = Vec::with_capacity(self.task_count);
        let mut per_task_load_info_streams = Vec::with_capacity(self.task_count);
        for task_i in 0..self.task_count {
            let (worker_url_rx, load_info_rx) = self.init_bidirectional_stream(task_i)?;
            worker_url_rxs.push(worker_url_rx);
            per_task_load_info_streams.push(UnboundedReceiverStream::new(load_info_rx));
        }

        // Fails as soon as one task fails to route, without waiting for the other tasks.
        let stage_id = self.stage_id;
        let worker_url_futs = worker_url_rxs
            .into_iter()
            .enumerate()
            .map(|(i, rx)| async move {
                rx.await.map_err(|_| {
                    exec_datafusion_err!("No worker was assigned for task {i} of stage {stage_id}")
                })?
            });
        let per_task_worker_locations = try_join_all(worker_url_futs).await?;

        self.dynamic_filter_registry
            .seal_stage(self.stage_id, self.task_ctx)?;

        Ok(WorkerConnectionResult {
            per_task_worker_locations,
            per_task_load_info_streams,
        })
    }

    /// Registers coordinator-side dynamic-filter consumers on any [`crate::WorkUnitFeed`] nodes in
    /// this stage before task plans are serialized and sent to workers.
    ///
    /// Work-unit feeds execute on the coordinator rather than on workers, and their codecs may
    /// drop dynamic filters when converting the feed to remote mode. Registering them at stage
    /// setup ensures both same-stage and upstream remote producers stream updates back to the
    /// coordinator for these feeds.
    fn register_work_unit_feed_dynamic_filters(&self) -> Result<()> {
        let session_config = self.task_ctx.session_config();
        if !is_remote_dynamic_filtering_enabled(session_config)? {
            return Ok(());
        }
        let Some(wuf_registry) = session_config.get_extension::<WorkUnitFeedRegistry>() else {
            return Ok(());
        };
        let mut local_consumers = vec![];
        self.plan.apply(|node| {
            if node.is_network_boundary() {
                return Ok(TreeNodeRecursion::Jump);
            }
            if wuf_registry.get_work_unit_feed(node).is_some() {
                local_consumers.extend(discover_dynamic_filter_consumers(node)?);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if !local_consumers.is_empty() {
            self.dynamic_filter_registry
                .register_local_consumers(local_consumers, self.task_ctx)?;
        }
        Ok(())
    }

    /// Spawns a task that sends a plan to a specific worker and sets up the bidirectional stream.
    ///
    /// Its returns are:
    /// - A receiver for the worker URL in which the task got allocated, resolved by
    ///   [StageCoordinator::connect_to_workers]. It resolves only after the bidirectional stream
    ///   is fully set up, or with the error that prevented it.
    /// - The [LoadInfo] stream received from the worker.
    fn init_bidirectional_stream(
        &self,
        task_i: usize,
    ) -> Result<(oneshot::Receiver<Result<Url>>, UnboundedReceiver<LoadInfo>)> {
        let session_config = self.task_ctx.session_config();

        let TaskSpecializedPlan {
            plan: task_specialized_plan,
            work_unit_feed_declarations,
        } = self.task_specialized_plan(task_i)?;

        let task_key = TaskKey {
            query_id: self.query_id,
            stage_id: self.stage_id,
            task_number: task_i,
        };

        let dynamic_filter_remote_producer_ids =
            if is_remote_dynamic_filtering_enabled(session_config)? {
                self.dynamic_filter_registry
                    .register_task(&task_specialized_plan, task_key)?
            } else {
                vec![]
            };

        let mut headers = get_config_extension_propagation_headers(session_config)?;
        headers.extend(get_passthrough_headers(session_config));

        let dialer = Dialer {
            metrics: self.metrics.clone(),
            metrics_set: self.metrics_set.clone(),
            task_ctx: Arc::clone(self.task_ctx),
            query_finished: self.spawner.query_finished(),
            headers,
            set_plan_request_template: SetPlanRequest {
                task_key,
                task_count: self.task_count,
                plan: MaybeEncoded::Decoded(Arc::clone(&task_specialized_plan)),
                dynamic_filter_remote_producer_ids,
                work_unit_feed_declarations,
                target_worker_url: URL_PLACEHOLDER.clone(),
                query_start_time_ns: self.metrics.instantiation_time,
            },
            coordinator_to_worker_tx: Mutex::new(None),
        };

        // The dialer moved the copies above, so the spawned task gets its own.
        let worker_resolver = WorkerResolverExtension::from_session_config(session_config);
        let task_ctx = Arc::clone(self.task_ctx);
        let task_count = self.task_count;
        let metrics = self.metrics.clone();
        let metrics_set = self.metrics_set.clone();
        let stage_plan = Arc::clone(self.plan);
        let dynamic_filter_registry = Arc::clone(self.dynamic_filter_registry);
        let cancel = self.spawner.query_finished();
        // Only dynamic planning injects samplers, so static stages skip the kick-off message.
        let has_sampler = self
            .plan
            .exists(|p| Ok(p.downcast_ref::<SamplerExec>().is_some()))?;

        // Results to be threaded around.
        let (worker_url_tx, worker_url_rx) = oneshot::channel();
        let (load_info_tx, load_info_rx) = unbounded_channel();
        // Completes this task's report waits however the task below ends, even if it's never polled.
        let mut reports = TaskReports {
            task_key,
            metrics_store: self.metrics_store.clone(),
            completed_dynamic_filter_store: self.completed_dynamic_filter_store.clone(),
        };

        // Spawns the task that establishes the connection to the remote worker and sends message
        // to it.
        let spawner = self.spawner.clone();
        self.spawner.spawn(async move {
            // Everything that can fail is set up before the worker URL is reported, so that a
            // failure reaches `connect_to_workers` instead of racing with it.
            let establish_connection_fut = async {
                let ev = RouteTaskEvent {
                    task_ctx: &task_ctx,
                    metrics: &metrics_set,
                    worker_resolver: worker_resolver.0.as_ref(),
                    stage_plan: &stage_plan,
                    task_specialized_plan: &task_specialized_plan,
                    task_key,
                    task_count,
                    dialer: &dialer,
                };

                let start = Instant::now();
                let Some(response) = RouteTaskHandlers::handle(ev).await else {
                    return internal_err!("No RouteTaskHandler returned a response");
                };
                let response = response?;
                let coordinator_to_worker_tx = dialer.coordinator_to_worker_tx()?;
                dynamic_filter_registry.register_sender(
                    task_key,
                    coordinator_to_worker_tx.clone(),
                    &task_ctx,
                )?;

                metrics.plan_send_latency.record(&start);
                metrics.record_worker(&response.url);
                Ok((response, coordinator_to_worker_tx))
            };

            let Some(result) = cancel.run_until_cancelled(establish_connection_fut).await else {
                // Query was canceled, nothing else to do.
                return Ok(());
            };
            let (response, coordinator_to_worker_tx) = match result {
                Ok(v) => v,
                Err(err) => return Ok(_ = worker_url_tx.send(Err(err))),
            };
            let RouteTaskEventResponse {
                url,
                mut worker_to_coordinator_stream,
            } = response;

            let mut load_info_tx_opt = Some(load_info_tx);
            let dynamic_filter_registry_clone = Arc::clone(&dynamic_filter_registry);
            let task_ctx_clone = Arc::clone(&task_ctx);

            spawner.spawn_unbounded(async move {
                // Read from the worker -> coordinator stream and fail the query on error.
                while let Some(msg) = worker_to_coordinator_stream.try_next().await? {
                    match msg {
                        WorkerToCoordinatorMsg::TaskMetrics(metrics) => {
                            if let Some(store) = reports.metrics_store.take() {
                                store.insert(task_key, metrics);
                            }
                        }
                        WorkerToCoordinatorMsg::TaskCompletedDynamicFilters(filters) => {
                            if let Some(store) = reports.completed_dynamic_filter_store.take() {
                                store.insert(task_key, filters);
                            }
                        }
                        WorkerToCoordinatorMsg::ProducedDynamicFilter(filter) => {
                            dynamic_filter_registry_clone.record_dynamic_filter_update(
                                task_key,
                                *filter,
                                &task_ctx_clone,
                            )?;
                        }
                        WorkerToCoordinatorMsg::LoadInfo(info) => {
                            if let Some(tx) = &load_info_tx_opt {
                                let _ = tx.send(info);
                            }
                        }
                        WorkerToCoordinatorMsg::LoadInfoEos => {
                            let _ = load_info_tx_opt.take();
                        }
                    };
                }
                Ok::<_, DataFusionError>(())
            });

            if worker_url_tx.send(Ok(url)).is_err() {
                // Another task of this stage failed, so the query is failing too.
                return Ok(());
            }

            if has_sampler {
                let _ = coordinator_to_worker_tx.send(CoordinatorToWorkerMsg::KickOffSampling);
            }

            Self::send_work_unit_feeds(
                &task_ctx,
                task_i,
                task_count,
                &stage_plan,
                cancel,
                coordinator_to_worker_tx,
            )
            .await
        });

        Ok((worker_url_rx, load_info_rx))
    }

    /// Recurses the plan looking for all the nodes containing WorkUnitFeeds and streams all the
    /// WorkUnits for those plans into `tx` until they are exhausted. This function will block up
    /// until all WorkUnits have been fully generated and produced into `tx`.
    async fn send_work_unit_feeds(
        task_ctx: &Arc<TaskContext>,
        task_i: usize,
        task_count: usize,
        stage_plan: &Arc<dyn ExecutionPlan>,
        query_finished: CancellationToken,
        tx: UnboundedSender<CoordinatorToWorkerMsg>,
    ) -> Result<()> {
        let session_config = task_ctx.session_config();
        let wuf_registry = session_config
            .get_extension::<WorkUnitFeedRegistry>()
            .unwrap_or_default();

        struct WorkUnitEosOnDrop(UnboundedSender<CoordinatorToWorkerMsg>);
        impl Drop for WorkUnitEosOnDrop {
            fn drop(&mut self) {
                let _ = self.0.send(CoordinatorToWorkerMsg::WorkUnitEos);
            }
        }
        // Signals WorkUnitEos however this function ends, including if a feed fails to build.
        let _guard = WorkUnitEosOnDrop(tx.clone());

        let d_ctx = DistributedTaskContext {
            task_index: task_i,
            task_count,
        };
        let mut futures = vec![];
        stage_plan.apply_with_dt_ctx(d_ctx, |plan, d_ctx| {
            let Some(wuf) = wuf_registry.get_work_unit_feed(plan) else {
                return Ok(TreeNodeRecursion::Continue);
            };

            let partitions = plan.properties().partitioning.partition_count();
            let start_partition = partitions * d_ctx.task_index;
            let end_partition = start_partition + partitions;

            let dist_feed_ctx = DistributedWorkUnitFeedContext {
                fan_out_tasks: d_ctx.task_count,
            };
            let t_ctx = Arc::new(task_ctx_with_extension(task_ctx, dist_feed_ctx));

            let mut feeds = Vec::with_capacity(end_partition - start_partition);
            for (partition, feed_idx) in (start_partition..end_partition).enumerate() {
                let feed = wuf
                    .feed(feed_idx, Arc::clone(&t_ctx))?
                    .map(move |el| (partition, el));
                feeds.push(feed);
            }
            let interleaved_feed = futures::stream::select_all(feeds);
            let mut chunked_interleaved_feed =
                interleaved_feed.ready_chunks(WORK_UNIT_FEED_CHUNK_SIZE);

            let id = wuf.id();
            let tx = tx.clone();
            futures.push(Box::pin(async move {
                // At this point, the partition feed contains a stream of decoded messages,
                // so they must be encoded in order to send them over the wire.
                while let Some(chunk) = chunked_interleaved_feed.next().await {
                    if tx.send(build_work_unit_batch_msg(&id, chunk)?).is_err() {
                        break; // channel closed.
                    };
                }
                Ok::<_, DataFusionError>(())
            }));
            Ok(TreeNodeRecursion::Continue)
        })?;

        // Cancel any feeds if the query finishes or aborts.
        let fut = try_join_all(futures);
        let Some(result) = query_finished.run_until_cancelled(fut).await else {
            return Ok(());
        };
        result.map(|_| ())
    }

    /// Specializes the [Arc<dyn ExecutionPlan>] for this stage to provided task index. This implies
    /// trimming down any unnecessary information that the specific `task_i` task is not going to
    /// need, like unexecuted branches in [ChildrenIsolatorUnionExec], or unexecuted variants of
    /// [DistributedLeafExec].
    fn task_specialized_plan(&self, task_i: usize) -> Result<TaskSpecializedPlan> {
        let session_config = self.task_ctx.session_config();
        let wuf_registry = session_config
            .get_extension::<WorkUnitFeedRegistry>()
            .unwrap_or_default();
        let dynamic_filtering_enabled = is_local_dynamic_filtering_enabled(session_config);

        let mut work_unit_feed_declarations = vec![];
        let d_ctx = DistributedTaskContext {
            task_index: task_i,
            task_count: self.task_count,
        };

        let plan = Arc::clone(self.plan);
        let transformed = plan.transform_down_with_dt_ctx(d_ctx, |plan, d_ctx| {
            if let Some(wuf) = wuf_registry.get_work_unit_feed(&plan) {
                work_unit_feed_declarations.push(WorkUnitFeedDeclaration {
                    id: wuf.id(),
                    partitions: plan.properties().partitioning.partition_count(),
                });
                return Ok(Transformed::no(plan));
            };

            if let Some(ciu) = plan.downcast_ref::<ChildrenIsolatorUnionExec>() {
                let ciu = ciu.to_task_specialized(d_ctx.task_index);
                return Ok(Transformed::yes(Arc::new(ciu)));
            };

            if let Some(dle) = plan.downcast_ref::<DistributedLeafExec>() {
                let specialized = dle.to_task_specialized(d_ctx.task_index);
                return Ok(Transformed::yes(specialized));
            }

            // Rebuild each RepartitionExec so every task gets its own instance with
            // fresh partition state; sharing one across tasks causes a "partition not
            // used yet" panic when the second task tries to pull from it.
            if plan.downcast_ref::<RepartitionExec>().is_some() {
                let children = plan.children().into_iter().map(Arc::clone).collect();
                let local_repartion_exec = plan.replace_children(
                    children,
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )?;
                return Ok(Transformed::yes(local_repartion_exec));
            }
            // we are explicitly not retransforming the entire plan. if other operators cause shared state errors they will error out.
            Ok(Transformed::no(plan))
        })?;
        let plan = if dynamic_filtering_enabled {
            maybe_roundtrip_plan_to_sever_in_memory_dynamic_filter_relationships(
                Arc::clone(&transformed.data),
                self.task_ctx,
            )?
        } else {
            transformed.data
        };
        Ok(TaskSpecializedPlan {
            plan,
            work_unit_feed_declarations,
        })
    }
}

/// Completes missing report waits when the worker-to-coordinator task ends, including when it
/// fails, when routing never finishes, or when the task is dropped before its first poll.
struct TaskReports {
    task_key: TaskKey,
    metrics_store: Option<Arc<Store<TaskMetrics>>>,
    completed_dynamic_filter_store: Option<Arc<Store<TaskCompletedDynamicFilters>>>,
}

impl Drop for TaskReports {
    fn drop(&mut self) {
        if let Some(store) = self.metrics_store.take() {
            store.insert(self.task_key, TaskMetrics::default());
        }
        if let Some(store) = self.completed_dynamic_filter_store.take() {
            store.insert(self.task_key, TaskCompletedDynamicFilters::default());
        }
    }
}

struct TaskSpecializedPlan {
    plan: Arc<dyn ExecutionPlan>,
    work_unit_feed_declarations: Vec<WorkUnitFeedDeclaration>,
}

type LazyTime = LazyLock<Time, Box<dyn FnOnce() -> Time + Send>>;

/// Metrics that measure network details about communications between [DistributedExec] and a worker.
#[derive(Clone)]
pub(super) struct CoordinatorToWorkerMetrics {
    pub(super) local_coordinator_channels: Count,
    pub(super) remote_coordinator_channels: Count,
    pub(super) plan_send_latency: Arc<LatencyMetric>,
    pub(super) remainder_replanning_elapsed_compute: Arc<LazyTime>,
    pub(super) instantiation_time: usize,
    pub(super) remainder_replanning_joins_swapped: Count,
    // This is intentionally query-level with one instance per query, so worker sets never need to
    // be aggregated across metric instances.
    // TODO(#946): Support coordinator-collected stage metrics.
    workers: Arc<Mutex<HashSet<Url>>>,
    num_workers: Gauge,
}

// Use a helper function instead of a closure due to a panic in the rustc compiler where it
// would incorrectly allocate memory for the metrics that reuses the same buffer across calls to builder.
// This is fixed in rustc 1.98
fn with_task_id_label(builder: MetricBuilder) -> MetricBuilder {
    builder.with_label(Label::new(DISTRIBUTED_DATAFUSION_TASK_ID_LABEL, "0"))
}

impl CoordinatorToWorkerMetrics {
    pub(super) fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        let num_workers = MetricBuilder::new(metrics).global_gauge("num_workers");
        num_workers.set(1);

        Self {
            local_coordinator_channels: MetricBuilder::new(metrics)
                .global_counter("local_coordinator_channels"),
            remote_coordinator_channels: MetricBuilder::new(metrics)
                .global_counter("remote_coordinator_channels"),
            // Latency statistics about the network calls issued to the workers for feeding subplans.
            plan_send_latency: Arc::new(LatencyMetric::new(
                "plan_send_latency",
                with_task_id_label,
                metrics,
            )),
            remainder_replanning_elapsed_compute: {
                let metrics = metrics.clone();
                Arc::new(LazyLock::new(Box::new(move || {
                    let time = Time::new();
                    MetricBuilder::new(&metrics)
                        .with_category(MetricCategory::Timing)
                        .build(MetricValue::Time {
                            name: "remainder_replanning_elapsed_compute".into(),
                            time: time.clone(),
                        });
                    time
                })))
            },
            remainder_replanning_joins_swapped: MetricBuilder::new(metrics)
                .global_counter("remainder_replanning_joins_swapped"),
            instantiation_time: now_ns(),
            workers: Arc::new(Mutex::new(HashSet::new())),
            num_workers,
        }
    }

    fn record_worker(&self, worker: &Url) {
        let mut workers = self.workers.lock().unwrap();
        workers.insert(worker.clone());
        self.num_workers.set(workers.len());
    }
}

struct Dialer {
    // Contextual
    metrics: CoordinatorToWorkerMetrics,
    metrics_set: ExecutionPlanMetricsSet,
    task_ctx: Arc<TaskContext>,
    query_finished: CancellationToken,
    headers: HeaderMap,
    set_plan_request_template: SetPlanRequest,
    // Results
    coordinator_to_worker_tx: Mutex<Option<UnboundedSender<CoordinatorToWorkerMsg>>>,
}

impl Dialer {
    fn coordinator_to_worker_tx(&self) -> Result<UnboundedSender<CoordinatorToWorkerMsg>> {
        let entry = self.coordinator_to_worker_tx.lock().unwrap().take();
        entry.ok_or_else(|| internal_datafusion_err!("No coordinator->worker channel was created"))
    }
}

#[async_trait]
impl CoordinatorToWorkerDialer for Dialer {
    async fn dial(&self, url: Url) -> Result<RouteTaskEventResponse> {
        let (coordinator_to_worker_tx, coordinator_to_worker_rx) = unbounded_channel();
        *self.coordinator_to_worker_tx.lock().unwrap() = Some(coordinator_to_worker_tx);

        let coordinator_to_worker_stream = UnboundedReceiverStream::new(coordinator_to_worker_rx)
            .map(set_work_unit_send_time)
            // Keep the request side of the channel open until the query ends. Workers interpret this
            // end-of-stream (EOS) as a query finished/aborted signal. The flow looks like this:
            // 1. Execution ends normally. All Arrow RecordBatches are emitted.
            // 2. The end stream notifier guard is dropped in `DistributedExec::execute()`.
            // 3. Here, the coordinator->worker channel is gracefully ended.
            // 4. The coordinator->worker channel EOS is received in `impl_coordinator_channel.rs`.
            // 5. The metrics and final dynamic filters are sent back in the
            //    worker->coordinator channel, and then that channel is closed.
            .take_until(self.query_finished.clone().cancelled_owned())
            .boxed();

        let mut set_plan_request = self.set_plan_request_template.clone();
        set_plan_request.target_worker_url = url.clone();

        let mut client = match LocalWorkerContext::from_ctx(&self.task_ctx) {
            Some(lw) if lw.self_url == url => {
                self.metrics.local_coordinator_channels.add(1);
                // The gRPC channel encodes the plan and the worker decodes it, which is what
                // switches each WorkUnitFeed to its remote variant. The in-process channel skips
                // serialization, so the feeds are switched here.
                if !set_plan_request.work_unit_feed_declarations.is_empty() {
                    let plan = set_plan_request.plan.try_decoded()?;
                    set_plan_request.plan = MaybeEncoded::Decoded(
                        switch_work_unit_feeds_to_remote(plan, &self.task_ctx)?,
                    );
                }
                Ok(lw.to_worker_channel())
            }
            _ => {
                self.metrics.remote_coordinator_channels.add(1);
                let ch_resolver = get_distributed_channel_resolver(self.task_ctx.as_ref());
                ch_resolver.get_worker_client_for_url(&url).await
            }
        }?;
        let worker_to_coordinator_stream = client
            .coordinator_channel(
                self.headers.clone(),
                set_plan_request,
                coordinator_to_worker_stream,
                self.metrics_set.clone(),
                &self.task_ctx,
            )
            .await?;

        Ok::<_, DataFusionError>(RouteTaskEventResponse {
            url,
            worker_to_coordinator_stream,
        })
    }
}

/// Switches every [crate::WorkUnitFeed] in `plan` to its remote variant, as decoding the plan on a
/// worker would, by round-tripping each node that carries a feed through protobuf.
fn switch_work_unit_feeds_to_remote(
    plan: Arc<dyn ExecutionPlan>,
    task_ctx: &Arc<TaskContext>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let wuf_registry = task_ctx
        .session_config()
        .get_extension::<WorkUnitFeedRegistry>()
        .unwrap_or_default();
    let transformed = plan.transform_down(|plan| {
        if wuf_registry.get_work_unit_feed(&plan).is_none() {
            return Ok(Transformed::no(plan));
        }
        Ok(Transformed::yes(roundtrip_pb(plan, task_ctx)?))
    })?;
    Ok(transformed.data)
}

static URL_PLACEHOLDER: LazyLock<Url> = LazyLock::new(|| Url::parse("http://127.0.0.1").unwrap());

#[cfg(test)]
mod tests {
    use super::*;

    /// Regression test for a rustc miscompilation (present at least through
    /// 1.96, fixed in 1.98) of [`CoordinatorToWorkerMetrics::new`].
    ///
    /// When the per-metric label builder was passed to [`LatencyMetric::new`]
    /// as a closure (`|b| b.with_label(..)`) and the crate was compiled in
    /// release mode with `panic = "abort"` at opt-level >= 2, the compiler
    /// reused the first `MetricBuilder`'s freshly-emptied labels `Vec` header
    /// on the second, back-to-back invocation. The `_avg` latency metric's
    /// labels vec then aliased the `_max` metric's heap buffer (pushing into
    /// it at index 1 without allocating), so two live [`Metric`]s owned one
    /// buffer and metrics teardown double-freed / read freed memory — a
    /// use-after-free that only reproduced in optimized abort builds. Passing
    /// the builder as a named `fn` ([`with_task_id_label`]) sidesteps it.
    ///
    /// `CoordinatorToWorkerMetrics::new` registers the latency `_max`/`_avg` pair, each of which
    /// must own a distinct heap buffer holding exactly its single `task_id`
    /// label. The miscompile is observable as the `_avg` buffer aliasing the
    /// `_max` buffer with length 2.
    ///
    /// NOTE: the miscompile only manifests in `--release` builds compiled with
    /// `panic = "abort"`; a default debug `cargo test` run passes on affected
    /// and fixed toolchains alike. This test therefore guards the invariant
    /// and documents the required builder shape; to exercise the miscompile
    /// itself, build the reproducing configuration.
    #[test]
    fn coordinator_metrics_have_distinct_label_buffers() {
        // The exact codegen depends on the surrounding inlining context, so
        // repeat rather than trusting a single construction.
        for iteration in 0..10_000 {
            let metrics = ExecutionPlanMetricsSet::new();
            let _coordinator = CoordinatorToWorkerMetrics::new(&metrics);

            let set = metrics.clone_inner();
            let labeled: Vec<(usize, usize)> = set
                .iter()
                .filter(|metric| !metric.labels().is_empty())
                .map(|metric| (metric.labels().as_ptr() as usize, metric.labels().len()))
                .collect();

            assert_eq!(
                labeled.len(),
                2,
                "iteration {iteration}: expected 2 labeled metrics \
                 (plan_send_latency_max, plan_send_latency_avg), \
                 got {labeled:x?}"
            );

            for (ptr, len) in &labeled {
                assert_eq!(
                    *len, 1,
                    "iteration {iteration}: labeled metric at {ptr:#x} carries {len} labels, \
                     expected 1 — label-buffer aliasing miscompilation"
                );
            }

            let mut ptrs: Vec<usize> = labeled.iter().map(|(ptr, _)| *ptr).collect();
            ptrs.sort_unstable();
            let distinct = ptrs.windows(2).all(|w| w[0] != w[1]);
            assert!(
                distinct,
                "iteration {iteration}: labeled metrics share a label buffer: {labeled:x?} \
                 — rustc metric-builder miscompilation (use a named fn, not a closure)"
            );
        }
    }
}
