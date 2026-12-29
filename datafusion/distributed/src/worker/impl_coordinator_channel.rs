#[cfg(feature = "integration")]
use crate::common::on_drop_stream;
use crate::common::{OnceLockResult, TreeNodeExt};
use crate::dynamic_filtering::{
    apply_dynamic_filter_update, discover_dynamic_filter_consumers, produced_dynamic_filter_streams,
};
use crate::events::{TaskFinishedHandlers, WorkerPlanRewriteEvent, WorkerPlanRewriteHandlers};
use crate::execution_plans::SamplerExec;
use crate::metrics::aggregate_by_name;
use crate::protocol::LocalWorkerContext;
use crate::work_unit_feed::{RemoteWorkUnitFeedRegistry, set_work_unit_received_time};
use crate::worker::task_data::TaskDataMetrics;
use crate::worker::{TaskDataEntries, TaskEntry};
use crate::{
    CoordinatorToWorkerMsg, DistributedConfig, DistributedExt, DistributedTaskContext,
    MaybeEncoded, SetPlanRequest, TaskCompletedDynamicFilters, TaskData, TaskDynamicFilter,
    TaskKey, TaskMetrics, Worker, WorkerQueryContext, WorkerToCoordinatorMsg,
};
use dashmap::mapref::entry::Entry;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, HashMap, Result, exec_err, internal_datafusion_err};
use datafusion::execution::{SessionStateBuilder, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionConfig;
use futures::stream::{BoxStream, FuturesUnordered, select_all};
use futures::{FutureExt, StreamExt, TryStreamExt};
use http::HeaderMap;
#[cfg(feature = "integration")]
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};
use tokio::sync::mpsc::channel;
use tokio::sync::oneshot;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;

/// Return value of the [Worker::coordinator_channel] method.
pub struct CoordinatorChannelResult {
    /// The DataFusion's [TaskContext] built by the session builder provided in
    /// [Worker::from_session_builder]. This [TaskContext] will contain all the user-provided
    /// extensions plus the ones provided by this project.
    pub task_ctx: Arc<TaskContext>,
    /// The stream that carries messages flowing from a remote worker to the coordinator.
    pub stream: BoxStream<'static, Result<WorkerToCoordinatorMsg>>,
}

impl Worker {
    pub async fn coordinator_channel(
        &self,
        headers: HeaderMap,
        request: SetPlanRequest,
        stream: BoxStream<'static, Result<CoordinatorToWorkerMsg>>,
    ) -> Result<CoordinatorChannelResult> {
        let key = request.task_key;

        let mut remote_work_unit_feed_registry = RemoteWorkUnitFeedRegistry::default();
        for decl in request.work_unit_feed_declarations {
            remote_work_unit_feed_registry.add(decl.id, decl.partitions);
        }

        let (metrics_tx, metrics_rx) = oneshot::channel();
        let (dynamic_filters_tx, dynamic_filters_rx) = oneshot::channel();
        let (dynamic_filters_error_tx, dynamic_filters_error_rx) = channel(1);

        let task_data = || async {
            let mut cfg = SessionConfig::default()
                .with_extension(Arc::new(remote_work_unit_feed_registry.receivers))
                .with_extension(Arc::new(DistributedTaskContext {
                    task_index: request.task_key.task_number,
                    task_count: request.task_count,
                }))
                .with_extension(Arc::new(LocalWorkerContext {
                    local_worker: self.clone(),
                    self_url: request.target_worker_url,
                }))
                .with_distributed_option_extension_from_headers::<DistributedConfig>(&headers)?;

            let d_cfg = DistributedConfig::from_config_options(cfg.options())?;
            let shuffle_batch_size = d_cfg.shuffle_batch_size;
            let collect_metrics = d_cfg.collect_metrics;
            let collect_dynamic_filters = d_cfg.collect_dynamic_filters;
            if shuffle_batch_size != 0 {
                cfg = cfg.with_batch_size(shuffle_batch_size);
            }

            let session_state = self
                .session_builder
                .build_session_state(WorkerQueryContext {
                    builder: SessionStateBuilder::new()
                        .with_default_features()
                        .with_config(cfg)
                        .with_runtime_env(Arc::clone(&self.runtime)),
                    headers,
                })
                .await?;

            let task_ctx = session_state.task_ctx();
            let plan = request.plan.decode(&task_ctx)?;

            let ev = WorkerPlanRewriteEvent {
                plan,
                session_config: session_state.config(),
            };
            let plan = WorkerPlanRewriteHandlers::handle(ev).await?.plan;

            // Initialize partition count to the number of partitions in the stage
            Ok::<_, DataFusionError>(TaskData {
                base_plan: plan,
                final_plan: Arc::new(OnceLock::new()),
                task_ctx,
                metrics_tx: match collect_metrics {
                    true => Arc::new(std::sync::Mutex::new(Some(metrics_tx))),
                    false => Arc::new(std::sync::Mutex::new(None)),
                },
                completed_dynamic_filters_tx: match collect_dynamic_filters {
                    true => Arc::new(std::sync::Mutex::new(Some(dynamic_filters_tx))),
                    false => Arc::new(std::sync::Mutex::new(None)),
                },
                task_data_metrics: Arc::new(TaskDataMetrics::new(request.query_start_time_ns)),
                outcome_tracker: Default::default(),
            })
        };

        let task_data = task_data().await?;
        let mut sampler_gate = SamplerExec::gate_for_first_sampler(
            Arc::clone(&task_data.base_plan),
            Arc::clone(&task_data.task_ctx),
        )?;
        let load_info_rxs = sampler_gate.take_receivers();

        let dynamic_filter_consumers: HashMap<_, _> =
            discover_dynamic_filter_consumers(&task_data.base_plan)?
                .into_iter()
                .map(|consumer| (consumer.id, consumer))
                .collect();
        let producer_cancel = CancellationToken::new();
        let produced_dynamic_filters_stream = produced_dynamic_filter_streams(
            &task_data.base_plan,
            &request.dynamic_filter_remote_producer_ids,
            producer_cancel.clone(),
        )?
        .map(|filter| WorkerToCoordinatorMsg::ProducedDynamicFilter(Box::new(filter)));

        // Continue reading remaining messages (work unit feed data) in the background.
        let mut work_unit_senders = Some(remote_work_unit_feed_registry.senders);
        let task_data_entries = Arc::clone(&self.task_data_entries);
        let dynamic_filter_task_ctx = Arc::clone(&task_data.task_ctx);
        let task_finished_task_ctx = Arc::clone(&task_data.task_ctx);
        let d_cfg = DistributedConfig::from_session_config(task_data.task_ctx.session_config())?;
        let aggregate_metrics = d_cfg.aggregate_metrics_on_workers_before_collection;

        // Register the task only after all fallible/async setup has succeeded so failed or
        // cancelled setup requests never leave entries behind.
        match self.task_data_entries.entry(key) {
            Entry::Occupied(mut occupied) => {
                if occupied.get().is_read_started() {
                    return exec_err!("Task {key:?} already started executing");
                }
                occupied.insert(TaskEntry::new(task_data.clone()));
            }
            Entry::Vacant(vacant) => {
                vacant.insert(TaskEntry::new(task_data.clone()));
            }
        }
        let cleanup_guard = TaskEntryCleanupGuard {
            entries: task_data_entries,
            key,
            final_plan: Arc::clone(&task_data.final_plan),
        };

        // This tokio task takes ownership of the final-report senders that keep the
        // worker->coordinator stream alive. As soon as this task ends, the runtime metrics and
        // final dynamic filters are sent back and the worker->coordinator stream ends. The flow
        // is the following:
        // 1. The query ends normally, as all Arrow RecordBatches are already streamed.
        // 2. In DistributedExec::execute(), the end query guard is dropped.
        // 3. The query's cancellation token ends the coordinator->worker stream, regardless
        //    of any senders retained by the dynamic filter registry.
        // 4. The coordinator->worker channel EOS is received by this same function, ending the
        //    while loop inside this `tokio::spawn` below.
        // 5. The metrics and final dynamic filters are sent back in the worker->coordinator
        //    channel, and then that channel is closed.
        #[allow(clippy::disallowed_methods)]
        tokio::spawn(async move {
            let _cleanup_guard = cleanup_guard;
            let mut stream = stream.map_ok(set_work_unit_received_time);
            while let Some(Ok(msg)) = stream.next().await {
                match msg {
                    CoordinatorToWorkerMsg::WorkUnitBatch(work_unit_batch) => {
                        let Some(work_unit_senders) = work_unit_senders.as_mut() else {
                            continue;
                        };
                        for wu in work_unit_batch.batch {
                            let id = wu.id;
                            let partition = wu.partition;
                            let Some(tx) = work_unit_senders.get(&(wu.id, partition)) else {
                                continue;
                            };
                            if tx.send(Ok(wu)).is_err() {
                                // Channel closed, this sender needs to be dropped, as none will ever
                                // be listening on the other side.
                                work_unit_senders.remove(&(id, partition));
                                continue;
                            }
                        }
                    }
                    CoordinatorToWorkerMsg::WorkUnitEos => {
                        // No further work unit message will be received here, so drop all the
                        // sender sides so that receiver sides see an EOS upon draining the
                        // remaining messages.
                        //
                        // The [WorkUnitEos] message just applies work units, and it's not a global
                        // EOS signal for the coordinator->worker stream, as there might be more
                        // messages of different nature in that stream.
                        let _ = work_unit_senders.take();
                    }
                    CoordinatorToWorkerMsg::KickOffSampling => {
                        sampler_gate.kick_off();
                    }
                    CoordinatorToWorkerMsg::ApplyDynamicFilter(filter) => {
                        let result = dynamic_filter_consumers
                            .get(&filter.expression_id)
                            .ok_or_else(|| {
                                internal_datafusion_err!(
                                    "received dynamic filter update for unknown consumer {}",
                                    filter.expression_id
                                )
                            })
                            .and_then(|consumer| {
                                apply_dynamic_filter_update(
                                    &consumer.expression,
                                    &filter.expression,
                                    filter.producer_schema.as_ref(),
                                    &dynamic_filter_task_ctx,
                                )
                            });
                        if let Err(error) = result {
                            let _ = dynamic_filters_error_tx.try_send(error);
                            // Continue to read messages. Let the coordinator handle the error
                            // sent on the channel and gracefully terminate the worker.impl
                            continue;
                        }
                    }
                }
            }

            // Cancel any dynamic filter producce streams that did not complete for any reason.
            // It's expected that dynamic filters should complete and send their updates before
            // task execution ends.
            producer_cancel.cancel();

            // Send metrics and completed dynamic filters if enabled.

            let metrics_tx = task_data.metrics_tx.lock().unwrap().take();
            let dynamic_filters_tx = task_data
                .completed_dynamic_filters_tx
                .lock()
                .unwrap()
                .take();
            if let Some(Ok(plan)) = task_data.final_plan.get() {
                let d_ctx = DistributedTaskContext {
                    task_index: key.task_number,
                    task_count: request.task_count,
                };
                let task_data_metrics = &task_data.task_data_metrics;
                task_data_metrics.mark_execution_finished();
                let outcome = task_data
                    .outcome_tracker
                    .outcome(plan.properties().partitioning.partition_count());
                let task_finished_metrics = TaskFinishedHandlers::handle(
                    plan,
                    key,
                    d_ctx,
                    task_finished_task_ctx.session_config(),
                    outcome,
                );
                if let Some(metrics_tx) = metrics_tx {
                    let mut pre_order_plan_metrics = vec![];
                    let _ = plan.apply_with_dt_ctx(d_ctx, |node, _| {
                        let metrics = node.metrics().unwrap_or_default();
                        pre_order_plan_metrics.push(match aggregate_metrics {
                            true => aggregate_by_name(&metrics),
                            false => metrics,
                        });
                        Ok(TreeNodeRecursion::Continue)
                    });

                    let mut task_metrics = task_data_metrics.to_metrics_set();
                    task_metrics.extend(task_finished_metrics);

                    // Ignore send errors — the coordinator channel may have been dropped (e.g. query cancelled).
                    let _ = metrics_tx.send(TaskMetrics {
                        pre_order_plan_metrics,
                        task_metrics,
                    });
                }
                if let Some(dynamic_filters_tx) = dynamic_filters_tx {
                    // TODO(#686): handle error
                    let dynamic_filters =
                        build_task_completed_dynamic_filters(plan).unwrap_or_default();
                    let _ = dynamic_filters_tx.send(dynamic_filters);
                }
            }
        });

        let load_info_stream = FuturesUnordered::from_iter(load_info_rxs)
            .filter_map(async |load_info_or_channel_dropped| {
                // This error can only happen if the LoadInfo sender was dropped, which is fine.
                let load_info = load_info_or_channel_dropped.ok()?;
                Some(WorkerToCoordinatorMsg::LoadInfo(load_info))
            })
            .chain(futures::stream::once(async move {
                WorkerToCoordinatorMsg::LoadInfoEos
            }));

        // Stream back metrics when the coordinator channel reaches EOS. At that point the
        // coordinator has closed the query-scoped request stream, so any remaining task state can
        // be finalized even if some partition streams were not dropped through the normal path.
        let metrics_stream = metrics_rx.into_stream();
        let metrics_stream = metrics_stream.filter_map(async |task_metrics_or_channel_dropped| {
            let task_metrics = task_metrics_or_channel_dropped.ok()?;
            Some(WorkerToCoordinatorMsg::TaskMetrics(task_metrics))
        });

        let dynamic_filters_stream = dynamic_filters_rx.into_stream().filter_map(
            async |dynamic_filters_or_channel_dropped| {
                let dynamic_filters = dynamic_filters_or_channel_dropped.ok()?;
                Some(WorkerToCoordinatorMsg::TaskCompletedDynamicFilters(
                    dynamic_filters,
                ))
            },
        );

        let dynamic_filters_error_stream = ReceiverStream::new(dynamic_filters_error_rx);

        let stream = select_all([
            produced_dynamic_filters_stream.map(Ok).boxed(),
            load_info_stream.map(Ok).boxed(),
            metrics_stream.map(Ok).boxed(),
            dynamic_filters_stream.map(Ok).boxed(),
            dynamic_filters_error_stream.map(Err).boxed(),
        ])
        .boxed();

        #[cfg(feature = "integration")]
        let stream = self.track_worker_to_coordinator_stream(stream);

        Ok(CoordinatorChannelResult {
            task_ctx: Arc::clone(&task_data.task_ctx),
            stream,
        })
    }

    #[cfg(feature = "integration")]
    fn track_worker_to_coordinator_stream(
        &self,
        stream: BoxStream<'static, Result<WorkerToCoordinatorMsg>>,
    ) -> BoxStream<'static, Result<WorkerToCoordinatorMsg>> {
        self.coordinator_channels_running
            .fetch_add(1, Ordering::SeqCst);
        let channels_running = Arc::clone(&self.coordinator_channels_running);
        on_drop_stream(stream, move || {
            channels_running.fetch_sub(1, Ordering::SeqCst);
        })
        .boxed()
    }
}

/// Removes the task entry owned by this coordinator channel when the channel's background task
/// terminates, without disturbing a newer replacement installed by a retry.
struct TaskEntryCleanupGuard {
    entries: Arc<TaskDataEntries>,
    key: TaskKey,
    final_plan: Arc<OnceLockResult<Arc<dyn ExecutionPlan>>>,
}

impl Drop for TaskEntryCleanupGuard {
    fn drop(&mut self) {
        self.entries.remove_if(&self.key, |_, current| {
            // Each setup creates a fresh final_plan Arc; its TaskData clones share it.
            Arc::ptr_eq(&current.data.final_plan, &self.final_plan)
        });
    }
}

/// Finds all consumed dynamic filters for the completed task report.
///
/// Note that it's possible that a dynamic filter is consumed by the leaf, updated by
/// the producer, then read here, meaning the observed dynamic filter was not
/// necessarily the one applied. This may happen in upstream datafusion as well.
/// Generally this happens because dynamic filter updates happen asynchronously to execution,
/// meaning consumers do not necessarily have to wait for dynamic filters to update / complete
/// before executing.
fn build_task_completed_dynamic_filters(
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<TaskCompletedDynamicFilters> {
    let mut filters = vec![];
    for consumer in discover_dynamic_filter_consumers(plan)? {
        // Generation numbers start at 1. Avoid sending any empty filters.
        if consumer.expression.snapshot_generation() <= 1 {
            continue;
        }
        filters.push(TaskDynamicFilter {
            expression_id: consumer.id,
            expression: MaybeEncoded::Decoded(consumer.expression),
        });
    }
    Ok(TaskCompletedDynamicFilters { filters })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ExecuteTaskRequest, ProducerHead, TaskKey};
    use datafusion::arrow::datatypes::Schema;
    use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
    use std::time::Duration;
    use url::Url;
    use uuid::Uuid;

    #[tokio::test]
    async fn coordinator_eos_releases_unexecuted_task() -> Result<()> {
        let worker = Worker::default();
        let request = test_set_plan_request(TaskKey {
            query_id: Uuid::nil(),
            stage_id: 0,
            task_number: 0,
        });
        let (control, incoming) = channel(1);
        let response = worker
            .coordinator_channel(
                HeaderMap::new(),
                request,
                ReceiverStream::new(incoming).boxed(),
            )
            .await?;
        let context = Arc::downgrade(&response.task_ctx);
        drop(response.task_ctx);
        drop(control);

        // Bounds failures without delaying successful cleanup.
        tokio::time::timeout(Duration::from_secs(5), async {
            response.stream.try_for_each(|_| async { Ok(()) }).await?;
            while context.strong_count() != 0 {
                tokio::task::yield_now().await;
            }
            Ok(())
        })
        .await
        .expect("completed task retained its context without cache maintenance")
    }

    #[tokio::test]
    async fn late_execute_task_after_eos_fails_without_retaining_entry() -> Result<()> {
        let worker = Worker::default();
        let task_key = TaskKey {
            query_id: Uuid::nil(),
            stage_id: 0,
            task_number: 0,
        };
        let (control, incoming) = channel(1);
        let response = worker
            .coordinator_channel(
                HeaderMap::new(),
                test_set_plan_request(task_key),
                ReceiverStream::new(incoming).boxed(),
            )
            .await?;
        assert_eq!(worker.tasks_running().await, 1);

        drop(control);
        response.stream.try_for_each(|_| async { Ok(()) }).await?;
        wait_for_tasks_running(&worker, 0).await;

        let result = tokio::time::timeout(
            Duration::from_secs(1),
            worker.execute_task(test_execute_task_request(task_key)),
        )
        .await
        .expect("late execute_task must fail promptly rather than waiting for a plan");
        assert!(result.is_err());
        assert_eq!(worker.tasks_running().await, 0);
        Ok(())
    }

    #[tokio::test]
    async fn retry_before_execute_replaces_task_and_old_eos_preserves_replacement() -> Result<()> {
        let worker = Worker::default();
        let task_key = TaskKey {
            query_id: Uuid::nil(),
            stage_id: 0,
            task_number: 0,
        };

        let (control_1, incoming_1) = channel(1);
        let response_1 = worker
            .coordinator_channel(
                HeaderMap::new(),
                test_set_plan_request(task_key),
                ReceiverStream::new(incoming_1).boxed(),
            )
            .await?;

        let (control_2, incoming_2) = channel(1);
        let response_2 = worker
            .coordinator_channel(
                HeaderMap::new(),
                test_set_plan_request(task_key),
                ReceiverStream::new(incoming_2).boxed(),
            )
            .await?;
        assert_eq!(worker.tasks_running().await, 1);

        // Closing the superseded channel must not evict the replacement entry.
        drop(control_1);
        response_1.stream.try_for_each(|_| async { Ok(()) }).await?;
        assert_eq!(worker.tasks_running().await, 1);

        let (streams, _) = worker
            .execute_task(test_execute_task_request(task_key))
            .await?;
        assert_eq!(streams.len(), 1);

        drop(control_2);
        response_2.stream.try_for_each(|_| async { Ok(()) }).await?;
        wait_for_tasks_running(&worker, 0).await;
        Ok(())
    }

    #[tokio::test]
    async fn second_coordinator_channel_after_execute_fails_and_preserves_active_task() -> Result<()>
    {
        let worker = Worker::default();
        let task_key = TaskKey {
            query_id: Uuid::nil(),
            stage_id: 0,
            task_number: 0,
        };

        let (control_1, incoming_1) = channel(1);
        let response_1 = worker
            .coordinator_channel(
                HeaderMap::new(),
                test_set_plan_request(task_key),
                ReceiverStream::new(incoming_1).boxed(),
            )
            .await?;
        let (_streams, _) = worker
            .execute_task(test_execute_task_request(task_key))
            .await?;

        let (_control_2, incoming_2) = channel(1);
        let result = worker
            .coordinator_channel(
                HeaderMap::new(),
                test_set_plan_request(task_key),
                ReceiverStream::new(incoming_2).boxed(),
            )
            .await;
        assert!(result.is_err());
        assert_eq!(worker.tasks_running().await, 1);

        drop(control_1);
        response_1.stream.try_for_each(|_| async { Ok(()) }).await?;
        wait_for_tasks_running(&worker, 0).await;
        Ok(())
    }

    #[tokio::test]
    async fn failed_setup_does_not_leave_task_entry() {
        let worker = Worker::from_session_builder(|_ctx: WorkerQueryContext| async {
            exec_err!("session setup failed")
        });
        let task_key = TaskKey {
            query_id: Uuid::nil(),
            stage_id: 0,
            task_number: 0,
        };

        let (_control, incoming) = channel(1);
        let result = worker
            .coordinator_channel(
                HeaderMap::new(),
                test_set_plan_request(task_key),
                ReceiverStream::new(incoming).boxed(),
            )
            .await;
        assert!(result.is_err());
        assert_eq!(worker.tasks_running().await, 0);
    }

    fn test_set_plan_request(task_key: TaskKey) -> SetPlanRequest {
        SetPlanRequest {
            task_key,
            task_count: 1,
            plan: MaybeEncoded::Decoded(Arc::new(PlaceholderRowExec::new(Arc::new(
                Schema::empty(),
            )))),
            dynamic_filter_remote_producer_ids: vec![],
            work_unit_feed_declarations: vec![],
            target_worker_url: Url::parse("http://worker.test").unwrap(),
            query_start_time_ns: 0,
        }
    }

    fn test_execute_task_request(task_key: TaskKey) -> ExecuteTaskRequest {
        ExecuteTaskRequest {
            task_key,
            target_partition_start: 0,
            target_partition_end: 1,
            producer_head: ProducerHead::None,
        }
    }

    async fn wait_for_tasks_running(worker: &Worker, expected: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while worker.tasks_running().await != expected {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("worker did not reach expected task count in time");
    }
}
