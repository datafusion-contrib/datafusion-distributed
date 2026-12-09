use crate::distributed_planner::ProducerHead;
use crate::passthrough_headers::get_passthrough_headers;
use crate::{
    ChannelResolver, ExecuteTaskRequest, GetWorkerInfoRequest, LocalWorkerContext, TaskKey,
    get_distributed_channel_resolver,
};
use dashmap::DashMap;
use datafusion::arrow::array::RecordBatch;
use datafusion::common::{DataFusionError, Result, internal_datafusion_err};
use datafusion::execution::TaskContext;
use datafusion::physical_expr_common::metrics::{ExecutionPlanMetricsSet, MetricBuilder};
use futures::stream::BoxStream;
use futures::{StreamExt, TryFutureExt};
use http::HeaderMap;
use moka::sync::Cache;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{OnceCell, oneshot};
use url::Url;

const BATCH_WINDOW: Duration = Duration::from_millis(1);
const WORKER_CAPABILITY_CACHE_SIZE: u64 = 256;

type StreamResult = Result<BoxStream<'static, Result<RecordBatch>>, Arc<DataFusionError>>;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct BatchKey {
    target_url: Url,
    task_key: TaskKey,
    consumer_task_count: usize,
    producer_head: ProducerHeadKey,
    passthrough_headers: Vec<(String, Vec<u8>)>,
    channel_resolver_id: usize,
    memory_pool_id: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct WorkerCapabilityKey {
    target_url: Url,
    channel_resolver_id: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum ProducerHeadKey {
    None,
    Broadcast {
        output_partitions: usize,
    },
    Repartition {
        partitioning: Vec<u8>,
        preserve_order: bool,
    },
}

struct PendingRequest {
    partition: usize,
    producer_head: ProducerHead,
    metrics: ExecutionPlanMetricsSet,
    ctx: Arc<TaskContext>,
    headers: HeaderMap,
    channel_resolver: Option<Arc<dyn ChannelResolver + Send + Sync>>,
    result_tx: oneshot::Sender<StreamResult>,
}

pub(crate) struct ShuffleConnectionRequest {
    pub(crate) target_url: Url,
    pub(crate) task_key: TaskKey,
    pub(crate) consumer_task_count: usize,
    pub(crate) partition: usize,
    pub(crate) producer_head: ProducerHead,
    pub(crate) metrics: ExecutionPlanMetricsSet,
    pub(crate) ctx: Arc<TaskContext>,
}

pub(crate) struct ShuffleConnectionBatcher {
    pending: DashMap<BatchKey, Arc<Mutex<Vec<PendingRequest>>>>,
    worker_capabilities: Cache<WorkerCapabilityKey, Arc<OnceCell<bool>>>,
}

impl Default for ShuffleConnectionBatcher {
    fn default() -> Self {
        Self {
            pending: DashMap::new(),
            worker_capabilities: Cache::builder()
                .max_capacity(WORKER_CAPABILITY_CACHE_SIZE)
                .build(),
        }
    }
}

impl ShuffleConnectionBatcher {
    pub(crate) fn execute(
        self: &Arc<Self>,
        request: ShuffleConnectionRequest,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let ShuffleConnectionRequest {
            target_url,
            task_key,
            consumer_task_count,
            partition,
            producer_head,
            metrics,
            ctx,
        } = request;
        let headers = get_passthrough_headers(ctx.session_config());
        let mut passthrough_headers = headers
            .iter()
            .map(|(name, value)| (name.to_string(), value.as_bytes().to_vec()))
            .collect::<Vec<_>>();
        passthrough_headers.sort_unstable();
        let producer_head_key = match &producer_head {
            ProducerHead::None => ProducerHeadKey::None,
            ProducerHead::BroadcastExec { output_partitions } => ProducerHeadKey::Broadcast {
                output_partitions: *output_partitions,
            },
            ProducerHead::RepartitionExec {
                partitioning,
                preserve_order,
            } => ProducerHeadKey::Repartition {
                partitioning: partitioning.clone().encode(&ctx)?,
                preserve_order: *preserve_order,
            },
        };
        let is_local =
            LocalWorkerContext::from_ctx(&ctx).is_some_and(|local| local.self_url == target_url);
        let channel_resolver = (!is_local).then(|| get_distributed_channel_resolver(&ctx));
        let channel_resolver_id = channel_resolver
            .as_ref()
            .map_or(0, |resolver| Arc::as_ptr(resolver) as *const () as usize);
        let memory_pool = ctx.memory_pool();
        let memory_pool_id = Arc::as_ptr(memory_pool) as *const () as usize;
        let key = BatchKey {
            target_url,
            task_key,
            consumer_task_count,
            producer_head: producer_head_key,
            passthrough_headers,
            channel_resolver_id,
            memory_pool_id,
        };
        let (result_tx, result_rx) = oneshot::channel();
        let request = PendingRequest {
            partition,
            producer_head,
            metrics,
            ctx,
            headers,
            channel_resolver,
            result_tx,
        };

        let pending = self.pending.entry(key.clone()).or_default();
        let should_flush = {
            let mut pending = pending.lock().unwrap();
            let should_flush = pending.is_empty();
            pending.push(request);
            should_flush
        };
        drop(pending);

        if should_flush {
            let batcher = Arc::clone(self);
            // The batcher owns the flush via `batcher`, so dropping the caller must not
            // cancel delivery for the other requests in the same batch.
            #[expect(clippy::disallowed_methods)]
            tokio::spawn(async move {
                tokio::time::sleep(BATCH_WINDOW).await;
                batcher.flush(key).await;
            });
        }

        Ok(async move {
            result_rx.await.map_err(|_| {
                Arc::new(internal_datafusion_err!(
                    "two-phase shuffle connection batch was canceled"
                ))
            })?
        }
        .map_err(DataFusionError::Shared)
        .try_flatten_stream()
        .boxed())
    }

    async fn flush(&self, key: BatchKey) {
        let Some((_, pending)) = self.pending.remove(&key) else {
            return;
        };
        let mut requests = std::mem::take(&mut *pending.lock().unwrap());
        requests.retain(|request| !request.result_tx.is_closed());
        if requests.is_empty() {
            return;
        }
        requests.sort_unstable_by_key(|request| request.partition);

        if requests
            .windows(2)
            .any(|pair| pair[0].partition == pair[1].partition)
        {
            Self::send_error(
                requests,
                internal_datafusion_err!(
                    "two-phase shuffle partition was requested more than once on one worker"
                ),
            );
            return;
        }

        let first = &requests[0];
        let ctx = Arc::clone(&first.ctx);
        let metrics = first.metrics.clone();
        let producer_head = first.producer_head.clone();
        let headers = first.headers.clone();
        let target_partitions = requests.iter().map(|request| request.partition).collect();

        let is_local = first.channel_resolver.is_none();
        let client = match &first.channel_resolver {
            None => Ok(LocalWorkerContext::from_ctx(&ctx)
                .expect("local requests have a local worker context")
                .to_worker_channel()),
            Some(resolver) => resolver.get_worker_client_for_url(&key.target_url).await,
        };
        let mut client = match client {
            Ok(client) => client,
            Err(error) => {
                Self::send_error(requests, error);
                return;
            }
        };
        let supports_partition_list = if is_local {
            true
        } else {
            let capability = self.worker_capabilities.get_with(
                WorkerCapabilityKey {
                    target_url: key.target_url.clone(),
                    channel_resolver_id: key.channel_resolver_id,
                },
                || Arc::new(OnceCell::new()),
            );
            match capability
                .get_or_try_init(|| async {
                    client
                        .get_worker_info(GetWorkerInfoRequest {})
                        .await
                        .map(|info| info.supports_partition_list)
                })
                .await
            {
                Ok(supports_partition_list) => *supports_partition_list,
                Err(error) => {
                    Self::send_error(requests, error);
                    return;
                }
            }
        };

        let rpc_count = if supports_partition_list {
            1
        } else {
            requests.len()
        };
        MetricBuilder::new(&metrics)
            .global_counter("two_phase_shuffle_rpc_count")
            .add(rpc_count);
        MetricBuilder::new(&metrics)
            .global_counter("two_phase_shuffle_partitions_requested")
            .add(requests.len());

        let streams = if supports_partition_list {
            client
                .execute_task(
                    headers,
                    ExecuteTaskRequest {
                        task_key: key.task_key,
                        target_partitions,
                        producer_head,
                    },
                    metrics,
                    &ctx,
                )
                .await
        } else {
            async {
                let mut streams = Vec::with_capacity(requests.len());
                for request in &requests {
                    let result = client
                        .execute_task(
                            headers.clone(),
                            ExecuteTaskRequest {
                                task_key: key.task_key,
                                target_partitions: vec![request.partition],
                                producer_head: request.producer_head.clone(),
                            },
                            request.metrics.clone(),
                            &request.ctx,
                        )
                        .await?;
                    if result.len() != 1 {
                        return Err(internal_datafusion_err!(
                            "Worker returned {} streams for one two-phase shuffle partition",
                            result.len()
                        ));
                    }
                    streams.extend(result);
                }
                Ok(streams)
            }
            .await
        };

        let streams = match streams {
            Ok(streams) => streams,
            Err(error) => {
                Self::send_error(requests, error);
                return;
            }
        };
        if streams.len() != requests.len() {
            Self::send_error(
                requests,
                internal_datafusion_err!(
                    "Worker returned {} streams for a two-phase shuffle batch",
                    streams.len()
                ),
            );
            return;
        }
        for (request, stream) in requests.into_iter().zip(streams) {
            let _ = request.result_tx.send(Ok(stream));
        }
    }

    fn send_error(requests: Vec<PendingRequest>, error: DataFusionError) {
        let error = Arc::new(error);
        for request in requests {
            let _ = request.result_tx.send(Err(Arc::clone(&error)));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::passthrough_headers::set_passthrough_headers;
    use crate::{
        ChannelResolver, CoordinatorToWorkerMsg, DistributedExt, GetWorkerInfoRequest,
        GetWorkerInfoResponse, SetPlanRequest, WorkerChannel, WorkerToCoordinatorMsg,
    };
    use async_trait::async_trait;
    use datafusion::arrow::array::{Array, Int32Array};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::exec_err;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use futures::stream::{self, BoxStream};
    use futures::{StreamExt, TryStreamExt};
    use http::HeaderMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use uuid::Uuid;

    #[tokio::test]
    async fn batches_non_contiguous_partitions_into_one_request() -> Result<()> {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let ctx = task_context(Arc::clone(&requests));
        let batcher = Arc::new(ShuffleConnectionBatcher::default());
        let streams = [7, 2, 9].map(|partition| {
            batcher
                .execute(request(partition, Arc::clone(&ctx)))
                .unwrap()
        });

        let batches = futures::future::try_join_all(
            streams
                .into_iter()
                .map(|stream| stream.try_collect::<Vec<_>>()),
        )
        .await?;

        assert_eq!(*requests.lock().unwrap(), vec![vec![2, 7, 9]]);
        for (partition, batches) in [7, 2, 9].into_iter().zip(batches) {
            assert_eq!(batch_value(&batches[0]), partition);
        }
        Ok(())
    }

    #[tokio::test]
    async fn skips_partition_dropped_before_batch_dispatch() -> Result<()> {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let ctx = task_context(Arc::clone(&requests));
        let batcher = Arc::new(ShuffleConnectionBatcher::default());
        let dropped = batcher.execute(request(2, Arc::clone(&ctx)))?;
        let retained = batcher.execute(request(9, ctx))?;
        drop(dropped);

        let batches = retained.try_collect::<Vec<_>>().await?;
        assert_eq!(*requests.lock().unwrap(), vec![vec![9]]);
        assert_eq!(batch_value(&batches[0]), 9);
        Ok(())
    }

    #[tokio::test]
    async fn falls_back_to_single_partition_requests_for_legacy_workers() -> Result<()> {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let ctx = task_context_with_support(Arc::clone(&requests), false);
        let batcher = Arc::new(ShuffleConnectionBatcher::default());
        let streams = [7, 2, 9].map(|partition| {
            batcher
                .execute(request(partition, Arc::clone(&ctx)))
                .unwrap()
        });

        futures::future::try_join_all(
            streams
                .into_iter()
                .map(|stream| stream.try_collect::<Vec<_>>()),
        )
        .await?;

        assert_eq!(*requests.lock().unwrap(), vec![vec![2], vec![7], vec![9]]);
        Ok(())
    }

    #[tokio::test]
    async fn caches_partition_list_capability_across_batches() -> Result<()> {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let worker_info_requests = Arc::new(AtomicUsize::new(0));
        let ctx = task_context_with_support_and_probe_count(
            Arc::clone(&requests),
            true,
            Arc::clone(&worker_info_requests),
        );
        let batcher = Arc::new(ShuffleConnectionBatcher::default());

        batcher
            .execute(request(2, Arc::clone(&ctx)))?
            .try_collect::<Vec<_>>()
            .await?;
        batcher
            .execute(request(9, ctx))?
            .try_collect::<Vec<_>>()
            .await?;

        assert_eq!(*requests.lock().unwrap(), vec![vec![2], vec![9]]);
        assert_eq!(worker_info_requests.load(Ordering::Relaxed), 1);
        Ok(())
    }

    #[tokio::test]
    async fn does_not_batch_requests_with_different_producer_heads() -> Result<()> {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let ctx = task_context(Arc::clone(&requests));
        let batcher = Arc::new(ShuffleConnectionBatcher::default());
        let mut first = request(2, Arc::clone(&ctx));
        first.producer_head = ProducerHead::BroadcastExec {
            output_partitions: 3,
        };
        let mut second = request(9, ctx);
        second.producer_head = ProducerHead::BroadcastExec {
            output_partitions: 4,
        };

        futures::future::try_join(
            batcher.execute(first)?.try_collect::<Vec<_>>(),
            batcher.execute(second)?.try_collect::<Vec<_>>(),
        )
        .await?;

        let mut requests = requests.lock().unwrap().clone();
        requests.sort_unstable();
        assert_eq!(requests, vec![vec![2], vec![9]]);
        Ok(())
    }

    #[tokio::test]
    async fn does_not_batch_requests_with_different_passthrough_headers() -> Result<()> {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let first_ctx = task_context_with_header(Arc::clone(&requests), "first");
        let second_ctx = task_context_with_header(Arc::clone(&requests), "second");
        let batcher = Arc::new(ShuffleConnectionBatcher::default());

        futures::future::try_join(
            batcher
                .execute(request(2, first_ctx))?
                .try_collect::<Vec<_>>(),
            batcher
                .execute(request(9, second_ctx))?
                .try_collect::<Vec<_>>(),
        )
        .await?;

        let mut requests = requests.lock().unwrap().clone();
        requests.sort_unstable();
        assert_eq!(requests, vec![vec![2], vec![9]]);
        Ok(())
    }

    #[tokio::test]
    async fn does_not_batch_requests_from_different_task_contexts() -> Result<()> {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let first_ctx = task_context(Arc::clone(&requests));
        let second_ctx = task_context(Arc::clone(&requests));
        let batcher = Arc::new(ShuffleConnectionBatcher::default());

        futures::future::try_join(
            batcher
                .execute(request(2, first_ctx))?
                .try_collect::<Vec<_>>(),
            batcher
                .execute(request(9, second_ctx))?
                .try_collect::<Vec<_>>(),
        )
        .await?;

        let mut requests = requests.lock().unwrap().clone();
        requests.sort_unstable();
        assert_eq!(requests, vec![vec![2], vec![9]]);
        Ok(())
    }

    fn task_context(requests: Arc<Mutex<Vec<Vec<usize>>>>) -> Arc<TaskContext> {
        task_context_with_support(requests, true)
    }

    fn task_context_with_support(
        requests: Arc<Mutex<Vec<Vec<usize>>>>,
        supports_partition_list: bool,
    ) -> Arc<TaskContext> {
        task_context_with_support_and_probe_count(
            requests,
            supports_partition_list,
            Arc::new(AtomicUsize::new(0)),
        )
    }

    fn task_context_with_support_and_probe_count(
        requests: Arc<Mutex<Vec<Vec<usize>>>>,
        supports_partition_list: bool,
        worker_info_requests: Arc<AtomicUsize>,
    ) -> Arc<TaskContext> {
        let config = SessionConfig::new().with_distributed_channel_resolver(RecordingResolver {
            requests,
            supports_partition_list,
            worker_info_requests,
        });
        SessionContext::new_with_config(config).task_ctx()
    }

    fn task_context_with_header(
        requests: Arc<Mutex<Vec<Vec<usize>>>>,
        value: &'static str,
    ) -> Arc<TaskContext> {
        let mut config =
            SessionConfig::new().with_distributed_channel_resolver(RecordingResolver {
                requests,
                supports_partition_list: true,
                worker_info_requests: Arc::new(AtomicUsize::new(0)),
            });
        let mut headers = HeaderMap::new();
        headers.insert("x-shuffle-test", value.parse().unwrap());
        set_passthrough_headers(&mut config, headers).unwrap();
        SessionContext::new_with_config(config).task_ctx()
    }

    fn task_key() -> TaskKey {
        TaskKey {
            query_id: Uuid::nil(),
            stage_id: 1,
            task_number: 3,
        }
    }

    fn request(partition: i32, ctx: Arc<TaskContext>) -> ShuffleConnectionRequest {
        ShuffleConnectionRequest {
            target_url: Url::parse("http://worker.example").unwrap(),
            task_key: task_key(),
            consumer_task_count: 400,
            partition: partition as usize,
            producer_head: ProducerHead::None,
            metrics: ExecutionPlanMetricsSet::default(),
            ctx,
        }
    }

    fn batch_value(batch: &RecordBatch) -> i32 {
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0)
    }

    #[derive(Clone)]
    struct RecordingResolver {
        requests: Arc<Mutex<Vec<Vec<usize>>>>,
        supports_partition_list: bool,
        worker_info_requests: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl ChannelResolver for RecordingResolver {
        async fn get_worker_client_for_url(&self, _url: &Url) -> Result<Box<dyn WorkerChannel>> {
            Ok(Box::new(RecordingChannel {
                requests: Arc::clone(&self.requests),
                supports_partition_list: self.supports_partition_list,
                worker_info_requests: Arc::clone(&self.worker_info_requests),
            }))
        }
    }

    struct RecordingChannel {
        requests: Arc<Mutex<Vec<Vec<usize>>>>,
        supports_partition_list: bool,
        worker_info_requests: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl WorkerChannel for RecordingChannel {
        async fn coordinator_channel(
            &mut self,
            _headers: HeaderMap,
            _request: SetPlanRequest,
            _messages: BoxStream<'static, CoordinatorToWorkerMsg>,
            _metrics: ExecutionPlanMetricsSet,
            _ctx: &Arc<TaskContext>,
        ) -> Result<BoxStream<'static, Result<WorkerToCoordinatorMsg>>> {
            exec_err!("not used by this test")
        }

        async fn execute_task(
            &mut self,
            _headers: HeaderMap,
            request: ExecuteTaskRequest,
            _metrics: ExecutionPlanMetricsSet,
            _ctx: &Arc<TaskContext>,
        ) -> Result<Vec<BoxStream<'static, Result<RecordBatch>>>> {
            self.requests
                .lock()
                .unwrap()
                .push(request.target_partitions.clone());
            request
                .target_partitions
                .into_iter()
                .map(|partition| {
                    let batch = RecordBatch::try_from_iter([(
                        "partition",
                        Arc::new(Int32Array::from(vec![partition as i32])) as Arc<dyn Array>,
                    )])?;
                    Ok(stream::once(async move { Ok(batch) }).boxed())
                })
                .collect()
        }

        async fn get_worker_info(
            &mut self,
            _request: GetWorkerInfoRequest,
        ) -> Result<GetWorkerInfoResponse> {
            self.worker_info_requests.fetch_add(1, Ordering::Relaxed);
            Ok(GetWorkerInfoResponse {
                version: String::new(),
                supports_partition_list: self.supports_partition_list,
            })
        }
    }
}
