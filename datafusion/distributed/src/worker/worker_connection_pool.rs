use crate::common::on_drop_stream;
use crate::distributed_planner::ProducerHead;
use crate::passthrough_headers::get_passthrough_headers;
use crate::stage::RemoteStage;
use crate::worker::ShuffleConnectionRequest;
use crate::{ExecuteTaskRequest, LocalWorkerContext, TaskKey, get_distributed_channel_resolver};
use dashmap::DashMap;
use datafusion::arrow::array::RecordBatch;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::{DataFusionError, Result, internal_datafusion_err, internal_err};
use datafusion::execution::TaskContext;
use datafusion::physical_expr_common::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::metrics::MetricBuilder;
use futures::future::{BoxFuture, Shared};
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt, TryFutureExt, TryStreamExt};
use std::fmt::{Debug, Formatter};
use std::ops::Range;
use std::sync::{Arc, Mutex};

/// Manages connections to remote workers.
/// - Handles a range of partitions at a time in other to give the chance to [crate::WorkerChannel]
///   implementations to batch RecordBatch streams up, avoiding the overhead of multiple small
///   streams over an IO interface.
/// - Short circuits to a local in-memory connection if the remote worker that should be reached
///   happens to be the same one issuing the request.
/// - Lazily initializes connections per remote worker and requested partition range.
pub(crate) struct WorkerConnectionPool {
    lazy_stream_groups: Vec<DashMap<Range<usize>, StreamGroup>>,
    pub(crate) metrics: ExecutionPlanMetricsSet,
}

/// Slots exist before asynchronous connection setup, so dropping a consumer can cancel
/// its receiver both before and after the worker returns the partition streams.
struct StreamGroup {
    slots: Vec<Arc<Mutex<StreamSlot>>>,
    ready: SharedBoxFuture<()>,
}

#[derive(Default)]
struct StreamSlot {
    stream: Option<BoxStream<'static, Result<RecordBatch>>>,
    claimed: bool,
    closed: bool,
}

/// Just some boilerplate for a shared future.
type SharedBoxFuture<T> = Shared<BoxFuture<'static, Result<T, Arc<DataFusionError>>>>;

/// Which partitions of the target task to read, and which partition of the consumer they feed.
pub(crate) struct PartitionMapping {
    /// Range of the target task's output partitions requested together in a single
    /// [crate::WorkerChannel] call, shared by every consumer partition that reads from it.
    /// Requesting them together allows implementations to send RecordBatches belonging to
    /// different partitions through the same physical stream, useful in case there's a fixed cost
    /// per stream instantiation, like there is in gRPC.
    pub(crate) target_partition_range: Range<usize>,
    /// The output partition of the target task to stream from. It must be included in
    /// `target_partition_range`.
    pub(crate) target_partition: usize,
    /// The partition of the consumer node that the returned stream feeds. The stream's
    /// `output_rows` and `output_bytes` metrics are labeled with it, as DataFusion nodes do with
    /// their own output partitions.
    pub(crate) consumer_partition: usize,
}

impl WorkerConnectionPool {
    /// Builds a new [WorkerConnectionPool] with as many empty slots for worker stream entries as
    /// the provided `input_tasks`.
    pub(crate) fn new(input_tasks: usize) -> Self {
        Self {
            lazy_stream_groups: (0..input_tasks).map(|_| Default::default()).collect(),
            metrics: ExecutionPlanMetricsSet::default(),
        }
    }

    pub(crate) fn execute(
        &self,
        input_stage: &RemoteStage,
        target_task: usize,
        partition_mapping: PartitionMapping,
        producer_head: ProducerHead,
        ctx: &Arc<TaskContext>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let Some(target_url) = input_stage.workers.get(target_task).cloned() else {
            internal_err!("input_stage.workers[{target_task}] out of range.")?
        };
        let task_key = TaskKey {
            query_id: input_stage.query_id,
            stage_id: input_stage.num,
            task_number: target_task,
        };
        let PartitionMapping {
            target_partition_range,
            target_partition,
            consumer_partition,
        } = partition_mapping;
        let bdr = || MetricBuilder::new(&self.metrics);
        let output_bytes = bdr().output_bytes(consumer_partition);
        let output_rows = bdr().output_rows(consumer_partition);
        let local_connections_used = bdr().global_counter("local_connections_used");

        // Otherwise, we need to reach the remote worker through the `WorkerChannel`. Unlike local
        // connections, these remote connections span a range of partitions so that `WorkerChannel`
        // implementations have the option of batch them.
        let Some(worker_connection) = self.lazy_stream_groups.get(target_task) else {
            return internal_err!(
                "WorkerConnections: Task index {target_task} not found, only have {} tasks",
                self.lazy_stream_groups.len()
            );
        };

        let entry = worker_connection.entry(target_partition_range.clone());
        let requested_partitions = target_partition_range.clone().collect();

        let group = entry.or_insert_with(|| {
            let slots: Vec<_> = target_partition_range
                .clone()
                .map(|_| Arc::new(Mutex::new(StreamSlot::default())))
                .collect();
            let task_slots = slots.clone();
            let metrics = self.metrics.clone();
            let ctx = Arc::clone(ctx);

            // The relevant entry from `task_data_entries` needs to be eagerly retrieved, it cannot be
            // left for until someone decides to start polling the returned `BoxStream`, otherwise,
            // there's risk that the entry is evicted by Moka's TTL, and by the time the returned stream
            // is polled, the entry might not be there.
            //
            // Note that this does not start polling the returned streams, it just instantiates them.
            let streams_task = SpawnedTask::spawn(async move {
                let request = ExecuteTaskRequest {
                    task_key,
                    target_partitions: requested_partitions,
                    producer_head,
                };
                let mut client = match LocalWorkerContext::from_ctx(&ctx) {
                    Some(lw) if lw.self_url == target_url => {
                        local_connections_used.add(1);
                        Ok(lw.to_worker_channel())
                    }
                    _ => {
                        let ch_resolver = get_distributed_channel_resolver(ctx.as_ref());
                        ch_resolver.get_worker_client_for_url(&target_url).await
                    }
                }?;
                let headers = get_passthrough_headers(ctx.session_config());
                let streams = client.execute_task(headers, request, metrics, &ctx).await?;
                if streams.len() != task_slots.len() {
                    return internal_err!(
                        "Worker returned {} streams for {} partitions",
                        streams.len(),
                        task_slots.len()
                    );
                }
                for (slot, stream) in task_slots.iter().zip(streams) {
                    let mut slot = slot.lock().unwrap();
                    if !slot.closed {
                        slot.stream = Some(stream);
                    }
                }
                Ok(())
            });

            let ready = async move {
                match streams_task.await {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(e)) => Err(Arc::new(e)),
                    Err(e) => Err(Arc::new(internal_datafusion_err!(
                        "JoinError instantiating streams {e}"
                    ))),
                }
            }
            .boxed()
            .shared();
            StreamGroup { slots, ready }
        });

        let slot = target_partition
            .checked_sub(target_partition_range.start)
            .and_then(|index| group.slots.get(index))
            .ok_or_else(|| {
                internal_datafusion_err!(
                    "WorkerConnections has no stream for partition {target_partition}"
                )
            })?;
        {
            let mut slot = slot.lock().unwrap();
            if slot.claimed {
                return internal_err!(
                    "WorkerConnections stream for partition {target_partition} was already claimed"
                );
            }
            slot.claimed = true;
        }
        let slot = Arc::clone(slot);
        let drop_slot = Arc::clone(&slot);
        let ready = group.ready.clone();
        let stream = async move {
            ready.await.map_err(DataFusionError::Shared)?;
            slot.lock().unwrap().stream.take().ok_or_else(|| {
                internal_datafusion_err!(
                    "WorkerConnections has no stream for partition {target_partition}"
                )
            })
        }
        .try_flatten_stream()
        .inspect_ok(move |batch| {
            output_bytes.add(logical_record_batch_size(batch));
            output_rows.add(batch.num_rows());
        });
        // Install cleanup eagerly, so it also runs if the stream is never polled.
        Ok(on_drop_stream(stream, move || {
            let stream = {
                let mut slot = drop_slot.lock().unwrap();
                slot.closed = true;
                slot.stream.take()
            };
            drop(stream);
        })
        .boxed())
    }

    pub(crate) fn execute_two_phase(
        &self,
        input_stage: &RemoteStage,
        target_task: usize,
        mapping: PartitionMapping,
        consumer_task_count: usize,
        producer_head: ProducerHead,
        ctx: &Arc<TaskContext>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let Some(local_worker) = LocalWorkerContext::from_ctx(ctx) else {
            return self.execute(input_stage, target_task, mapping, producer_head, ctx);
        };
        let Some(target_url) = input_stage.workers.get(target_task).cloned() else {
            internal_err!("input_stage.workers[{target_task}] out of range.")?
        };
        let task_key = TaskKey {
            query_id: input_stage.query_id,
            stage_id: input_stage.num,
            task_number: target_task,
        };
        let bdr = || MetricBuilder::new(&self.metrics);
        let output_bytes = bdr().output_bytes(mapping.consumer_partition);
        let output_rows = bdr().output_rows(mapping.consumer_partition);
        let stream = local_worker
            .local_worker
            .shuffle_connection_batcher
            .execute(ShuffleConnectionRequest {
                target_url,
                task_key,
                consumer_task_count,
                partition: mapping.target_partition,
                producer_head,
                metrics: self.metrics.clone(),
                ctx: Arc::clone(ctx),
            })?;
        Ok(stream
            .inspect_ok(move |batch| {
                output_bytes.add(logical_record_batch_size(batch));
                output_rows.add(batch.num_rows());
            })
            .boxed())
    }
}

/// Returns the logical size of a batch's slices, excluding unused backing-buffer capacity.
fn logical_record_batch_size(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| column.to_data().get_slice_memory_size().unwrap_or(0))
        .sum()
}

impl Debug for WorkerConnectionPool {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerConnections")
            .field("num_connections", &self.lazy_stream_groups.len())
            .finish()
    }
}

impl Clone for WorkerConnectionPool {
    fn clone(&self) -> Self {
        Self::new(self.lazy_stream_groups.len())
    }
}

#[cfg(all(test, feature = "grpc"))]
mod tests {
    use super::*;
    use crate::grpc::DefaultChannelResolver;
    use crate::worker::test_utils::worker_handles::TcpWorkerHandle;
    use crate::{ChannelResolver, DistributedConfig, DistributedExt, RuntimeStatistics};
    use datafusion::arrow::array::{Int32Array, StringDictionaryBuilder};
    use datafusion::arrow::datatypes::Int32Type;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::prelude::SessionContext;
    use std::time::Duration;
    use test_case::test_case;
    use uuid::Uuid;

    enum DropWhen {
        BeforeSetup,
        AfterSetup,
        AfterBuffering,
    }

    #[test_case(DropWhen::BeforeSetup; "before_setup")]
    #[test_case(DropWhen::AfterSetup; "after_setup")]
    #[test_case(DropWhen::AfterBuffering; "after_buffering")]
    #[tokio::test]
    async fn abandoned_probe_does_not_block_sibling(when: DropWhen) -> Result<()> {
        let fixture = Fixture::new().await?;
        let idle = fixture.stream(0)?;
        let mut active = Box::pin(fixture.stream(1)?.try_collect::<Vec<_>>());
        match when {
            DropWhen::BeforeSetup => {}
            DropWhen::AfterSetup => fixture.wait_for_setup().await?,
            DropWhen::AfterBuffering => {
                assert!(
                    tokio::time::timeout(Duration::from_secs(1), &mut active)
                        .await
                        .is_err()
                );
                assert!(fixture.ctx.memory_pool().reserved() >= 128);
            }
        }
        // Models an inner join dropping an untouched probe after finding an empty build.
        drop(idle);
        let batches = tokio::time::timeout(Duration::from_secs(5), active)
            .await
            .expect("abandoned probe must not block its sibling")?;
        assert_values(&batches);
        // Keep the connection pool alive: cancellation must not depend on dropping the pool.
        assert_eq!(fixture.ctx.memory_pool().reserved(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn live_unpolled_partition_preserves_backpressure_and_data() -> Result<()> {
        let fixture = Fixture::new().await?;
        let idle = fixture.stream(0)?;
        let mut active = Box::pin(fixture.stream(1)?.try_collect::<Vec<_>>());
        assert!(
            tokio::time::timeout(Duration::from_secs(1), &mut active)
                .await
                .is_err()
        );
        assert!(fixture.ctx.memory_pool().reserved() >= 128);
        let (idle, active) = tokio::time::timeout(Duration::from_secs(5), async {
            futures::try_join!(idle.try_collect::<Vec<_>>(), active)
        })
        .await
        .expect("consuming both partitions should release backpressure")?;
        assert_values(&idle);
        assert_values(&active);
        assert_eq!(fixture.ctx.memory_pool().reserved(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn shared_encoder_preserves_partition_order_dictionaries_and_empty_streams() -> Result<()>
    {
        fn dictionary_batch(values: &[&str]) -> Result<RecordBatch> {
            let mut builder = StringDictionaryBuilder::<Int32Type>::new();
            for value in values {
                builder.append(*value)?;
            }
            Ok(RecordBatch::try_from_iter([(
                "value",
                Arc::new(builder.finish()) as _,
            )])?)
        }

        let first = dictionary_batch(&["p0-a", "p0-b"])?;
        let second = dictionary_batch(&["p0-c"])?;
        let third = dictionary_batch(&["p2"])?;
        let schema = first.schema();
        let fixture = Fixture::with_partitions(
            Arc::clone(&schema),
            vec![vec![first, second], vec![], vec![third]],
            usize::MAX,
        )
        .await?;

        let streams = (0..3)
            .map(|partition| fixture.stream_range(partition, 0..3))
            .collect::<Result<Vec<_>>>()?;
        let batches = futures::future::try_join_all(
            streams
                .into_iter()
                .map(|stream| stream.try_collect::<Vec<_>>()),
        )
        .await?;

        assert_eq!(batches[0].len(), 2);
        assert_eq!(batches[0][0].num_rows(), 2);
        assert_eq!(batches[0][1].num_rows(), 1);
        assert!(batches[1].is_empty());
        assert_eq!(batches[2].len(), 1);
        assert_eq!(batches[2][0].num_rows(), 1);
        assert_eq!(batches[0][0].schema(), schema);
        let values = batches
            .iter()
            .flatten()
            .flat_map(|batch| {
                (0..batch.num_rows()).map(|row| array_value_to_string(batch.column(0), row))
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        assert_eq!(values, vec!["p0-a", "p0-b", "p0-c", "p2"]);
        assert_eq!(fixture.ctx.memory_pool().reserved(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn shared_encoder_reuses_dictionary_across_partitions() -> Result<()> {
        let mut builder = StringDictionaryBuilder::<Int32Type>::new();
        builder.append("shared-a")?;
        builder.append("shared-b")?;
        let batch = RecordBatch::try_from_iter([("value", Arc::new(builder.finish()) as _)])?;
        let fixture = Fixture::with_partitions(
            batch.schema(),
            vec![vec![batch.clone()], vec![batch]],
            usize::MAX,
        )
        .await?;

        let streams = (0..2)
            .map(|partition| fixture.stream(partition))
            .collect::<Result<Vec<_>>>()?;
        let batches = futures::future::try_join_all(
            streams
                .into_iter()
                .map(|stream| stream.try_collect::<Vec<_>>()),
        )
        .await?;

        for partition in batches {
            assert_eq!(partition.len(), 1);
            assert_eq!(
                array_value_to_string(partition[0].column(0), 0)?,
                "shared-a"
            );
            assert_eq!(
                array_value_to_string(partition[0].column(0), 1)?,
                "shared-b"
            );
        }
        assert_eq!(fixture.ctx.memory_pool().reserved(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn shared_encoder_preserves_noncontiguous_request_order() -> Result<()> {
        let batches = [10, 20, 30]
            .into_iter()
            .map(|value| {
                RecordBatch::try_from_iter([(
                    "value",
                    Arc::new(Int32Array::from(vec![value])) as _,
                )])
                .map_err(DataFusionError::from)
            })
            .collect::<Result<Vec<_>>>()?;
        let fixture = Fixture::with_partitions(
            batches[0].schema(),
            batches.into_iter().map(|batch| vec![batch]).collect(),
            usize::MAX,
        )
        .await?;
        let mut client = DefaultChannelResolver::default()
            .get_worker_client_for_url(&fixture._worker.url)
            .await?;
        let streams = client
            .execute_task(
                Default::default(),
                ExecuteTaskRequest {
                    task_key: TaskKey {
                        query_id: fixture.stage.query_id,
                        stage_id: fixture.stage.num,
                        task_number: 0,
                    },
                    target_partitions: vec![2, 0],
                    producer_head: ProducerHead::None,
                },
                ExecutionPlanMetricsSet::default(),
                &fixture.ctx,
            )
            .await?;
        let batches = futures::future::try_join_all(
            streams
                .into_iter()
                .map(|stream| stream.try_collect::<Vec<_>>()),
        )
        .await?;

        let values = batches
            .iter()
            .map(|partition| {
                partition[0]
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0)
            })
            .collect::<Vec<_>>();
        assert_eq!(values, vec![30, 10]);
        assert_eq!(fixture.ctx.memory_pool().reserved(), 0);
        Ok(())
    }

    fn assert_values(batches: &[RecordBatch]) {
        let values: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(values, (0..1024).collect::<Vec<_>>());
    }

    struct Fixture {
        pool: WorkerConnectionPool,
        ctx: Arc<TaskContext>,
        stage: RemoteStage,
        _worker: TcpWorkerHandle,
    }

    impl Fixture {
        async fn new() -> Result<Self> {
            let batch = RecordBatch::try_from_iter([(
                "id",
                Arc::new(Int32Array::from_iter_values(0..1024)) as _,
            )])?;
            Self::with_partitions(batch.schema(), vec![vec![batch.clone()], vec![batch]], 128).await
        }

        async fn with_partitions(
            schema: datafusion::arrow::datatypes::SchemaRef,
            partitions: Vec<Vec<RecordBatch>>,
            buffer_budget_bytes: usize,
        ) -> Result<Self> {
            let worker = TcpWorkerHandle::spawn(0, schema, partitions, None).await?;
            let query_id = Uuid::new_v4();
            worker.register_plan(query_id).await?;
            let ctx = SessionContext::new()
                .with_distributed_option_extension(DistributedConfig::default())
                .with_distributed_channel_resolver(DefaultChannelResolver::default())
                .with_distributed_worker_connection_buffer_budget_bytes(buffer_budget_bytes)?
                .task_ctx();
            let stage = RemoteStage {
                query_id,
                num: 0,
                workers: vec![worker.url.clone()],
                runtime_stats: Arc::new(RuntimeStatistics::default()),
            };
            Ok(Self {
                pool: WorkerConnectionPool::new(1),
                ctx,
                stage,
                _worker: worker,
            })
        }

        fn stream(&self, partition: usize) -> Result<BoxStream<'static, Result<RecordBatch>>> {
            self.stream_range(partition, 0..2)
        }

        fn stream_range(
            &self,
            partition: usize,
            target_partition_range: Range<usize>,
        ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
            self.pool.execute(
                &self.stage,
                0,
                PartitionMapping {
                    target_partition_range,
                    target_partition: partition,
                    consumer_partition: partition,
                },
                ProducerHead::None,
                &self.ctx,
            )
        }

        async fn wait_for_setup(&self) -> Result<()> {
            let ready = self.pool.lazy_stream_groups[0]
                .get(&(0..2))
                .unwrap()
                .ready
                .clone();
            ready.await.map_err(DataFusionError::Shared)
        }
    }
}
