use super::errors::datafusion_error_to_tonic_status;
use super::worker_service::{garbage_collect_arrays, with_partition_metadata};
use arrow_flight::FlightData;
use arrow_flight::error::FlightError;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::ipc::CompressionType;
use datafusion::arrow::ipc::writer::{
    DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions,
};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::SendableRecordBatchStream;
use futures::stream::BoxStream;
use futures::{StreamExt, stream};
use moka::future::Cache;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use tonic::Status;

/// Cache key identifying a single `RecordBatch` produced by a [`crate::BroadcastExec`] task.
///
/// Every consumer of the same `real_partition` receives the exact same sequence of batches in the
/// same order, so `(real_partition, batch_idx)` uniquely identifies a batch within a task's
/// [`BroadcastFlightDataCache`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct BroadcastBatchKey {
    real_partition: usize,
    batch_idx: usize,
}

struct BroadcastBatchValue {
    frames: Vec<FlightData>,
    remaining_consumers: AtomicUsize,
}

/// Per-task cache of GC'd and IPC-encoded [`FlightData`] frames keyed by [`BroadcastBatchKey`]
/// for broadcast tasks. Each entry is evicted automatically once all expected consumers have read
/// it, and any remaining entries are dropped when the task's `TaskData` is released.
///
/// Note: this module mirrors upstream `arrow_flight::encode::FlightDataEncoder` (with
/// `DictionaryHandling::Resend` and unlimited message size) plus a per-batch caching layer.
/// When upgrading Arrow, review upstream changes to `FlightDataEncoder` and port any relevant
/// fixes or improvements here.
#[derive(Default)]
pub(crate) struct BroadcastFlightDataCache {
    cache: OnceLock<Cache<BroadcastBatchKey, Arc<BroadcastBatchValue>>>,
}

impl BroadcastFlightDataCache {
    fn cache(&self) -> &Cache<BroadcastBatchKey, Arc<BroadcastBatchValue>> {
        self.cache.get_or_init(|| Cache::builder().build())
    }

    async fn get_or_encode(
        &self,
        key: BroadcastBatchKey,
        consumer_count: usize,
        batch: RecordBatch,
        options: &IpcWriteOptions,
        write_ctx: &mut IpcWriteContext,
    ) -> Result<Arc<BroadcastBatchValue>, Status> {
        let cache = self.cache();
        let entry = cache
            .try_get_with(key, async {
                let frames = encode_batch(batch, options, write_ctx)?;
                Ok::<_, Status>(Arc::new(BroadcastBatchValue {
                    frames,
                    remaining_consumers: AtomicUsize::new(consumer_count),
                }))
            })
            .await
            .map_err(|err| err.as_ref().clone())?;

        if entry.remaining_consumers.fetch_sub(1, Ordering::AcqRel) == 1 {
            cache.invalidate(&key).await;
        }
        Ok(entry)
    }
}

/// Encodes `stream` into [`FlightData`] frames while caching GC'd + IPC-encoded batches keyed by
/// [`BroadcastBatchKey`] across all `consumer_count` concurrent broadcast consumers of the same
/// task.
pub(super) fn build_cached_flight_data_stream(
    cache: Arc<BroadcastFlightDataCache>,
    stream: SendableRecordBatchStream,
    compression_type: Option<CompressionType>,
    partition: usize,
    real_partition: usize,
    consumer_count: usize,
) -> Result<BoxStream<'static, std::result::Result<FlightData, FlightError>>> {
    let write_options = IpcWriteOptions::default().try_with_compression(compression_type)?;
    let schema = stream.schema();
    let schema_data =
        with_partition_metadata(partition, Ok(encode_schema(&schema, &write_options)));

    let batch_stream = stream::unfold(
        (
            stream.enumerate(),
            cache,
            write_options,
            IpcWriteContext::default(),
        ),
        move |(mut stream, cache, write_options, mut write_ctx)| async move {
            let (batch_idx, batch_res) = stream.next().await?;
            let frames = match batch_res {
                Err(err) => vec![Err(FlightError::Tonic(Box::new(
                    datafusion_error_to_tonic_status(err),
                )))],
                Ok(batch) if batch.num_rows() == 0 => Vec::new(),
                Ok(batch) => {
                    let key = BroadcastBatchKey {
                        real_partition,
                        batch_idx,
                    };
                    match cache
                        .get_or_encode(key, consumer_count, batch, &write_options, &mut write_ctx)
                        .await
                    {
                        Ok(entry) => entry
                            .frames
                            .iter()
                            .cloned()
                            .map(|frame| with_partition_metadata(partition, Ok(frame)))
                            .collect(),
                        Err(status) => vec![Err(FlightError::Tonic(Box::new(status)))],
                    }
                }
            };
            Some((frames, (stream, cache, write_options, write_ctx)))
        },
    )
    .flat_map(stream::iter);

    Ok(stream::once(async move { schema_data })
        .chain(batch_stream)
        .boxed())
}

fn encode_schema(schema: &SchemaRef, options: &IpcWriteOptions) -> FlightData {
    let data_gen = IpcDataGenerator::default();
    let mut dict_tracker = DictionaryTracker::new(false);
    let encoded = data_gen.schema_to_bytes_with_dictionary_tracker(
        schema.as_ref(),
        &mut dict_tracker,
        options,
    );
    FlightData::from(encoded)
}

fn encode_batch(
    batch: RecordBatch,
    options: &IpcWriteOptions,
    write_ctx: &mut IpcWriteContext,
) -> Result<Vec<FlightData>, Status> {
    let batch = garbage_collect_arrays(batch).map_err(datafusion_error_to_tonic_status)?;
    let data_gen = IpcDataGenerator::default();
    let mut dict_tracker = DictionaryTracker::new(false);
    let _ = data_gen.schema_to_bytes_with_dictionary_tracker(
        batch.schema_ref().as_ref(),
        &mut dict_tracker,
        options,
    );
    let (encoded_dictionaries, encoded_message) = data_gen
        .encode(&batch, &mut dict_tracker, options, write_ctx)
        .map_err(|err| {
            datafusion_error_to_tonic_status(DataFusionError::ArrowError(Box::new(err), None))
        })?;

    let mut frames = Vec::with_capacity(encoded_dictionaries.len() + 1);
    for dict in encoded_dictionaries {
        frames.push(FlightData::from(dict));
    }
    frames.push(FlightData::from(encoded_message));
    Ok(frames)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_flight::decode::FlightRecordBatchStream;
    use datafusion::arrow::array::{DictionaryArray, Int32Array, StringArray, StringViewArray};
    use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use futures::TryStreamExt;
    use insta::assert_snapshot;

    #[tokio::test]
    async fn roundtrips_dictionary_and_view_batches() -> Result<()> {
        let cache = Arc::new(BroadcastFlightDataCache::default());
        let batch = sample_batch()?;

        let decoded = roundtrip(&cache, batch, None, 0, 1).await?;

        assert_snapshot!(pretty_format_batches(&decoded)?, @r"
        +----+-------+-----------+
        | id | cat   | view      |
        +----+-------+-----------+
        | 1  | alpha | hello     |
        | 2  | beta  | world     |
        | 3  | alpha | broadcast |
        +----+-------+-----------+
        ");
        Ok(())
    }

    #[tokio::test]
    async fn roundtrips_with_lz4_compression() -> Result<()> {
        let cache = Arc::new(BroadcastFlightDataCache::default());
        let batch = sample_batch()?;

        let decoded = roundtrip(&cache, batch, Some(CompressionType::LZ4_FRAME), 0, 1).await?;

        assert_snapshot!(pretty_format_batches(&decoded)?, @r"
        +----+-------+-----------+
        | id | cat   | view      |
        +----+-------+-----------+
        | 1  | alpha | hello     |
        | 2  | beta  | world     |
        | 3  | alpha | broadcast |
        +----+-------+-----------+
        ");
        Ok(())
    }

    #[tokio::test]
    async fn evicts_entry_after_all_consumers_read() -> Result<()> {
        let cache = Arc::new(BroadcastFlightDataCache::default());
        let batch = sample_batch()?;

        let consumer0 = roundtrip(&cache, batch.clone(), None, 0, 2).await?;
        cache.cache().run_pending_tasks().await;
        assert_eq!(cache.cache().entry_count(), 1);

        let consumer1 = roundtrip(&cache, batch, None, 1, 2).await?;
        cache.cache().run_pending_tasks().await;
        assert_eq!(cache.cache().entry_count(), 0);

        assert_eq!(consumer0, consumer1);
        Ok(())
    }

    fn sample_batch() -> Result<RecordBatch> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "cat",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
            Field::new("view", DataType::Utf8View, true),
        ]));
        let keys = Int32Array::from(vec![0, 1, 0]);
        let values = Arc::new(StringArray::from(vec!["alpha", "beta", "unused"]));
        let dict = DictionaryArray::<Int32Type>::try_new(keys, values)?;
        let views = StringViewArray::from(vec!["hello", "world", "broadcast"]);
        Ok(RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(dict),
                Arc::new(views),
            ],
        )?)
    }

    async fn roundtrip(
        cache: &Arc<BroadcastFlightDataCache>,
        batch: RecordBatch,
        compression: Option<CompressionType>,
        partition: usize,
        consumer_count: usize,
    ) -> Result<Vec<RecordBatch>> {
        let input = Box::pin(RecordBatchStreamAdapter::new(
            batch.schema(),
            stream::iter(vec![Ok(batch)]),
        ));
        let flight_stream = build_cached_flight_data_stream(
            Arc::clone(cache),
            input,
            compression,
            partition,
            0,
            consumer_count,
        )?;
        Ok(FlightRecordBatchStream::new_from_flight_data(flight_stream)
            .try_collect()
            .await
            .unwrap())
    }
}
