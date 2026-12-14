use super::TASK_KEY_QUERY_ID_HEADER;
use super::errors::{datafusion_error_to_tonic_status, map_status_to_datafusion_error};
use super::generated::worker as pb;
use super::spawn_select_all::spawn_select_all;

use crate::common::{array_slice_size, deserialize_uuid, now_ns};
use crate::metrics::df_metrics_set_to_proto;
use crate::protocol::grpc::{ObservabilityServiceImpl, ObservabilityServiceServer};
use crate::{
    ApplyDynamicFilter, CoordinatorToWorkerMsg, DistributedConfig, ExecuteTaskRequest, LoadInfo,
    MaybeEncoded, ProducedDynamicFilter, ProducerHead, SetPlanRequest, TaskCompletedDynamicFilters,
    TaskKey, TaskMetrics, WorkUnitBatch, WorkUnitFeedDeclaration, WorkUnitMsg, Worker,
    WorkerResolver, WorkerToCoordinatorMsg,
};

use crate::worker::CoordinatorChannelResult;
use arrow_flight::FlightData;
use arrow_flight::encode::{DictionaryHandling, FlightDataEncoder, FlightDataEncoderBuilder};
use arrow_flight::error::FlightError;
use arrow_select::dictionary::garbage_collect_any_dictionary;
use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, GenericByteViewArray, RecordBatch, RecordBatchOptions, StructArray,
};
use datafusion::arrow::datatypes::{ByteViewType, DataType, Schema};
use datafusion::arrow::ipc::CompressionType;
use datafusion::arrow::ipc::writer::IpcWriteOptions;
use datafusion::common::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion_proto::protobuf;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use prost::Message;
use std::mem::size_of;
use std::sync::Arc;
use tonic::metadata::MetadataMap;
use tonic::{Request, Response, Status, Streaming};
use url::Url;

const RECORD_BATCH_BUFFER_SIZE: usize = 2;
const NESTED_ARRAY_GC_RETAINED_RATIO: usize = 4;

impl Worker {
    /// Converts this [Worker] into a [`WorkerServiceServer`] with high default message size limits.
    ///
    /// This is a convenience method that wraps the endpoint in a [`WorkerServiceServer`] and
    /// configures it with `max_decoding_message_size(usize::MAX)` and
    /// `max_encoding_message_size(usize::MAX)` to avoid message size limitations for internal
    /// communication.
    ///
    /// You can further customize the returned server by chaining additional tonic methods.
    ///
    /// # Example
    ///
    /// ```
    /// # use datafusion_distributed::Worker;
    /// # use datafusion_distributed::grpc::ServerExt;
    /// # use tonic::transport::Server;
    /// # use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    /// # async fn f() {
    ///
    /// let worker = Worker::default();
    /// let server = worker.into_worker_server();
    ///
    /// Server::builder()
    ///     .with_distributed_datafusion_defaults()
    ///     .add_service(Worker::default().into_worker_server())
    ///     .serve(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8080))
    ///     .await;
    ///
    /// # }
    /// ```
    pub fn into_worker_server(self) -> pb::worker_service_server::WorkerServiceServer<Self> {
        pb::worker_service_server::WorkerServiceServer::new(self)
            .max_decoding_message_size(usize::MAX)
            .max_encoding_message_size(usize::MAX)
    }

    /// Creates an [`ObservabilityServiceServer`] that exposes task progress and cluster
    /// worker discovery via the provided [`WorkerResolver`].
    ///
    /// The returned server is meant to be added to the same [`tonic::transport::Server`] as the
    /// Flight service — gRPC multiplexes both services on a single port.
    pub fn with_observability_service(
        &self,
        worker_resolver: Arc<dyn WorkerResolver + Send + Sync>,
    ) -> ObservabilityServiceServer<ObservabilityServiceImpl> {
        ObservabilityServiceServer::new(ObservabilityServiceImpl::new(
            self.task_data_entries.clone(),
            worker_resolver,
        ))
    }
}

/// Implementation of the `worker.proto` specification based on the generated Rust stubs.
///
/// The methods are delegated to plan `impl Worker` implementations so that they can be implemented
/// in different files.
#[async_trait]
impl pb::worker_service_server::WorkerService for Worker {
    type CoordinatorChannelStream = BoxStream<'static, Result<pb::WorkerToCoordinatorMsg, Status>>;

    async fn coordinator_channel(
        &self,
        request: Request<Streaming<pb::CoordinatorToWorkerMsg>>,
    ) -> Result<Response<Self::CoordinatorChannelStream>, Status> {
        let (metadata, _ext, mut body) = request.into_parts();

        let msg = body
            .message()
            .await?
            .ok_or_else(empty("Coordinator stream"))?
            .inner
            .ok_or_else(missing("CoordinatorToWorkerMsg.inner"))?;
        let pb::coordinator_to_worker_msg::Inner::SetPlanRequest(set_plan_request) = msg else {
            return Err(Status::invalid_argument(
                "First Coordinator to Worker message must be SetPlanRequest",
            ));
        };

        let set_plan_request = decode_set_plan_request(set_plan_request)?;
        check_task_key_headers(&metadata, &set_plan_request.task_key)?;

        let input_stream = body
            .map_err(map_status_to_datafusion_error)
            .map(move |msg| {
                decode_coordinator_to_worker_msg(msg?).map_err(map_status_to_datafusion_error)
            })
            .boxed();

        let CoordinatorChannelResult { task_ctx, stream } = self
            .coordinator_channel(metadata.into_headers(), set_plan_request, input_stream)
            .await
            .map_err(datafusion_error_to_tonic_status)?;

        let output_stream = stream
            .map(move |msg| match msg {
                Ok(msg) => encode_worker_to_coordinator_msg(msg, &task_ctx),
                Err(err) => Err(datafusion_error_to_tonic_status(err)),
            })
            .boxed();

        Ok(Response::new(output_stream))
    }

    type ExecuteTaskStream = BoxStream<'static, Result<FlightData, Status>>;

    async fn execute_task(
        &self,
        request: Request<pb::ExecuteTaskRequest>,
    ) -> Result<Response<Self::ExecuteTaskStream>, Status> {
        let (metadata, _ext, body) = request.into_parts();
        let request = decode_execute_task_request(body).await?;
        check_task_key_headers(&metadata, &request.task_key)?;
        let partition_range = request.target_partition_start..request.target_partition_end;

        let (arrow_streams, task_ctx) = self
            .execute_task(request)
            .await
            .map_err(datafusion_error_to_tonic_status)?;

        let d_cfg = DistributedConfig::from_config_options(task_ctx.session_config().options())
            .map_err(datafusion_error_to_tonic_status)?;

        let compression = match d_cfg.compression.as_str() {
            "lz4" => Some(CompressionType::LZ4_FRAME),
            "zstd" => Some(CompressionType::ZSTD),
            "none" => None,
            v => Err(Status::invalid_argument(format!(
                "Unknown compression type {v}"
            )))?,
        };
        let mut flight_streams = Vec::with_capacity(arrow_streams.len());
        for (partition, arrow_stream) in partition_range.zip(arrow_streams) {
            let flight_stream =
                build_flight_data_stream(arrow_stream, compression)?.map(move |msg| {
                    // For each FlightData produced by this stream, mark it with the appropriate
                    // partition. This stream will be merged with several others from other partitions,
                    // so marking it with the original partition allows it to be deconstructed into
                    // the original per-partition streams in later steps.
                    let flight_data = pb::FlightAppMetadata {
                        partition: partition as u64,
                        created_timestamp_unix_nanos: now_ns::<u64>(),
                    };
                    msg.map(|v| v.with_app_metadata(flight_data.encode_to_vec()))
                });

            flight_streams.push(flight_stream);
        }

        // Merge all the per-partition streams into one. Each message in the stream is marked with
        // the original partition, so they can be reconstructed at the other side of the boundary.
        let memory_pool = Arc::clone(&task_ctx.runtime_env().memory_pool);
        let stream = spawn_select_all(flight_streams, memory_pool, RECORD_BATCH_BUFFER_SIZE);

        Ok(Response::new(Box::pin(stream.map_err(|err| match err {
            FlightError::Tonic(status) => *status,
            _ => Status::internal(format!("Error during flight stream: {err}")),
        }))))
    }

    async fn get_worker_info(
        &self,
        _request: Request<pb::GetWorkerInfoRequest>,
    ) -> Result<Response<pb::GetWorkerInfoResponse>, Status> {
        Ok(Response::new(pb::GetWorkerInfoResponse {
            version: self.version().to_string(),
        }))
    }
}

fn decode_coordinator_to_worker_msg(
    msg: pb::CoordinatorToWorkerMsg,
) -> Result<CoordinatorToWorkerMsg, Status> {
    Ok(
        match msg
            .inner
            .ok_or_else(missing("CoordinatorToWorkerMsg.inner"))?
        {
            pb::coordinator_to_worker_msg::Inner::SetPlanRequest(_) => {
                return Err(Status::invalid_argument(
                    "SetPlanRequest must be the first coordinator message",
                ));
            }
            pb::coordinator_to_worker_msg::Inner::WorkUnitBatch(batch) => {
                CoordinatorToWorkerMsg::WorkUnitBatch(decode_work_unit_batch(batch)?)
            }
            pb::coordinator_to_worker_msg::Inner::WorkUnitEos(_) => {
                CoordinatorToWorkerMsg::WorkUnitEos
            }
            pb::coordinator_to_worker_msg::Inner::KickOffSampling(_) => {
                CoordinatorToWorkerMsg::KickOffSampling
            }
            pb::coordinator_to_worker_msg::Inner::ApplyDynamicFilter(filter) => {
                let producer_schema =
                    protobuf::Schema::decode(filter.producer_schema.as_slice())
                        .map_err(|error| Status::invalid_argument(error.to_string()))?;
                let producer_schema = Schema::try_from(&producer_schema).map_err(|error| {
                    datafusion_error_to_tonic_status(DataFusionError::from(error))
                })?;
                CoordinatorToWorkerMsg::ApplyDynamicFilter(Box::new(ApplyDynamicFilter {
                    expression_id: filter.expression_id,
                    expression: MaybeEncoded::Encoded(filter.expression_proto),
                    producer_schema: Arc::new(producer_schema),
                }))
            }
        },
    )
}

fn decode_set_plan_request(request: pb::SetPlanRequest) -> Result<SetPlanRequest, Status> {
    Ok(SetPlanRequest {
        task_key: decode_task_key(request.task_key.ok_or_else(missing("task_key"))?)?,
        task_count: request.task_count as usize,
        plan: MaybeEncoded::Encoded(request.plan_proto),
        work_unit_feed_declarations: request
            .work_unit_feed_declarations
            .into_iter()
            .map(decode_work_unit_feed_declaration)
            .collect::<Result<_, _>>()?,
        target_worker_url: parse_url(&request.target_worker_url, "target_worker_url")?,
        query_start_time_ns: request.query_start_time_ns as usize,
        dynamic_filter_remote_producer_ids: request.dynamic_filter_remote_producer_ids,
    })
}

async fn decode_execute_task_request(
    request: pb::ExecuteTaskRequest,
) -> Result<ExecuteTaskRequest, Status> {
    Ok(ExecuteTaskRequest {
        task_key: decode_task_key(request.task_key.ok_or_else(missing("task_key"))?)?,
        target_partition_start: request.target_partition_start as usize,
        target_partition_end: request.target_partition_end as usize,
        producer_head: decode_producer_head(
            request.producer_head.ok_or_else(missing("producer_head"))?,
        ),
    })
}

pub(super) fn decode_producer_head(proto: pb::execute_task_request::ProducerHead) -> ProducerHead {
    match proto {
        pb::execute_task_request::ProducerHead::None(_) => ProducerHead::None,
        pb::execute_task_request::ProducerHead::Broadcast(v) => ProducerHead::BroadcastExec {
            output_partitions: v.output_partitions as usize,
        },
        pb::execute_task_request::ProducerHead::Repartition(v) => ProducerHead::RepartitionExec {
            partitioning: MaybeEncoded::Encoded(v.partitioning),
            preserve_order: v.preserve_order,
        },
    }
}

fn encode_worker_to_coordinator_msg(
    msg: WorkerToCoordinatorMsg,
    task_ctx: &Arc<TaskContext>,
) -> Result<pb::WorkerToCoordinatorMsg, Status> {
    Ok(pb::WorkerToCoordinatorMsg {
        inner: Some(match msg {
            WorkerToCoordinatorMsg::TaskMetrics(task_metrics) => {
                pb::worker_to_coordinator_msg::Inner::TaskMetrics(encode_task_metrics(
                    task_metrics,
                )?)
            }
            WorkerToCoordinatorMsg::LoadInfo(load_info) => {
                pb::worker_to_coordinator_msg::Inner::LoadInfo(encode_load_info(load_info))
            }
            WorkerToCoordinatorMsg::LoadInfoEos => {
                pb::worker_to_coordinator_msg::Inner::LoadInfoEos(true)
            }
            WorkerToCoordinatorMsg::TaskCompletedDynamicFilters(filters) => {
                pb::worker_to_coordinator_msg::Inner::TaskCompletedDynamicFilters(
                    encode_task_completed_dynamic_filters(filters, task_ctx)?,
                )
            }
            WorkerToCoordinatorMsg::ProducedDynamicFilter(filter) => {
                pb::worker_to_coordinator_msg::Inner::ProducedDynamicFilter(
                    encode_produced_dynamic_filter(*filter, task_ctx)?,
                )
            }
        }),
    })
}

fn encode_produced_dynamic_filter(
    filter: ProducedDynamicFilter,
    task_ctx: &Arc<TaskContext>,
) -> Result<pb::ProducedDynamicFilter, Status> {
    Ok(pb::ProducedDynamicFilter {
        expression_id: filter.expression_id,
        expression_proto: filter
            .expression
            .encode(task_ctx)
            .map_err(datafusion_error_to_tonic_status)?,
    })
}

fn encode_task_completed_dynamic_filters(
    filters: TaskCompletedDynamicFilters,
    task_ctx: &Arc<TaskContext>,
) -> Result<pb::TaskCompletedDynamicFilters, Status> {
    Ok(pb::TaskCompletedDynamicFilters {
        filters: filters
            .filters
            .into_iter()
            .map(|filter| {
                Ok(pb::DynamicFilter {
                    expression_id: filter.expression_id,
                    expression_proto: filter
                        .expression
                        .encode(task_ctx)
                        .map_err(datafusion_error_to_tonic_status)?,
                })
            })
            .collect::<Result<_, Status>>()?,
    })
}

fn encode_task_metrics(task_metrics: TaskMetrics) -> Result<pb::TaskMetrics, Status> {
    Ok(pb::TaskMetrics {
        pre_order_plan_metrics: task_metrics
            .pre_order_plan_metrics
            .into_iter()
            .map(|metrics_set| {
                df_metrics_set_to_proto(&metrics_set).map_err(datafusion_error_to_tonic_status)
            })
            .collect::<Result<_, _>>()?,
        task_metrics: Some(
            df_metrics_set_to_proto(&task_metrics.task_metrics)
                .map_err(datafusion_error_to_tonic_status)?,
        ),
    })
}

fn encode_load_info(load_info: LoadInfo) -> pb::LoadInfo {
    pb::LoadInfo {
        partition: load_info.partition as u64,
        rows_ready: load_info.rows_ready as u64,
        per_column_bytes_ready: load_info
            .per_column_bytes_ready
            .into_iter()
            .map(|bytes| bytes as u64)
            .collect(),
        per_column_ndv_percentage: load_info.per_column_ndv_percentage,
        per_column_null_percentage: load_info.per_column_null_percentage,
        rows_pulled_from_leaf: load_info.rows_pulled_from_leaf as u64,
        reached_eos: load_info.reached_eos,
    }
}

fn decode_work_unit_batch(batch: pb::WorkUnitBatch) -> Result<WorkUnitBatch, Status> {
    Ok(WorkUnitBatch {
        batch: batch
            .batch
            .into_iter()
            .map(decode_work_unit)
            .collect::<Result<_, _>>()?,
    })
}

fn decode_work_unit(work_unit: pb::WorkUnit) -> Result<WorkUnitMsg, Status> {
    Ok(WorkUnitMsg {
        id: deserialize_uuid(&work_unit.id).map_err(datafusion_error_to_tonic_status)?,
        partition: work_unit.partition as usize,
        body: MaybeEncoded::Encoded(work_unit.body),
        created_timestamp_unix_nanos: work_unit.created_timestamp_unix_nanos as usize,
        sent_timestamp_unix_nanos: work_unit.sent_timestamp_unix_nanos as usize,
        received_timestamp_unix_nanos: work_unit.received_timestamp_unix_nanos as usize,
        processed_timestamp_unix_nanos: work_unit.processed_timestamp_unix_nanos as usize,
    })
}

fn decode_work_unit_feed_declaration(
    declaration: pb::set_plan_request::WorkUnitFeedDeclaration,
) -> Result<WorkUnitFeedDeclaration, Status> {
    Ok(WorkUnitFeedDeclaration {
        id: deserialize_uuid(&declaration.id).map_err(datafusion_error_to_tonic_status)?,
        partitions: declaration.partitions as usize,
    })
}

fn decode_task_key(task_key: pb::TaskKey) -> Result<TaskKey, Status> {
    Ok(TaskKey {
        query_id: deserialize_uuid(&task_key.query_id).map_err(datafusion_error_to_tonic_status)?,
        stage_id: task_key.stage_id as usize,
        task_number: task_key.task_number as usize,
    })
}

fn parse_url(value: &str, field: &'static str) -> Result<Url, Status> {
    Url::parse(value)
        .map_err(|err| Status::invalid_argument(format!("Invalid field '{field}': {err}")))
}

fn empty(stream_name: &'static str) -> impl FnOnce() -> Status {
    move || Status::invalid_argument(format!("Empty {stream_name}"))
}

fn missing(field: &'static str) -> impl FnOnce() -> Status {
    move || Status::invalid_argument(format!("Missing field '{field}'"))
}

fn build_flight_data_stream(
    stream: SendableRecordBatchStream,
    compression_type: Option<CompressionType>,
) -> datafusion::common::Result<FlightDataEncoder, Status> {
    let stream = FlightDataEncoderBuilder::new()
        .with_options(
            IpcWriteOptions::default()
                .try_with_compression(compression_type)
                .map_err(|err| Status::internal(err.to_string()))?,
        )
        .with_schema(stream.schema())
        // This tells the encoder to send dictionaries across the wire as-is.
        // The alternative (`DictionaryHandling::Hydrate`) would expand the dictionaries
        // into their value types, which can potentially blow up the size of the data transfer.
        // The main reason to use `DictionaryHandling::Hydrate` is for compatibility with clients
        // that do not support dictionaries, but since we are using the same server/client on both
        // sides, we can safely use `DictionaryHandling::Resend`.
        // Note that we do garbage collection of unused dictionary values above, so we are not sending
        // unused dictionary values over the wire.
        .with_dictionary_handling(DictionaryHandling::Resend)
        // Set max flight data size to unlimited.
        // This requires servers and clients to also be configured to handle unlimited sizes.
        // Using unlimited sizes avoids splitting RecordBatches into multiple FlightData messages,
        // which could add significant overhead for large RecordBatches.
        // The only reason to split them really is if the client/server are configured with a message size limit,
        // which mainly makes sense in a public network scenario where you want to avoid DoS attacks.
        // Since all of our Arrow Flight communication happens within trusted data plane networks,
        // we can safely use unlimited sizes here.
        .with_max_flight_data_size(usize::MAX)
        .build(
            stream
                // Apply garbage collection of dictionary and view arrays before sending over the network
                .and_then(|rb| std::future::ready(garbage_collect_arrays(rb)))
                .map_err(|err| FlightError::Tonic(Box::new(datafusion_error_to_tonic_status(err)))),
        );
    Ok(stream)
}

/// Garbage collects values sub-arrays.
///
/// We apply this before sending RecordBatches over the network to avoid sending
/// values that are not referenced by any dictionary keys or buffers that are not used.
///
/// Unused values can arise from operations such as filtering, where
/// some keys may no longer be referenced in the filtered result.
fn garbage_collect_arrays(
    batch: RecordBatch,
) -> datafusion::common::Result<RecordBatch, DataFusionError> {
    let (schema, arrays, row_count) = batch.into_parts();

    let arrays = arrays
        .into_iter()
        .map(|array| -> datafusion::common::Result<ArrayRef> {
            if let Some(array) = array.as_any_dictionary_opt() {
                Ok(garbage_collect_any_dictionary(array)?)
            } else if let Some(array) = array.as_string_view_opt() {
                Ok(Arc::new(array.gc()) as Arc<dyn Array>)
            } else if let Some(array) = array.as_binary_view_opt() {
                Ok(Arc::new(array.gc()) as Arc<dyn Array>)
            } else {
                garbage_collect_nested_array(array)
            }
        })
        .collect::<datafusion::common::Result<Vec<_>, _>>()?;

    Ok(RecordBatch::try_new_with_options(
        schema,
        arrays,
        &RecordBatchOptions::new().with_row_count(Some(row_count)),
    )?)
}

/// Compacts view arrays nested in structs only when their retained buffers are more than four times
/// larger than their referenced values.
///
/// Rebuild only the struct ancestors of compacted views, preserving the original arrays when none
/// of their children need compaction.
fn garbage_collect_nested_array(array: ArrayRef) -> datafusion::common::Result<ArrayRef> {
    match array.data_type() {
        DataType::Utf8View if should_gc_nested_view(array.as_string_view()) => {
            Ok(Arc::new(array.as_string_view().gc()))
        }
        DataType::BinaryView if should_gc_nested_view(array.as_binary_view()) => {
            Ok(Arc::new(array.as_binary_view().gc()))
        }
        DataType::Struct(_) => {
            let struct_array = array.as_struct();
            let mut compacted_columns: Option<Vec<ArrayRef>> = None;
            for (index, column) in struct_array.columns().iter().enumerate() {
                let compacted = garbage_collect_nested_array(Arc::clone(column))?;
                match &mut compacted_columns {
                    Some(columns) => columns.push(compacted),
                    None if !Arc::ptr_eq(column, &compacted) => {
                        let mut columns = struct_array.columns()[..index].to_vec();
                        columns.push(compacted);
                        compacted_columns = Some(columns);
                    }
                    None => {}
                }
            }

            let Some(columns) = compacted_columns else {
                return Ok(array);
            };

            Ok(Arc::new(StructArray::try_new_with_length(
                struct_array.fields().clone(),
                columns,
                struct_array.nulls().cloned(),
                struct_array.len(),
            )?))
        }
        _ => Ok(array),
    }
}

fn should_gc_nested_view<T: ByteViewType>(array: &GenericByteViewArray<T>) -> bool {
    let referenced_bytes = array_slice_size(array);
    let retained_bytes = array
        .data_buffers()
        .iter()
        .fold(
            array.len().saturating_mul(size_of::<u128>()),
            |size, buffer| size.saturating_add(buffer.len()),
        )
        .saturating_add(usize::from(array.nulls().is_some()) * array.len().div_ceil(8));
    retained_bytes > referenced_bytes.saturating_mul(NESTED_ARRAY_GC_RETAINED_RATIO)
}

/// Refuses a call whose task key headers do not name the [TaskKey] decoded from its body, so a
/// layer that authorized the headers authorized the task the worker acts on.
fn check_task_key_headers(metadata: &MetadataMap, task_key: &TaskKey) -> Result<(), Status> {
    let mut query_ids = metadata.get_all(TASK_KEY_QUERY_ID_HEADER).iter();
    let Some(query_id) = query_ids.next() else {
        return Ok(());
    };
    if query_ids.next().is_some()
        || query_id.as_encoded_bytes() != task_key.query_id.to_string().as_bytes()
    {
        return Err(Status::invalid_argument(format!(
            "{TASK_KEY_QUERY_ID_HEADER} must appear at most once and match the request's task key"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_flight::decode::FlightRecordBatchStream;
    use datafusion::arrow::array::{BinaryViewArray, StringViewArray, StructArray};
    use datafusion::arrow::buffer::NullBuffer;
    use datafusion::arrow::datatypes::{Field, Fields};
    use datafusion::physical_expr::expressions::lit;
    use datafusion::prelude::SessionContext;
    use futures::stream;

    #[tokio::test]
    async fn garbage_collects_sparse_nested_views_before_flight_encoding() {
        let original = nested_view_batch(1024, 4);
        let original_flight_data = encode_flight_data(original.clone()).await;

        let compacted = garbage_collect_arrays(original.clone()).unwrap();
        assert_eq!(compacted, original);
        let compacted_flight_data = encode_flight_data(compacted).await;

        let original_bytes = encoded_flight_data_size(&original_flight_data);
        let compacted_bytes = encoded_flight_data_size(&compacted_flight_data);
        assert!(
            compacted_bytes.saturating_mul(8) < original_bytes,
            "expected nested view GC to reduce FlightData by at least 8x, before={original_bytes}, after={compacted_bytes}"
        );

        let decoded = FlightRecordBatchStream::new_from_flight_data(stream::iter(
            compacted_flight_data.into_iter().map(Ok),
        ))
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
        assert_eq!(decoded, vec![original]);
    }

    #[test]
    fn keeps_dense_nested_view_buffers() {
        let original = nested_view_batch(4, 4);
        let original_column = Arc::clone(original.column(0));

        let compacted = garbage_collect_arrays(original).unwrap();

        assert!(Arc::ptr_eq(&original_column, compacted.column(0)));
    }

    #[test]
    fn ignores_unused_null_buffer_capacity() {
        let mut values = vec![Some("inline"); 16_384];
        *values.last_mut().unwrap() = None;
        let view = StringViewArray::from(values).slice(0, 4);
        assert!(view.nulls().is_some());

        let fields = Fields::from(vec![Field::new("string", DataType::Utf8View, false)]);
        let nested = StructArray::try_new(fields.clone(), vec![Arc::new(view)], None).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "nested",
            DataType::Struct(fields),
            false,
        )]));
        let original = RecordBatch::try_new(schema, vec![Arc::new(nested)]).unwrap();
        let original_column = Arc::clone(original.column(0));

        let compacted = garbage_collect_arrays(original).unwrap();

        assert!(Arc::ptr_eq(&original_column, compacted.column(0)));
    }

    #[test]
    fn compacts_only_sparse_nested_view_buffers() {
        let sparse_strings = (0..1024)
            .map(|i| format!("string-{i:04}-{}", "x".repeat(120)))
            .collect::<Vec<_>>();
        let dense_binaries = (0..4).map(|i| vec![i as u8; 128]).collect::<Vec<_>>();
        let fields = Fields::from(vec![
            Field::new("binary", DataType::BinaryView, false),
            Field::new("string", DataType::Utf8View, false),
        ]);
        let nested = StructArray::try_new(
            fields.clone(),
            vec![
                Arc::new(BinaryViewArray::from_iter_values(&dense_binaries)),
                Arc::new(StringViewArray::from_iter_values(&sparse_strings).slice(0, 4)),
            ],
            None,
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "nested",
            DataType::Struct(fields),
            false,
        )]));
        let original = RecordBatch::try_new(schema, vec![Arc::new(nested)]).unwrap();
        let original_nested = original.column(0).as_struct();
        let original_dense = Arc::clone(&original_nested.columns()[0]);
        let original_sparse = Arc::clone(&original_nested.columns()[1]);

        let compacted = garbage_collect_arrays(original).unwrap();
        let compacted = compacted.column(0).as_struct();

        assert!(Arc::ptr_eq(&original_dense, &compacted.columns()[0]));
        assert!(!Arc::ptr_eq(&original_sparse, &compacted.columns()[1]));
    }

    #[test]
    fn preserves_sliced_struct_schema_and_nulls() {
        let original = nested_view_batch(1024, 8);
        let schema = original.schema();
        let sliced =
            RecordBatch::try_new(Arc::clone(&schema), vec![original.column(0).slice(2, 4)])
                .unwrap();

        let compacted = garbage_collect_arrays(sliced.clone()).unwrap();

        assert_eq!(compacted.schema(), schema);
        assert_eq!(compacted, sliced);
    }

    #[test]
    fn encode_produced_dynamic_filter() {
        let expression = lit(true);
        let task_ctx = SessionContext::new().task_ctx();
        let expected = MaybeEncoded::Decoded(Arc::clone(&expression))
            .encode(&task_ctx)
            .unwrap();
        let encoded = encode_worker_to_coordinator_msg(
            WorkerToCoordinatorMsg::ProducedDynamicFilter(Box::new(ProducedDynamicFilter {
                expression_id: 42,
                expression: MaybeEncoded::Decoded(expression),
            })),
            &task_ctx,
        )
        .unwrap();

        let Some(pb::worker_to_coordinator_msg::Inner::ProducedDynamicFilter(encoded)) =
            encoded.inner
        else {
            panic!("expected produced dynamic filter");
        };
        assert_eq!(encoded.expression_id, 42);
        assert_eq!(encoded.expression_proto, expected);
    }

    #[test]
    fn check_task_key_headers_refuses_a_query_id_naming_another_query_or_sent_twice() {
        let key = TaskKey {
            query_id: uuid::Uuid::new_v4(),
            stage_id: 1,
            task_number: 0,
        };
        let check = |query_ids: &[uuid::Uuid]| {
            let mut metadata = MetadataMap::new();
            for query_id in query_ids {
                metadata.append(
                    TASK_KEY_QUERY_ID_HEADER,
                    query_id.to_string().parse().unwrap(),
                );
            }
            check_task_key_headers(&metadata, &key)
        };
        assert!(check(&[]).is_ok());
        assert!(check(&[key.query_id]).is_ok());
        assert!(check(&[uuid::Uuid::new_v4()]).is_err());
        assert!(check(&[key.query_id, key.query_id]).is_err());
    }

    fn nested_view_batch(retained_rows: usize, selected_rows: usize) -> RecordBatch {
        let strings = (0..retained_rows)
            .map(|i| format!("string-{i:04}-{}", "x".repeat(120)))
            .collect::<Vec<_>>();
        let binaries = (0..retained_rows)
            .map(|i| vec![i as u8; 128])
            .collect::<Vec<_>>();

        let string_views = StringViewArray::from_iter_values(&strings).slice(0, selected_rows);
        let binary_views = BinaryViewArray::from_iter_values(&binaries).slice(0, selected_rows);
        let fields = Fields::from(vec![
            Field::new("string", DataType::Utf8View, false),
            Field::new("binary", DataType::BinaryView, false),
        ]);
        let inner = StructArray::try_new(
            fields.clone(),
            vec![Arc::new(string_views), Arc::new(binary_views)],
            Some(NullBuffer::from_iter(
                (0..selected_rows).map(|index| index != 1),
            )),
        )
        .unwrap();
        let nested_fields = Fields::from(vec![Field::new("inner", DataType::Struct(fields), true)]);
        let nested = StructArray::try_new(
            nested_fields.clone(),
            vec![Arc::new(inner)],
            Some(NullBuffer::from_iter(
                (0..selected_rows).map(|index| index != 2),
            )),
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "nested",
            DataType::Struct(nested_fields),
            true,
        )]));

        RecordBatch::try_new(schema, vec![Arc::new(nested)]).unwrap()
    }

    async fn encode_flight_data(batch: RecordBatch) -> Vec<FlightData> {
        let schema = batch.schema();
        let stream = stream::iter(vec![Ok::<_, FlightError>(batch)]);

        FlightDataEncoderBuilder::new()
            .with_options(IpcWriteOptions::default())
            .with_schema(schema)
            .with_dictionary_handling(DictionaryHandling::Resend)
            .with_max_flight_data_size(usize::MAX)
            .build(stream)
            .try_collect()
            .await
            .unwrap()
    }

    fn encoded_flight_data_size(flight_data: &[FlightData]) -> usize {
        flight_data.iter().map(Message::encoded_len).sum()
    }
}
