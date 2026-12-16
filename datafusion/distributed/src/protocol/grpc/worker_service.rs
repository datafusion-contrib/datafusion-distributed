use super::TASK_KEY_QUERY_ID_HEADER;
use super::broadcast_flight_data_cache::{
    BroadcastFlightDataCache, build_cached_flight_data_stream,
};
use super::errors::{datafusion_error_to_tonic_status, map_status_to_datafusion_error};
use super::generated::worker as pb;
use super::spawn_select_all::spawn_select_all;

use crate::common::{deserialize_uuid, now_ns};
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
use datafusion::arrow::array::{Array, AsArray, RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::ipc::CompressionType;
use datafusion::arrow::ipc::writer::IpcWriteOptions;
use datafusion::common::{
    DataFusionError, Result, assert_or_internal_err, config_err, internal_datafusion_err,
};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion_proto::protobuf;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use prost::Message;
use std::sync::Arc;
use tonic::metadata::MetadataMap;
use tonic::{Request, Response, Status, Streaming};
use url::Url;

const RECORD_BATCH_BUFFER_SIZE: usize = 2;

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

        let stream = match &request.producer_head {
            ProducerHead::BroadcastExec { output_partitions } => {
                let output_partitions = *output_partitions;
                self.execute_grpc_broadcast_task(request, output_partitions)
                    .await
            }
            ProducerHead::RepartitionExec { .. } => self.execute_grpc_shuffle_task(request).await,
            // Coalesce producer heads can be executed as normal shuffle tasks.
            ProducerHead::None => self.execute_grpc_shuffle_task(request).await,
        }
        .map_err(datafusion_error_to_tonic_status)?;
        Ok(Response::new(stream))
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

impl Worker {
    async fn execute_grpc_broadcast_task(
        &self,
        request: ExecuteTaskRequest,
        output_partitions: usize,
    ) -> Result<BoxStream<'static, Result<FlightData, Status>>> {
        let partition_range = request.target_partition_start..request.target_partition_end;
        // Every consumer task of a [`crate::NetworkBroadcastExec`] requests all `input_partitions`
        // of the producer stage in a single contiguous `target_partition_range`
        // (`off..(off + input_partitions)`), and [`crate::BroadcastExec`] maps each virtual
        // partition `p` to real partition `p % input_partitions` across
        // `output_partitions / input_partitions` consumers.
        let input_partitions = partition_range.len();
        assert_or_internal_err!(!partition_range.is_empty());
        assert_or_internal_err!(partition_range.start.is_multiple_of(input_partitions));
        assert_or_internal_err!(output_partitions.is_multiple_of(input_partitions));

        let (arrow_streams, task_ctx) = self.execute_task(request).await?;
        let compression = parse_compression(&task_ctx)?;
        let cache = task_ctx
            .session_config()
            .get_extension::<BroadcastFlightDataCache>()
            .ok_or_else(|| internal_datafusion_err!("Missing BroadcastFlightDataCache"))?;

        let mut flight_streams = Vec::with_capacity(arrow_streams.len());
        for (partition, arrow_stream) in partition_range.zip(arrow_streams) {
            let flight_stream = build_cached_flight_data_stream(
                Arc::clone(&cache),
                arrow_stream,
                compression,
                partition,
                partition % input_partitions,
            )?;
            flight_streams.push(flight_stream);
        }

        let stream = futures::stream::select_all(flight_streams);
        Ok(Box::pin(stream.map_err(map_flight_err_to_status)))
    }

    async fn execute_grpc_shuffle_task(
        &self,
        request: ExecuteTaskRequest,
    ) -> Result<BoxStream<'static, Result<FlightData, Status>>> {
        let partition_range = request.target_partition_start..request.target_partition_end;
        let (arrow_streams, task_ctx) = self.execute_task(request).await?;
        let compression = parse_compression(&task_ctx)?;
        let mut flight_streams = Vec::with_capacity(arrow_streams.len());
        for (partition, arrow_stream) in partition_range.zip(arrow_streams) {
            let flight_stream = build_flight_data_stream(arrow_stream, compression)?
                .map(move |msg| with_partition_metadata(partition, msg));

            flight_streams.push(flight_stream);
        }

        // Merge all the per-partition streams into one. Each message in the stream is marked with
        // the original partition, so they can be reconstructed at the other side of the boundary.
        let memory_pool = Arc::clone(&task_ctx.runtime_env().memory_pool);
        let stream = spawn_select_all(flight_streams, memory_pool, RECORD_BATCH_BUFFER_SIZE);

        Ok(Box::pin(stream.map_err(map_flight_err_to_status)))
    }
}

fn parse_compression(task_ctx: &TaskContext) -> Result<Option<CompressionType>> {
    let d_cfg = DistributedConfig::from_session_config(task_ctx.session_config())?;
    match d_cfg.compression.as_str() {
        "lz4" => Ok(Some(CompressionType::LZ4_FRAME)),
        "zstd" => Ok(Some(CompressionType::ZSTD)),
        "none" => Ok(None),
        v => config_err!("Unknown compression type {v}"),
    }
}

fn map_flight_err_to_status(err: FlightError) -> Status {
    match err {
        FlightError::Tonic(status) => *status,
        _ => Status::internal(format!("Error during flight stream: {err}")),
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
) -> Result<FlightDataEncoder> {
    let stream = FlightDataEncoderBuilder::new()
        .with_options(IpcWriteOptions::default().try_with_compression(compression_type)?)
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

/// Stamps `msg` with the partition it belongs to, so the receiver can split the merged stream
/// back into per-partition streams.
pub(super) fn with_partition_metadata<E>(
    partition: usize,
    msg: Result<FlightData, E>,
) -> Result<FlightData, E> {
    let flight_data = pb::FlightAppMetadata {
        partition: partition as u64,
        created_timestamp_unix_nanos: now_ns::<u64>(),
    };
    msg.map(|v| v.with_app_metadata(flight_data.encode_to_vec()))
}

/// Garbage collects values sub-arrays.
///
/// We apply this before sending RecordBatches over the network to avoid sending
/// values that are not referenced by any dictionary keys or buffers that are not used.
///
/// Unused values can arise from operations such as filtering, where
/// some keys may no longer be referenced in the filtered result.
pub(super) fn garbage_collect_arrays(batch: RecordBatch) -> Result<RecordBatch, DataFusionError> {
    let (schema, arrays, row_count) = batch.into_parts();

    let arrays = arrays
        .into_iter()
        .map(|array| {
            if let Some(array) = array.as_any_dictionary_opt() {
                garbage_collect_any_dictionary(array)
            } else if let Some(array) = array.as_string_view_opt() {
                Ok(Arc::new(array.gc()) as Arc<dyn Array>)
            } else if let Some(array) = array.as_binary_view_opt() {
                Ok(Arc::new(array.gc()) as Arc<dyn Array>)
            } else {
                Ok(array)
            }
        })
        .collect::<Result<Vec<_>, _>>()?;

    Ok(RecordBatch::try_new_with_options(
        schema,
        arrays,
        &RecordBatchOptions::new().with_row_count(Some(row_count)),
    )?)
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
    use datafusion::physical_expr::expressions::lit;
    use datafusion::prelude::SessionContext;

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
}
