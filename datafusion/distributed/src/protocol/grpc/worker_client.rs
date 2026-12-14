use super::TASK_KEY_QUERY_ID_HEADER;
use super::channel_resolver::BoxCloneSyncChannel;
use super::errors::{map_flight_to_datafusion_error, map_status_to_datafusion_error};
use super::flight_stream;
use super::generated::worker as pb;
use crate::common::{RetryOutcome, serialize_uuid};
use crate::grpc::errors::tonic_status_to_datafusion_error;
use crate::grpc::generated::worker::FlightAppMetadata;
use crate::metrics::metrics_set_proto_to_df;
use crate::{
    BytesMetricExt, CoordinatorToWorkerMsg, DISTRIBUTED_DATAFUSION_TASK_ID_LABEL,
    ExecuteTaskRequest, FirstLatencyMetric, GetWorkerInfoRequest, GetWorkerInfoResponse,
    LatencyMetricExt, LoadInfo, MaxLatencyMetric, MaybeEncoded, MinLatencyMetric, P50LatencyMetric,
    P95LatencyMetric, ProducedDynamicFilter, ProducerHead, SetPlanRequest,
    TaskCompletedDynamicFilters, TaskDynamicFilter, TaskKey, TaskMetrics, WorkUnitBatch,
    WorkUnitFeedDeclaration, WorkUnitMsg, WorkerChannel, WorkerToCoordinatorMsg,
};
use arrow_flight::FlightData;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::error::FlightError;
use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::common::instant::Instant;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_expr_common::metrics::{Count, Label, MetricBuilder, MetricValue, Time};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion_proto::protobuf;
use futures::future::{Either, pending, ready};
use futures::stream::{BoxStream, select};
use futures::{FutureExt, Stream, StreamExt, TryFutureExt, TryStreamExt};
use http::{Extensions, HeaderMap};
use pin_project::{pin_project, pinned_drop};
use prost::Message;
use std::borrow::Cow;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc::channel;
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::{AsciiMetadataValue, MetadataMap};
use tonic::{Code, Request, Status};

#[async_trait]
impl WorkerChannel for pb::worker_service_client::WorkerServiceClient<BoxCloneSyncChannel> {
    async fn coordinator_channel(
        &mut self,
        headers: HeaderMap,
        set_plan_request: SetPlanRequest,
        c2w_stream: BoxStream<'static, CoordinatorToWorkerMsg>,
        metrics: ExecutionPlanMetricsSet,
        ctx: &Arc<TaskContext>,
    ) -> Result<BoxStream<'static, Result<WorkerToCoordinatorMsg>>> {
        let mut metadata = MetadataMap::from_headers(headers);
        set_task_key_headers(&mut metadata, &set_plan_request.task_key);
        let set_plan_request = encode_set_plan_request(set_plan_request, ctx)?;
        let plan_bytes_sent = set_plan_request.plan_proto.len();
        let task_ctx = Arc::clone(ctx);
        // Tonic request streams cannot yield errors, so return encoding failures through
        // the response stream instead. Only the first failure matters.
        let (error_tx, mut error_rx) = channel(1);
        let input_stream = futures::stream::once(async move {
            pb::CoordinatorToWorkerMsg {
                inner: Some(pb::coordinator_to_worker_msg::Inner::SetPlanRequest(
                    set_plan_request,
                )),
            }
        })
        .chain(c2w_stream.then(move |msg| {
            match encode_coordinator_to_worker_msg(msg, &task_ctx) {
                Ok(msg) => Either::Left(ready(msg)),
                Err(error) => {
                    let _ = error_tx.try_send(error);
                    // Retain the receiver until the error is observed.
                    Either::Right(pending())
                }
            }
        }));

        let response = tokio::select! {
            biased;
            Some(error) = error_rx.recv() => return Err(error),
            response = self.coordinator_channel(Request::from_parts(
                metadata,
                Extensions::default(),
                input_stream,
            ))
            .boxed() => response,
        };
        let output_stream = response
            .map_err(|err| {
                if let Some(err) = tonic_status_to_datafusion_error(&err) {
                    return err;
                }
                let code = err.code();
                let err = DataFusionError::External(Box::new(err));
                match code {
                    // https://grpc.io/docs/guides/status-codes/#deadline-exceeded
                    // The worker may be slow or wedged, so retry a different URL.
                    Code::DeadlineExceeded => RetryOutcome::OtherUrl.tag(err),
                    // https://grpc.io/docs/guides/status-codes/#resource-exhausted
                    // Admission pressure is local to this worker, so retry a different URL.
                    Code::ResourceExhausted => RetryOutcome::OtherUrl.tag(err),
                    // https://grpc.io/docs/guides/status-codes/#aborted
                    // Routing retries this task setup at the higher level on the same URL.
                    Code::Aborted => RetryOutcome::SameUrl.tag(err),
                    // https://grpc.io/docs/guides/status-codes/#unavailable
                    // If the worker died abruptly (e.g. OOM or SIGKILL), this is what the client
                    // sees, so a different worker must be attempted.
                    Code::Unavailable => RetryOutcome::OtherUrl.tag(err),
                    Code::Ok => err,
                    Code::Cancelled => err,
                    Code::Unknown => err,
                    Code::InvalidArgument => err,
                    Code::NotFound => err,
                    Code::AlreadyExists => err,
                    Code::PermissionDenied => err,
                    Code::FailedPrecondition => err,
                    Code::OutOfRange => err,
                    Code::Unimplemented => err,
                    Code::Internal => err,
                    Code::DataLoss => err,
                    Code::Unauthenticated => err,
                }
            })?
            .into_inner()
            .map_err(map_status_to_datafusion_error)
            .map(|msg| decode_worker_to_coordinator_msg(msg?))
            .boxed();

        BytesMetricExt::bytes_counter(
            MetricBuilder::new(&metrics)
                .with_label(Label::new(DISTRIBUTED_DATAFUSION_TASK_ID_LABEL, "0")),
            "plan_bytes_sent",
        )
        .add_bytes(plan_bytes_sent);

        // The worker may finish its response before the request ends (e.g. with metrics
        // disabled). Continue observing request-side errors until both streams finish.
        Ok(select(output_stream, ReceiverStream::new(error_rx).map(Err)).boxed())
    }

    async fn execute_task(
        &mut self,
        headers: HeaderMap,
        request: ExecuteTaskRequest,
        metrics: ExecutionPlanMetricsSet,
        ctx: &Arc<TaskContext>,
    ) -> Result<Vec<BoxStream<'static, Result<RecordBatch>>>> {
        execute_task(self.clone(), headers, request, metrics, ctx).await
    }

    async fn get_worker_info(
        &mut self,
        _request: GetWorkerInfoRequest,
    ) -> Result<GetWorkerInfoResponse> {
        let response = self
            .get_worker_info(pb::GetWorkerInfoRequest {})
            .await
            .map_err(map_status_to_datafusion_error)?
            .into_inner();
        Ok(GetWorkerInfoResponse {
            version: response.version,
        })
    }
}

#[async_trait]
trait ExecuteTaskClient: Clone + Send + Sync + 'static {
    async fn execute_task_rpc(
        &mut self,
        request: Request<pb::ExecuteTaskRequest>,
    ) -> std::result::Result<BoxStream<'static, std::result::Result<FlightData, Status>>, Status>;
}

#[async_trait]
impl ExecuteTaskClient for pb::worker_service_client::WorkerServiceClient<BoxCloneSyncChannel> {
    async fn execute_task_rpc(
        &mut self,
        request: Request<pb::ExecuteTaskRequest>,
    ) -> std::result::Result<BoxStream<'static, std::result::Result<FlightData, Status>>, Status>
    {
        Ok(self.execute_task(request).await?.into_inner().boxed())
    }
}

#[derive(Clone)]
struct AlignedWorkerClient {
    generated: pb::worker_service_client::WorkerServiceClient<BoxCloneSyncChannel>,
    channel: BoxCloneSyncChannel,
}

#[async_trait]
impl ExecuteTaskClient for AlignedWorkerClient {
    async fn execute_task_rpc(
        &mut self,
        request: Request<pb::ExecuteTaskRequest>,
    ) -> std::result::Result<BoxStream<'static, std::result::Result<FlightData, Status>>, Status>
    {
        flight_stream::execute_task(&mut self.channel, request).await
    }
}

async fn execute_task<C: ExecuteTaskClient>(
    client: C,
    headers: HeaderMap,
    request: ExecuteTaskRequest,
    metrics: ExecutionPlanMetricsSet,
    ctx: &Arc<TaskContext>,
) -> Result<Vec<BoxStream<'static, Result<RecordBatch>>>> {
    let bytes_transferred =
        BytesMetricExt::bytes_counter(MetricBuilder::new(&metrics), "bytes_transferred");
    let msg_count = MetricBuilder::new(&metrics).global_counter("msg_count");
    let latency_metrics = Arc::new(NetworkLatencyMetrics::new(&metrics));
    let elapsed_compute = Time::new();
    MetricBuilder::new(&metrics).build(MetricValue::ElapsedCompute(elapsed_compute.clone()));

    let mut metadata = MetadataMap::from_headers(headers);
    set_task_key_headers(&mut metadata, &request.task_key);
    let task_key = encode_task_key(request.task_key);
    let producer_head = encode_producer_head(request.producer_head, ctx)?;

    // Every partition is requested over its own gRPC call. HTTP/2 gives each call its own
    // flow-control window, so a partition whose consumer is not reading (e.g. a merge waiting
    // on a sibling's first batch) only stops its own stream instead of every partition of the
    // task.
    let streams = (request.target_partition_start..request.target_partition_end)
        .map(|partition| {
            let request = pb::ExecuteTaskRequest {
                task_key: Some(task_key.clone()),
                target_partition_start: partition as u64,
                target_partition_end: partition as u64 + 1,
                producer_head: Some(producer_head.clone()),
            };
            let request = Request::from_parts(metadata.clone(), Extensions::default(), request);
            let mut client = client.clone();
            let bytes_transferred = bytes_transferred.clone();
            let msg_count = msg_count.clone();
            let latency_metrics = Arc::clone(&latency_metrics);

            // The call is only issued when the stream is first polled, so a partition that is
            // dropped unpolled (e.g. the probe side of a join with an empty build side) never
            // makes the worker execute it.
            let flight_data = async move { client.execute_task_rpc(request).await }
                .try_flatten_stream()
                .map(move |msg| {
                    let flight_data = msg?;
                    let msg_received_time = SystemTime::now();
                    let flight_metadata =
                        FlightAppMetadata::decode(flight_data.app_metadata.as_ref())
                            .map_err(|err| Status::internal(err.to_string()))?;
                    if flight_metadata.partition as usize != partition {
                        return Err(Status::internal(format!(
                            "Received partition {} in Flight metadata, but requested partition {partition}",
                            flight_metadata.partition
                        )));
                    }
                    let sent_time = UNIX_EPOCH
                        + Duration::from_nanos(flight_metadata.created_timestamp_unix_nanos);
                    if flight_metadata.created_timestamp_unix_nanos > 0
                        && let Ok(delta) = msg_received_time.duration_since(sent_time)
                    {
                        latency_metrics.add_duration(delta);
                    }
                    msg_count.add(1);
                    bytes_transferred.add_bytes(flight_data.encoded_len());
                    Ok(flight_data)
                })
                .map_err(|err| FlightError::Tonic(Box::new(err)));

            FlightRecordBatchStream::new_from_flight_data(flight_data)
                .map_err(map_flight_to_datafusion_error)
                .with_elapsed_compute(elapsed_compute.clone())
                .boxed()
        })
        .collect();

    Ok(streams)
}

#[async_trait]
impl WorkerChannel for AlignedWorkerClient {
    async fn coordinator_channel(
        &mut self,
        headers: HeaderMap,
        set_plan_request: SetPlanRequest,
        c2w_stream: BoxStream<'static, CoordinatorToWorkerMsg>,
        metrics: ExecutionPlanMetricsSet,
        ctx: &Arc<TaskContext>,
    ) -> Result<BoxStream<'static, Result<WorkerToCoordinatorMsg>>> {
        WorkerChannel::coordinator_channel(
            &mut self.generated,
            headers,
            set_plan_request,
            c2w_stream,
            metrics,
            ctx,
        )
        .await
    }

    async fn execute_task(
        &mut self,
        headers: HeaderMap,
        request: ExecuteTaskRequest,
        metrics: ExecutionPlanMetricsSet,
        ctx: &Arc<TaskContext>,
    ) -> Result<Vec<BoxStream<'static, Result<RecordBatch>>>> {
        execute_task(self.clone(), headers, request, metrics, ctx).await
    }

    async fn get_worker_info(
        &mut self,
        request: GetWorkerInfoRequest,
    ) -> Result<GetWorkerInfoResponse> {
        WorkerChannel::get_worker_info(&mut self.generated, request).await
    }
}

struct NetworkLatencyMetrics {
    metrics: ExecutionPlanMetricsSet,
    values: OnceLock<NetworkLatencyMetricValues>,
}

impl NetworkLatencyMetrics {
    fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            metrics: metrics.clone(),
            values: OnceLock::new(),
        }
    }

    fn add_duration(&self, duration: Duration) {
        self.values
            .get_or_init(|| NetworkLatencyMetricValues::new(&self.metrics))
            .add_duration(duration);
    }
}

struct NetworkLatencyMetricValues {
    min_latency: MinLatencyMetric,
    max_latency: MaxLatencyMetric,
    p50_latency: P50LatencyMetric,
    p95_latency: P95LatencyMetric,
    first_latency: FirstLatencyMetric,
    sum_latency: Time,
    latency_count: Count,
}

impl NetworkLatencyMetricValues {
    fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        let min_latency = MetricBuilder::new(metrics).min_latency("network_latency_min");
        let max_latency = MetricBuilder::new(metrics).max_latency("network_latency_max");
        let p50_latency = MetricBuilder::new(metrics).p50_latency("network_latency_p50");
        let p95_latency = MetricBuilder::new(metrics).p95_latency("network_latency_p95");
        let first_latency = MetricBuilder::new(metrics).first_latency("network_latency_first");
        let sum_latency = Time::new();
        MetricBuilder::new(metrics).build(MetricValue::Time {
            name: Cow::Borrowed("network_latency_sum"),
            time: sum_latency.clone(),
        });
        let latency_count = MetricBuilder::new(metrics).counter("network_latency_count", 0);

        Self {
            min_latency,
            max_latency,
            p50_latency,
            p95_latency,
            first_latency,
            sum_latency,
            latency_count,
        }
    }

    fn add_duration(&self, duration: Duration) {
        self.min_latency.add_duration(duration);
        self.max_latency.add_duration(duration);
        self.p50_latency.add_duration(duration);
        self.p95_latency.add_duration(duration);
        self.first_latency.add_duration(duration);
        self.sum_latency.add_duration(duration);
        self.latency_count.add(1);
    }
}

pub(super) fn encode_producer_head(
    head: ProducerHead,
    ctx: &Arc<TaskContext>,
) -> Result<pb::execute_task_request::ProducerHead> {
    Ok(match head {
        ProducerHead::None => pb::execute_task_request::ProducerHead::None(pb::NoneHead {}),
        ProducerHead::BroadcastExec { output_partitions } => {
            pb::execute_task_request::ProducerHead::Broadcast(pb::BroadcastExecHead {
                output_partitions: output_partitions as u64,
            })
        }
        ProducerHead::RepartitionExec {
            partitioning,
            preserve_order,
        } => pb::execute_task_request::ProducerHead::Repartition(pb::RepartitionExecHead {
            partitioning: partitioning.encode(ctx)?,
            preserve_order,
        }),
    })
}

fn encode_coordinator_to_worker_msg(
    msg: CoordinatorToWorkerMsg,
    task_ctx: &Arc<TaskContext>,
) -> Result<pb::CoordinatorToWorkerMsg> {
    Ok(pb::CoordinatorToWorkerMsg {
        inner: Some(match msg {
            CoordinatorToWorkerMsg::KickOffSampling => {
                pb::coordinator_to_worker_msg::Inner::KickOffSampling(pb::KickOffSampling {})
            }
            CoordinatorToWorkerMsg::WorkUnitBatch(batch) => {
                pb::coordinator_to_worker_msg::Inner::WorkUnitBatch(encode_work_unit_batch(batch))
            }
            CoordinatorToWorkerMsg::WorkUnitEos => {
                pb::coordinator_to_worker_msg::Inner::WorkUnitEos(true)
            }
            CoordinatorToWorkerMsg::ApplyDynamicFilter(filter) => {
                pb::coordinator_to_worker_msg::Inner::ApplyDynamicFilter(pb::ApplyDynamicFilter {
                    expression_id: filter.expression_id,
                    expression_proto: filter.expression.encode(task_ctx)?,
                    producer_schema: protobuf::Schema::try_from(filter.producer_schema)?
                        .encode_to_vec(),
                })
            }
        }),
    })
}

fn encode_set_plan_request(
    request: SetPlanRequest,
    ctx: &Arc<TaskContext>,
) -> Result<pb::SetPlanRequest> {
    let plan_proto = request.plan.encode(ctx)?;
    Ok(pb::SetPlanRequest {
        task_key: Some(encode_task_key(request.task_key)),
        task_count: request.task_count as u64,
        plan_proto,
        work_unit_feed_declarations: request
            .work_unit_feed_declarations
            .into_iter()
            .map(encode_work_unit_feed_declaration)
            .collect(),
        target_worker_url: request.target_worker_url.to_string(),
        query_start_time_ns: request.query_start_time_ns as u64,
        dynamic_filter_remote_producer_ids: request.dynamic_filter_remote_producer_ids,
    })
}

fn encode_work_unit_batch(batch: WorkUnitBatch) -> pb::WorkUnitBatch {
    pb::WorkUnitBatch {
        batch: batch.batch.into_iter().map(encode_work_unit).collect(),
    }
}

fn encode_work_unit(work_unit: WorkUnitMsg) -> pb::WorkUnit {
    pb::WorkUnit {
        id: serialize_uuid(&work_unit.id),
        partition: work_unit.partition as u64,
        body: match work_unit.body {
            MaybeEncoded::Encoded(body) => body,
            MaybeEncoded::Decoded(body) => body.encode_to_bytes(),
        },
        created_timestamp_unix_nanos: work_unit.created_timestamp_unix_nanos as u64,
        sent_timestamp_unix_nanos: work_unit.sent_timestamp_unix_nanos as u64,
        received_timestamp_unix_nanos: work_unit.received_timestamp_unix_nanos as u64,
        processed_timestamp_unix_nanos: work_unit.processed_timestamp_unix_nanos as u64,
    }
}

fn encode_work_unit_feed_declaration(
    declaration: WorkUnitFeedDeclaration,
) -> pb::set_plan_request::WorkUnitFeedDeclaration {
    pb::set_plan_request::WorkUnitFeedDeclaration {
        id: serialize_uuid(&declaration.id),
        partitions: declaration.partitions as u64,
    }
}

fn encode_task_key(task_key: TaskKey) -> pb::TaskKey {
    pb::TaskKey {
        query_id: serialize_uuid(&task_key.query_id),
        stage_id: task_key.stage_id as u64,
        task_number: task_key.task_number as u64,
    }
}

fn decode_worker_to_coordinator_msg(
    msg: pb::WorkerToCoordinatorMsg,
) -> Result<WorkerToCoordinatorMsg> {
    Ok(
        match msg
            .inner
            .ok_or_else(|| missing("WorkerToCoordinatorMsg.inner"))?
        {
            pb::worker_to_coordinator_msg::Inner::TaskMetrics(task_metrics) => {
                WorkerToCoordinatorMsg::TaskMetrics(decode_task_metrics(task_metrics)?)
            }
            pb::worker_to_coordinator_msg::Inner::LoadInfo(load_info) => {
                WorkerToCoordinatorMsg::LoadInfo(decode_load_info(load_info))
            }
            pb::worker_to_coordinator_msg::Inner::LoadInfoEos(_) => {
                WorkerToCoordinatorMsg::LoadInfoEos
            }
            pb::worker_to_coordinator_msg::Inner::TaskCompletedDynamicFilters(filters) => {
                WorkerToCoordinatorMsg::TaskCompletedDynamicFilters(
                    decode_task_completed_dynamic_filters(filters)?,
                )
            }
            pb::worker_to_coordinator_msg::Inner::ProducedDynamicFilter(filter) => {
                WorkerToCoordinatorMsg::ProducedDynamicFilter(Box::new(
                    decode_produced_dynamic_filter(filter)?,
                ))
            }
        },
    )
}

fn decode_produced_dynamic_filter(
    filter: pb::ProducedDynamicFilter,
) -> Result<ProducedDynamicFilter> {
    Ok(ProducedDynamicFilter {
        expression_id: filter.expression_id,
        expression: MaybeEncoded::Encoded(filter.expression_proto),
    })
}

fn decode_task_completed_dynamic_filters(
    filters: pb::TaskCompletedDynamicFilters,
) -> Result<TaskCompletedDynamicFilters> {
    Ok(TaskCompletedDynamicFilters {
        filters: filters
            .filters
            .into_iter()
            .map(|filter| TaskDynamicFilter {
                expression_id: filter.expression_id,
                expression: MaybeEncoded::Encoded(filter.expression_proto),
            })
            .collect(),
    })
}

fn decode_task_metrics(task_metrics: pb::TaskMetrics) -> Result<TaskMetrics> {
    Ok(TaskMetrics {
        pre_order_plan_metrics: task_metrics
            .pre_order_plan_metrics
            .into_iter()
            .map(metrics_set_proto_to_df)
            .collect::<Result<_>>()?,
        task_metrics: metrics_set_proto_to_df(
            task_metrics
                .task_metrics
                .ok_or_else(|| missing("task_metrics"))?,
        )?,
    })
}

fn decode_load_info(load_info: pb::LoadInfo) -> LoadInfo {
    LoadInfo {
        partition: load_info.partition as usize,
        rows_ready: load_info.rows_ready as usize,
        per_column_bytes_ready: load_info
            .per_column_bytes_ready
            .into_iter()
            .map(|bytes| bytes as usize)
            .collect(),
        per_column_ndv_percentage: load_info.per_column_ndv_percentage,
        per_column_null_percentage: load_info.per_column_null_percentage,
        rows_pulled_from_leaf: load_info.rows_pulled_from_leaf as usize,
        reached_eos: load_info.reached_eos,
    }
}

fn missing(field: &'static str) -> DataFusionError {
    DataFusionError::Internal(format!("Missing field '{field}'"))
}

/// Creates the default gRPC [`WorkerChannel`] with high message size limits.
///
/// `ExecuteTask` responses are decoded directly into aligned Arrow storage so Arrow IPC can
/// retain record-batch bodies without copying them for alignment. The other RPCs use a
/// [`WorkerServiceClient`] configured with `max_decoding_message_size(usize::MAX)` and
/// `max_encoding_message_size(usize::MAX)`.
///
/// Users implementing custom [`ChannelResolver`]s should use this function in their
/// `get_worker_client_for_url` implementations to ensure consistent behavior with built-in
/// implementations.
///
/// # Example
///
/// ```rust
/// # use datafusion::common::DataFusionError;
/// # use datafusion::error::Result;
/// # use tonic::transport::Channel;
/// # use url::Url;
/// # use datafusion_distributed::{ChannelResolver, WorkerChannel, grpc};
/// # use datafusion_distributed::grpc::EndpointExt;
///
/// struct MyResolver;
///
/// #[async_trait::async_trait]
/// impl ChannelResolver for MyResolver {
///     async fn get_worker_client_for_url(&self, url: &Url) -> Result<Box<dyn WorkerChannel>> {
///         let channel = Channel::from_shared(url.to_string())
///             .map_err(|err| DataFusionError::External(Box::new(err)))?
///             .with_distributed_datafusion_defaults()
///             .connect()
///             .await
///             .map_err(|err| DataFusionError::External(Box::new(err)))?;
///         Ok(grpc::create_worker_client(grpc::BoxCloneSyncChannel::new(channel)))
///     }
/// }
/// ```
///
/// To set other limits, build the [`WorkerServiceClient`] yourself. [`WorkerChannel`] is
/// implemented for `WorkerServiceClient<BoxCloneSyncChannel>`, so create it with `new` or
/// `with_origin`:
///
/// ```rust
/// # use datafusion::error::Result;
/// # use url::Url;
/// # use datafusion_distributed::{ChannelResolver, WorkerChannel, grpc};
///
/// struct CappedResolver {
///     inner: grpc::DefaultChannelResolver,
/// }
///
/// #[async_trait::async_trait]
/// impl ChannelResolver for CappedResolver {
///     async fn get_worker_client_for_url(&self, url: &Url) -> Result<Box<dyn WorkerChannel>> {
///         let channel = self.inner.get_channel(url).await?;
///         let client =
///             grpc::WorkerServiceClient::new(channel).max_decoding_message_size(64 * 1024 * 1024);
///         Ok(Box::new(client))
///     }
/// }
/// ```
///
/// [`WorkerServiceClient`]: super::WorkerServiceClient
pub fn create_worker_client(channel: BoxCloneSyncChannel) -> Box<dyn WorkerChannel> {
    Box::new(AlignedWorkerClient {
        generated: pb::worker_service_client::WorkerServiceClient::new(channel.clone())
            .max_decoding_message_size(usize::MAX)
            .max_encoding_message_size(usize::MAX),
        channel,
    })
}

trait ElapsedComputeStreamExt: Stream + Sized {
    fn with_elapsed_compute(self, elapsed_compute: Time) -> ElapsedComputeStream<Self>;
}

impl<O, S: Stream<Item = O>> ElapsedComputeStreamExt for S {
    fn with_elapsed_compute(self, elapsed_compute: Time) -> ElapsedComputeStream<Self> {
        ElapsedComputeStream {
            inner: self,
            curr: Duration::default(),
            elapsed_compute,
        }
    }
}

#[pin_project(PinnedDrop)]
struct ElapsedComputeStream<T> {
    #[pin]
    inner: T,
    curr: Duration,
    elapsed_compute: Time,
}

/// Drop implementation that ensures that any accumulated time is properly dumped to the metric
/// in case the stream gets dropped before completion.
#[pinned_drop]
impl<T> PinnedDrop for ElapsedComputeStream<T> {
    fn drop(self: Pin<&mut Self>) {
        if self.curr > Duration::default() {
            let self_projected = self.project();
            self_projected
                .elapsed_compute
                .add_duration(*self_projected.curr);
        }
    }
}

impl<O, F: Stream<Item = O>> Stream for ElapsedComputeStream<F> {
    type Item = O;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let self_projected = self.project();
        let start = Instant::now();
        let result = self_projected.inner.poll_next(cx);
        *self_projected.curr += start.elapsed();
        if result.is_ready() {
            self_projected
                .elapsed_compute
                .add_duration(*self_projected.curr);
            *self_projected.curr = Duration::default();
        }
        result
    }
}
fn set_task_key_headers(metadata: &mut MetadataMap, task_key: &TaskKey) {
    let query_id = AsciiMetadataValue::try_from(task_key.query_id.to_string())
        .expect("a hyphenated UUID is a valid header value");
    metadata.insert(TASK_KEY_QUERY_ID_HEADER, query_id);
}

#[cfg(test)]
mod tests {
    use super::super::worker_service::decode_producer_head;
    use super::*;
    use crate::grpc::DefaultChannelResolver;
    use crate::worker::test_utils::worker_handles::{TcpWorkerHandle, test_task_key_with_query};
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::catalog::memory::{DataSourceExec, MemorySourceConfig};
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_expr::{LexOrdering, Partitioning, PhysicalSortExpr};
    use datafusion::physical_plan::ExecutionPlanProperties;
    use datafusion::prelude::SessionContext;
    use datafusion_proto::protobuf::PhysicalExprNode;
    use futures::StreamExt;
    use futures::stream::unfold;
    use uuid::Uuid;

    /// HTTP/2 counts data that arrived but was not read yet against the connection's window as
    /// well as the stream's. Partitions that a merge polled once and then left unread must not
    /// use up the connection window and starve a sibling partition from the same worker.
    #[tokio::test]
    async fn unread_partitions_do_not_starve_a_sibling() -> Result<()> {
        // 1 MiB batches, so that each partition can fill hyper's default 2 MiB stream window, and
        // four unread partitions can fill its default 5 MiB connection window.
        let batch = RecordBatch::try_from_iter([(
            "v",
            Arc::new(Int64Array::from_iter_values(0..128 * 1024)) as _,
        )])?;
        let partitions = vec![vec![batch.clone(); 8]; 5];
        let worker = TcpWorkerHandle::spawn(0, batch.schema(), partitions, None).await?;
        let query_id = Uuid::new_v4();
        worker.register_plan(query_id).await?;

        let channel = DefaultChannelResolver::default()
            .get_channel(&worker.url)
            .await?;
        let request = ExecuteTaskRequest {
            task_key: test_task_key_with_query(query_id, 0),
            target_partition_start: 0,
            target_partition_end: 5,
            producer_head: ProducerHead::None,
        };
        let ctx = SessionContext::new().task_ctx();
        let mut streams = create_worker_client(channel)
            .execute_task(HeaderMap::new(), request, Default::default(), &ctx)
            .await?;
        let last = streams.pop().unwrap();
        let read = async move {
            for unread in &mut streams {
                unread.next().await.unwrap()?;
            }
            let batches = last.try_collect::<Vec<_>>().await?;
            Ok::<_, DataFusionError>((streams, batches))
        };
        let (_unread, batches) = tokio::time::timeout(Duration::from_secs(10), read)
            .await
            .expect("unread partitions must not starve their sibling")?;
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 8 * 128 * 1024);
        Ok(())
    }

    /// The message must determine ordering even when the supplied plan has no
    /// existing RepartitionExec from which to infer that setting.
    #[test]
    fn repartition_producer_head_preserves_order_over_the_wire() -> Result<()> {
        let ctx = SessionContext::new().task_ctx();
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )?;
        let ordering =
            LexOrdering::new(vec![PhysicalSortExpr::new_default(col("k", &schema)?)]).unwrap();
        let source = MemorySourceConfig::try_new(
            &[vec![batch.clone()], vec![batch]],
            Arc::clone(&schema),
            None,
        )?
        .try_with_sort_information(vec![ordering])?;
        let input = DataSourceExec::from_data_source(source);

        for preserve_order in [false, true] {
            let encoded = encode_producer_head(
                ProducerHead::RepartitionExec {
                    partitioning: MaybeEncoded::Decoded(Partitioning::RoundRobinBatch(2)),
                    preserve_order,
                },
                &ctx,
            )?;
            let pb::execute_task_request::ProducerHead::Repartition(encoded) = encoded else {
                panic!("expected repartition producer head");
            };
            let decoded = pb::RepartitionExecHead::decode(encoded.encode_to_vec().as_slice())
                .expect("decode repartition producer head");
            let head =
                decode_producer_head(pb::execute_task_request::ProducerHead::Repartition(decoded))
                    .ensure_decoded(Arc::clone(&schema), &ctx)?;
            let plan = head.insert(input.clone())?;
            assert_eq!(plan.output_ordering().is_some(), preserve_order);
        }
        Ok(())
    }

    #[tokio::test]
    async fn elapsed_compute_stream() {
        fn cheap() -> impl Stream<Item = i64> {
            unfold(0i64, |state| async move {
                if state < 10 {
                    tokio::time::sleep(Duration::from_micros(10)).await;
                    Some((state, state + 1))
                } else {
                    None
                }
            })
        }

        fn expensive() -> impl Stream<Item = i64> {
            unfold(0i64, |state| async move {
                if state < 10 {
                    // Simulate expensive computation
                    let mut _count = 0f64;
                    for i in 1..100000 {
                        _count += (i as f64).sqrt();
                    }
                    tokio::task::yield_now().await;
                    Some((state, state + 1))
                } else {
                    None
                }
            })
        }

        let cheap_time = Time::new();
        cheap()
            .with_elapsed_compute(cheap_time.clone())
            .collect::<Vec<_>>()
            .await;
        println!("cheap future: {}", cheap_time.value());

        let expensive_time = Time::new();
        expensive()
            .with_elapsed_compute(expensive_time.clone())
            .collect::<Vec<_>>()
            .await;
        println!("expensive future: {}", expensive_time.value());

        assert!(expensive_time.value() > cheap_time.value());
    }

    #[test]
    fn decode_produced_dynamic_filter() -> Result<()> {
        let expression = PhysicalExprNode::default();
        let decoded = decode_worker_to_coordinator_msg(pb::WorkerToCoordinatorMsg {
            inner: Some(pb::worker_to_coordinator_msg::Inner::ProducedDynamicFilter(
                pb::ProducedDynamicFilter {
                    expression_id: 42,
                    expression_proto: expression.encode_to_vec(),
                },
            )),
        })?;

        let WorkerToCoordinatorMsg::ProducedDynamicFilter(decoded) = decoded else {
            panic!("expected produced dynamic filter");
        };
        assert_eq!(decoded.expression_id, 42);
        let MaybeEncoded::Encoded(decoded_expression) = decoded.expression else {
            panic!("expected encoded dynamic filter");
        };
        assert_eq!(decoded_expression, expression.encode_to_vec());
        Ok(())
    }

    #[test]
    fn set_task_key_headers_overwrites_a_passthrough_header_of_the_same_name() {
        let key = TaskKey {
            query_id: uuid::Uuid::new_v4(),
            stage_id: 1,
            task_number: 0,
        };
        let mut metadata = MetadataMap::new();
        let passthrough = uuid::Uuid::new_v4().to_string().parse().unwrap();
        metadata.insert(TASK_KEY_QUERY_ID_HEADER, passthrough);
        set_task_key_headers(&mut metadata, &key);
        let sent: Vec<_> = metadata.get_all(TASK_KEY_QUERY_ID_HEADER).iter().collect();
        assert_eq!(sent, [key.query_id.to_string().as_str()]);
    }
}
