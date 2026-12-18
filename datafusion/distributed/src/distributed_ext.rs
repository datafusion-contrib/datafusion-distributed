use crate::codec::{set_distributed_user_codec, set_distributed_user_codec_arc};
use crate::config_extension_ext::{
    set_distributed_option_extension, set_distributed_option_extension_from_headers,
};
use crate::distributed_planner::add_distributed_blacklisted_node;
use crate::events::{
    DesiredTaskCountHandler, DesiredTaskCountHandlers, RouteTaskHandler, RouteTaskHandlers,
    ScaleUpLeafNodeHandler, ScaleUpLeafNodeHandlers, TaskFinishedHandler, TaskFinishedHandlers,
    WorkerPlanRewriteHandler, WorkerPlanRewriteHandlers,
};
use crate::passthrough_headers::set_passthrough_headers;
use crate::protocol::set_distributed_channel_resolver;
use crate::work_unit_feed::set_distributed_work_unit_feed;
use crate::worker_resolver::set_distributed_worker_resolver;
use crate::{
    ChannelResolver, DistributedConfig, LocalWorkerContext, WorkUnitFeed, WorkUnitFeedProvider,
    WorkerResolver, get_distributed_worker_resolver,
};
use datafusion::common::DataFusionError;
use datafusion::config::ConfigExtension;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_proto::physical_plan::PhysicalExtensionCodec;
use delegate::delegate;
use http::HeaderMap;
use std::sync::Arc;

/// Extends DataFusion with distributed capabilities.
pub trait DistributedExt: Sized {
    /// Adds the provided [ConfigExtension] to the distributed context. The [ConfigExtension] will
    /// be serialized using gRPC metadata and sent across tasks. Users are expected to call this
    /// method with their own extensions to be able to access them in any place in the
    /// plan.
    ///
    /// This method also adds the provided [ConfigExtension] to the current session option
    /// extensions, the same as calling [SessionConfig::with_option_extension].
    ///
    /// Example:
    ///
    /// ```rust
    /// # use async_trait::async_trait;
    /// # use datafusion::common::{extensions_options, DataFusionError};
    /// # use datafusion::config::ConfigExtension;
    /// # use datafusion::execution::{SessionState, SessionStateBuilder};
    /// # use datafusion::prelude::SessionConfig;
    /// # use datafusion_distributed::{DistributedExt, WorkerSessionBuilder, WorkerQueryContext};
    ///
    /// extensions_options! {
    ///     pub struct CustomExtension {
    ///         pub foo: String, default = "".to_string()
    ///         pub bar: usize, default = 0
    ///         pub baz: bool, default = false
    ///     }
    /// }
    ///
    /// impl ConfigExtension for CustomExtension {
    ///     const PREFIX: &'static str = "custom";
    /// }
    ///
    /// let mut my_custom_extension = CustomExtension::default();
    /// // Now, the CustomExtension will be able to cross network boundaries. Upon making an Arrow
    /// // Flight request, it will be sent through gRPC metadata.
    /// let state = SessionStateBuilder::new()
    ///     .with_distributed_option_extension(my_custom_extension)
    ///     .build();
    ///
    /// async fn build_state(ctx: WorkerQueryContext) -> Result<SessionState, DataFusionError> {
    ///     // This function can be provided to a Worker to tell it how to
    ///     // build sessions that retrieve the CustomExtension from gRPC metadata.
    ///     Ok(ctx
    ///         .builder
    ///         .with_distributed_option_extension_from_headers::<CustomExtension>(&ctx.headers)?
    ///         .build())
    /// }
    /// ```
    fn with_distributed_option_extension<T: ConfigExtension + Default>(self, t: T) -> Self;

    /// Same as [DistributedExt::with_distributed_option_extension] but with an in-place mutation
    fn set_distributed_option_extension<T: ConfigExtension + Default>(&mut self, t: T);

    /// Adds the provided [ConfigExtension] to the distributed context. The [ConfigExtension] will
    /// be serialized using gRPC metadata and sent across tasks. Users are expected to call this
    /// method with their own extensions to be able to access them in any place in the
    /// plan.
    ///
    /// - If there was a [ConfigExtension] of the same type already present, it's updated with an
    ///   in-place mutation based on the headers that came over the wire.
    /// - If there was no [ConfigExtension] set before, it will get added, as if
    ///   [SessionConfig::with_option_extension] was being called.
    ///
    /// Example:
    ///
    /// ```rust
    /// # use async_trait::async_trait;
    /// # use datafusion::common::{extensions_options, DataFusionError};
    /// # use datafusion::config::ConfigExtension;
    /// # use datafusion::execution::{SessionState, SessionStateBuilder};
    /// # use datafusion::prelude::SessionConfig;
    /// # use datafusion_distributed::{DistributedExt, WorkerSessionBuilder, WorkerQueryContext};
    ///
    /// extensions_options! {
    ///     pub struct CustomExtension {
    ///         pub foo: String, default = "".to_string()
    ///         pub bar: usize, default = 0
    ///         pub baz: bool, default = false
    ///     }
    /// }
    ///
    /// impl ConfigExtension for CustomExtension {
    ///     const PREFIX: &'static str = "custom";
    /// }
    ///
    /// let mut my_custom_extension = CustomExtension::default();
    /// // Now, the CustomExtension will be able to cross network boundaries. Upon making an Arrow
    /// // Flight request, it will be sent through gRPC metadata.
    /// let state = SessionStateBuilder::new()
    ///     .with_distributed_option_extension(my_custom_extension)
    ///     .build();
    ///
    /// async fn build_state(ctx: WorkerQueryContext) -> Result<SessionState, DataFusionError> {
    ///     // This function can be provided to a Worker to tell it how to
    ///     // build sessions that retrieve the CustomExtension from gRPC metadata.
    ///     Ok(ctx
    ///         .builder
    ///         .with_distributed_option_extension_from_headers::<CustomExtension>(&ctx.headers)?
    ///         .build())
    /// }
    /// ```
    fn with_distributed_option_extension_from_headers<T: ConfigExtension + Default>(
        self,
        headers: &HeaderMap,
    ) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_option_extension_from_headers] but with an in-place mutation
    fn set_distributed_option_extension_from_headers<T: ConfigExtension + Default>(
        &mut self,
        headers: &HeaderMap,
    ) -> Result<(), DataFusionError>;

    /// Injects a user-defined [PhysicalExtensionCodec] that is capable of encoding/decoding
    /// custom execution nodes. Multiple user-defined [PhysicalExtensionCodec] can be added
    /// by calling this method several times.
    ///
    /// Example:
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use datafusion::common::DataFusionError;
    /// # use datafusion::execution::{SessionState, FunctionRegistry, SessionStateBuilder, TaskContext};
    /// # use datafusion::physical_plan::ExecutionPlan;
    /// # use datafusion::prelude::SessionConfig;
    /// # use datafusion_proto::physical_plan::{PhysicalExtensionCodec, PhysicalProtoConverterExtension};
    /// # use datafusion_distributed::{DistributedExt, WorkerQueryContext};
    ///
    /// #[derive(Debug)]
    /// struct CustomExecCodec;
    ///
    /// impl PhysicalExtensionCodec for CustomExecCodec {
    ///     fn try_decode(&self, buf: &[u8], inputs: &[Arc<dyn ExecutionPlan>], ctx: &TaskContext, proto_converter: &dyn PhysicalProtoConverterExtension) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
    ///         todo!()
    ///     }
    ///
    ///     fn try_encode(&self, node: Arc<dyn ExecutionPlan>, buf: &mut Vec<u8>, proto_converter: &dyn PhysicalProtoConverterExtension) -> datafusion::common::Result<()> {
    ///         todo!()
    ///     }
    /// }
    ///
    /// let state = SessionStateBuilder::new()
    ///     .with_distributed_user_codec(CustomExecCodec)
    ///     .build();
    ///
    /// async fn build_state(ctx: WorkerQueryContext) -> Result<SessionState, DataFusionError> {
    ///     // This function can be provided to a Worker to tell it how to
    ///     // encode/decode CustomExec nodes.
    ///     Ok(SessionStateBuilder::new()
    ///         .with_distributed_user_codec(CustomExecCodec)
    ///         .build())
    /// }
    /// ```
    fn with_distributed_user_codec<T: PhysicalExtensionCodec + 'static>(self, codec: T) -> Self;

    /// Same as [DistributedExt::with_distributed_user_codec] but with an in-place mutation
    fn set_distributed_user_codec<T: PhysicalExtensionCodec + 'static>(&mut self, codec: T);

    /// Same as [DistributedExt::with_distributed_user_codec] but with a dynamic argument.
    fn with_distributed_user_codec_arc(self, codec: Arc<dyn PhysicalExtensionCodec>) -> Self;

    /// Same as [DistributedExt::set_distributed_user_codec] but with a dynamic argument.
    fn set_distributed_user_codec_arc(&mut self, codec: Arc<dyn PhysicalExtensionCodec>);

    /// This is what tells Distributed DataFusion the URLs of the workers available for serving queries.
    ///
    /// It injects a [WorkerResolver] implementation for Distributed DataFusion to resolve worker
    /// nodes in the cluster. When running in distributed mode, setting a [WorkerResolver] is required.
    ///
    /// Even if this is required to be present in the [SessionContext] that first initiates and
    /// plans the query, it's not necessary to be present in a Worker's session state builder,
    /// as no planning happens there.
    ///
    /// Example:
    ///
    /// ```rust
    /// # use datafusion::common::DataFusionError;
    /// # use datafusion::execution::SessionStateBuilder;
    /// # use url::Url;
    /// # use datafusion_distributed::{WorkerResolver, DistributedExt, SessionStateBuilderExt};
    ///
    /// struct CustomWorkerResolver;
    ///
    /// impl WorkerResolver for CustomWorkerResolver {
    ///     fn get_urls(&self) -> Result<Vec<Url>, DataFusionError> {
    ///         todo!()
    ///     }
    /// }
    ///
    /// let state = SessionStateBuilder::new()
    ///     .with_distributed_worker_resolver(CustomWorkerResolver)
    ///     .with_distributed_planner()
    ///     .build();
    /// ```
    fn with_distributed_worker_resolver<T: WorkerResolver + 'static>(self, resolver: T) -> Self;

    /// Same as [DistributedExt::with_distributed_worker_resolver] but with an in-place mutation.
    fn set_distributed_worker_resolver<T: WorkerResolver + 'static>(&mut self, resolver: T);

    /// This is what tells Distributed DataFusion how to build a Worker gRPC client out of a worker URL.
    ///
    /// There's a default implementation that caches the Worker client instances so that there's
    /// only one per URL, but users can decide to override that behavior in favor of their own solution.
    ///
    /// Example:
    ///
    /// ```
    /// # use async_trait::async_trait;
    /// # use datafusion::common::DataFusionError;
    /// # use datafusion::execution::{SessionState, SessionStateBuilder};
    /// # use datafusion::prelude::SessionConfig;
    /// # use url::Url;
    /// # use std::sync::Arc;
    /// # use datafusion_distributed::{ChannelResolver, DistributedExt, SessionStateBuilderExt, WorkerChannel, WorkerQueryContext, grpc};
    ///
    /// struct CustomChannelResolver;
    ///
    /// #[async_trait]
    /// impl ChannelResolver for CustomChannelResolver {
    ///     async fn get_worker_client_for_url(&self, url: &Url) -> Result<Box<dyn WorkerChannel>, DataFusionError> {
    ///         // Build a custom worker client wrapped with tower layers or something similar.
    ///         todo!()
    ///     }
    /// }
    ///
    /// // This tweaks the SessionState so that it can plan for distributed queries and execute them.
    /// let state = SessionStateBuilder::new()
    ///     .with_distributed_channel_resolver(CustomChannelResolver)
    ///     .with_distributed_planner()
    ///     .build();
    ///
    /// // This function can be provided to a Worker so that, upon receiving a distributed
    /// // part of a plan, it knows how to resolve gRPC channels from URLs for making network calls to other nodes.
    /// async fn build_state(ctx: WorkerQueryContext) -> Result<SessionState, DataFusionError> {
    ///     // If you have a custom channel resolver, it should also be passed in the
    ///     // Worker session builder.
    ///     Ok(ctx
    ///         .builder
    ///         .with_distributed_channel_resolver(CustomChannelResolver)
    ///         .build())
    /// }
    /// ```
    fn with_distributed_channel_resolver<T: ChannelResolver + Send + Sync + 'static>(
        self,
        resolver: T,
    ) -> Self;

    /// Same as [DistributedExt::with_distributed_channel_resolver] but with an in-place mutation.
    fn set_distributed_channel_resolver<T: ChannelResolver + Send + Sync + 'static>(
        &mut self,
        resolver: T,
    );

    /// Sets the number of bytes each partition in a stage with a FileScanConfig node is
    /// expected to scan. A task runs `target_partitions` partitions, so the task count is
    /// roughly `total_scan_bytes / bytes_per_partition / target_partitions` (capped at the
    /// number of available workers). Reducing this number increases the amount of tasks.
    ///
    /// ```text
    ///     ┌───────────────────────┐
    ///     │SortPreservingMergeExec│
    ///     └───────────────────────┘
    ///                 ▲
    /// ┌ ─ ─ ─ ─ ─ ─ ─ ┼ ─ ─ ─ ─ ─ ─ ─ ─ Stage 2
    ///     ┌───────────┴───────────┐    │
    /// │   │       SortExec        │
    ///     └───────────────────────┘    │
    /// │   ┌───────────────────────┐
    ///     │     AggregateExec     │    │
    /// │   └───────────────────────┘
    ///  ─ ─ ─ ─ ─ ─ ─ ─▲─ ─ ─ ─ ─ ─ ─ ─ ┘
    /// ┌ ─ ─ ─ ─ ─ ─ ─ ┴ ─ ─ ─ ─ ─ ─ ─ ─ Stage 1
    ///     ┌───────────────────────┐    │
    /// │   │      FilterExec       │
    ///     └───────────────────────┘    │
    /// │   ┌───────────────────────┐        Sets the bytes scanned per
    ///     │    FileScanConfig     │◀───┼─   partition. Less
    /// │   └───────────────────────┘        bytes_per_partition == more tasks
    ///  ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ┘
    ///```
    fn with_distributed_file_scan_config_bytes_per_partition(
        self,
        bytes_per_partition: usize,
    ) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_file_scan_config_bytes_per_partition] but with an in-place mutation.
    fn set_distributed_file_scan_config_bytes_per_partition(
        &mut self,
        bytes_per_partition: usize,
    ) -> Result<(), DataFusionError>;

    /// The number of tasks in each stage is calculated in a bottom-to-top fashion.
    ///
    /// Bottom stages containing leaf nodes will provide an estimation of the amount of tasks
    /// for those stages, but upper stages might see a reduction (or increment) in the amount
    /// of tasks based on the cardinality effect bottom stages have in the data.
    ///
    /// For example: If there are two stages, and the leaf stage is estimated to use 10 tasks,
    ///  the upper stage might use less (e.g. 5) if it sees that the leaf stage is returning
    ///  less data because of filters or aggregations.
    ///
    /// This function sets the scale factor for when encountering these nodes that change the
    /// cardinality of the data. For example, if a stage with 10 tasks contains an AggregateExec
    /// node, and the scale factor is 2.0, the following stage will use  10 / 2.0 = 5 tasks.
    ///
    /// ```text
    ///     ┌───────────────────────┐
    ///     │SortPreservingMergeExec│
    ///     └───────────────────────┘
    ///                 ▲
    /// ┌ ─ ─ ─ ─ ─ ─ ─ ┼ ─ ─ ─ ─ ─ ─ ─ ─ Stage 2 (N/scale_factor tasks)
    ///     ┌───────────┴───────────┐    │
    /// │   │       SortExec        │
    ///     └───────────────────────┘    │
    /// │   ┌───────────────────────┐
    ///     │     AggregateExec     │    │
    /// │   └───────────────────────┘
    ///  ─ ─ ─ ─ ─ ─ ─ ─▲─ ─ ─ ─ ─ ─ ─ ─ ┘
    /// ┌ ─ ─ ─ ─ ─ ─ ─ ┴ ─ ─ ─ ─ ─ ─ ─ ─ Stage 1 (N tasks)
    ///     ┌───────────────────────┐    │       A filter reduces cardinality,
    /// │   │      FilterExec       │◀────────therefore the next stage will have
    ///     └───────────────────────┘    │    less tasks according to this factor
    /// │   ┌───────────────────────┐
    ///     │    FileScanConfig     │    │
    /// │   └───────────────────────┘
    ///  ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ┘
    /// ```
    fn with_distributed_cardinality_effect_task_scale_factor(
        self,
        factor: f64,
    ) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_cardinality_effect_task_scale_factor] but with
    /// an in-place mutation.
    fn set_distributed_cardinality_effect_task_scale_factor(
        &mut self,
        factor: f64,
    ) -> Result<(), DataFusionError>;

    /// Enables metrics collection across network boundaries so that all the metrics gather in
    /// each node are accessible from the head stage that started running the query.
    fn with_distributed_metrics_collection(self, enabled: bool) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_metrics_collection] but with an in-place mutation.
    fn set_distributed_metrics_collection(&mut self, enabled: bool) -> Result<(), DataFusionError>;

    /// Aggregates each plan node's metrics per task on the workers before sending them to the
    /// coordinator, instead of sending one value per partition. This keeps metrics collection
    /// cheap for plans with many partitions, at the cost of not exposing per-partition worker
    /// metrics in [rewrite_distributed_plan_with_metrics]. Enabled by default.
    ///
    /// [rewrite_distributed_plan_with_metrics]: crate::rewrite_distributed_plan_with_metrics
    fn with_distributed_aggregate_metrics_on_workers_before_collection(
        self,
        enabled: bool,
    ) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_aggregate_metrics_on_workers_before_collection] but with an in-place
    /// mutation.
    fn set_distributed_aggregate_metrics_on_workers_before_collection(
        &mut self,
        enabled: bool,
    ) -> Result<(), DataFusionError>;

    /// Collects completed dynamic filters from worker tasks so they can be displayed in the
    /// distributed plan. This does not enable or disable dynamic filtering during execution.
    fn with_distributed_dynamic_filter_collection(
        self,
        enabled: bool,
    ) -> Result<Self, DataFusionError>;

    /// Same as [`DistributedExt::with_distributed_dynamic_filter_collection`] but with an in-place
    /// mutation.
    fn set_distributed_dynamic_filter_collection(
        &mut self,
        enabled: bool,
    ) -> Result<(), DataFusionError>;

    /// Enables or disables the use of distributed dynamic filters across network boundaries. This
    /// does not affect dynamic filter pushdown intra-stage.
    fn with_distributed_remote_dynamic_filters(
        self,
        enabled: bool,
    ) -> Result<Self, DataFusionError>;

    /// Same as [`DistributedExt::with_distributed_remote_dynamic_filters`] but with an in-place
    /// mutation.
    fn set_distributed_remote_dynamic_filters(
        &mut self,
        enabled: bool,
    ) -> Result<(), DataFusionError>;

    /// Enables children isolator unions for distributing UNION operations across as many tasks as
    /// the sum of all the tasks required for each child.
    ///
    /// For example, if there is a UNION with 3 children, requiring one task each, it will result
    /// in a plan with 3 tasks where each task runs one child:
    ///
    /// ```text
    /// ┌─────────────────────────────┐┌─────────────────────────────┐┌─────────────────────────────┐
    /// │           Task 1            ││           Task 2            ││           Task 3            │
    /// │┌───────────────────────────┐││┌───────────────────────────┐││┌───────────────────────────┐│
    /// ││ ChildrenIsolatorUnionExec ││││ ChildrenIsolatorUnionExec ││││ ChildrenIsolatorUnionExec ││
    /// │└───▲─────────▲─────────▲───┘││└───▲─────────▲─────────▲───┘││└───▲─────────▲─────────▲───┘│
    /// │    │                        ││              │              ││                        │    │
    /// │┌───┴───┐ ┌  ─│ ─   ┌  ─│ ─  ││┌  ─│ ─   ┌───┴───┐ ┌  ─│ ─  ││┌  ─│ ─   ┌  ─│ ─   ┌───┴───┐│
    /// ││Child 1│  Child 2│  Child 3│││ Child 1│ │Child 2│  Child 3│││ Child 1│  Child 2│ │Child 3││
    /// │└───────┘ └  ─  ─   └  ─  ─  ││└  ─  ─   └───────┘ └  ─  ─  ││└  ─  ─   └  ─  ─   └───────┘│
    /// └─────────────────────────────┘└─────────────────────────────┘└─────────────────────────────┘
    /// ```
    fn with_distributed_children_isolator_unions(
        self,
        enabled: bool,
    ) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_children_isolator_unions] but with an in-place mutation.
    fn set_distributed_children_isolator_unions(
        &mut self,
        enabled: bool,
    ) -> Result<(), DataFusionError>;

    /// Enables broadcast joins for CollectLeft hash joins. When enabled, the build side of
    /// a CollectLeft join is broadcast to all consumer tasks instead of being coalesced
    /// into a single partition.
    ///
    /// Note: This option is disabled by default until the implementation is smarter about when to
    /// broadcast.
    fn with_distributed_broadcast_joins(self, enabled: bool) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_broadcast_joins_enabled] but with an in-place mutation.
    fn set_distributed_broadcast_joins(&mut self, enabled: bool) -> Result<(), DataFusionError>;

    #[cfg(feature = "grpc")]
    /// The compression type to use for sending data over the wire.
    ///
    /// The default is [CompressionType::LZ4_FRAME].
    fn with_distributed_compression(
        self,
        compression: Option<arrow_ipc::CompressionType>,
    ) -> Result<Self, DataFusionError>;

    #[cfg(feature = "grpc")]
    /// Same as [DistributedExt::with_distributed_compression] but with an in-place mutation.
    fn set_distributed_compression(
        &mut self,
        compression: Option<arrow_ipc::CompressionType>,
    ) -> Result<(), DataFusionError>;

    /// Overrides `datafusion.execution.batch_size` for worker-executed stages, letting users
    /// tune shuffle batch sizes (specifically `RepartitionExec`'s output batching via its
    /// internal `LimitedBatchCoalescer`) independently of the global batch size.
    ///
    /// Set to 0 (the default) to apply no override.
    fn with_distributed_shuffle_batch_size(
        self,
        batch_size: usize,
    ) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_shuffle_batch_size] but with an in-place mutation.
    fn set_distributed_shuffle_batch_size(
        &mut self,
        batch_size: usize,
    ) -> Result<(), DataFusionError>;

    /// Sets arbitrary HTTP headers that will be forwarded unchanged to worker nodes.
    /// These headers are included in outgoing Arrow Flight requests to workers.
    ///
    /// Returns an error if any header name starts with the reserved prefix
    /// `x-datafusion-distributed-config-`, which is used internally.
    ///
    /// Example:
    ///
    /// ```rust
    /// # use datafusion::execution::SessionStateBuilder;
    /// # use datafusion_distributed::DistributedExt;
    /// # use http::HeaderMap;
    ///
    /// let mut passthrough = HeaderMap::new();
    /// passthrough.insert("x-custom-priority", "high".parse().unwrap());
    ///
    /// let state = SessionStateBuilder::new()
    ///     .with_distributed_passthrough_headers(passthrough)
    ///     .unwrap()
    ///     .build();
    /// ```
    fn with_distributed_passthrough_headers(
        self,
        headers: HeaderMap,
    ) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_passthrough_headers] but with an in-place mutation.
    fn set_distributed_passthrough_headers(
        &mut self,
        headers: HeaderMap,
    ) -> Result<(), DataFusionError>;

    /// Sets the maximum tasks that will be assigned for each stage.
    ///
    /// If not specified, the number of workers returned by the provided [WorkerResolver] is taken,
    /// or with no [WorkerResolver], there is no limit.
    fn with_distributed_max_tasks_per_stage(
        self,
        max_tasks_per_stage: usize,
    ) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_max_tasks_per_stage] but with an in-place mutation.
    fn set_distributed_max_tasks_per_stage(
        &mut self,
        max_tasks_per_stage: usize,
    ) -> Result<(), DataFusionError>;

    /// Sets the `consumer_task_count × consumer_partition_count` threshold at which the planner
    /// switches from Direct to TwoPhase shuffle mode. Defaults to 50.
    fn with_distributed_two_step_shuffle_fanout_threshold(
        self,
        threshold: usize,
    ) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_two_step_shuffle_fanout_threshold] but with an in-place mutation.
    fn set_distributed_two_step_shuffle_fanout_threshold(
        &mut self,
        threshold: usize,
    ) -> Result<(), DataFusionError>;

    /// Enables or disables the PartialReduce optimization, which inserts an extra aggregation
    /// pass above hash RepartitionExec before network shuffles to reduce shuffle data size.
    /// Disabled by default because its effectiveness is workload-dependent: it helps when
    /// aggregation significantly reduces cardinality, but adds overhead when it does not.
    fn with_distributed_partial_reduce(self, enabled: bool) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_partial_reduce] but with an in-place mutation.
    fn set_distributed_partial_reduce(&mut self, enabled: bool) -> Result<(), DataFusionError>;

    /// Has no effect. Each partition is now read over its own stream, whose buffering is bounded
    /// by the transport's flow control (e.g. HTTP/2 stream windows).
    #[deprecated(
        since = "7.0.0",
        note = "has no effect: each partition is read over its own stream"
    )]
    fn with_distributed_worker_connection_buffer_budget_bytes(
        self,
        budget_bytes: usize,
    ) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_worker_connection_buffer_budget_bytes] but with
    /// an in-place mutation.
    #[deprecated(
        since = "7.0.0",
        note = "has no effect: each partition is read over its own stream"
    )]
    fn set_distributed_worker_connection_buffer_budget_bytes(
        &mut self,
        budget_bytes: usize,
    ) -> Result<(), DataFusionError>;

    /// Registers a [WorkUnitFeed] so that Distributed DataFusion can discover it while traversing
    /// plans. For more info, refer to [WorkUnitFeed] docs.
    ///
    /// This method uses some type system trickery so that users can provide a callback like this:
    ///
    /// ```ignore
    /// # use datafusion::execution::SessionStateBuilder;
    ///
    /// SessionStateBuilder::new()
    ///     .with_distributed_work_unit_feed(|p: &MyCustomPlan| &p.my_work_unit_feed);
    /// ```
    fn with_distributed_work_unit_feed<T, P, F>(self, getter: F) -> Self
    where
        T: ExecutionPlan + 'static,
        P: WorkUnitFeedProvider + 'static,
        P::WorkUnit: 'static,
        F: Fn(&T) -> Option<&WorkUnitFeed<P>> + Send + Sync + 'static;

    /// Same as [DistributedExt::with_distributed_work_unit_feed] but with an in-place mutation.
    fn set_distributed_work_unit_feed<T, P, F>(&mut self, getter: F)
    where
        T: ExecutionPlan + 'static,
        P: WorkUnitFeedProvider + 'static,
        P::WorkUnit: 'static,
        F: Fn(&T) -> Option<&WorkUnitFeed<P>> + Send + Sync + 'static;

    /// Dynamically allocates tasks to the different stages based on runtime statistics
    /// collected during execution.
    fn with_distributed_dynamic_task_count(self, enabled: bool) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_dynamic_task_count] but with an in-place mutation.
    fn set_distributed_dynamic_task_count(&mut self, enabled: bool) -> Result<(), DataFusionError>;

    /// If dynamic task count is enabled, progressively re-plans the remainder of the plan that has
    /// not yet been submitted to workers based on runtime collected statistics. For example, this
    /// allows swapping the sides of a JOIN once the actual size of its inputs is known.
    fn with_distributed_dynamic_plan_remainder_replanning(
        self,
        enabled: bool,
    ) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_dynamic_plan_remainder_replanning] but with an
    /// in-place mutation.
    fn set_distributed_dynamic_plan_remainder_replanning(
        &mut self,
        enabled: bool,
    ) -> Result<(), DataFusionError>;

    /// Target throughput in bytes per partition per second used by the dynamic task count
    /// allocator to decide how many tasks to assign to each stage based on runtime statistics.
    fn with_distributed_dynamic_bytes_per_partition(
        self,
        dynamic_bytes_per_partition: usize,
    ) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_dynamic_bytes_per_partition] but with an
    /// in-place mutation.
    fn set_distributed_dynamic_bytes_per_partition(
        &mut self,
        dynamic_bytes_per_partition: usize,
    ) -> Result<(), DataFusionError>;

    /// Fraction of a stage's partitions that need to report sampled bytes before the dynamic
    /// task count allocator estimates the stage's runtime statistics. Higher values delay
    /// execution longer while sampling, but produce more precise estimations.
    fn with_distributed_dynamic_bytes_ready_sample_percentage(
        self,
        dynamic_bytes_ready_sample_percentage: f64,
    ) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_dynamic_bytes_ready_sample_percentage] but with
    /// an in-place mutation.
    fn set_distributed_dynamic_bytes_ready_sample_percentage(
        &mut self,
        dynamic_bytes_ready_sample_percentage: f64,
    ) -> Result<(), DataFusionError>;

    /// If plan remainder replanning is enabled, a join's build side whose sampled size is below
    /// this many bytes is broadcast to every consumer task. Unlike
    /// `datafusion.optimizer.hash_join_single_partition_threshold`, it only affects distributed
    /// replanning.
    fn with_distributed_dynamic_broadcast_join_threshold_bytes(
        self,
        dynamic_broadcast_join_threshold_bytes: usize,
    ) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_dynamic_broadcast_join_threshold_bytes] but with
    /// an in-place mutation.
    fn set_distributed_dynamic_broadcast_join_threshold_bytes(
        &mut self,
        dynamic_broadcast_join_threshold_bytes: usize,
    ) -> Result<(), DataFusionError>;

    /// If plan remainder replanning is enabled, a join's build side estimated at this many rows or
    /// more is not broadcast, whatever its size in bytes. Unlike
    /// `datafusion.optimizer.hash_join_single_partition_threshold_rows`, it only affects
    /// distributed replanning.
    fn with_distributed_dynamic_broadcast_join_threshold_rows(
        self,
        dynamic_broadcast_join_threshold_rows: usize,
    ) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_dynamic_broadcast_join_threshold_rows] but with
    /// an in-place mutation.
    fn set_distributed_dynamic_broadcast_join_threshold_rows(
        &mut self,
        dynamic_broadcast_join_threshold_rows: usize,
    ) -> Result<(), DataFusionError>;

    /// If plan remainder replanning is enabled, a partitioned join is only turned into a broadcast
    /// join if its probe side is estimated to be at least this many times bigger than its build
    /// side. Defaults to `3.0`.
    fn with_distributed_dynamic_broadcast_join_min_probe_ratio(
        self,
        dynamic_broadcast_join_min_probe_ratio: f64,
    ) -> Result<Self, DataFusionError>;

    /// Same as [DistributedExt::with_distributed_dynamic_broadcast_join_min_probe_ratio] but with
    /// an in-place mutation.
    fn set_distributed_dynamic_broadcast_join_min_probe_ratio(
        &mut self,
        dynamic_broadcast_join_min_probe_ratio: f64,
    ) -> Result<(), DataFusionError>;

    /// Target throughput in bytes per partition per second used by the dynamic task count
    /// allocator to decide how many tasks to assign to each stage based on runtime statistics.
    fn with_distributed_local_worker_context(
        self,
        local_worker_context: LocalWorkerContext,
    ) -> Self;

    /// Same as [DistributedExt::with_distributed_local_worker_context] but with an
    /// in-place mutation.
    fn set_distributed_local_worker_context(&mut self, local_worker_context: LocalWorkerContext);

    /// Registers a handler that supplies desired or maximum task-count hints for plan nodes.
    /// The distributed planner reconciles these hints when choosing each stage's task count.
    ///
    /// A function with the following signature can be provided as argument:
    ///
    /// ```rust
    /// # use datafusion::execution::SessionStateBuilder;
    /// # use datafusion::physical_plan::empty::EmptyExec;
    /// # use datafusion::common::Result;
    /// # use datafusion_distributed::{DistributedExt, DesiredTaskCountEvent, DesiredTaskCountEventResponse};
    ///
    /// fn handle_custom_desired_task_count(event: DesiredTaskCountEvent) -> Option<Result<DesiredTaskCountEventResponse>> {
    ///     let _exec = event.plan.downcast_ref::<EmptyExec>()?;
    ///     Some(Ok(DesiredTaskCountEventResponse::soft(3)))
    /// }
    ///
    /// SessionStateBuilder::new()
    ///     .with_distributed_desired_task_count_handler(handle_custom_desired_task_count);
    /// ```
    ///
    /// ```text
    /// ┌────────────────┐
    /// │CustomDataSource│──────────▶ 3 desired tasks
    /// └────────────────┘
    /// ```
    fn with_distributed_desired_task_count_handler<T: DesiredTaskCountHandler>(
        self,
        handler: T,
    ) -> Self;

    /// Same as [DistributedExt::with_distributed_desired_task_count_handler] but with an
    /// in-place mutation.
    fn set_distributed_desired_task_count_handler<T: DesiredTaskCountHandler>(
        &mut self,
        handler: T,
    );

    /// Registers a handler that can replace leaf nodes with distributed variants once the
    /// distributed planner has decided a final task count.
    ///
    /// A function with the following signature can be provided as argument:
    ///
    /// ```rust
    /// # use std::sync::Arc;
    /// # use datafusion::error::Result;
    /// # use datafusion::execution::SessionStateBuilder;
    /// # use datafusion::physical_plan::ExecutionPlan;
    /// # use datafusion::physical_plan::empty::EmptyExec;
    /// # use datafusion_distributed::{DistributedExt, DistributedLeafExec, ScaleUpLeafNodeEvent, ScaleUpLeafNodeEventResponse};
    ///
    /// fn handle_custom_scale_up_leaf_node(event: ScaleUpLeafNodeEvent) -> Option<Result<ScaleUpLeafNodeEventResponse>> {
    ///     let exec = event.plan.downcast_ref::<EmptyExec>()?;
    ///     // Build per-task plan variants, each handling its own non-overlapping subset of data.
    ///     let variants = (0..event.task_count)
    ///         .map(|_| Arc::new(EmptyExec::new(exec.schema())) as _);
    ///     Some(
    ///         DistributedLeafExec::try_new(Arc::clone(event.plan), variants)
    ///             .map(|exec| ScaleUpLeafNodeEventResponse::new(Arc::new(exec))),
    ///     )
    /// }
    ///
    /// SessionStateBuilder::new()
    ///     .with_distributed_scale_up_leaf_node_handler(handle_custom_scale_up_leaf_node);
    /// ```
    ///
    /// ```text
    ///                             ┌────────────────────────────────────────────────────────────┐
    ///                             │                    DistributedLeafExec                     │
    /// ┌────────────────┐          │┌──────────────────┐┌──────────────────┐┌──────────────────┐│
    /// │CustomDataSource│─3 tasks─▶││ CustomDataSource ││ CustomDataSource ││ CustomDataSource ││
    /// └────────────────┘          ││      (1/3)       ││      (2/3)       ││      (3/3)       ││
    ///                             │└──────────────────┘└──────────────────┘└──────────────────┘│
    ///                             └────────────────────────────────────────────────────────────┘
    /// ```
    fn with_distributed_scale_up_leaf_node_handler<T: ScaleUpLeafNodeHandler>(
        self,
        handler: T,
    ) -> Self;

    /// Same as [DistributedExt::with_distributed_scale_up_leaf_node_handler] but with an
    /// in-place mutation.
    fn set_distributed_scale_up_leaf_node_handler<T: ScaleUpLeafNodeHandler>(&mut self, handler: T);

    /// Registers an asynchronous handler that assigns each distributed task to a worker.
    /// The handler may call the event's dialer multiple times to implement retries or failover.
    ///
    /// ```rust
    /// # use async_trait::async_trait;
    /// # use datafusion::error::Result;
    /// # use datafusion::execution::SessionStateBuilder;
    /// # use datafusion_distributed::{ok_or_some_err, DistributedExt, RouteTaskEvent, RouteTaskEventResponse, RouteTaskHandler};
    /// # use rand::prelude::IndexedRandom;
    ///
    /// struct AssignToWorker;
    ///
    /// #[async_trait]
    /// impl RouteTaskHandler for AssignToWorker {
    ///     async fn handle(
    ///         &self,
    ///         event: RouteTaskEvent<'_>,
    ///     ) -> Option<Result<RouteTaskEventResponse>> {
    ///         let urls = ok_or_some_err!(event.worker_resolver.get_urls());
    ///         let url = urls.choose(&mut rand::rng()).expect("No URLs available");
    ///         Some(event.dialer.dial(url.clone()).await)
    ///     }
    /// }
    ///
    /// SessionStateBuilder::new()
    ///     .with_distributed_route_task_handler(AssignToWorker);
    /// ```
    fn with_distributed_route_task_handler<T: RouteTaskHandler>(self, handler: T) -> Self;

    /// Same as [DistributedExt::with_distributed_route_task_handler] but with an in-place
    /// mutation.
    fn set_distributed_route_task_handler<T: RouteTaskHandler>(&mut self, handler: T);

    /// Registers a handler that rewrites a decoded worker stage plan before it is executed.
    ///
    /// Handlers registered with this method need to meet the following criteria:
    ///
    /// - The topology of the plan must remain the same: no nodes or edges may be added or removed.
    /// - Each output partition must produce the same rows, including their multiplicity.
    /// - The output schema, partitioning, ordering, boundedness, and emission type of the head
    ///   node must remain unchanged. Intermediate nodes may change their output schema.
    ///
    /// Handlers run in registration order, each receiving the plan returned by the preceding
    /// handler. Returning an error aborts worker plan registration.
    ///
    /// Register this handler on the [`SessionStateBuilder`] used by each
    /// [`crate::WorkerSessionBuilder`]. Registering it on the coordinating session has no effect:
    /// the coordinator session context is not used by workers
    ///
    /// ```rust
    /// # use async_trait::async_trait;
    /// # use datafusion::common::Result;
    /// # use datafusion::execution::SessionState;
    /// # use datafusion_distributed::{DistributedExt, Worker, WorkerPlanRewriteEvent, WorkerPlanRewriteEventResponse, WorkerPlanRewriteHandler, WorkerQueryContext};
    ///
    /// struct Passthrough;
    ///
    /// #[async_trait]
    /// impl WorkerPlanRewriteHandler for Passthrough {
    ///     async fn handle(
    ///         &self,
    ///         event: WorkerPlanRewriteEvent<'_>,
    ///     ) -> Result<WorkerPlanRewriteEventResponse> {
    ///         Ok(WorkerPlanRewriteEventResponse::new(event.plan))
    ///     }
    /// }
    ///
    /// async fn build_worker_session(ctx: WorkerQueryContext) -> Result<SessionState> {
    ///     Ok(ctx
    ///         .builder
    ///         .with_distributed_worker_plan_rewrite_handler(Passthrough)
    ///         .build())
    /// }
    ///
    /// let _worker = Worker::from_session_builder(build_worker_session);
    /// ```
    fn with_distributed_worker_plan_rewrite_handler<T: WorkerPlanRewriteHandler>(
        self,
        handler: T,
    ) -> Self;

    /// Same as [DistributedExt::with_distributed_worker_plan_rewrite_handler] but with an
    /// in-place mutation.
    fn set_distributed_worker_plan_rewrite_handler<T: WorkerPlanRewriteHandler>(
        &mut self,
        handler: T,
    );

    /// Registers a handler that runs once per task, when the task finishes on a worker.
    ///
    /// The handler receives the task's [`crate::TaskOutcome`] and may return task-scoped metrics.
    /// Every registered handler runs, and their metrics are appended to the task's metrics. An
    /// error returned by a handler is dropped.
    ///
    /// Register this handler on the [`SessionStateBuilder`] used by each
    /// [`crate::WorkerSessionBuilder`]. Registering it on the coordinating session has no effect:
    /// the coordinator session context is not used by workers.
    ///
    /// ```rust
    /// # use datafusion::common::Result;
    /// # use datafusion::execution::SessionState;
    /// # use datafusion::physical_plan::metrics::MetricsSet;
    /// # use datafusion_distributed::{DistributedExt, TaskFinishedEvent, TaskFinishedEventResponse, TaskFinishedHandler, TaskOutcome, Worker, WorkerQueryContext};
    ///
    /// struct LogFailures;
    ///
    /// impl TaskFinishedHandler for LogFailures {
    ///     fn handle(&self, event: TaskFinishedEvent<'_>) -> Result<TaskFinishedEventResponse> {
    ///         if let TaskOutcome::Failed(err) = event.outcome {
    ///             eprintln!("task {:?} failed: {err}", event.task_key);
    ///         }
    ///         Ok(TaskFinishedEventResponse::new(MetricsSet::new()))
    ///     }
    /// }
    ///
    /// async fn build_worker_session(ctx: WorkerQueryContext) -> Result<SessionState> {
    ///     Ok(ctx
    ///         .builder
    ///         .with_distributed_task_finished_handler(LogFailures)
    ///         .build())
    /// }
    ///
    /// let _worker = Worker::from_session_builder(build_worker_session);
    /// ```
    fn with_distributed_task_finished_handler<T: TaskFinishedHandler>(self, handler: T) -> Self;

    /// Same as [DistributedExt::with_distributed_task_finished_handler] but with an in-place
    /// mutation.
    fn set_distributed_task_finished_handler<T: TaskFinishedHandler>(&mut self, handler: T);

    /// Prevents distributed planning for any plan containing a node of type `T`. Such plans are
    /// left untouched and run on a single node.
    ///
    /// This is different from providing a [DesiredTaskCountHandler] that returns an exact count of
    /// 1 in the sense that the distributed planner is fully disabled, instead of just throttling
    /// that particular node to 1 task.
    ///
    /// ```rust
    /// # use datafusion::execution::SessionStateBuilder;
    /// # use datafusion::physical_plan::empty::EmptyExec;
    /// # use datafusion_distributed::DistributedExt;
    ///
    /// SessionStateBuilder::new()
    ///     .with_distributed_blacklisted_node::<EmptyExec>();
    /// ```
    fn with_distributed_blacklisted_node<T: ExecutionPlan>(self) -> Self;

    /// Same as [DistributedExt::with_distributed_blacklisted_node] but with an in-place mutation.
    fn set_distributed_blacklisted_node<T: ExecutionPlan>(&mut self);
}

/// Trait to have a unified interface for getting structs & properties from SessionConfig that are used in distributed context.
pub trait DistributedGetterExt: Sized {
    /// Gets the [WorkerResolver] from this session's config.
    fn get_distributed_worker_resolver(&self) -> Result<Arc<dyn WorkerResolver>, DataFusionError>;
}

impl DistributedExt for SessionConfig {
    fn set_distributed_option_extension<T: ConfigExtension + Default>(&mut self, t: T) {
        set_distributed_option_extension(self, t)
    }

    fn set_distributed_option_extension_from_headers<T: ConfigExtension + Default>(
        &mut self,
        headers: &HeaderMap,
    ) -> Result<(), DataFusionError> {
        set_distributed_option_extension_from_headers::<T>(self, headers)?;
        Ok(())
    }

    fn set_distributed_user_codec<T: PhysicalExtensionCodec + 'static>(&mut self, codec: T) {
        set_distributed_user_codec(self, codec)
    }

    fn set_distributed_user_codec_arc(&mut self, codec: Arc<dyn PhysicalExtensionCodec>) {
        set_distributed_user_codec_arc(self, codec)
    }

    fn set_distributed_worker_resolver<T: WorkerResolver + 'static>(&mut self, resolver: T) {
        set_distributed_worker_resolver(self, resolver);
    }

    fn set_distributed_channel_resolver<T: ChannelResolver + Send + Sync + 'static>(
        &mut self,
        resolver: T,
    ) {
        set_distributed_channel_resolver(self, resolver);
    }

    fn set_distributed_file_scan_config_bytes_per_partition(
        &mut self,
        bytes_per_partition: usize,
    ) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.file_scan_config_bytes_per_partition = bytes_per_partition;
        Ok(())
    }

    fn set_distributed_cardinality_effect_task_scale_factor(
        &mut self,
        factor: f64,
    ) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.cardinality_task_count_factor = factor;
        Ok(())
    }

    fn set_distributed_metrics_collection(&mut self, enabled: bool) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.collect_metrics = enabled;
        Ok(())
    }

    fn set_distributed_aggregate_metrics_on_workers_before_collection(
        &mut self,
        enabled: bool,
    ) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.aggregate_metrics_on_workers_before_collection = enabled;
        Ok(())
    }

    fn set_distributed_dynamic_filter_collection(
        &mut self,
        enabled: bool,
    ) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.collect_dynamic_filters = enabled;
        Ok(())
    }

    fn set_distributed_remote_dynamic_filters(
        &mut self,
        enabled: bool,
    ) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.remote_dynamic_filters = enabled;
        Ok(())
    }

    fn set_distributed_children_isolator_unions(
        &mut self,
        enabled: bool,
    ) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.children_isolator_unions = enabled;
        Ok(())
    }

    fn set_distributed_broadcast_joins(&mut self, enabled: bool) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.broadcast_joins = enabled;
        Ok(())
    }

    #[cfg(feature = "grpc")]
    fn set_distributed_compression(
        &mut self,
        compression: Option<arrow_ipc::CompressionType>,
    ) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.compression = match compression {
            Some(arrow_ipc::CompressionType::ZSTD) => "zstd".to_string(),
            Some(arrow_ipc::CompressionType::LZ4_FRAME) => "lz4".to_string(),
            _ => "none".to_string(),
        };
        Ok(())
    }

    fn set_distributed_shuffle_batch_size(
        &mut self,
        batch_size: usize,
    ) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.shuffle_batch_size = batch_size;
        Ok(())
    }

    fn set_distributed_passthrough_headers(
        &mut self,
        headers: HeaderMap,
    ) -> Result<(), DataFusionError> {
        set_passthrough_headers(self, headers)
    }

    fn set_distributed_max_tasks_per_stage(
        &mut self,
        max_tasks_per_stage: usize,
    ) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.max_tasks_per_stage = max_tasks_per_stage;
        Ok(())
    }

    fn set_distributed_two_step_shuffle_fanout_threshold(
        &mut self,
        threshold: usize,
    ) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.two_step_shuffle_fanout_threshold = threshold;
        Ok(())
    }

    fn set_distributed_partial_reduce(&mut self, enabled: bool) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.partial_reduce = enabled;
        Ok(())
    }

    fn set_distributed_worker_connection_buffer_budget_bytes(
        &mut self,
        budget_bytes: usize,
    ) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.worker_connection_buffer_budget_bytes = budget_bytes;
        Ok(())
    }

    fn set_distributed_work_unit_feed<T, P, F>(&mut self, getter: F)
    where
        T: ExecutionPlan + 'static,
        P: WorkUnitFeedProvider + 'static,
        P::WorkUnit: 'static,
        F: Fn(&T) -> Option<&WorkUnitFeed<P>> + Send + Sync + 'static,
    {
        set_distributed_work_unit_feed(self, move |plan: &Arc<dyn ExecutionPlan>| {
            plan.downcast_ref::<T>().and_then(&getter)
        })
    }

    fn set_distributed_dynamic_task_count(&mut self, enabled: bool) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.dynamic_task_count = enabled;
        Ok(())
    }

    fn set_distributed_dynamic_plan_remainder_replanning(
        &mut self,
        enabled: bool,
    ) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.dynamic_plan_remainder_replanning = enabled;
        Ok(())
    }

    fn set_distributed_dynamic_bytes_per_partition(
        &mut self,
        dynamic_bytes_per_partition: usize,
    ) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.dynamic_bytes_per_partition = dynamic_bytes_per_partition;
        Ok(())
    }

    fn set_distributed_dynamic_bytes_ready_sample_percentage(
        &mut self,
        dynamic_bytes_ready_sample_percentage: f64,
    ) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.dynamic_bytes_ready_sample_percentage = dynamic_bytes_ready_sample_percentage;
        Ok(())
    }

    fn set_distributed_dynamic_broadcast_join_threshold_bytes(
        &mut self,
        dynamic_broadcast_join_threshold_bytes: usize,
    ) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.dynamic_broadcast_join_threshold_bytes = dynamic_broadcast_join_threshold_bytes;
        Ok(())
    }

    fn set_distributed_dynamic_broadcast_join_threshold_rows(
        &mut self,
        dynamic_broadcast_join_threshold_rows: usize,
    ) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.dynamic_broadcast_join_threshold_rows = dynamic_broadcast_join_threshold_rows;
        Ok(())
    }

    fn set_distributed_dynamic_broadcast_join_min_probe_ratio(
        &mut self,
        dynamic_broadcast_join_min_probe_ratio: f64,
    ) -> Result<(), DataFusionError> {
        let d_cfg = DistributedConfig::from_config_options_mut(self.options_mut())?;
        d_cfg.dynamic_broadcast_join_min_probe_ratio = dynamic_broadcast_join_min_probe_ratio;
        Ok(())
    }

    fn set_distributed_local_worker_context(&mut self, local_worker_context: LocalWorkerContext) {
        self.set_extension(Arc::new(local_worker_context));
    }

    fn set_distributed_desired_task_count_handler<H: DesiredTaskCountHandler>(&mut self, h: H) {
        DesiredTaskCountHandlers::push_custom(self, Arc::new(h))
    }

    fn set_distributed_scale_up_leaf_node_handler<H: ScaleUpLeafNodeHandler>(&mut self, h: H) {
        ScaleUpLeafNodeHandlers::push_custom(self, Arc::new(h));
    }

    fn set_distributed_route_task_handler<H: RouteTaskHandler>(&mut self, h: H) {
        RouteTaskHandlers::push_custom(self, Arc::new(h));
    }

    fn set_distributed_worker_plan_rewrite_handler<H: WorkerPlanRewriteHandler>(&mut self, h: H) {
        WorkerPlanRewriteHandlers::push_custom(self, Arc::new(h));
    }

    fn set_distributed_task_finished_handler<H: TaskFinishedHandler>(&mut self, h: H) {
        TaskFinishedHandlers::push_custom(self, Arc::new(h));
    }

    fn set_distributed_blacklisted_node<T: ExecutionPlan>(&mut self) {
        add_distributed_blacklisted_node::<T>(self);
    }

    delegate! {
        to self {
            #[call(set_distributed_option_extension)]
            #[expr($;self)]
            fn with_distributed_option_extension<T: ConfigExtension + Default>(mut self, t: T) -> Self;

            #[call(set_distributed_option_extension_from_headers)]
            #[expr($?;Ok(self))]
            fn with_distributed_option_extension_from_headers<T: ConfigExtension + Default>(mut self, headers: &HeaderMap) -> Result<Self, DataFusionError>;

            #[call(set_distributed_user_codec)]
            #[expr($;self)]
            fn with_distributed_user_codec<T: PhysicalExtensionCodec + 'static>(mut self, codec: T) -> Self;

            #[call(set_distributed_user_codec_arc)]
            #[expr($;self)]
            fn with_distributed_user_codec_arc(mut self, codec: Arc<dyn PhysicalExtensionCodec>) -> Self;

            #[call(set_distributed_worker_resolver)]
            #[expr($;self)]
            fn with_distributed_worker_resolver<T: WorkerResolver + 'static>(mut self, resolver: T) -> Self;

            #[call(set_distributed_channel_resolver)]
            #[expr($;self)]
            fn with_distributed_channel_resolver<T: ChannelResolver + Send + Sync + 'static>(mut self, resolver: T) -> Self;

            #[call(set_distributed_file_scan_config_bytes_per_partition)]
            #[expr($?;Ok(self))]
            fn with_distributed_file_scan_config_bytes_per_partition(mut self, bytes_per_partition: usize) -> Result<Self, DataFusionError>;

            #[call(set_distributed_cardinality_effect_task_scale_factor)]
            #[expr($?;Ok(self))]
            fn with_distributed_cardinality_effect_task_scale_factor(mut self, factor: f64) -> Result<Self, DataFusionError>;

            #[call(set_distributed_metrics_collection)]
            #[expr($?;Ok(self))]
            fn with_distributed_metrics_collection(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            #[call(set_distributed_aggregate_metrics_on_workers_before_collection)]
            #[expr($?;Ok(self))]
            fn with_distributed_aggregate_metrics_on_workers_before_collection(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            #[call(set_distributed_dynamic_filter_collection)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_filter_collection(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            #[call(set_distributed_remote_dynamic_filters)]
            #[expr($?;Ok(self))]
            fn with_distributed_remote_dynamic_filters(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            #[call(set_distributed_children_isolator_unions)]
            #[expr($?;Ok(self))]
            fn with_distributed_children_isolator_unions(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            #[call(set_distributed_broadcast_joins)]
            #[expr($?;Ok(self))]
            fn with_distributed_broadcast_joins(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            #[call(set_distributed_compression)]
            #[expr($?;Ok(self))]
            #[cfg(feature = "grpc")]
            fn with_distributed_compression(mut self, compression: Option<arrow_ipc::CompressionType>) -> Result<Self, DataFusionError>;

            #[call(set_distributed_shuffle_batch_size)]
            #[expr($?;Ok(self))]
            fn with_distributed_shuffle_batch_size(mut self, batch_size: usize) -> Result<Self, DataFusionError>;

            #[call(set_distributed_passthrough_headers)]
            #[expr($?;Ok(self))]
            fn with_distributed_passthrough_headers(mut self, headers: HeaderMap) -> Result<Self, DataFusionError>;

            #[call(set_distributed_max_tasks_per_stage)]
            #[expr($?;Ok(self))]
            fn with_distributed_max_tasks_per_stage(mut self, max_tasks_per_stage: usize) -> Result<Self, DataFusionError>;

            #[call(set_distributed_two_step_shuffle_fanout_threshold)]
            #[expr($?;Ok(self))]
            fn with_distributed_two_step_shuffle_fanout_threshold(mut self, threshold: usize) -> Result<Self, DataFusionError>;

            #[call(set_distributed_partial_reduce)]
            #[expr($?;Ok(self))]
            fn with_distributed_partial_reduce(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            #[allow(deprecated)]
            #[call(set_distributed_worker_connection_buffer_budget_bytes)]
            #[expr($?;Ok(self))]
            fn with_distributed_worker_connection_buffer_budget_bytes(mut self, budget_bytes: usize) -> Result<Self, DataFusionError>;

            #[call(set_distributed_work_unit_feed)]
            #[expr($;self)]
            fn with_distributed_work_unit_feed<T, P, F>(mut self, getter: F) -> Self
            where
                T: ExecutionPlan + 'static,
                P: WorkUnitFeedProvider + 'static,
                P::WorkUnit: 'static,
                F: Fn(&T) -> Option<&WorkUnitFeed<P>> + Send + Sync + 'static;

            #[call(set_distributed_dynamic_task_count)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_task_count(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            #[call(set_distributed_dynamic_plan_remainder_replanning)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_plan_remainder_replanning(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            #[call(set_distributed_dynamic_bytes_per_partition)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_bytes_per_partition(mut self, dynamic_bytes_per_partition: usize) -> Result<Self, DataFusionError>;

            #[call(set_distributed_dynamic_bytes_ready_sample_percentage)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_bytes_ready_sample_percentage(mut self, dynamic_bytes_ready_sample_percentage: f64) -> Result<Self, DataFusionError>;

            #[call(set_distributed_dynamic_broadcast_join_threshold_bytes)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_broadcast_join_threshold_bytes(mut self, dynamic_broadcast_join_threshold_bytes: usize) -> Result<Self, DataFusionError>;
            #[call(set_distributed_dynamic_broadcast_join_threshold_rows)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_broadcast_join_threshold_rows(mut self, dynamic_broadcast_join_threshold_rows: usize) -> Result<Self, DataFusionError>;

            #[call(set_distributed_dynamic_broadcast_join_min_probe_ratio)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_broadcast_join_min_probe_ratio(mut self, dynamic_broadcast_join_min_probe_ratio: f64) -> Result<Self, DataFusionError>;

            #[call(set_distributed_local_worker_context)]
            #[expr($;self)]
            fn with_distributed_local_worker_context(mut self, local_worker_context: LocalWorkerContext) -> Self;

            #[call(set_distributed_desired_task_count_handler)]
            #[expr($;self)]
            fn with_distributed_desired_task_count_handler<H: DesiredTaskCountHandler>(mut self, h: H) -> Self;

            #[call(set_distributed_scale_up_leaf_node_handler)]
            #[expr($;self)]
            fn with_distributed_scale_up_leaf_node_handler<H: ScaleUpLeafNodeHandler>(mut self, h: H) -> Self;

            #[call(set_distributed_route_task_handler)]
            #[expr($;self)]
            fn with_distributed_route_task_handler<H: RouteTaskHandler>(mut self, h: H) -> Self;

            #[call(set_distributed_worker_plan_rewrite_handler)]
            #[expr($;self)]
            fn with_distributed_worker_plan_rewrite_handler<H: WorkerPlanRewriteHandler>(mut self, h: H) -> Self;

            #[call(set_distributed_task_finished_handler)]
            #[expr($;self)]
            fn with_distributed_task_finished_handler<H: TaskFinishedHandler>(mut self, h: H) -> Self;

            #[call(set_distributed_blacklisted_node)]
            #[expr($;self)]
            fn with_distributed_blacklisted_node<T: ExecutionPlan>(mut self) -> Self;
        }
    }
}
impl DistributedGetterExt for SessionConfig {
    fn get_distributed_worker_resolver(&self) -> Result<Arc<dyn WorkerResolver>, DataFusionError> {
        get_distributed_worker_resolver(self)
    }
}

impl DistributedExt for SessionStateBuilder {
    delegate! {
        to self.config().get_or_insert_default() {
            fn set_distributed_option_extension<T: ConfigExtension + Default>(&mut self, t: T);
            #[call(set_distributed_option_extension)]
            #[expr($;self)]
            fn with_distributed_option_extension<T: ConfigExtension + Default>(mut self, t: T) -> Self;

            fn set_distributed_option_extension_from_headers<T: ConfigExtension + Default>(&mut self, h: &HeaderMap) -> Result<(), DataFusionError>;
            #[call(set_distributed_option_extension_from_headers)]
            #[expr($?;Ok(self))]
            fn with_distributed_option_extension_from_headers<T: ConfigExtension + Default>(mut self, headers: &HeaderMap) -> Result<Self, DataFusionError>;

            fn set_distributed_user_codec<T: PhysicalExtensionCodec + 'static>(&mut self, codec: T);
            #[call(set_distributed_user_codec)]
            #[expr($;self)]
            fn with_distributed_user_codec<T: PhysicalExtensionCodec + 'static>(mut self, codec: T) -> Self;

            fn set_distributed_user_codec_arc(&mut self, codec: Arc<dyn PhysicalExtensionCodec>);
            #[call(set_distributed_user_codec_arc)]
            #[expr($;self)]
            fn with_distributed_user_codec_arc(mut self, codec: Arc<dyn PhysicalExtensionCodec>) -> Self;

            fn set_distributed_worker_resolver<T: WorkerResolver + 'static>(&mut self, resolver: T);
            #[call(set_distributed_worker_resolver)]
            #[expr($;self)]
            fn with_distributed_worker_resolver<T: WorkerResolver + 'static>(mut self, resolver: T) -> Self;

            fn set_distributed_channel_resolver<T: ChannelResolver + Send + Sync + 'static>(&mut self, resolver: T);
            #[call(set_distributed_channel_resolver)]
            #[expr($;self)]
            fn with_distributed_channel_resolver<T: ChannelResolver + Send + Sync + 'static>(mut self, resolver: T) -> Self;

            fn set_distributed_file_scan_config_bytes_per_partition(&mut self, bytes_per_partition: usize) -> Result<(), DataFusionError>;
            #[call(set_distributed_file_scan_config_bytes_per_partition)]
            #[expr($?;Ok(self))]
            fn with_distributed_file_scan_config_bytes_per_partition(mut self, bytes_per_partition: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_cardinality_effect_task_scale_factor(&mut self, factor: f64) -> Result<(), DataFusionError>;
            #[call(set_distributed_cardinality_effect_task_scale_factor)]
            #[expr($?;Ok(self))]
            fn with_distributed_cardinality_effect_task_scale_factor(mut self, factor: f64) -> Result<Self, DataFusionError>;

            fn set_distributed_metrics_collection(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_metrics_collection)]
            #[expr($?;Ok(self))]
            fn with_distributed_metrics_collection(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_aggregate_metrics_on_workers_before_collection(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_aggregate_metrics_on_workers_before_collection)]
            #[expr($?;Ok(self))]
            fn with_distributed_aggregate_metrics_on_workers_before_collection(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_dynamic_filter_collection(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_filter_collection)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_filter_collection(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_remote_dynamic_filters(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_remote_dynamic_filters)]
            #[expr($?;Ok(self))]
            fn with_distributed_remote_dynamic_filters(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_children_isolator_unions(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_children_isolator_unions)]
            #[expr($?;Ok(self))]
            fn with_distributed_children_isolator_unions(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_broadcast_joins(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_broadcast_joins)]
            #[expr($?;Ok(self))]
            fn with_distributed_broadcast_joins(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            #[cfg(feature = "grpc")]
            fn set_distributed_compression(&mut self, compression: Option<arrow_ipc::CompressionType>) -> Result<(), DataFusionError>;
            #[call(set_distributed_compression)]
            #[expr($?;Ok(self))]
            #[cfg(feature = "grpc")]
            fn with_distributed_compression(mut self, compression: Option<arrow_ipc::CompressionType>) -> Result<Self, DataFusionError>;

            fn set_distributed_shuffle_batch_size(&mut self, batch_size: usize) -> Result<(), DataFusionError>;
            #[call(set_distributed_shuffle_batch_size)]
            #[expr($?;Ok(self))]
            fn with_distributed_shuffle_batch_size(mut self, batch_size: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_passthrough_headers(&mut self, headers: HeaderMap) -> Result<(), DataFusionError>;
            #[call(set_distributed_passthrough_headers)]
            #[expr($?;Ok(self))]
            fn with_distributed_passthrough_headers(mut self, headers: HeaderMap) -> Result<Self, DataFusionError>;

            fn set_distributed_max_tasks_per_stage(&mut self, max_tasks_per_stage: usize) -> Result<(), DataFusionError>;
            #[call(set_distributed_max_tasks_per_stage)]
            #[expr($?;Ok(self))]
            fn with_distributed_max_tasks_per_stage(mut self, max_tasks_per_stage: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_two_step_shuffle_fanout_threshold(&mut self, threshold: usize) -> Result<(), DataFusionError>;
            #[call(set_distributed_two_step_shuffle_fanout_threshold)]
            #[expr($?;Ok(self))]
            fn with_distributed_two_step_shuffle_fanout_threshold(mut self, threshold: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_partial_reduce(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_partial_reduce)]
            #[expr($?;Ok(self))]
            fn with_distributed_partial_reduce(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            #[allow(deprecated)]
            fn set_distributed_worker_connection_buffer_budget_bytes(&mut self, budget_bytes: usize) -> Result<(), DataFusionError>;
            #[allow(deprecated)]
            #[call(set_distributed_worker_connection_buffer_budget_bytes)]
            #[expr($?;Ok(self))]
            fn with_distributed_worker_connection_buffer_budget_bytes(mut self, budget_bytes: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_work_unit_feed<T, P, F>(&mut self, getter: F)
            where
                T: ExecutionPlan + 'static,
                P: WorkUnitFeedProvider + 'static,
                P::WorkUnit: 'static,
                F: Fn(&T) -> Option<&WorkUnitFeed<P>> + Send + Sync + 'static;
            #[call(set_distributed_work_unit_feed)]
            #[expr($;self)]
            fn with_distributed_work_unit_feed<T, P, F>(mut self, getter: F) -> Self
            where
                T: ExecutionPlan + 'static,
                P: WorkUnitFeedProvider + 'static,
                P::WorkUnit: 'static,
                F: Fn(&T) -> Option<&WorkUnitFeed<P>> + Send + Sync + 'static;

            fn set_distributed_dynamic_task_count(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_task_count)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_task_count(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_dynamic_plan_remainder_replanning(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_plan_remainder_replanning)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_plan_remainder_replanning(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_dynamic_bytes_per_partition(&mut self, dynamic_bytes_per_partition: usize) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_bytes_per_partition)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_bytes_per_partition(mut self, dynamic_bytes_per_partition: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_dynamic_bytes_ready_sample_percentage(&mut self, dynamic_bytes_ready_sample_percentage: f64) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_bytes_ready_sample_percentage)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_bytes_ready_sample_percentage(mut self, dynamic_bytes_ready_sample_percentage: f64) -> Result<Self, DataFusionError>;

            fn set_distributed_dynamic_broadcast_join_threshold_bytes(&mut self, dynamic_broadcast_join_threshold_bytes: usize) -> Result<(), DataFusionError>;
            fn set_distributed_dynamic_broadcast_join_threshold_rows(&mut self, dynamic_broadcast_join_threshold_rows: usize) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_broadcast_join_threshold_bytes)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_broadcast_join_threshold_bytes(mut self, dynamic_broadcast_join_threshold_bytes: usize) -> Result<Self, DataFusionError>;
            #[call(set_distributed_dynamic_broadcast_join_threshold_rows)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_broadcast_join_threshold_rows(mut self, dynamic_broadcast_join_threshold_rows: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_dynamic_broadcast_join_min_probe_ratio(&mut self, dynamic_broadcast_join_min_probe_ratio: f64) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_broadcast_join_min_probe_ratio)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_broadcast_join_min_probe_ratio(mut self, dynamic_broadcast_join_min_probe_ratio: f64) -> Result<Self, DataFusionError>;

            fn set_distributed_local_worker_context(&mut self, local_worker_context: LocalWorkerContext);
            #[call(set_distributed_local_worker_context)]
            #[expr($;self)]
            fn with_distributed_local_worker_context(mut self, local_worker_context: LocalWorkerContext) -> Self;

            fn set_distributed_desired_task_count_handler<H: DesiredTaskCountHandler>(&mut self, h: H);
            #[call(set_distributed_desired_task_count_handler)]
            #[expr($;self)]
            fn with_distributed_desired_task_count_handler<H: DesiredTaskCountHandler>(mut self, h: H) -> Self;

            fn set_distributed_scale_up_leaf_node_handler<H: ScaleUpLeafNodeHandler>(&mut self, h: H);
            #[call(set_distributed_scale_up_leaf_node_handler)]
            #[expr($;self)]
            fn with_distributed_scale_up_leaf_node_handler<H: ScaleUpLeafNodeHandler>(mut self, h: H) -> Self;

            fn set_distributed_route_task_handler<H: RouteTaskHandler>(&mut self, h: H);
            #[call(set_distributed_route_task_handler)]
            #[expr($;self)]
            fn with_distributed_route_task_handler<H: RouteTaskHandler>(mut self, h: H) -> Self;

            fn set_distributed_worker_plan_rewrite_handler<H: WorkerPlanRewriteHandler>(&mut self, h: H);
            #[call(set_distributed_worker_plan_rewrite_handler)]
            #[expr($;self)]
            fn with_distributed_worker_plan_rewrite_handler<H: WorkerPlanRewriteHandler>(mut self, h: H) -> Self;

            fn set_distributed_task_finished_handler<H: TaskFinishedHandler>(&mut self, h: H);
            #[call(set_distributed_task_finished_handler)]
            #[expr($;self)]
            fn with_distributed_task_finished_handler<H: TaskFinishedHandler>(mut self, h: H) -> Self;

            fn set_distributed_blacklisted_node<T: ExecutionPlan>(&mut self);
            #[call(set_distributed_blacklisted_node)]
            #[expr($;self)]
            fn with_distributed_blacklisted_node<T: ExecutionPlan>(mut self) -> Self;
        }
    }
}
impl DistributedGetterExt for SessionState {
    delegate! {
        to self.config() {
            fn get_distributed_worker_resolver(&self) -> Result<Arc<dyn WorkerResolver>, DataFusionError>;
        }
    }
}

impl DistributedExt for SessionState {
    delegate! {
        to self.config_mut() {
            fn set_distributed_option_extension<T: ConfigExtension + Default>(&mut self, t: T);
            #[call(set_distributed_option_extension)]
            #[expr($;self)]
            fn with_distributed_option_extension<T: ConfigExtension + Default>(mut self, t: T) -> Self;

            fn set_distributed_option_extension_from_headers<T: ConfigExtension + Default>(&mut self, h: &HeaderMap) -> Result<(), DataFusionError>;
            #[call(set_distributed_option_extension_from_headers)]
            #[expr($?;Ok(self))]
            fn with_distributed_option_extension_from_headers<T: ConfigExtension + Default>(mut self, headers: &HeaderMap) -> Result<Self, DataFusionError>;

            fn set_distributed_user_codec<T: PhysicalExtensionCodec + 'static>(&mut self, codec: T);
            #[call(set_distributed_user_codec)]
            #[expr($;self)]
            fn with_distributed_user_codec<T: PhysicalExtensionCodec + 'static>(mut self, codec: T) -> Self;

            fn set_distributed_user_codec_arc(&mut self, codec: Arc<dyn PhysicalExtensionCodec>);
            #[call(set_distributed_user_codec_arc)]
            #[expr($;self)]
            fn with_distributed_user_codec_arc(mut self, codec: Arc<dyn PhysicalExtensionCodec>) -> Self;

            fn set_distributed_worker_resolver<T: WorkerResolver + 'static>(&mut self, resolver: T);
            #[call(set_distributed_worker_resolver)]
            #[expr($;self)]
            fn with_distributed_worker_resolver<T: WorkerResolver + 'static>(mut self, resolver: T) -> Self;

            fn set_distributed_channel_resolver<T: ChannelResolver + Send + Sync + 'static>(&mut self, resolver: T);
            #[call(set_distributed_channel_resolver)]
            #[expr($;self)]
            fn with_distributed_channel_resolver<T: ChannelResolver + Send + Sync + 'static>(mut self, resolver: T) -> Self;

            fn set_distributed_file_scan_config_bytes_per_partition(&mut self, bytes_per_partition: usize) -> Result<(), DataFusionError>;
            #[call(set_distributed_file_scan_config_bytes_per_partition)]
            #[expr($?;Ok(self))]
            fn with_distributed_file_scan_config_bytes_per_partition(mut self, bytes_per_partition: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_cardinality_effect_task_scale_factor(&mut self, factor: f64) -> Result<(), DataFusionError>;
            #[call(set_distributed_cardinality_effect_task_scale_factor)]
            #[expr($?;Ok(self))]
            fn with_distributed_cardinality_effect_task_scale_factor(mut self, factor: f64) -> Result<Self, DataFusionError>;

            fn set_distributed_metrics_collection(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_metrics_collection)]
            #[expr($?;Ok(self))]
            fn with_distributed_metrics_collection(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_aggregate_metrics_on_workers_before_collection(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_aggregate_metrics_on_workers_before_collection)]
            #[expr($?;Ok(self))]
            fn with_distributed_aggregate_metrics_on_workers_before_collection(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_dynamic_filter_collection(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_filter_collection)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_filter_collection(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_remote_dynamic_filters(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_remote_dynamic_filters)]
            #[expr($?;Ok(self))]
            fn with_distributed_remote_dynamic_filters(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_children_isolator_unions(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_children_isolator_unions)]
            #[expr($?;Ok(self))]
            fn with_distributed_children_isolator_unions(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_broadcast_joins(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_broadcast_joins)]
            #[expr($?;Ok(self))]
            fn with_distributed_broadcast_joins(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            #[cfg(feature = "grpc")]
            fn set_distributed_compression(&mut self, compression: Option<arrow_ipc::CompressionType>) -> Result<(), DataFusionError>;
            #[call(set_distributed_compression)]
            #[expr($?;Ok(self))]
            #[cfg(feature = "grpc")]
            fn with_distributed_compression(mut self, compression: Option<arrow_ipc::CompressionType>) -> Result<Self, DataFusionError>;

            fn set_distributed_shuffle_batch_size(&mut self, batch_size: usize) -> Result<(), DataFusionError>;
            #[call(set_distributed_shuffle_batch_size)]
            #[expr($?;Ok(self))]
            fn with_distributed_shuffle_batch_size(mut self, batch_size: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_passthrough_headers(&mut self, headers: HeaderMap) -> Result<(), DataFusionError>;
            #[call(set_distributed_passthrough_headers)]
            #[expr($?;Ok(self))]
            fn with_distributed_passthrough_headers(mut self, headers: HeaderMap) -> Result<Self, DataFusionError>;

            fn set_distributed_max_tasks_per_stage(&mut self, max_tasks_per_stage: usize) -> Result<(), DataFusionError>;
            #[call(set_distributed_max_tasks_per_stage)]
            #[expr($?;Ok(self))]
            fn with_distributed_max_tasks_per_stage(mut self, max_tasks_per_stage: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_two_step_shuffle_fanout_threshold(&mut self, threshold: usize) -> Result<(), DataFusionError>;
            #[call(set_distributed_two_step_shuffle_fanout_threshold)]
            #[expr($?;Ok(self))]
            fn with_distributed_two_step_shuffle_fanout_threshold(mut self, threshold: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_partial_reduce(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_partial_reduce)]
            #[expr($?;Ok(self))]
            fn with_distributed_partial_reduce(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            #[allow(deprecated)]
            fn set_distributed_worker_connection_buffer_budget_bytes(&mut self, budget_bytes: usize) -> Result<(), DataFusionError>;
            #[allow(deprecated)]
            #[call(set_distributed_worker_connection_buffer_budget_bytes)]
            #[expr($?;Ok(self))]
            fn with_distributed_worker_connection_buffer_budget_bytes(mut self, budget_bytes: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_work_unit_feed<T, P, F>(&mut self, getter: F)
            where
                T: ExecutionPlan + 'static,
                P: WorkUnitFeedProvider + 'static,
                P::WorkUnit: 'static,
                F: Fn(&T) -> Option<&WorkUnitFeed<P>> + Send + Sync + 'static;
            #[call(set_distributed_work_unit_feed)]
            #[expr($;self)]
            fn with_distributed_work_unit_feed<T, P, F>(mut self, getter: F) -> Self
            where
                T: ExecutionPlan + 'static,
                P: WorkUnitFeedProvider + 'static,
                P::WorkUnit: 'static,
                F: Fn(&T) -> Option<&WorkUnitFeed<P>> + Send + Sync + 'static;

            fn set_distributed_dynamic_task_count(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_task_count)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_task_count(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_dynamic_plan_remainder_replanning(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_plan_remainder_replanning)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_plan_remainder_replanning(mut self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_dynamic_bytes_per_partition(&mut self, dynamic_bytes_per_partition: usize) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_bytes_per_partition)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_bytes_per_partition(mut self, dynamic_bytes_per_partition: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_dynamic_bytes_ready_sample_percentage(&mut self, dynamic_bytes_ready_sample_percentage: f64) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_bytes_ready_sample_percentage)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_bytes_ready_sample_percentage(mut self, dynamic_bytes_ready_sample_percentage: f64) -> Result<Self, DataFusionError>;

            fn set_distributed_dynamic_broadcast_join_threshold_bytes(&mut self, dynamic_broadcast_join_threshold_bytes: usize) -> Result<(), DataFusionError>;
            fn set_distributed_dynamic_broadcast_join_threshold_rows(&mut self, dynamic_broadcast_join_threshold_rows: usize) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_broadcast_join_threshold_bytes)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_broadcast_join_threshold_bytes(mut self, dynamic_broadcast_join_threshold_bytes: usize) -> Result<Self, DataFusionError>;
            #[call(set_distributed_dynamic_broadcast_join_threshold_rows)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_broadcast_join_threshold_rows(mut self, dynamic_broadcast_join_threshold_rows: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_dynamic_broadcast_join_min_probe_ratio(&mut self, dynamic_broadcast_join_min_probe_ratio: f64) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_broadcast_join_min_probe_ratio)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_broadcast_join_min_probe_ratio(mut self, dynamic_broadcast_join_min_probe_ratio: f64) -> Result<Self, DataFusionError>;

            fn set_distributed_local_worker_context(&mut self, local_worker_context: LocalWorkerContext);
            #[call(set_distributed_local_worker_context)]
            #[expr($;self)]
            fn with_distributed_local_worker_context(mut self, local_worker_context: LocalWorkerContext) -> Self;

            fn set_distributed_desired_task_count_handler<H: DesiredTaskCountHandler>(&mut self, h: H);
            #[call(set_distributed_desired_task_count_handler)]
            #[expr($;self)]
            fn with_distributed_desired_task_count_handler<H: DesiredTaskCountHandler>(mut self, h: H) -> Self;

            fn set_distributed_scale_up_leaf_node_handler<H: ScaleUpLeafNodeHandler>(&mut self, h: H);
            #[call(set_distributed_scale_up_leaf_node_handler)]
            #[expr($;self)]
            fn with_distributed_scale_up_leaf_node_handler<H: ScaleUpLeafNodeHandler>(mut self, h: H) -> Self;

            fn set_distributed_route_task_handler<H: RouteTaskHandler>(&mut self, h: H);
            #[call(set_distributed_route_task_handler)]
            #[expr($;self)]
            fn with_distributed_route_task_handler<H: RouteTaskHandler>(mut self, h: H) -> Self;

            fn set_distributed_worker_plan_rewrite_handler<H: WorkerPlanRewriteHandler>(&mut self, h: H);
            #[call(set_distributed_worker_plan_rewrite_handler)]
            #[expr($;self)]
            fn with_distributed_worker_plan_rewrite_handler<H: WorkerPlanRewriteHandler>(mut self, h: H) -> Self;

            fn set_distributed_task_finished_handler<H: TaskFinishedHandler>(&mut self, h: H);
            #[call(set_distributed_task_finished_handler)]
            #[expr($;self)]
            fn with_distributed_task_finished_handler<H: TaskFinishedHandler>(mut self, h: H) -> Self;

            fn set_distributed_blacklisted_node<T: ExecutionPlan>(&mut self);
            #[call(set_distributed_blacklisted_node)]
            #[expr($;self)]
            fn with_distributed_blacklisted_node<T: ExecutionPlan>(mut self) -> Self;
        }
    }
}

impl DistributedExt for SessionContext {
    delegate! {
        to self.state_ref().write().config_mut() {
            fn set_distributed_option_extension<T: ConfigExtension + Default>(&mut self, t: T);
            #[call(set_distributed_option_extension)]
            #[expr($;self)]
            fn with_distributed_option_extension<T: ConfigExtension + Default>(self, t: T) -> Self;

            fn set_distributed_option_extension_from_headers<T: ConfigExtension + Default>(&mut self, h: &HeaderMap) -> Result<(), DataFusionError>;
            #[call(set_distributed_option_extension_from_headers)]
            #[expr($?;Ok(self))]
            fn with_distributed_option_extension_from_headers<T: ConfigExtension + Default>(self, headers: &HeaderMap) -> Result<Self, DataFusionError>;

            fn set_distributed_user_codec<T: PhysicalExtensionCodec + 'static>(&mut self, codec: T);
            #[call(set_distributed_user_codec)]
            #[expr($;self)]
            fn with_distributed_user_codec<T: PhysicalExtensionCodec + 'static>(self, codec: T) -> Self;

            fn set_distributed_user_codec_arc(&mut self, codec: Arc<dyn PhysicalExtensionCodec>);
            #[call(set_distributed_user_codec_arc)]
            #[expr($;self)]
            fn with_distributed_user_codec_arc(self, codec: Arc<dyn PhysicalExtensionCodec>) -> Self;

            fn set_distributed_worker_resolver<T: WorkerResolver + 'static>(&mut self, resolver: T);
            #[call(set_distributed_worker_resolver)]
            #[expr($;self)]
            fn with_distributed_worker_resolver<T: WorkerResolver + 'static>(self, resolver: T) -> Self;

            fn set_distributed_channel_resolver<T: ChannelResolver + Send + Sync + 'static>(&mut self, resolver: T);
            #[call(set_distributed_channel_resolver)]
            #[expr($;self)]
            fn with_distributed_channel_resolver<T: ChannelResolver + Send + Sync + 'static>(self, resolver: T) -> Self;

            fn set_distributed_file_scan_config_bytes_per_partition(&mut self, bytes_per_partition: usize) -> Result<(), DataFusionError>;
            #[call(set_distributed_file_scan_config_bytes_per_partition)]
            #[expr($?;Ok(self))]
            fn with_distributed_file_scan_config_bytes_per_partition(self, bytes_per_partition: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_cardinality_effect_task_scale_factor(&mut self, factor: f64) -> Result<(), DataFusionError>;
            #[call(set_distributed_cardinality_effect_task_scale_factor)]
            #[expr($?;Ok(self))]
            fn with_distributed_cardinality_effect_task_scale_factor(self, factor: f64) -> Result<Self, DataFusionError>;

            fn set_distributed_metrics_collection(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_metrics_collection)]
            #[expr($?;Ok(self))]
            fn with_distributed_metrics_collection(self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_aggregate_metrics_on_workers_before_collection(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_aggregate_metrics_on_workers_before_collection)]
            #[expr($?;Ok(self))]
            fn with_distributed_aggregate_metrics_on_workers_before_collection(self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_dynamic_filter_collection(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_filter_collection)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_filter_collection(self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_remote_dynamic_filters(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_remote_dynamic_filters)]
            #[expr($?;Ok(self))]
            fn with_distributed_remote_dynamic_filters(self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_children_isolator_unions(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_children_isolator_unions)]
            #[expr($?;Ok(self))]
            fn with_distributed_children_isolator_unions(self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_broadcast_joins(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_broadcast_joins)]
            #[expr($?;Ok(self))]
            fn with_distributed_broadcast_joins(self, enabled: bool) -> Result<Self, DataFusionError>;

            #[cfg(feature = "grpc")]
            fn set_distributed_compression(&mut self, compression: Option<arrow_ipc::CompressionType>) -> Result<(), DataFusionError>;
            #[call(set_distributed_compression)]
            #[expr($?;Ok(self))]
            #[cfg(feature = "grpc")]
            fn with_distributed_compression(self, compression: Option<arrow_ipc::CompressionType>) -> Result<Self, DataFusionError>;

            fn set_distributed_shuffle_batch_size(&mut self, batch_size: usize) -> Result<(), DataFusionError>;
            #[call(set_distributed_shuffle_batch_size)]
            #[expr($?;Ok(self))]
            fn with_distributed_shuffle_batch_size(self, batch_size: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_passthrough_headers(&mut self, headers: HeaderMap) -> Result<(), DataFusionError>;
            #[call(set_distributed_passthrough_headers)]
            #[expr($?;Ok(self))]
            fn with_distributed_passthrough_headers(self, headers: HeaderMap) -> Result<Self, DataFusionError>;

            fn set_distributed_max_tasks_per_stage(&mut self, max_tasks_per_stage: usize) -> Result<(), DataFusionError>;
            #[call(set_distributed_max_tasks_per_stage)]
            #[expr($?;Ok(self))]
            fn with_distributed_max_tasks_per_stage(self, max_tasks_per_stage: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_two_step_shuffle_fanout_threshold(&mut self, threshold: usize) -> Result<(), DataFusionError>;
            #[call(set_distributed_two_step_shuffle_fanout_threshold)]
            #[expr($?;Ok(self))]
            fn with_distributed_two_step_shuffle_fanout_threshold(self, threshold: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_partial_reduce(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_partial_reduce)]
            #[expr($?;Ok(self))]
            fn with_distributed_partial_reduce(self, enabled: bool) -> Result<Self, DataFusionError>;

            #[allow(deprecated)]
            fn set_distributed_worker_connection_buffer_budget_bytes(&mut self, budget_bytes: usize) -> Result<(), DataFusionError>;
            #[allow(deprecated)]
            #[call(set_distributed_worker_connection_buffer_budget_bytes)]
            #[expr($?;Ok(self))]
            fn with_distributed_worker_connection_buffer_budget_bytes(self, budget_bytes: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_work_unit_feed<T, P, F>(&mut self, getter: F)
            where
                T: ExecutionPlan + 'static,
                P: WorkUnitFeedProvider + 'static,
                P::WorkUnit: 'static,
                F: Fn(&T) -> Option<&WorkUnitFeed<P>> + Send + Sync + 'static;
            #[call(set_distributed_work_unit_feed)]
            #[expr($;self)]
            fn with_distributed_work_unit_feed<T, P, F>(self, getter: F) -> Self
            where
                T: ExecutionPlan + 'static,
                P: WorkUnitFeedProvider + 'static,
                P::WorkUnit: 'static,
                F: Fn(&T) -> Option<&WorkUnitFeed<P>> + Send + Sync + 'static;

            fn set_distributed_dynamic_task_count(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_task_count)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_task_count(self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_dynamic_plan_remainder_replanning(&mut self, enabled: bool) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_plan_remainder_replanning)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_plan_remainder_replanning(self, enabled: bool) -> Result<Self, DataFusionError>;

            fn set_distributed_dynamic_bytes_per_partition(&mut self, dynamic_bytes_per_partition: usize) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_bytes_per_partition)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_bytes_per_partition(self, dynamic_bytes_per_partition: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_dynamic_bytes_ready_sample_percentage(&mut self, dynamic_bytes_ready_sample_percentage: f64) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_bytes_ready_sample_percentage)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_bytes_ready_sample_percentage(self, dynamic_bytes_ready_sample_percentage: f64) -> Result<Self, DataFusionError>;

            fn set_distributed_dynamic_broadcast_join_threshold_bytes(&mut self, dynamic_broadcast_join_threshold_bytes: usize) -> Result<(), DataFusionError>;
            fn set_distributed_dynamic_broadcast_join_threshold_rows(&mut self, dynamic_broadcast_join_threshold_rows: usize) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_broadcast_join_threshold_bytes)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_broadcast_join_threshold_bytes(self, dynamic_broadcast_join_threshold_bytes: usize) -> Result<Self, DataFusionError>;
            #[call(set_distributed_dynamic_broadcast_join_threshold_rows)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_broadcast_join_threshold_rows(self, dynamic_broadcast_join_threshold_rows: usize) -> Result<Self, DataFusionError>;

            fn set_distributed_dynamic_broadcast_join_min_probe_ratio(&mut self, dynamic_broadcast_join_min_probe_ratio: f64) -> Result<(), DataFusionError>;
            #[call(set_distributed_dynamic_broadcast_join_min_probe_ratio)]
            #[expr($?;Ok(self))]
            fn with_distributed_dynamic_broadcast_join_min_probe_ratio(self, dynamic_broadcast_join_min_probe_ratio: f64) -> Result<Self, DataFusionError>;

            fn set_distributed_local_worker_context(&mut self, local_worker_context: LocalWorkerContext);
            #[call(set_distributed_local_worker_context)]
            #[expr($;self)]
            fn with_distributed_local_worker_context(self, local_worker_context: LocalWorkerContext) -> Self;

            fn set_distributed_desired_task_count_handler<H: DesiredTaskCountHandler>(&mut self, h: H);
            #[call(set_distributed_desired_task_count_handler)]
            #[expr($;self)]
            fn with_distributed_desired_task_count_handler<H: DesiredTaskCountHandler>(self, h: H) -> Self;

            fn set_distributed_scale_up_leaf_node_handler<H: ScaleUpLeafNodeHandler>(&mut self, h: H);
            #[call(set_distributed_scale_up_leaf_node_handler)]
            #[expr($;self)]
            fn with_distributed_scale_up_leaf_node_handler<H: ScaleUpLeafNodeHandler>(self, h: H) -> Self;

            fn set_distributed_route_task_handler<H: RouteTaskHandler>(&mut self, h: H);
            #[call(set_distributed_route_task_handler)]
            #[expr($;self)]
            fn with_distributed_route_task_handler<H: RouteTaskHandler>(self, h: H) -> Self;

            fn set_distributed_worker_plan_rewrite_handler<H: WorkerPlanRewriteHandler>(&mut self, h: H);
            #[call(set_distributed_worker_plan_rewrite_handler)]
            #[expr($;self)]
            fn with_distributed_worker_plan_rewrite_handler<H: WorkerPlanRewriteHandler>(self, h: H) -> Self;

            fn set_distributed_task_finished_handler<H: TaskFinishedHandler>(&mut self, h: H);
            #[call(set_distributed_task_finished_handler)]
            #[expr($;self)]
            fn with_distributed_task_finished_handler<H: TaskFinishedHandler>(self, h: H) -> Self;

            fn set_distributed_blacklisted_node<T: ExecutionPlan>(&mut self);
            #[call(set_distributed_blacklisted_node)]
            #[expr($;self)]
            fn with_distributed_blacklisted_node<T: ExecutionPlan>(self) -> Self;
        }
    }
}

impl DistributedGetterExt for SessionContext {
    delegate! {
        to self.state_ref().read().config() {
            fn get_distributed_worker_resolver(&self) -> Result<Arc<dyn WorkerResolver>, DataFusionError>;
        }
    }
}
