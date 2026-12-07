use crate::config_extension_ext::set_distributed_option_extension;
use datafusion::common::{DataFusionError, extensions_options, plan_err};
use datafusion::config::{ConfigExtension, ConfigOptions};
use datafusion::execution::TaskContext;
use datafusion::prelude::SessionConfig;

extensions_options! {
    /// Configuration for the distributed planner.
    pub struct DistributedConfig {
        /// Sets the number of bytes each partitions is expected to scan from parquet files. If
        /// more partitions than the ones available in one machine would be needed, several machines
        /// are used, and the scan is distributed.
        /// Lowering this number will increase parallelism.
        pub file_scan_config_bytes_per_partition: usize, default = 16 * 1024 * 1024
        /// Task multiplying factor for when a node declares that it changes the cardinality
        /// of the data:
        /// - If a node is increasing the cardinality of the data, this factor will increase.
        /// - If a node reduces the cardinality of the data, this factor will decrease.
        /// - In any other situation, this factor is left intact.
        pub cardinality_task_count_factor: f64, default = 1.0
        /// When encountering a UNION operation, isolate its children depending on the task context.
        /// For example, on a UNION operation with 3 children running in 3 distributed tasks,
        /// instead of executing the 3 children in each 3 tasks with a DistributedTaskContext of
        /// 1/3, 2/3, and 3/3 respectively, Execute:
        /// - The first child in the first task with a DistributedTaskContext of 1/1
        /// - The second child in the second task with a DistributedTaskContext of 1/1
        /// - The third child in the third task with a DistributedTaskContext of 1/1
        pub children_isolator_unions: bool, default = true
        /// Propagate collected metrics from all nodes in the plan across network boundaries
        /// so that they can be reconstructed on the head node of the plan.
        pub collect_metrics: bool, default = true
        /// Aggregate each plan node's metrics per task on the workers before sending them to the
        /// coordinator, instead of sending one value per partition. When disabled, per-partition
        /// worker metrics are available in `rewrite_distributed_plan_with_metrics`, at a cost
        /// that grows with the partition count.
        pub aggregate_metrics_on_workers_before_collection: bool, default = true
        /// Collect completed dynamic filters from worker tasks so that they can be displayed in
        /// the distributed plan. This does not control whether dynamic filtering is used during
        /// query execution.
        pub collect_dynamic_filters: bool, default = true
        /// Control whether dynamic filters are distributed across network boundaries. This does
        /// not control intra-stage filter behavior.
        pub remote_dynamic_filters: bool, default = true
        /// Enable broadcast joins for CollectLeft hash joins. When enabled, the build side of
        /// a CollectLeft join is broadcast to all consumer tasks.
        pub broadcast_joins: bool, default = true
        /// The compression used for sending data over the network between workers.
        /// It can be set to either `zstd`, `lz4` or `none`.
        pub compression: String, default = "lz4".to_string()
        /// Overrides `datafusion.execution.batch_size` for worker-executed stages. Because
        /// `RepartitionExec` reads `session_config().batch_size()` at execute time to size its
        /// output batches (via its internal `LimitedBatchCoalescer`), this knob lets users tune
        /// shuffle batch sizes independently of the global `datafusion.execution.batch_size`.
        ///
        /// Set to 0 (the default) to apply no override and inherit `datafusion.execution.batch_size`.
        pub shuffle_batch_size: usize, default = 0
        /// Maximum tasks that will be assigned per stage during distributed planning.
        /// If set to 0, this value is the number of workers returned by the provided `WorkerResolver`,
        /// or with no `WorkerResolver`, there is no limit.
        /// It defaults to 0.
        pub max_tasks_per_stage: usize, default = 0
        /// Fan-out threshold for choosing between Direct and TwoPhase shuffle modes. In Direct mode
        /// the producer hashes into `consumer_task_count × consumer_partition_count` global buckets;
        /// TwoPhase mode is used when that product meets or exceeds this value, reducing the
        /// producer-side hash to `consumer_task_count` buckets and adding a local RepartitionExec
        /// on the consumer side.
        pub two_step_shuffle_fanout_threshold: usize, default = 128
        /// Maximum number of times the coordinator retries establishing a coordinator channel
        /// after the initial dial fails with a retryable error. Set to 0 to disable retries.
        pub max_coordinator_channel_retries: usize, default = 3
        /// Initial delay, in milliseconds, before retrying a coordinator channel on the same
        /// worker. The delay doubles after each same-worker retry.
        pub coordinator_channel_retry_initial_backoff_ms: u64, default = 100
        /// Maximum delay, in milliseconds, between same-worker coordinator channel retries.
        pub coordinator_channel_retry_max_backoff_ms: u64, default = 1_000
        /// Enable the PartialReduce optimization, which inserts an extra aggregation pass
        /// above hash RepartitionExec before network shuffles to reduce shuffle data size.
        /// Disabled by default because its effectiveness is workload-dependent: it helps when
        /// aggregation significantly reduces cardinality, but adds overhead when it does not.
        pub partial_reduce: bool, default = false
        /// Deprecated: has no effect. Each partition is now read over its own stream, whose
        /// buffering is bounded by the transport's flow control (e.g. HTTP/2 stream windows).
        pub worker_connection_buffer_budget_bytes: usize, default = 64 * 1024 * 1024
        /// Calculates the task count of the different stages at execution time, based on runtime
        /// information collected by sampling at the head of the stages.
        ///
        /// With this option enabled, the shape of the distributed plan is only known after fully
        /// executing it, as it's dynamically created on the fly during execution.
        pub dynamic_task_count: bool, default = false
        /// If `dynamic_task_count` is true, this will progressively re-plan the remainder of the
        /// execution plan that has not yet submitted to workers based on runtime collected stats.
        pub dynamic_plan_remainder_replanning: bool, default = false
        /// If `dynamic_task_count` is enabled, this value is the amount of bytes each
        /// partition is expected to handle. Lower values will result in greater parallelism.
        pub dynamic_bytes_per_partition: usize, default = 16 * 1024 * 1024
        /// If `dynamic_task_count` is enabled, this is the fraction of a stage's partitions that
        /// need to report sampled bytes before the stage's runtime statistics are estimated. Higher
        /// values delay execution longer while sampling, but produce more precise estimations. With
        /// `1.0`, every partition is sampled before estimating, and a stage whose partitions all
        /// reached the end of their input reports exact row counts and byte sizes.
        pub dynamic_bytes_ready_sample_percentage: f64, default = 0.2
        /// If `dynamic_plan_remainder_replanning` is enabled, a join's build side estimated below
        /// this many bytes is broadcast to every consumer task. It plays the role
        /// `datafusion.optimizer.hash_join_single_partition_threshold` plays in single-node
        /// planning, but separately tunable because broadcasting replicates the build side over
        /// the network.
        pub dynamic_broadcast_join_threshold_bytes: usize, default = 64 * 1024 * 1024
        /// If `dynamic_plan_remainder_replanning` is enabled, a join's build side estimated at this
        /// many rows or more is not broadcast, whatever its size in bytes. It plays the role
        /// `datafusion.optimizer.hash_join_single_partition_threshold_rows` plays in single-node
        /// planning: every consumer task builds the whole hash table of a broadcast build side.
        pub dynamic_broadcast_join_threshold_rows: usize, default = 2 * 1024 * 1024
        /// If `dynamic_plan_remainder_replanning` is enabled, a partitioned join is only turned into
        /// a broadcast join if its probe side is estimated to be at least this many times bigger
        /// than its build side. Broadcasting replicates the build side to every consumer task, so
        /// it only pays off over shuffling both sides when the probe side is much bigger.
        pub dynamic_broadcast_join_min_probe_ratio: f64, default = 3.0
        /// If `dynamic_plan_remainder_replanning` is enabled, a join's build and probe sides are
        /// only swapped if its build side is estimated to be more than this many times bigger than
        /// its probe side. Estimates are rough, so swapping sides of similar size risks building
        /// the bigger one for little gain.
        pub dynamic_join_swap_min_probe_ratio: f64, default = 3.0
    }
}

impl DistributedConfig {
    /// Gets the [DistributedConfig] from the [ConfigOptions]'s extensions.
    pub fn from_config_options(cfg: &ConfigOptions) -> Result<&Self, DataFusionError> {
        let Some(distributed_cfg) = cfg.extensions.get::<DistributedConfig>() else {
            return plan_err!("DistributedConfig is not in ConfigOptions.extensions");
        };
        Ok(distributed_cfg)
    }
    /// Gets the [DistributedConfig] from the [ConfigOptions]'s extensions.
    pub fn from_config_options_mut(cfg: &mut ConfigOptions) -> Result<&mut Self, DataFusionError> {
        let Some(distributed_cfg) = cfg.extensions.get_mut::<DistributedConfig>() else {
            return plan_err!("DistributedConfig is not in ConfigOptions.extensions");
        };
        Ok(distributed_cfg)
    }

    /// Gets the [DistributedConfig] from the [ConfigOptions]'s in the provided [SessionConfig].
    pub fn from_session_config(session_cfg: &SessionConfig) -> Result<&Self, DataFusionError> {
        Self::from_config_options(session_cfg.options())
    }

    /// Gets the [DistributedConfig] from the [ConfigOptions]'s in the provided [TaskContext].
    pub fn from_task_context(ctx: &TaskContext) -> Result<&Self, DataFusionError> {
        Self::from_session_config(ctx.session_config())
    }

    /// Ensures that the [DistributedConfig] is present in the [SessionConfig]'s [ConfigOptions].
    /// If not, it will insert a default [DistributedConfig] into the [SessionConfig]'s [ConfigOptions].
    pub(crate) fn ensure_in_config(cfg: &mut SessionConfig) {
        if cfg
            .options()
            .extensions
            .get::<DistributedConfig>()
            .is_none()
        {
            set_distributed_option_extension(cfg, DistributedConfig::default())
        }
    }
}

impl ConfigExtension for DistributedConfig {
    const PREFIX: &'static str = "distributed";
}
