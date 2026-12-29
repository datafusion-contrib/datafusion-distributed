//! All integration tests compile into this single test binary. Every file in `tests/` is a
//! module here, so adding a new test file requires adding a `mod` line below.

mod custom_config_extension;
mod custom_extension_codec;
mod distributed_aggregation;
mod distributed_unions;
mod dynamic_filtering;
mod empty_build_partitions;
mod empty_columns_between_workers;
mod error_propagation;
mod explain_analyze;
mod introspection;
mod local_connections;
mod metrics_collection;
mod multi_task_collect_join_repros;
mod nested_loop_join_spill;
mod partitioned_join;
mod passthrough_headers;
mod shuffle;
mod sorted_data_source;
mod sorted_merge_shared_connection;
mod stateful_data_cleanup;
mod stateful_execution_plan;
mod task_estimator_test;
mod task_finished_handler;
mod udfs;
mod window;
mod work_unit_feed;
mod worker_plan_hook;
