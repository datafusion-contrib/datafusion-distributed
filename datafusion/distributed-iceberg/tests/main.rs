//! All integration tests compile into this single test binary. Every file in `tests/` is a
//! module here, so adding a new test file requires adding a `mod` line below.

mod assigned_file_routing;
mod desired_task_count;
mod dynamic_filtering;
mod external_table;
mod file_assignment;
mod file_groups;
mod file_io_codec;
mod file_planning;
mod filter_pushdown;
mod limit_pushdown;
mod nested_column_statistics;
mod projection_pushdown;
mod scan_metrics;
mod shared_reader;
mod statistics;
mod work_distribution;
