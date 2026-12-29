//! All extended integration tests (TPC-H, TPC-DS, ClickBench, chaos) compile into this single
//! test binary. Every file in `tests/` is a module here, so adding a new test file requires
//! adding a `mod` line below.

mod chaos;
mod clickbench_correctness_test;
mod clickbench_plans_test;
mod stateful_data_cleanup;
mod tpcds_correctness_test;
mod tpcds_plans_test;
mod tpch_correctness_test;
mod tpch_plans_test;
mod tpch_shuffle_test;
mod tpch_sorted_correctness_test;
mod tpch_sorted_plans_test;
