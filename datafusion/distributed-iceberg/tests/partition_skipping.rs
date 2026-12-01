mod tests {
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::Result;
    use datafusion::physical_plan::{ExecutionPlan, collect};
    use datafusion_distributed::{
        DistributedExt, DistributedMetricsFormat, rewrite_distributed_plan_with_metrics,
    };
    use datafusion_distributed_iceberg::IcebergExt;
    use datafusion_distributed_iceberg_test_tools::{IcebergTestHarness, create_taxi_table};
    use std::sync::Arc;

    #[tokio::test]
    async fn join_filter_skips_files_in_lazy_scans() -> Result<()> {
        let harness = IcebergTestHarness::builder()
            .with_session_extension(|state| state.with_iceberg_integration(Default::default()))
            .with_table(create_taxi_table().await?)
            .with_config_option("iceberg.eager_file_planning", false)
            .with_config_option("iceberg.dynamic_filtering_enabled", true)
            .with_workers(2)
            .configure_session(|state| {
                state.with_distributed_file_scan_config_bytes_per_partition(1)
            })?
            .build()
            .await?;

        let plan = harness
            .physical_plan(
                "SELECT COUNT(*) AS trips FROM taxi \
                 JOIN (VALUES (DATE '2024-01-10'), (DATE '2024-01-12')) AS days(day) \
                 ON taxi.pickup_date = days.day",
            )
            .await?;
        let rows = collect(Arc::clone(&plan), harness.state().task_ctx()).await?;
        let plan =
            rewrite_distributed_plan_with_metrics(plan, DistributedMetricsFormat::Aggregated)
                .await?;

        insta::assert_snapshot!(pretty_format_batches(&rows)?, @"
        +-------+
        | trips |
        +-------+
        | 50000 |
        +-------+
        ");
        // The taxi table has one file per day, for the 7 days from 2024-01-08. The join keeps
        // two of them. If the dynamic filter propagates correctly, we should only open 2 files.
        assert_eq!(files_opened(&plan), Some(2));
        Ok(())
    }

    #[tokio::test]
    async fn join_filter_skips_files_in_eager_scans() -> Result<()> {
        let harness = IcebergTestHarness::builder()
            .with_session_extension(|state| state.with_iceberg_integration(Default::default()))
            .with_table(create_taxi_table().await?)
            .with_config_option("iceberg.eager_file_planning", true)
            .with_config_option("iceberg.dynamic_filtering_enabled", true)
            .with_workers(2)
            .configure_session(|state| {
                state.with_distributed_file_scan_config_bytes_per_partition(1)
            })?
            .build()
            .await?;

        let plan = harness
            .physical_plan(
                "SELECT COUNT(*) AS trips FROM taxi \
                 JOIN (VALUES (DATE '2024-01-10'), (DATE '2024-01-12')) AS days(day) \
                 ON taxi.pickup_date = days.day",
            )
            .await?;
        let rows = collect(Arc::clone(&plan), harness.state().task_ctx()).await?;
        let plan =
            rewrite_distributed_plan_with_metrics(plan, DistributedMetricsFormat::Aggregated)
                .await?;

        insta::assert_snapshot!(pretty_format_batches(&rows)?, @"
        +-------+
        | trips |
        +-------+
        | 50000 |
        +-------+
        ");
        // The scan plans all 7 files before the query runs, and each worker still skips the 5
        // that the join rules out.
        assert_eq!(files_opened(&plan), Some(2));
        Ok(())
    }

    #[tokio::test]
    async fn top_n_skips_files_once_it_fills_up() -> Result<()> {
        let harness = IcebergTestHarness::builder()
            .with_session_extension(|state| state.with_iceberg_integration(Default::default()))
            .with_table(create_taxi_table().await?)
            .with_config_option("iceberg.eager_file_planning", true)
            .with_config_option("iceberg.dynamic_filtering_enabled", true)
            // Read one file at a time, so top-N's filter tightens before the next file starts.
            .with_config_option("iceberg.data_file_concurrency_limit", 1)
            .with_config_option("datafusion.execution.target_partitions", 1)
            .build()
            .await?;

        let plan = harness
            .physical_plan("SELECT pickup_date FROM taxi ORDER BY pickup_date LIMIT 3")
            .await?;
        let rows = collect(Arc::clone(&plan), harness.state().task_ctx()).await?;
        let plan =
            rewrite_distributed_plan_with_metrics(plan, DistributedMetricsFormat::Aggregated)
                .await?;

        insta::assert_snapshot!(pretty_format_batches(&rows)?, @"
        +-------------+
        | pickup_date |
        +-------------+
        | 2024-01-08  |
        | 2024-01-08  |
        | 2024-01-08  |
        +-------------+
        ");
        // The first file, 2024-01-08, fills the top 3. The filter then becomes
        // `pickup_date < 2024-01-08`, which rules out the other 6 days.
        assert_eq!(files_opened(&plan), Some(1));
        Ok(())
    }

    /// The number of files the Iceberg scan in `plan` opened, summed over its partitions and
    /// tasks. The Iceberg scan is the only node that counts opened files.
    fn files_opened(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
        match plan
            .metrics()
            .and_then(|metrics| metrics.sum_by_name("files_opened"))
        {
            Some(files) => Some(files.as_usize()),
            None => plan.children().into_iter().find_map(files_opened),
        }
    }
}
