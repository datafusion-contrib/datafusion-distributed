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
    async fn join_filter_skips_rows_in_eager_scans() -> Result<()> {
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
                 JOIN (VALUES (4)) AS payments(payment_type) \
                 ON taxi.payment_type = payments.payment_type",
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
        | 1691  |
        +-------+
        ");
        // iceberg-rust's `ArrowReader` applies the given predicate filter to every row.
        // If the dynamic filter from the join reaches the reader on each worker,
        // the scan should only return the 1,691 matching trips.
        // Without the filter, it returns all 175,000.
        assert_eq!(scan_metric(&plan, "output_rows"), Some(1691));
        Ok(())
    }

    #[tokio::test]
    async fn top_n_skips_row_groups_once_it_fills_up() -> Result<()> {
        let with_filter = IcebergTestHarness::builder()
            .with_session_extension(|state| state.with_iceberg_integration(Default::default()))
            .with_table(create_taxi_table().await?)
            .with_config_option("iceberg.eager_file_planning", true)
            .with_config_option("iceberg.dynamic_filtering_enabled", true)
            // Read one file at a time, so top-N's filter tightens before the next file starts.
            .with_config_option("iceberg.data_file_concurrency_limit", 1)
            .with_config_option("datafusion.execution.target_partitions", 1)
            .build()
            .await?;
        let without_filter = IcebergTestHarness::builder()
            .with_session_extension(|state| state.with_iceberg_integration(Default::default()))
            .with_table(create_taxi_table().await?)
            .with_config_option("iceberg.eager_file_planning", true)
            .with_config_option("iceberg.dynamic_filtering_enabled", false)
            .with_config_option("iceberg.data_file_concurrency_limit", 1)
            .with_config_option("datafusion.execution.target_partitions", 1)
            .build()
            .await?;

        let query = "SELECT pickup_at FROM taxi ORDER BY pickup_at LIMIT 3";
        let with_filter_plan = with_filter.physical_plan(query).await?;
        let rows = collect(
            Arc::clone(&with_filter_plan),
            with_filter.state().task_ctx(),
        )
        .await?;
        let with_filter_plan = rewrite_distributed_plan_with_metrics(
            with_filter_plan,
            DistributedMetricsFormat::Aggregated,
        )
        .await?;
        let without_filter_plan = without_filter.plan_with_metrics(query).await?;

        insta::assert_snapshot!(pretty_format_batches(&rows)?, @"
        +---------------------+
        | pickup_at           |
        +---------------------+
        | 2024-01-08T00:00:02 |
        | 2024-01-08T00:00:05 |
        | 2024-01-08T00:00:08 |
        +---------------------+
        ");

        assert_eq!(scan_metric(&with_filter_plan, "output_rows"), Some(25_000));
        assert_eq!(
            scan_metric(&without_filter_plan, "output_rows"),
            Some(175_000)
        );

        let with_filter_bytes = scan_metric(&with_filter_plan, "bytes_scanned");
        let without_filter_bytes = scan_metric(&without_filter_plan, "bytes_scanned");
        assert!(
            with_filter_bytes < without_filter_bytes,
            "{with_filter_bytes:?} bytes with the filter, {without_filter_bytes:?} without"
        );

        Ok(())
    }

    #[tokio::test]
    async fn join_filter_keeps_the_where_filter() -> Result<()> {
        let harness = IcebergTestHarness::builder()
            .with_session_extension(|state| state.with_iceberg_integration(Default::default()))
            .with_table(create_taxi_table().await?)
            .with_config_option("iceberg.eager_file_planning", false)
            .with_config_option("iceberg.dynamic_filtering_enabled", true)
            .build()
            .await?;

        let plan = harness
            .physical_plan(
                "SELECT COUNT(*) AS trips FROM taxi \
                 JOIN (VALUES (5)) AS passengers(passenger_count) \
                 ON taxi.passenger_count = passengers.passenger_count \
                 WHERE taxi.payment_type = 1",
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
        | 2728  |
        +-------+
        ");
        // The reader should AND the join filter onto the `WHERE` filter, so the scan only returns
        // the 2,728 trips that match both.
        assert_eq!(scan_metric(&plan, "output_rows"), Some(2728));
        Ok(())
    }

    /// The metric `name` of the Iceberg scan in `plan`, summed over its partitions and tasks.
    /// The Iceberg scan is the only node that counts opened files, so we find it by that metric.
    /// We sum the metric ourselves because `MetricsSet::sum_by_name` skips `output_rows`.
    fn scan_metric(plan: &Arc<dyn ExecutionPlan>, name: &str) -> Option<usize> {
        match plan.metrics() {
            Some(metrics) if metrics.sum_by_name("files_opened").is_some() => Some(
                metrics
                    .iter()
                    .filter(|metric| metric.value().name() == name)
                    .map(|metric| metric.value().as_usize())
                    .sum(),
            ),
            _ => plan
                .children()
                .into_iter()
                .find_map(|child| scan_metric(child, name)),
        }
    }
}
