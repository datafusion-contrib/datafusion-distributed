mod tests {
    use datafusion::common::Result;
    use datafusion::execution::TaskContext;
    use datafusion::physical_plan::collect;
    use datafusion_distributed_iceberg::IcebergExt;
    use datafusion_distributed_iceberg_test_tools::{IcebergTestHarness, create_taxi_table};
    use std::sync::Arc;

    #[tokio::test]
    async fn planned_files_execute_on_distributed_workers() -> Result<()> {
        let (_, rows) = IcebergTestHarness::builder()
            .with_session_extension(|state| state.with_iceberg_integration(Default::default()))
            .with_table(create_taxi_table().await?)
            .with_workers(2)
            .with_config_option("iceberg.execution.column_stats_enabled", true)
            .query("SELECT pickup_date, COUNT(*) AS trips FROM taxi WHERE pickup_date IN (DATE '2024-01-10', DATE '2024-01-11') GROUP BY pickup_date ORDER BY pickup_date")
            .await?;
        insta::assert_snapshot!(rows, @"
        +-------------+-------+
        | pickup_date | trips |
        +-------------+-------+
        | 2024-01-10  | 25000 |
        | 2024-01-11  | 25000 |
        +-------------+-------+
        ");
        Ok(())
    }

    #[tokio::test]
    async fn empty_discovery_is_executable() -> Result<()> {
        let (_, rows) = IcebergTestHarness::builder()
            .with_session_extension(|state| state.with_iceberg_integration(Default::default()))
            .with_table(create_taxi_table().await?)
            .with_workers(2)
            .query("SELECT COUNT(*) AS trips FROM taxi WHERE pickup_date = DATE '1900-01-01'")
            .await?;
        insta::assert_snapshot!(rows, @"
        +-------+
        | trips |
        +-------+
        | 0     |
        +-------+
        ");
        Ok(())
    }

    #[tokio::test]
    async fn scan_can_be_executed_again() -> Result<()> {
        let harness = IcebergTestHarness::builder()
            .with_session_extension(|state| state.with_iceberg_integration(Default::default()))
            .with_table(create_taxi_table().await?)
            .build()
            .await?;
        let scan = harness.scan().await?;
        for _ in 0..2 {
            let batches = collect(Arc::clone(&scan), Arc::new(TaskContext::default())).await?;
            assert_eq!(
                batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                175_000
            );
        }
        Ok(())
    }
}
