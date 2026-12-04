mod tests {
    use datafusion::common::Result;
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion_distributed::DesiredTaskCountEvent;
    use datafusion_distributed::DistributedExt;
    use datafusion_distributed_iceberg::IcebergDataSource;
    use datafusion_distributed_iceberg::IcebergExt;
    use datafusion_distributed_iceberg::iceberg_desired_task_count;
    use datafusion_distributed_iceberg_test_tools::create_taxi_table;
    use datafusion_distributed_iceberg_test_tools::{IcebergTestHarness, without_snapshots};

    #[tokio::test]
    async fn executes_with_estimated_scan_tasks() -> Result<()> {
        // 5,656,412 bytes / 1 MB / 2 partitions rounds up to 3 tasks, not all 4 workers.
        // Grouping prevents COUNT(*) from being answered from snapshot metadata alone.
        let (plan, results) = IcebergTestHarness::builder()
            .with_session_extension(|state| state.with_iceberg_integration(Default::default()))
            .with_table(create_taxi_table().await?)
            .with_workers(4)
            .configure_session(|mut state| {
                let config = state.config().get_or_insert_default();
                config.options_mut().execution.target_partitions = 2;
                state.with_distributed_file_scan_config_bytes_per_partition(1_000_000)
            })?
            .query(
                "SELECT pickup_date, COUNT(*) AS trips FROM taxi \
             GROUP BY pickup_date ORDER BY pickup_date",
            )
            .await?;
        insta::assert_snapshot!(plan + &results, @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [pickup_date@0 ASC NULLS LAST]
        │   [Stage 2] => NetworkCoalesceExec: output_partitions=6, input_tasks=3
        └──────────────────────────────────────────────────
          ┌───── Stage 2 ── tasks=3, partitions=2
          │ ProjectionExec: expr=[pickup_date@0 as pickup_date, count(Int64(1))@1 as trips]
          │   SortExec: expr=[pickup_date@0 ASC NULLS LAST], preserve_partitioning=[true]
          │     AggregateExec: mode=FinalPartitioned, gby=[pickup_date@0 as pickup_date], aggr=[count(Int64(1))]
          │       [Stage 1] => NetworkShuffleExec: output_partitions=2, input_tasks=3
          └──────────────────────────────────────────────────
            ┌───── Stage 1 ── tasks=3, partitions=6
            │ RepartitionExec: partitioning=Hash([pickup_date@0], 6), input_partitions=2
            │   AggregateExec: mode=Partial, gby=[pickup_date@0 as pickup_date], aggr=[count(Int64(1))]
            │     DataSourceExec: format=iceberg, table=default.taxi, projection=[pickup_date]
            └──────────────────────────────────────────────────
        +-------------+-------+
        | pickup_date | trips |
        +-------------+-------+
        | 2024-01-08  | 25000 |
        | 2024-01-09  | 25000 |
        | 2024-01-10  | 25000 |
        | 2024-01-11  | 25000 |
        | 2024-01-12  | 25000 |
        | 2024-01-13  | 25000 |
        | 2024-01-14  | 25000 |
        +-------------+-------+
        ");
        Ok(())
    }

    #[tokio::test]
    async fn planned_scan_tasks_are_bounded_by_selected_file_work() -> Result<()> {
        let harness = IcebergTestHarness::builder()
            .with_session_extension(|state| state.with_iceberg_integration(Default::default()))
            .with_table(create_taxi_table().await?)
            .configure_session(|mut state| {
                let session = state.config().get_or_insert_default();
                session.options_mut().execution.target_partitions = 2;
                state.with_distributed_file_scan_config_bytes_per_partition(1)
            })?
            .build()
            .await?;
        assert_eq!(
            iceberg_desired_task_count(DesiredTaskCountEvent {
                plan: &harness.scan().await?,
                session_config: harness.state().config()
            })
            .transpose()?
            .map(|response| response.task_count.as_usize()),
            Some(7)
        );
        let plan = harness
            .physical_plan("SELECT pickup_date FROM taxi WHERE pickup_date = DATE '2024-01-10'")
            .await?;
        let mut estimates = Vec::new();
        plan.apply(|node| {
            if let Some(exec) = node.downcast_ref::<DataSourceExec>()
                && exec.data_source().is::<IcebergDataSource>()
            {
                estimates.push(
                    iceberg_desired_task_count(DesiredTaskCountEvent {
                        plan: node,
                        session_config: harness.state().config(),
                    })
                    .transpose()?
                    .map(|response| response.task_count.as_usize()),
                );
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(estimates, vec![Some(1)]);
        Ok(())
    }

    #[tokio::test]
    async fn empty_table_uses_minimum_task_count() -> Result<()> {
        let harness = IcebergTestHarness::builder()
            .with_session_extension(|state| state.with_iceberg_integration(Default::default()))
            .with_table(create_taxi_table().await?)
            .with_metadata(|metadata| without_snapshots(metadata).build().unwrap().metadata)
            .build()
            .await?;
        let plan = harness.scan().await?;
        assert_eq!(
            iceberg_desired_task_count(DesiredTaskCountEvent {
                plan: &plan,
                session_config: harness.state().config(),
            })
            .transpose()?
            .map(|response| response.task_count.as_usize()),
            Some(1)
        );
        Ok(())
    }
}
