mod tests {
    use std::any::Any;
    use std::sync::Arc;

    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::Result;
    use datafusion::datasource::source::{DataSource, DataSourceExec};
    use datafusion::physical_plan::collect;
    use datafusion::prelude::SessionContext;
    use datafusion_distributed_iceberg::{
        EagerFileScanTaskProvider, IcebergDataSource, IcebergExt,
    };
    use datafusion_distributed_iceberg_test_tools::{
        IcebergTestHarness, create_taxi_table, data_file_name,
    };

    #[tokio::test]
    async fn regrouping_a_subset_reads_the_selected_dates() -> Result<()> {
        let harness = IcebergTestHarness::builder()
            .with_session_extension(|state| state.with_iceberg_integration(Default::default()))
            .with_table(create_taxi_table().await?)
            .build()
            .await?;
        let plan = harness.scan().await?;
        let source = plan
            .downcast_ref::<DataSourceExec>()
            .unwrap()
            .data_source()
            .downcast_ref::<IcebergDataSource>()
            .unwrap();
        let subset = regroup(source, &[&["2024-01-09", "2024-01-12"], &["2024-01-13"]])?;
        let regrouped = regroup(
            &subset,
            &[&["2024-01-09", "2024-01-13"], &[], &["2024-01-12"]],
        )?;
        insta::assert_snapshot!(execute_groups(regrouped).await?, @r"
        Partition 0: [pickup_date=2024-01-09/1-00001.parquet, pickup_date=2024-01-13/1-00005.parquet]
        Partition 1: []
        Partition 2: [pickup_date=2024-01-12/1-00004.parquet]

        +-------------+-------+
        | pickup_date | rows  |
        +-------------+-------+
        | 2024-01-09  | 25000 |
        | 2024-01-12  | 25000 |
        | 2024-01-13  | 25000 |
        +-------------+-------+
        ");
        Ok(())
    }

    #[tokio::test]
    async fn codec_preserves_assigned_groups_and_fetch() -> Result<()> {
        let harness = IcebergTestHarness::builder()
            .with_session_extension(|state| state.with_iceberg_integration(Default::default()))
            .with_table(create_taxi_table().await?)
            // With sequential reads, fetch observes the supplied file order.
            .with_config_option("iceberg.execution.data_file_concurrency_limit", 1)
            .build()
            .await?;
        let plan = harness.scan().await?;
        let source = plan
            .downcast_ref::<DataSourceExec>()
            .unwrap()
            .data_source()
            .downcast_ref::<IcebergDataSource>()
            .unwrap();
        let selected = regroup(source, &[&["2024-01-13", "2024-01-09"], &["2024-01-12"]])?
            .with_fetch(Some(2))
            .unwrap();
        // Exercise the registered upstream codec, not manual source reconstruction.
        let restored = harness.roundtrip_plan(Arc::new(DataSourceExec::new(selected)))?;
        let source = restored
            .downcast_ref::<DataSourceExec>()
            .unwrap()
            .data_source()
            .downcast_ref::<IcebergDataSource>()
            .unwrap();
        assert_eq!(source.fetch(), Some(2));
        insta::assert_snapshot!(execute_groups(source.clone()).await?, @r"
        Partition 0: [pickup_date=2024-01-13/1-00005.parquet, pickup_date=2024-01-09/1-00001.parquet]
        Partition 1: [pickup_date=2024-01-12/1-00004.parquet]

        +-------------+------+
        | pickup_date | rows |
        +-------------+------+
        | 2024-01-12  | 2    |
        | 2024-01-13  | 2    |
        +-------------+------+
        ");
        Ok(())
    }

    fn provider(source: &IcebergDataSource) -> &EagerFileScanTaskProvider {
        (source.file_scan_task_provider() as &dyn Any)
            .downcast_ref()
            .unwrap()
    }

    // Taxi has one file per date. Choose native tasks by visible fixture values,
    // not by discovery order or the provider's partition layout.
    fn regroup(source: &IcebergDataSource, dates: &[&[&str]]) -> Result<IcebergDataSource> {
        let groups = dates
            .iter()
            .map(|group| {
                group
                    .iter()
                    .map(|date| {
                        provider(source)
                            .tasks()
                            .find(|task| {
                                data_file_name(task.data_file_path())
                                    .starts_with(&format!("pickup_date={date}/"))
                            })
                            .expect("the retained Taxi files contain this date")
                            .clone()
                    })
                    .collect()
            })
            .collect();
        source.with_file_scan_task_provider(Arc::new(EagerFileScanTaskProvider::try_new(groups)?))
    }

    /// Execute the supplied source and show actual dates/counts alongside its groups.
    async fn execute_groups(source: IcebergDataSource) -> Result<String> {
        let groups = provider(&source)
            .groups()
            .iter()
            .enumerate()
            .map(|(partition, group)| {
                let files = group
                    .iter()
                    .map(|file| data_file_name(file.data_file_path()).to_owned())
                    .collect::<Vec<_>>();
                format!("Partition {partition}: [{}]", files.join(", "))
            })
            .collect::<Vec<_>>()
            .join("\n");
        let ctx = SessionContext::new();
        let batches = collect(DataSourceExec::from_data_source(source), ctx.task_ctx()).await?;
        ctx.register_table("selected", ctx.read_batches(batches)?.into_view())?;
        let counts = ctx.sql(
            "SELECT pickup_date, COUNT(*) AS rows FROM selected GROUP BY pickup_date ORDER BY pickup_date"
        ).await?.collect().await?;
        Ok(format!("{groups}\n\n{}", pretty_format_batches(&counts)?))
    }
}
