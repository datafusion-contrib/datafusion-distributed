#[cfg(all(feature = "integration", test))]
mod tests {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::catalog::memory::DataSourceExec;
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::common::{Result, ScalarValue, SplitPoint};
    use datafusion::datasource::file_format::parquet::ParquetFormat;
    use datafusion::datasource::listing::{
        ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
    };
    use datafusion::logical_expr::{Partitioning, RangePartitioning, SortExpr};
    use datafusion::physical_expr::Partitioning as PhysicalPartitioning;
    use datafusion::physical_plan::ExecutionPlanProperties;
    use datafusion::physical_plan::joins::{HashJoinExec, SortMergeJoinExec};
    use datafusion::prelude::{SessionContext, col};
    use datafusion_distributed::test_utils::localhost::start_localhost_context;
    use datafusion_distributed::test_utils::testdata_path;
    use datafusion_distributed::{
        DefaultSessionBuilder, DesiredTaskCountEvent, DesiredTaskCountEventResponse,
        DistributedExt, DistributedTaskContext, MappedWorkerSessionBuilderExt, MaybeEncoded,
        NetworkBoundary, NetworkShuffleExec, ProducerHead, WorkerPlanRewriteEvent,
        WorkerPlanRewriteEventResponse, WorkerSessionBuilder, assert_snapshot,
    };
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::time::timeout;

    #[tokio::test]
    async fn range_join_keeps_global_split_points_on_each_worker() -> Result<()> {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let (ctx, _workers, _) =
            start_localhost_context(4, observe_range_shuffles(Arc::clone(&observed))).await;
        let ctx = ctx
            .with_distributed_desired_task_count_handler(|event: DesiredTaskCountEvent| {
                if !event.plan.is::<DataSourceExec>() {
                    return None;
                }
                // Two dimension producers feed four fact/join consumers.
                let tasks = if event.plan.schema().index_of("d_dkey").is_ok() {
                    2usize
                } else {
                    4
                };
                Some(Ok(DesiredTaskCountEventResponse::soft(tasks)))
            })
            .with_distributed_dynamic_task_count(false)?
            // Salted two-phase routing must not replace a range shuffle.
            .with_distributed_two_step_shuffle_fanout_threshold(1)?;
        {
            let state = ctx.state_ref();
            let mut state = state.write();
            let options = state.config_mut().options_mut();
            options.execution.target_partitions = 2;
            options.optimizer.hash_join_single_partition_threshold = 0;
            options.optimizer.hash_join_single_partition_threshold_rows = 0;
            options.optimizer.enable_dynamic_filter_pushdown = false;
        }
        register_range_table(&ctx, "dim", "d_dkey", "*.parquet", &["C", "E"], vec![]).await?;
        register_range_table(
            &ctx,
            "fact",
            "f_dkey",
            "*.parquet",
            &["B", "C", "D", "E"],
            vec![],
        )
        .await?;

        // The smaller dimension must shuffle to match the fact table's five ranges.
        // Short middle tasks need right padding; the last task needs left padding.
        let query = r#"
            SELECT d.d_dkey AS key, COUNT(*) AS matched_rows
            FROM dim d JOIN fact f ON d.d_dkey = f.f_dkey
            GROUP BY d.d_dkey
            ORDER BY key
        "#;
        let actual = timeout(Duration::from_secs(30), ctx.sql(query).await?.collect())
            .await
            .expect("range join should finish")?;
        let actual = pretty_format_batches(&actual)?;
        assert_snapshot!(actual, @"
        +-----+--------------+
        | key | matched_rows |
        +-----+--------------+
        | A   | 42           |
        | B   | 42           |
        | C   | 42           |
        | D   | 18           |
        | E   | 42           |
        +-----+--------------+
        ");

        let mut layouts = observed.lock().unwrap().clone();
        layouts.sort();
        assert_snapshot!(layouts.join("\n"), @"
        task=0 join=HashJoinExec
        task=0 local=Range([d_dkey@0 ASC NULLS LAST], [(B)], 2); original=Range([d_dkey@0 ASC NULLS LAST], [(B), (C), (D), (E)], 5); ordering=[]; input_tasks=2
        task=1 join=HashJoinExec
        task=1 local=Range([d_dkey@0 ASC NULLS LAST], [(D)], 2); original=Range([d_dkey@0 ASC NULLS LAST], [(B), (C), (D), (E)], 5); ordering=[]; input_tasks=2
        task=2 join=HashJoinExec
        task=2 local=Range([d_dkey@0 ASC NULLS LAST], [(E)], 2); original=Range([d_dkey@0 ASC NULLS LAST], [(B), (C), (D), (E)], 5); ordering=[]; input_tasks=2
        task=3 join=HashJoinExec
        task=3 local=Range([d_dkey@0 ASC NULLS LAST], [(E)], 2); original=Range([d_dkey@0 ASC NULLS LAST], [(B), (C), (D), (E)], 5); ordering=[]; input_tasks=2
        ");
        Ok(())
    }

    #[tokio::test]
    async fn range_full_join_with_empty_consumer_task() -> Result<()> {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let (ctx, _workers, _) =
            start_localhost_context(3, observe_range_shuffles(Arc::clone(&observed))).await;
        let ctx = ctx
            .with_distributed_desired_task_count_handler(3usize)
            .with_distributed_dynamic_task_count(false)?;
        {
            let state = ctx.state_ref();
            let mut state = state.write();
            let options = state.config_mut().options_mut();
            options.execution.target_partitions = 2;
            options.optimizer.hash_join_single_partition_threshold = 0;
            options.optimizer.hash_join_single_partition_threshold_rows = 0;
            options.optimizer.enable_dynamic_filter_pushdown = false;
        }
        // One file per key: dimension groups [A,B], [C,D], [E]; fact groups [A,B,C], [D,E].
        register_range_table(&ctx, "dim", "d_dkey", "*0.parquet", &["C", "E"], vec![]).await?;
        register_range_table(&ctx, "fact", "f_dkey", "*0.parquet", &["D"], vec![]).await?;

        // Two global ranges on three tasks leaves task 2 empty. A full join must
        // emit each unmatched A/E row once, including rows in the last owned range.
        let query = r#"
            SELECT COALESCE(d.d_dkey, f.f_dkey) AS key,
                   COUNT(d.d_dkey) AS dim_rows, COUNT(f.f_dkey) AS fact_rows,
                   MAX(f.value) AS max_value
            FROM (SELECT d_dkey FROM dim WHERE d_dkey <> 'A') d
            FULL JOIN (SELECT f_dkey, value FROM fact WHERE f_dkey <> 'E') f
                ON d.d_dkey = f.f_dkey
            GROUP BY COALESCE(d.d_dkey, f.f_dkey)
            ORDER BY key
        "#;
        let actual = timeout(Duration::from_secs(30), ctx.sql(query).await?.collect())
            .await
            .expect("range full join should finish")?;
        let actual = pretty_format_batches(&actual)?;
        assert_snapshot!(actual, @"
        +-----+----------+-----------+-----------+
        | key | dim_rows | fact_rows | max_value |
        +-----+----------+-----------+-----------+
        | A   | 0        | 7         | 150.0     |
        | B   | 7        | 7         | 120.0     |
        | C   | 7        | 7         | 380.2     |
        | D   | 3        | 3         | 72.1      |
        | E   | 1        | 0         |           |
        +-----+----------+-----------+-----------+
        ");

        let mut layouts = observed.lock().unwrap().clone();
        layouts.sort();
        assert_snapshot!(layouts.join("\n"), @"
        task=0 join=HashJoinExec
        task=0 local=Range([d_dkey@0 ASC NULLS LAST], [], 1); original=Range([d_dkey@0 ASC NULLS LAST], [(D)], 2); ordering=[]; input_tasks=3
        task=1 join=HashJoinExec
        task=1 local=Range([d_dkey@0 ASC NULLS LAST], [], 1); original=Range([d_dkey@0 ASC NULLS LAST], [(D)], 2); ordering=[]; input_tasks=3
        task=2 join=HashJoinExec
        task=2 local=Range([d_dkey@0 ASC NULLS LAST], [], 1); original=Range([d_dkey@0 ASC NULLS LAST], [(D)], 2); ordering=[]; input_tasks=3
        ");
        Ok(())
    }

    #[tokio::test]
    async fn adaptive_range_sort_merge_join_with_even_assignment() -> Result<()> {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let (ctx, _workers, _) =
            start_localhost_context(2, observe_range_shuffles(Arc::clone(&observed))).await;
        let ctx = ctx
            .with_distributed_desired_task_count_handler(2usize)
            .with_distributed_dynamic_task_count(true)?
            .with_distributed_dynamic_bytes_per_partition(1)?
            .with_distributed_shuffle_batch_size(1)?;
        {
            let state = ctx.state_ref();
            let mut state = state.write();
            let options = state.config_mut().options_mut();
            options.execution.target_partitions = 2;
            options.optimizer.prefer_hash_join = false;
            options.optimizer.prefer_existing_sort = true;
            options.optimizer.enable_dynamic_filter_pushdown = false;
        }
        register_range_table(
            &ctx,
            "dim",
            "d_dkey",
            "*0.parquet",
            &["C", "E"],
            vec![vec![col("d_dkey").sort(true, true)]],
        )
        .await?;
        register_range_table(
            &ctx,
            "fact",
            "f_dkey",
            "*0.parquet",
            &["D"],
            vec![vec![col("f_dkey").sort(true, true)]],
        )
        .await?;

        // Dimension groups are [A,B], [C,D], [E]; fact groups are [A,B,C], [D,E].
        // The D/E output range receives sorted streams from both dimension tasks.
        // The shuffle must merge those streams before the sort-merge join consumes them.
        let query = r#"
            SELECT d.d_dkey AS key, COUNT(*) AS matched_rows, MAX(f.value) AS max_value
            FROM dim d JOIN fact f ON d.d_dkey = f.f_dkey
            GROUP BY d.d_dkey
            ORDER BY key
        "#;
        let actual = timeout(Duration::from_secs(30), ctx.sql(query).await?.collect())
            .await
            .expect("adaptive range sort-merge join should finish")?;
        let actual = pretty_format_batches(&actual)?;
        assert_snapshot!(actual, @"
        +-----+--------------+-----------+
        | key | matched_rows | max_value |
        +-----+--------------+-----------+
        | A   | 7            | 150.0     |
        | B   | 7            | 120.0     |
        | C   | 7            | 380.2     |
        | D   | 3            | 72.1      |
        | E   | 7            | 150.0     |
        +-----+--------------+-----------+
        ");

        let mut layouts = observed.lock().unwrap().clone();
        layouts.sort();
        assert_snapshot!(layouts.join("\n"), @"
        task=0 join=SortMergeJoinExec; inputs=[NetworkShuffleExec, DataSourceExec]
        task=0 local=Range([d_dkey@0 ASC NULLS LAST], [], 1); original=Range([d_dkey@0 ASC NULLS LAST], [(D)], 2); ordering=[d_dkey@0 ASC]; input_tasks=2
        task=1 join=SortMergeJoinExec; inputs=[NetworkShuffleExec, DataSourceExec]
        task=1 local=Range([d_dkey@0 ASC NULLS LAST], [], 1); original=Range([d_dkey@0 ASC NULLS LAST], [(D)], 2); ordering=[d_dkey@0 ASC]; input_tasks=2
        ");
        Ok(())
    }

    fn observe_range_shuffles(
        observed: Arc<Mutex<Vec<String>>>,
    ) -> impl WorkerSessionBuilder + Clone {
        DefaultSessionBuilder.map(move |builder| {
            let observed = Arc::clone(&observed);
            Ok(builder
                .with_distributed_worker_plan_rewrite_handler(
                    move |event: WorkerPlanRewriteEvent<'_>| {
                        let task = event
                            .session_config
                            .get_extension::<DistributedTaskContext>()
                            .expect("worker has a task context");
                        event.plan.apply(|node| {
                            if node.is::<HashJoinExec>() || node.is::<SortMergeJoinExec>() {
                                let mut layout = format!(
                                    "task={} join={}",
                                    task.task_index,
                                    node.name(),
                                );
                                if node.is::<SortMergeJoinExec>() {
                                    let inputs = node
                                        .children()
                                        .into_iter()
                                        .map(|input| input.name())
                                        .collect::<Vec<_>>()
                                        .join(", ");
                                    layout.push_str(&format!("; inputs=[{inputs}]"));
                                }
                                observed.lock().unwrap().push(layout);
                            }
                            if let Some(shuffle) = node.downcast_ref::<NetworkShuffleExec>()
                                && matches!(
                                    node.output_partitioning(),
                                    PhysicalPartitioning::Range(_)
                                )
                            {
                                let ProducerHead::RepartitionExec {
                                    partitioning: MaybeEncoded::Decoded(original),
                                    ..
                                } = shuffle.producer_head(task.task_count)?
                                else {
                                    panic!("a range shuffle must retain its original partitioning");
                                };
                                observed.lock().unwrap().push(format!(
                                    "task={} local={}; original={original}; ordering=[{}]; input_tasks={}",
                                    task.task_index,
                                    node.output_partitioning(),
                                    node.properties()
                                        .output_ordering()
                                        .map(ToString::to_string)
                                        .unwrap_or_default(),
                                    shuffle.input_stage().task_count(),
                                ));
                            }
                            Ok(TreeNodeRecursion::Continue)
                        })?;
                        Ok(WorkerPlanRewriteEventResponse::new(event.plan))
                    },
                )
                .build())
        })
    }

    async fn register_range_table(
        ctx: &SessionContext,
        name: &str,
        key: &str,
        file_pattern: &str,
        split_points: &[&str],
        sort_order: Vec<Vec<SortExpr>>,
    ) -> Result<()> {
        let partitioning = Partitioning::Range(RangePartitioning::try_new(
            vec![col(key).sort(true, false)],
            split_points
                .iter()
                .map(|value| SplitPoint::new(vec![ScalarValue::from(*value)]))
                .collect(),
        )?);
        let options = ListingOptions::new(Arc::new(ParquetFormat::default()))
            .with_table_partition_cols(vec![(key.to_string(), DataType::Utf8)])
            .with_output_partitioning(Some(partitioning))
            .with_file_sort_order(sort_order);
        let config = ListingTableConfig::new(ListingTableUrl::parse(testdata_path(&format!(
            "join/parquet_multiple_files/{name}/{file_pattern}"
        )))?)
        .with_listing_options(options)
        .infer_schema(&ctx.state())
        .await?;
        ctx.register_table(name, Arc::new(ListingTable::try_new(config)?))?;
        Ok(())
    }
}
