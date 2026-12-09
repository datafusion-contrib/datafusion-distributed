#[cfg(all(feature = "integration", test))]
mod tests {
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::catalog::memory::DataSourceExec;
    use datafusion::common::Result;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::col;
    use datafusion_distributed::test_utils::localhost::start_localhost_context;
    use datafusion_distributed::test_utils::parquet::RangeJoinFixture;
    use datafusion_distributed::{
        DefaultSessionBuilder, DesiredTaskCountEvent, DesiredTaskCountEventResponse,
        DistributedExt, assert_snapshot, display_plan_ascii,
    };
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::time::timeout;

    #[tokio::test]
    async fn range_join_keeps_global_split_points_on_each_worker() -> Result<()> {
        let fixture = RangeJoinFixture::try_new()?;
        let (ctx, _workers, _) = start_localhost_context(4, DefaultSessionBuilder).await;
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
            options.set(
                "datafusion.optimizer.enable_dynamic_filter_pushdown",
                "false",
            )?;
        }
        fixture
            .register_table(&ctx, "dim", "d_dkey", "*.parquet", &["C", "E"], vec![])
            .await?;
        fixture
            .register_table(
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
        let plan = ctx.sql(query).await?.create_physical_plan().await?;
        let actual = timeout(
            Duration::from_secs(30),
            collect(Arc::clone(&plan), ctx.task_ctx()),
        )
        .await
        .expect("range join should finish")?;
        assert_snapshot!(
            fixture.normalize_plan(display_plan_ascii(plan.as_ref(), false)),
            @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [key@0 ASC NULLS LAST]
        │   [Stage 2] => NetworkCoalesceExec: output_partitions=5, input_tasks=4, partitioning=Range([key@0 ASC NULLS LAST], [(B), (C), (D), (E)], 5)
        └──────────────────────────────────────────────────
          ┌───── Stage 2 ── tasks=4, partitions=8
          │ ProjectionExec: expr=[d_dkey@0 as key, count(Int64(1))@1 as matched_rows]
          │   SortExec: expr=[d_dkey@0 ASC NULLS LAST], preserve_partitioning=[true]
          │     AggregateExec: mode=SinglePartitioned, gby=[d_dkey@0 as d_dkey], aggr=[count(Int64(1))]
          │       HashJoinExec: mode=Partitioned, join_type=Inner, on=[(d_dkey@0, f_dkey@0)], projection=[d_dkey@0]
          │         [Stage 1] => NetworkShuffleExec: output_partitions=2, input_tasks=2
          │         DistributedLeafExec:
          │           t0: DataSourceExec: file_groups={2 groups: [[testdata/range_join/fact/f_dkey=A/A0.parquet, testdata/range_join/fact/f_dkey=A/A1.parquet, testdata/range_join/fact/f_dkey=A/A2.parquet], [testdata/range_join/fact/f_dkey=B/B0.parquet, testdata/range_join/fact/f_dkey=B/B1.parquet, testdata/range_join/fact/f_dkey=B/B2.parquet]]}, projection=[f_dkey], output_partitioning=Range([f_dkey@0 ASC NULLS LAST], [(B)], 2), file_type=parquet
          │           t1: DataSourceExec: file_groups={2 groups: [[testdata/range_join/fact/f_dkey=C/C0.parquet, testdata/range_join/fact/f_dkey=C/C1.parquet, testdata/range_join/fact/f_dkey=C/C2.parquet], []]}, projection=[f_dkey], output_partitioning=Range([f_dkey@0 ASC NULLS LAST], [(D)], 2), file_type=parquet
          │           t2: DataSourceExec: file_groups={2 groups: [[testdata/range_join/fact/f_dkey=D/D0.parquet, testdata/range_join/fact/f_dkey=D/D1.parquet, testdata/range_join/fact/f_dkey=D/D2.parquet], []]}, projection=[f_dkey], output_partitioning=Range([f_dkey@0 ASC NULLS LAST], [(E)], 2), file_type=parquet
          │           t3: DataSourceExec: file_groups={2 groups: [[], [testdata/range_join/fact/f_dkey=E/E0.parquet, testdata/range_join/fact/f_dkey=E/E1.parquet, testdata/range_join/fact/f_dkey=E/E2.parquet]]}, projection=[f_dkey], output_partitioning=Range([f_dkey@0 ASC NULLS LAST], [(E)], 2), file_type=parquet
          └──────────────────────────────────────────────────
            ┌───── Stage 1 ── tasks=2, partitions=5
            │ RepartitionExec: partitioning=Range([d_dkey@0 ASC NULLS LAST], [(B), (C), (D), (E)], 5), input_partitions=2
            │   DistributedLeafExec:
            │     t0: DataSourceExec: file_groups={2 groups: [[testdata/range_join/dim/d_dkey=A/A0.parquet, testdata/range_join/dim/d_dkey=A/A1.parquet, testdata/range_join/dim/d_dkey=B/B0.parquet, testdata/range_join/dim/d_dkey=B/B1.parquet], [testdata/range_join/dim/d_dkey=C/C0.parquet, testdata/range_join/dim/d_dkey=C/C1.parquet, testdata/range_join/dim/d_dkey=D/D0.parquet, testdata/range_join/dim/d_dkey=D/D1.parquet]]}, projection=[d_dkey], output_partitioning=Range([d_dkey@0 ASC NULLS LAST], [(C)], 2), file_type=parquet
            │     t1: DataSourceExec: file_groups={2 groups: [[], [testdata/range_join/dim/d_dkey=E/E0.parquet, testdata/range_join/dim/d_dkey=E/E1.parquet]]}, projection=[d_dkey], output_partitioning=Range([d_dkey@0 ASC NULLS LAST], [(E)], 2), file_type=parquet
            └──────────────────────────────────────────────────
        ");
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
        Ok(())
    }

    #[tokio::test]
    async fn range_full_join_with_empty_consumer_task() -> Result<()> {
        let fixture = RangeJoinFixture::try_new()?;
        let (ctx, _workers, _) = start_localhost_context(3, DefaultSessionBuilder).await;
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
            options.set(
                "datafusion.optimizer.enable_dynamic_filter_pushdown",
                "false",
            )?;
        }
        // One file per key: dimension groups [A,B], [C,D], [E]; fact groups [A,B,C], [D,E].
        fixture
            .register_table(&ctx, "dim", "d_dkey", "*0.parquet", &["C", "E"], vec![])
            .await?;
        fixture
            .register_table(&ctx, "fact", "f_dkey", "*0.parquet", &["D"], vec![])
            .await?;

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
        let plan = ctx.sql(query).await?.create_physical_plan().await?;
        let actual = timeout(
            Duration::from_secs(30),
            collect(Arc::clone(&plan), ctx.task_ctx()),
        )
        .await
        .expect("range full join should finish")?;
        assert_snapshot!(
            fixture.normalize_plan(display_plan_ascii(plan.as_ref(), false)),
            @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [key@0 ASC NULLS LAST]
        │   [Stage 3] => NetworkCoalesceExec: output_partitions=6, input_tasks=3
        └──────────────────────────────────────────────────
          ┌───── Stage 3 ── tasks=3, partitions=2
          │ ProjectionExec: expr=[coalesce(d.d_dkey,f.f_dkey)@0 as key, count(d.d_dkey)@1 as dim_rows, count(f.f_dkey)@2 as fact_rows, max(f.value)@3 as max_value]
          │   SortExec: expr=[coalesce(d.d_dkey,f.f_dkey)@0 ASC NULLS LAST], preserve_partitioning=[true]
          │     AggregateExec: mode=FinalPartitioned, gby=[coalesce(d.d_dkey,f.f_dkey)@0 as coalesce(d.d_dkey,f.f_dkey)], aggr=[count(d.d_dkey), count(f.f_dkey), max(f.value)]
          │       [Stage 2] => NetworkShuffleExec: output_partitions=2, input_tasks=3
          └──────────────────────────────────────────────────
            ┌───── Stage 2 ── tasks=3, partitions=6
            │ RepartitionExec: partitioning=Hash([coalesce(d.d_dkey,f.f_dkey)@0], 6), input_partitions=1
            │   AggregateExec: mode=Partial, gby=[CASE WHEN d_dkey@0 IS NOT NULL THEN d_dkey@0 ELSE f_dkey@1 END as coalesce(d.d_dkey,f.f_dkey)], aggr=[count(d.d_dkey), count(f.f_dkey), max(f.value)]
            │     HashJoinExec: mode=Partitioned, join_type=Full, on=[(d_dkey@0, f_dkey@0)]
            │       [Stage 1] => NetworkShuffleExec: output_partitions=1, input_tasks=3
            │       DistributedLeafExec:
            │         t0: DataSourceExec: file_groups={1 group: [[testdata/range_join/fact/f_dkey=A/A0.parquet, testdata/range_join/fact/f_dkey=B/B0.parquet, testdata/range_join/fact/f_dkey=C/C0.parquet]]}, projection=[f_dkey, value], output_partitioning=Range([f_dkey@0 ASC NULLS LAST], [], 1), file_type=parquet
            │         t1: DataSourceExec: file_groups={1 group: [[testdata/range_join/fact/f_dkey=D/D0.parquet]]}, projection=[f_dkey, value], output_partitioning=Range([f_dkey@0 ASC NULLS LAST], [], 1), file_type=parquet
            │         t2: DataSourceExec: file_groups={1 group: [[]]}, projection=[f_dkey, value], output_partitioning=Range([f_dkey@0 ASC NULLS LAST], [], 1), file_type=parquet
            └──────────────────────────────────────────────────
              ┌───── Stage 1 ── tasks=3, partitions=2
              │ RepartitionExec: partitioning=Range([d_dkey@0 ASC NULLS LAST], [(D)], 2), input_partitions=1
              │   DistributedLeafExec:
              │     t0: DataSourceExec: file_groups={1 group: [[testdata/range_join/dim/d_dkey=B/B0.parquet]]}, projection=[d_dkey], output_partitioning=Range([d_dkey@0 ASC NULLS LAST], [], 1), file_type=parquet
              │     t1: DataSourceExec: file_groups={1 group: [[testdata/range_join/dim/d_dkey=C/C0.parquet, testdata/range_join/dim/d_dkey=D/D0.parquet]]}, projection=[d_dkey], output_partitioning=Range([d_dkey@0 ASC NULLS LAST], [], 1), file_type=parquet
              │     t2: DataSourceExec: file_groups={1 group: [[testdata/range_join/dim/d_dkey=E/E0.parquet]]}, projection=[d_dkey], output_partitioning=Range([d_dkey@0 ASC NULLS LAST], [], 1), file_type=parquet
              └──────────────────────────────────────────────────
        ");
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
        Ok(())
    }

    #[tokio::test]
    async fn adaptive_range_sort_merge_join_with_even_assignment() -> Result<()> {
        let fixture = RangeJoinFixture::try_new()?;
        let (ctx, _workers, _) = start_localhost_context(2, DefaultSessionBuilder).await;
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
            options.set(
                "datafusion.optimizer.enable_dynamic_filter_pushdown",
                "false",
            )?;
        }
        fixture
            .register_table(
                &ctx,
                "dim",
                "d_dkey",
                "*0.parquet",
                &["C", "E"],
                vec![vec![col("d_dkey").sort(true, true)]],
            )
            .await?;
        fixture
            .register_table(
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
        let plan = ctx.sql(query).await?.create_physical_plan().await?;
        let actual = timeout(
            Duration::from_secs(30),
            collect(Arc::clone(&plan), ctx.task_ctx()),
        )
        .await
        .expect("adaptive range sort-merge join should finish")?;
        assert_snapshot!(
            fixture.normalize_plan(display_plan_ascii(plan.as_ref(), false)),
            @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [key@0 ASC NULLS LAST]
        │   [Stage 2] => NetworkCoalesceExec: output_partitions=2, input_tasks=2, partitioning=Range([key@0 ASC NULLS LAST], [(D)], 2)
        └──────────────────────────────────────────────────
          ┌───── Stage 2 ── tasks=2, partitions=2
          │ ProjectionExec: expr=[d_dkey@0 as key, count(Int64(1))@1 as matched_rows, max(f.value)@2 as max_value]
          │   SortExec: expr=[d_dkey@0 ASC NULLS LAST], preserve_partitioning=[true]
          │     AggregateExec: mode=SinglePartitioned, gby=[d_dkey@0 as d_dkey], aggr=[count(Int64(1)), max(f.value)], group_clustering_mode=Full
          │       SortMergeJoinExec: join_type=Inner, on=[(d_dkey@0, f_dkey@1)], projection=[d_dkey@0, value@1]
          │         [Stage 1] => NetworkShuffleExec: output_partitions=1, input_tasks=2, sort_exprs=[d_dkey@0 ASC]
          │         DistributedLeafExec:
          │           t0: DataSourceExec: file_groups={1 group: [[testdata/range_join/fact/f_dkey=A/A0.parquet, testdata/range_join/fact/f_dkey=B/B0.parquet, testdata/range_join/fact/f_dkey=C/C0.parquet]]}, projection=[value, f_dkey], output_ordering=[f_dkey@1 ASC], output_partitioning=Range([f_dkey@1 ASC NULLS LAST], [], 1), file_type=parquet
          │           t1: DataSourceExec: file_groups={1 group: [[testdata/range_join/fact/f_dkey=D/D0.parquet, testdata/range_join/fact/f_dkey=E/E0.parquet]]}, projection=[value, f_dkey], output_ordering=[f_dkey@1 ASC], output_partitioning=Range([f_dkey@1 ASC NULLS LAST], [], 1), file_type=parquet
          └──────────────────────────────────────────────────
            ┌───── Stage 1 ── tasks=2, partitions=2
            │ RepartitionExec: partitioning=Range([d_dkey@0 ASC NULLS LAST], [(D)], 2), input_partitions=2, preserve_order=true, sort_exprs=d_dkey@0 ASC
            │   SamplerExec: partitions=2
            │     DistributedLeafExec:
            │       t0: DataSourceExec: file_groups={2 groups: [[testdata/range_join/dim/d_dkey=A/A0.parquet, testdata/range_join/dim/d_dkey=B/B0.parquet], [testdata/range_join/dim/d_dkey=C/C0.parquet, testdata/range_join/dim/d_dkey=D/D0.parquet]]}, projection=[d_dkey], output_ordering=[d_dkey@0 ASC], output_partitioning=Range([d_dkey@0 ASC NULLS LAST], [(C)], 2), file_type=parquet
            │       t1: DataSourceExec: file_groups={2 groups: [[], [testdata/range_join/dim/d_dkey=E/E0.parquet]]}, projection=[d_dkey], output_ordering=[d_dkey@0 ASC], output_partitioning=Range([d_dkey@0 ASC NULLS LAST], [(E)], 2), file_type=parquet
            └──────────────────────────────────────────────────
        ");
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
        Ok(())
    }
}
