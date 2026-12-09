#[cfg(all(feature = "integration", test))]
mod tests {
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::Result;
    use datafusion::physical_plan::collect;
    use datafusion_distributed::test_utils::in_memory_channel_resolver::start_in_memory_context;
    use datafusion_distributed::test_utils::localhost::start_localhost_context;
    use datafusion_distributed::test_utils::parquet::RangeJoinFixture;
    use datafusion_distributed::{
        DefaultSessionBuilder, DistributedExt, assert_snapshot, display_plan_ascii,
    };
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::time::timeout;

    #[tokio::test]
    async fn range_coalesce_restores_projected_join_ranges_without_padding() -> Result<()> {
        let fixture = RangeJoinFixture::try_new()?;
        let (ctx, _workers, _) = start_localhost_context(4, DefaultSessionBuilder).await;
        let ctx = ctx
            .with_distributed_desired_task_count_handler(4usize)
            .with_distributed_dynamic_task_count(false)?;
        {
            let state = ctx.state_ref();
            let mut state = state.write();
            let options = state.config_mut().options_mut();
            options.execution.target_partitions = 2;
            options.optimizer.hash_join_single_partition_threshold = 0;
            options.optimizer.hash_join_single_partition_threshold_rows = 0;
            // Empty padding builds must also report before the live probe partitions can run.
            options.optimizer.enable_dynamic_filter_pushdown = true;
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

        // Five ranges on four join tasks need both right and left padding. The gather
        // must restore all five ranges, including the split points between tasks, and
        // translate the range key through the join, aggregation, and alias projection.
        let plan = ctx
            .sql(
                r#"
                SELECT d.d_dkey AS key, COUNT(*) AS matched_rows
                FROM dim d JOIN fact f ON d.d_dkey = f.f_dkey
                GROUP BY d.d_dkey
                ORDER BY key
                "#,
            )
            .await?
            .create_physical_plan()
            .await?;
        let display = fixture.normalize_plan(display_plan_ascii(plan.as_ref(), false));
        let batches = timeout(
            Duration::from_secs(30),
            collect(Arc::clone(&plan), ctx.task_ctx()),
        )
        .await
        .expect("range coalesce should finish")?;
        assert_snapshot!(display, @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [key@0 ASC NULLS LAST]
        │   [Stage 2] => NetworkCoalesceExec: output_partitions=5, input_tasks=4, partitioning=Range([key@0 ASC NULLS LAST], [(B), (C), (D), (E)], 5)
        └──────────────────────────────────────────────────
          ┌───── Stage 2 ── tasks=4, partitions=8
          │ ProjectionExec: expr=[d_dkey@0 as key, count(Int64(1))@1 as matched_rows]
          │   SortExec: expr=[d_dkey@0 ASC NULLS LAST], preserve_partitioning=[true]
          │     AggregateExec: mode=SinglePartitioned, gby=[d_dkey@0 as d_dkey], aggr=[count(Int64(1))]
          │       HashJoinExec: mode=Partitioned, join_type=Inner, on=[(d_dkey@0, f_dkey@0)], projection=[d_dkey@0]
          │         [Stage 1] => NetworkShuffleExec: output_partitions=2, input_tasks=4
          │         DistributedLeafExec:
          │           t0: DataSourceExec: file_groups={2 groups: [[testdata/range_join/fact/f_dkey=A/A0.parquet, testdata/range_join/fact/f_dkey=A/A1.parquet, testdata/range_join/fact/f_dkey=A/A2.parquet], [testdata/range_join/fact/f_dkey=B/B0.parquet, testdata/range_join/fact/f_dkey=B/B1.parquet, testdata/range_join/fact/f_dkey=B/B2.parquet]]}, projection=[f_dkey], output_partitioning=Range([f_dkey@0 ASC NULLS LAST], [(B)], 2), file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
          │           t1: DataSourceExec: file_groups={2 groups: [[testdata/range_join/fact/f_dkey=C/C0.parquet, testdata/range_join/fact/f_dkey=C/C1.parquet, testdata/range_join/fact/f_dkey=C/C2.parquet], []]}, projection=[f_dkey], output_partitioning=Range([f_dkey@0 ASC NULLS LAST], [(D)], 2), file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
          │           t2: DataSourceExec: file_groups={2 groups: [[testdata/range_join/fact/f_dkey=D/D0.parquet, testdata/range_join/fact/f_dkey=D/D1.parquet, testdata/range_join/fact/f_dkey=D/D2.parquet], []]}, projection=[f_dkey], output_partitioning=Range([f_dkey@0 ASC NULLS LAST], [(E)], 2), file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
          │           t3: DataSourceExec: file_groups={2 groups: [[], [testdata/range_join/fact/f_dkey=E/E0.parquet, testdata/range_join/fact/f_dkey=E/E1.parquet, testdata/range_join/fact/f_dkey=E/E2.parquet]]}, projection=[f_dkey], output_partitioning=Range([f_dkey@0 ASC NULLS LAST], [(E)], 2), file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
          └──────────────────────────────────────────────────
            ┌───── Stage 1 ── tasks=4, partitions=5
            │ RepartitionExec: partitioning=Range([d_dkey@0 ASC NULLS LAST], [(B), (C), (D), (E)], 5), input_partitions=1
            │   DistributedLeafExec:
            │     t0: DataSourceExec: file_groups={1 group: [[testdata/range_join/dim/d_dkey=A/A0.parquet, testdata/range_join/dim/d_dkey=A/A1.parquet, testdata/range_join/dim/d_dkey=B/B0.parquet, testdata/range_join/dim/d_dkey=B/B1.parquet]]}, projection=[d_dkey], output_partitioning=Range([d_dkey@0 ASC NULLS LAST], [], 1), file_type=parquet
            │     t1: DataSourceExec: file_groups={1 group: [[testdata/range_join/dim/d_dkey=C/C0.parquet, testdata/range_join/dim/d_dkey=C/C1.parquet, testdata/range_join/dim/d_dkey=D/D0.parquet, testdata/range_join/dim/d_dkey=D/D1.parquet]]}, projection=[d_dkey], output_partitioning=Range([d_dkey@0 ASC NULLS LAST], [], 1), file_type=parquet
            │     t2: DataSourceExec: file_groups={1 group: [[testdata/range_join/dim/d_dkey=E/E0.parquet, testdata/range_join/dim/d_dkey=E/E1.parquet]]}, projection=[d_dkey], output_partitioning=Range([d_dkey@0 ASC NULLS LAST], [], 1), file_type=parquet
            │     t3: DataSourceExec: file_groups={1 group: [[]]}, projection=[d_dkey], output_partitioning=Range([d_dkey@0 ASC NULLS LAST], [], 1), file_type=parquet
            └──────────────────────────────────────────────────
        ");
        let actual = pretty_format_batches(&batches)?;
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
    async fn adaptive_range_coalesce_restores_empty_tasks_over_transport() -> Result<()> {
        let fixture = RangeJoinFixture::try_new()?;
        // This harness sends every stage plan through gRPC, including the single-task
        // LIMIT stage containing the gather.
        let ctx = start_in_memory_context(6, DefaultSessionBuilder)
            .await
            .with_distributed_desired_task_count_handler(6usize)
            .with_distributed_dynamic_task_count(true)?
            .with_distributed_dynamic_bytes_per_partition(1)?;
        {
            let state = ctx.state_ref();
            let mut state = state.write();
            let options = state.config_mut().options_mut();
            options.execution.target_partitions = 2;
            options.optimizer.hash_join_single_partition_threshold = 0;
            options.optimizer.hash_join_single_partition_threshold_rows = 0;
            options.optimizer.enable_dynamic_filter_pushdown = true;
        }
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
        fixture
            .register_table(&ctx, "dim", "d_dkey", "*.parquet", &["C", "E"], vec![])
            .await?;

        // Five fact ranges on six tasks leave one task empty. LIMIT gathers the fact
        // rows in key/value order before they shuffle into the dimension's three ranges.
        let plan = ctx
            .sql(
                r#"
                SELECT d.env AS environment, f.join_key AS key,
                       COUNT(*) AS matched_rows, MAX(f.value) AS max_value
                FROM (
                    SELECT value, f_dkey AS join_key
                    FROM fact
                    ORDER BY join_key, value
                    LIMIT 25
                ) f
                JOIN dim d ON d.d_dkey = f.join_key
                GROUP BY d.env, f.join_key
                ORDER BY key
                "#,
            )
            .await?
            .create_physical_plan()
            .await?;
        let batches = timeout(
            Duration::from_secs(30),
            collect(Arc::clone(&plan), ctx.task_ctx()),
        )
        .await
        .expect("adaptive range gather should finish")?;
        assert_snapshot!(
            fixture.normalize_plan(display_plan_ascii(plan.as_ref(), false)),
            @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [key@1 ASC NULLS LAST]
        │   [Stage 4] => NetworkCoalesceExec: output_partitions=12, input_tasks=6
        └──────────────────────────────────────────────────
          ┌───── Stage 4 ── tasks=6, partitions=2
          │ ProjectionExec: expr=[env@0 as environment, join_key@1 as key, count(Int64(1))@2 as matched_rows, max(f.value)@3 as max_value]
          │   AggregateExec: mode=FinalPartitioned, gby=[env@0 as env, join_key@1 as join_key], aggr=[count(Int64(1)), max(f.value)], group_clustering_mode=Partial([1])
          │     SortExec: expr=[join_key@1 ASC NULLS LAST], preserve_partitioning=[true]
          │       [Stage 3] => NetworkShuffleExec: output_partitions=2, input_tasks=6, sort_exprs=[join_key@1 ASC NULLS LAST]
          └──────────────────────────────────────────────────
            ┌───── Stage 3 ── tasks=6, partitions=12
            │ RepartitionExec: partitioning=Hash([env@0, join_key@1], 12), input_partitions=1, maintains_sort_order=true
            │   SamplerExec: partitions=1
            │     AggregateExec: mode=Partial, gby=[env@2 as env, join_key@1 as join_key], aggr=[count(Int64(1)), max(f.value)], group_clustering_mode=Partial([1])
            │       HashJoinExec: mode=Partitioned, join_type=Inner, on=[(d_dkey@1, join_key@1)], projection=[value@2, join_key@3, env@0]
            │         DistributedLeafExec:
            │           t0: DataSourceExec: file_groups={1 group: [[testdata/range_join/dim/d_dkey=A/A0.parquet, testdata/range_join/dim/d_dkey=A/A1.parquet, testdata/range_join/dim/d_dkey=B/B0.parquet, testdata/range_join/dim/d_dkey=B/B1.parquet]]}, projection=[env, d_dkey], output_partitioning=Range([d_dkey@1 ASC NULLS LAST], [], 1), file_type=parquet
            │           t1: DataSourceExec: file_groups={1 group: [[testdata/range_join/dim/d_dkey=C/C0.parquet, testdata/range_join/dim/d_dkey=C/C1.parquet, testdata/range_join/dim/d_dkey=D/D0.parquet, testdata/range_join/dim/d_dkey=D/D1.parquet]]}, projection=[env, d_dkey], output_partitioning=Range([d_dkey@1 ASC NULLS LAST], [], 1), file_type=parquet
            │           t2: DataSourceExec: file_groups={1 group: [[testdata/range_join/dim/d_dkey=E/E0.parquet, testdata/range_join/dim/d_dkey=E/E1.parquet]]}, projection=[env, d_dkey], output_partitioning=Range([d_dkey@1 ASC NULLS LAST], [], 1), file_type=parquet
            │           t3: DataSourceExec: file_groups={1 group: [[]]}, projection=[env, d_dkey], output_partitioning=Range([d_dkey@1 ASC NULLS LAST], [], 1), file_type=parquet
            │           t4: DataSourceExec: file_groups={1 group: [[]]}, projection=[env, d_dkey], output_partitioning=Range([d_dkey@1 ASC NULLS LAST], [], 1), file_type=parquet
            │           t5: DataSourceExec: file_groups={1 group: [[]]}, projection=[env, d_dkey], output_partitioning=Range([d_dkey@1 ASC NULLS LAST], [], 1), file_type=parquet
            │         [Stage 2] => NetworkShuffleExec: output_partitions=1, input_tasks=1
            └──────────────────────────────────────────────────
              ┌───── Stage 2 ── tasks=1, partitions=3
              │ RepartitionExec: partitioning=Range([join_key@1 ASC NULLS LAST], [(C), (E)], 3), input_partitions=1, maintains_sort_order=true
              │   SamplerExec: partitions=1
              │     SortPreservingMergeExec: [join_key@1 ASC NULLS LAST, value@0 ASC NULLS LAST], fetch=25
              │       [Stage 1] => NetworkCoalesceExec: output_partitions=5, input_tasks=6, partitioning=Range([join_key@1 ASC NULLS LAST], [(B), (C), (D), (E)], 5)
              └──────────────────────────────────────────────────
                ┌───── Stage 1 ── tasks=6, partitions=6
                │ ProjectionExec: expr=[value@0 as value, f_dkey@1 as join_key]
                │   SortExec: TopK(fetch=25), expr=[f_dkey@1 ASC NULLS LAST, value@0 ASC NULLS LAST], preserve_partitioning=[true]
                │     DistributedLeafExec:
                │       t0: DataSourceExec: file_groups={1 group: [[testdata/range_join/fact/f_dkey=A/A0.parquet, testdata/range_join/fact/f_dkey=A/A1.parquet, testdata/range_join/fact/f_dkey=A/A2.parquet]]}, projection=[value, f_dkey], output_partitioning=Range([f_dkey@1 ASC NULLS LAST], [], 1), file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
                │       t1: DataSourceExec: file_groups={1 group: [[testdata/range_join/fact/f_dkey=B/B0.parquet, testdata/range_join/fact/f_dkey=B/B1.parquet, testdata/range_join/fact/f_dkey=B/B2.parquet]]}, projection=[value, f_dkey], output_partitioning=Range([f_dkey@1 ASC NULLS LAST], [], 1), file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
                │       t2: DataSourceExec: file_groups={1 group: [[testdata/range_join/fact/f_dkey=C/C0.parquet, testdata/range_join/fact/f_dkey=C/C1.parquet, testdata/range_join/fact/f_dkey=C/C2.parquet]]}, projection=[value, f_dkey], output_partitioning=Range([f_dkey@1 ASC NULLS LAST], [], 1), file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
                │       t3: DataSourceExec: file_groups={1 group: [[testdata/range_join/fact/f_dkey=D/D0.parquet, testdata/range_join/fact/f_dkey=D/D1.parquet, testdata/range_join/fact/f_dkey=D/D2.parquet]]}, projection=[value, f_dkey], output_partitioning=Range([f_dkey@1 ASC NULLS LAST], [], 1), file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
                │       t4: DataSourceExec: file_groups={1 group: [[testdata/range_join/fact/f_dkey=E/E0.parquet, testdata/range_join/fact/f_dkey=E/E1.parquet, testdata/range_join/fact/f_dkey=E/E2.parquet]]}, projection=[value, f_dkey], output_partitioning=Range([f_dkey@1 ASC NULLS LAST], [], 1), file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
                │       t5: DataSourceExec: file_groups={1 group: [[]]}, projection=[value, f_dkey], output_partitioning=Range([f_dkey@1 ASC NULLS LAST], [], 1), file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
                └──────────────────────────────────────────────────
        ");
        let actual = pretty_format_batches(&batches)?;
        assert_snapshot!(actual, @"
        +-------------+-----+--------------+-----------+
        | environment | key | matched_rows | max_value |
        +-------------+-----+--------------+-----------+
        | dev         | A   | 42           | 150.0     |
        | prod        | B   | 8            | 78.9      |
        +-------------+-----+--------------+-----------+
        ");
        Ok(())
    }

    #[tokio::test]
    async fn range_coalesce_restores_even_native_scan_ranges() -> Result<()> {
        let fixture = RangeJoinFixture::try_new()?;
        let (ctx, _workers, _) = start_localhost_context(2, DefaultSessionBuilder).await;
        let ctx = ctx
            .with_distributed_desired_task_count_handler(2usize)
            .with_distributed_dynamic_task_count(false)?;
        ctx.state_ref()
            .write()
            .config_mut()
            .options_mut()
            .execution
            .target_partitions = 2;
        fixture
            .register_table(
                &ctx,
                "dim",
                "d_dkey",
                "[ABCD]*.parquet",
                &["B", "C", "D"],
                vec![],
            )
            .await?;

        // C disappears between the two tasks' local layouts [B] and [D].
        let plan = ctx
            .sql("SELECT env AS environment, d_dkey AS key FROM dim ORDER BY key")
            .await?
            .create_physical_plan()
            .await?;
        let display = fixture.normalize_plan(display_plan_ascii(plan.as_ref(), false));
        let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
        assert_snapshot!(display, @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [key@1 ASC NULLS LAST]
        │   [Stage 1] => NetworkCoalesceExec: output_partitions=4, input_tasks=2, partitioning=Range([key@1 ASC NULLS LAST], [(B), (C), (D)], 4)
        └──────────────────────────────────────────────────
          ┌───── Stage 1 ── tasks=2, partitions=4
          │ ProjectionExec: expr=[env@0 as environment, d_dkey@1 as key]
          │   SortExec: expr=[d_dkey@1 ASC NULLS LAST], preserve_partitioning=[true]
          │     DistributedLeafExec:
          │       t0: DataSourceExec: file_groups={2 groups: [[testdata/range_join/dim/d_dkey=A/A0.parquet, testdata/range_join/dim/d_dkey=A/A1.parquet], [testdata/range_join/dim/d_dkey=B/B0.parquet, testdata/range_join/dim/d_dkey=B/B1.parquet]]}, projection=[env, d_dkey], output_partitioning=Range([d_dkey@1 ASC NULLS LAST], [(B)], 2), file_type=parquet
          │       t1: DataSourceExec: file_groups={2 groups: [[testdata/range_join/dim/d_dkey=C/C0.parquet, testdata/range_join/dim/d_dkey=C/C1.parquet], [testdata/range_join/dim/d_dkey=D/D0.parquet, testdata/range_join/dim/d_dkey=D/D1.parquet]]}, projection=[env, d_dkey], output_partitioning=Range([d_dkey@1 ASC NULLS LAST], [(D)], 2), file_type=parquet
          └──────────────────────────────────────────────────
        ");
        let actual = pretty_format_batches(&batches)?;
        assert_snapshot!(actual, @"
        +-------------+-----+
        | environment | key |
        +-------------+-----+
        | dev         | A   |
        | dev         | A   |
        | prod        | B   |
        | prod        | B   |
        | dev         | C   |
        | dev         | C   |
        | prod        | D   |
        | prod        | D   |
        +-------------+-----+
        ");
        Ok(())
    }

    #[tokio::test]
    async fn range_coalesce_does_not_restore_a_projected_away_key() -> Result<()> {
        let fixture = RangeJoinFixture::try_new()?;
        let (ctx, _workers, _) = start_localhost_context(2, DefaultSessionBuilder).await;
        let ctx = ctx
            .with_distributed_desired_task_count_handler(2usize)
            .with_distributed_dynamic_task_count(false)?;
        ctx.state_ref()
            .write()
            .config_mut()
            .options_mut()
            .execution
            .target_partitions = 2;
        fixture
            .register_table(
                &ctx,
                "dim",
                "d_dkey",
                "[ABCD]*.parquet",
                &["B", "C", "D"],
                vec![],
            )
            .await?;

        let plan = ctx
            .sql("SELECT env AS environment FROM dim ORDER BY environment")
            .await?
            .create_physical_plan()
            .await?;
        let display = fixture.normalize_plan(display_plan_ascii(plan.as_ref(), false));
        let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
        assert_snapshot!(display, @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [environment@0 ASC NULLS LAST]
        │   [Stage 1] => NetworkCoalesceExec: output_partitions=8, input_tasks=2
        └──────────────────────────────────────────────────
          ┌───── Stage 1 ── tasks=2, partitions=8
          │ ProjectionExec: expr=[env@0 as environment]
          │   SortExec: expr=[env@0 ASC NULLS LAST], preserve_partitioning=[true]
          │     DistributedLeafExec:
          │       t0: DataSourceExec: file_groups={4 groups: [[testdata/range_join/dim/d_dkey=A/A0.parquet:<int>..<int>, testdata/range_join/dim/d_dkey=A/A1.parquet:<int>..<int>], [testdata/range_join/dim/d_dkey=B/B0.parquet:<int>..<int>, testdata/range_join/dim/d_dkey=B/B1.parquet:<int>..<int>], [testdata/range_join/dim/d_dkey=C/C0.parquet:<int>..<int>, testdata/range_join/dim/d_dkey=C/C1.parquet:<int>..<int>], [testdata/range_join/dim/d_dkey=D/D0.parquet:<int>..<int>, testdata/range_join/dim/d_dkey=D/D1.parquet:<int>..<int>]]}, projection=[env], output_partitioning=UnknownPartitioning(4), file_type=parquet, sort_order_for_reorder=[env@0 ASC NULLS LAST]
          │       t1: DataSourceExec: file_groups={4 groups: [[testdata/range_join/dim/d_dkey=A/A1.parquet:<int>..<int>, testdata/range_join/dim/d_dkey=B/B0.parquet:<int>..<int>], [testdata/range_join/dim/d_dkey=B/B1.parquet:<int>..<int>, testdata/range_join/dim/d_dkey=C/C0.parquet:<int>..<int>], [testdata/range_join/dim/d_dkey=C/C1.parquet:<int>..<int>, testdata/range_join/dim/d_dkey=D/D0.parquet:<int>..<int>], [testdata/range_join/dim/d_dkey=D/D1.parquet:<int>..<int>]]}, projection=[env], output_partitioning=UnknownPartitioning(4), file_type=parquet, sort_order_for_reorder=[env@0 ASC NULLS LAST]
          └──────────────────────────────────────────────────
        ");
        let actual = pretty_format_batches(&batches)?;
        assert_snapshot!(actual, @"
        +-------------+
        | environment |
        +-------------+
        | dev         |
        | dev         |
        | dev         |
        | dev         |
        | prod        |
        | prod        |
        | prod        |
        | prod        |
        +-------------+
        ");
        Ok(())
    }
}
