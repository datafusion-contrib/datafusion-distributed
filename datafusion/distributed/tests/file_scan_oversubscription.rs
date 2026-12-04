#[cfg(all(feature = "integration", test))]
mod tests {
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::Result;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::SessionContext;
    use datafusion_distributed::test_utils::localhost::start_localhost_context;
    use datafusion_distributed::test_utils::parquet::register_parquet_tables;
    use datafusion_distributed::{
        DefaultSessionBuilder, DistributedExt, assert_snapshot, display_plan_ascii,
    };

    /// The weather scan wants far more tasks than the 2 workers, so each task scans 3 times its
    /// 3 target partitions.
    #[tokio::test]
    async fn scan_wanting_more_tasks_than_workers_scans_more_partitions_per_task() -> Result<()> {
        let (ctx, _guard, _) = start_localhost_context(2, DefaultSessionBuilder).await;
        let ctx = ctx.with_distributed_file_scan_config_max_oversubscription(3.0)?;
        register_parquet_tables(&ctx).await?;

        let sql = r#"SELECT "RainToday", count(*) FROM weather GROUP BY "RainToday" ORDER BY "RainToday""#;
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        assert_snapshot!(display_plan_ascii(plan.as_ref(), false), @r"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [RainToday@0 ASC NULLS LAST]
        │   [Stage 2] => NetworkCoalesceExec: output_partitions=6, input_tasks=2
        └──────────────────────────────────────────────────
          ┌───── Stage 2 ── tasks=2, partitions=3
          │ ProjectionExec: expr=[RainToday@0 as RainToday, count(Int64(1))@1 as count(*)]
          │   SortExec: expr=[RainToday@0 ASC NULLS LAST], preserve_partitioning=[true]
          │     AggregateExec: mode=FinalPartitioned, gby=[RainToday@0 as RainToday], aggr=[count(Int64(1))]
          │       [Stage 1] => NetworkShuffleExec: output_partitions=3, input_tasks=2
          └──────────────────────────────────────────────────
            ┌───── Stage 1 ── tasks=2, partitions=6
            │ RepartitionExec: partitioning=Hash([RainToday@0], 6), input_partitions=9
            │   AggregateExec: mode=Partial, gby=[RainToday@0 as RainToday], aggr=[count(Int64(1))]
            │     DistributedLeafExec:
            │       t0: DataSourceExec: file_groups={9 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>], ...]}, projection=[RainToday], file_type=parquet
            │       t1: DataSourceExec: file_groups={9 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>], ...]}, projection=[RainToday], file_type=parquet
            └──────────────────────────────────────────────────
        ");

        let batches = collect(plan, ctx.task_ctx()).await?;
        let results = pretty_format_batches(&batches)?;
        assert_snapshot!(results, @r"
        +-----------+----------+
        | RainToday | count(*) |
        +-----------+----------+
        | No        | 300      |
        | Yes       | 66       |
        +-----------+----------+
        ");
        Ok(())
    }

    /// The probe side of a null-aware anti join runs in the single-task head stage. Its one
    /// oversubscribed variant, not the original scan, must serve the advertised partitions.
    #[tokio::test]
    async fn single_task_stage_executes_its_oversubscribed_leaf() -> Result<()> {
        let (ctx, _guard, _) = start_localhost_context(2, DefaultSessionBuilder).await;
        let ctx = ctx
            .with_distributed_file_scan_config_max_oversubscription(3.0)?
            .with_distributed_broadcast_joins(true)?;
        register_parquet_tables(&ctx).await?;

        let sql = r#"SELECT count(*) FROM weather WHERE "MinTemp" NOT IN (SELECT "MaxTemp" FROM weather)"#;
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        assert_snapshot!(display_plan_ascii(plan.as_ref(), false), @r"
        ┌───── DistributedExec
        │ ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
        │   AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
        │     CoalescePartitionsExec
        │       AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        │         HashJoinExec: mode=CollectLeft, join_type=LeftAnti, on=[(MinTemp@0, MaxTemp@0)], projection=[], null_aware
        │           CoalescePartitionsExec
        │             [Stage 1] => NetworkCoalesceExec: output_partitions=18, input_tasks=2
        │           DistributedLeafExec:
        │             t0: DataSourceExec: file_groups={9 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>], ...]}, projection=[MaxTemp], file_type=parquet
        └──────────────────────────────────────────────────
          ┌───── Stage 1 ── tasks=2, partitions=18
          │ DistributedLeafExec:
          │   t0: DataSourceExec: file_groups={9 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>], ...]}, projection=[MinTemp], file_type=parquet
          │   t1: DataSourceExec: file_groups={9 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>], ...]}, projection=[MinTemp], file_type=parquet
          └──────────────────────────────────────────────────
        ");

        let distributed = collect(plan, ctx.task_ctx()).await?;
        let single_node_ctx = SessionContext::new();
        register_parquet_tables(&single_node_ctx).await?;
        let single_node = single_node_ctx.sql(sql).await?.collect().await?;
        assert_eq!(
            pretty_format_batches(&distributed)?.to_string(),
            pretty_format_batches(&single_node)?.to_string()
        );
        Ok(())
    }
}
