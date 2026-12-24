#[cfg(all(feature = "integration", test))]
mod tests {
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::catalog::memory::DataSourceExec;
    use datafusion::common::Result;
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::datasource::physical_plan::FileScanConfig;
    use datafusion::execution::TaskContext;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::{ExecutionPlan, execute_stream};
    use datafusion::prelude::SessionContext;
    use datafusion_distributed::test_utils::localhost::start_localhost_context;
    use datafusion_distributed::test_utils::parquet::register_parquet_tables;
    use datafusion_distributed::{
        ChildrenIsolatorUnionExec, DefaultSessionBuilder, DesiredTaskCountEvent,
        DesiredTaskCountEventResponse, DistributedExt, NetworkBoundaryExt, assert_snapshot,
        display_plan_ascii,
    };
    use futures::TryStreamExt;
    use std::error::Error;
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use test_case::test_case;

    #[tokio::test]
    async fn more_tasks_than_children() -> Result<(), Box<dyn Error>> {
        let (ctx_distributed, _guard, _) = start_localhost_context(3, DefaultSessionBuilder).await;

        let query = r#"
        SELECT "MinTemp", "RainToday" FROM weather WHERE "MinTemp" > 10.0
        UNION ALL
        SELECT "MaxTemp", "RainToday" FROM weather WHERE "MaxTemp" < 30.0
        ORDER BY "MinTemp", "RainToday"
        "#;

        let ctx = SessionContext::default();
        *ctx.state_ref().write().config_mut() = ctx_distributed.copied_config();
        register_parquet_tables(&ctx).await?;
        let df = ctx.sql(query).await?;
        let physical = df.create_physical_plan().await?;

        register_parquet_tables(&ctx_distributed).await?;
        ctx_distributed
            .sql("SET distributed.children_isolator_unions=true;")
            .await?;
        let df_distributed = ctx_distributed.sql(query).await?;
        let physical_distributed = df_distributed.create_physical_plan().await?;
        let physical_distributed_str = display_plan_ascii(physical_distributed.as_ref(), false);

        assert_snapshot!(physical_distributed_str,
            @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, RainToday@1 ASC NULLS LAST]
        │   [Stage 1] => NetworkCoalesceExec: output_partitions=9, input_tasks=3
        └──────────────────────────────────────────────────
          ┌───── Stage 1 ── tasks=3, partitions=9
          │ DistributedUnionExec: t0:[c0(0/2)] t1:[c0(1/2)] t2:[c1]
          │   SortExec: expr=[MinTemp@0 ASC NULLS LAST, RainToday@1 ASC NULLS LAST], preserve_partitioning=[true]
          │     FilterExec: MinTemp@0 > 10
          │       DistributedLeafExec:
          │         t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MinTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 10, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 10, required_guarantees=[]
          │         t1: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MinTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 10, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 10, required_guarantees=[]
          │   ProjectionExec: expr=[MaxTemp@0 as MinTemp, RainToday@1 as RainToday]
          │     SortExec: expr=[MaxTemp@0 ASC NULLS LAST, RainToday@1 ASC NULLS LAST], preserve_partitioning=[true]
          │       FilterExec: MaxTemp@0 < 30
          │         DistributedLeafExec:
          │           t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MaxTemp, RainToday], file_type=parquet, predicate=MaxTemp@1 < 30, pruning_predicate=MaxTemp_null_count@1 != row_count@2 AND MaxTemp_min@0 < 30, required_guarantees=[]
          └──────────────────────────────────────────────────
        ",
        );

        exact_same_data(ctx.task_ctx(), physical, physical_distributed).await
    }

    #[tokio::test]
    async fn same_children_than_tasks() -> Result<(), Box<dyn Error>> {
        let (ctx_distributed, _guard, _) = start_localhost_context(3, DefaultSessionBuilder).await;

        let query = r#"
        SELECT "MinTemp", "RainToday" FROM weather WHERE "MinTemp" > 20.0
        UNION ALL
        SELECT "MaxTemp", "RainToday" FROM weather WHERE "MaxTemp" < 25.0
        UNION ALL
        SELECT "Temp9am", "RainToday" FROM weather WHERE "Temp9am" > 15.0
        ORDER BY "MinTemp", "RainToday"
        "#;

        let ctx = SessionContext::default();
        *ctx.state_ref().write().config_mut() = ctx_distributed.copied_config();
        register_parquet_tables(&ctx).await?;
        let df = ctx.sql(query).await?;
        let physical = df.create_physical_plan().await?;

        register_parquet_tables(&ctx_distributed).await?;
        ctx_distributed
            .sql("SET distributed.children_isolator_unions=true;")
            .await?;
        let df_distributed = ctx_distributed.sql(query).await?;
        let physical_distributed = df_distributed.create_physical_plan().await?;
        let physical_distributed_str = display_plan_ascii(physical_distributed.as_ref(), false);

        assert_snapshot!(physical_distributed_str,
            @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, RainToday@1 ASC NULLS LAST]
        │   [Stage 1] => NetworkCoalesceExec: output_partitions=9, input_tasks=3
        └──────────────────────────────────────────────────
          ┌───── Stage 1 ── tasks=3, partitions=9
          │ DistributedUnionExec: t0:[c0] t1:[c1] t2:[c2]
          │   SortExec: expr=[MinTemp@0 ASC NULLS LAST, RainToday@1 ASC NULLS LAST], preserve_partitioning=[true]
          │     FilterExec: MinTemp@0 > 20
          │       DistributedLeafExec:
          │         t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MinTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 20, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 20, required_guarantees=[]
          │   ProjectionExec: expr=[MaxTemp@0 as MinTemp, RainToday@1 as RainToday]
          │     SortExec: expr=[MaxTemp@0 ASC NULLS LAST, RainToday@1 ASC NULLS LAST], preserve_partitioning=[true]
          │       FilterExec: MaxTemp@0 < 25
          │         DistributedLeafExec:
          │           t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MaxTemp, RainToday], file_type=parquet, predicate=MaxTemp@1 < 25, pruning_predicate=MaxTemp_null_count@1 != row_count@2 AND MaxTemp_min@0 < 25, required_guarantees=[]
          │   ProjectionExec: expr=[Temp9am@0 as MinTemp, RainToday@1 as RainToday]
          │     SortExec: expr=[Temp9am@0 ASC NULLS LAST, RainToday@1 ASC NULLS LAST], preserve_partitioning=[true]
          │       FilterExec: Temp9am@0 > 15
          │         DistributedLeafExec:
          │           t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[Temp9am, RainToday], file_type=parquet, predicate=Temp9am@17 > 15, pruning_predicate=Temp9am_null_count@1 != row_count@2 AND Temp9am_max@0 > 15, required_guarantees=[]
          └──────────────────────────────────────────────────
        ",
        );

        exact_same_data(ctx.task_ctx(), physical, physical_distributed).await
    }

    #[tokio::test]
    async fn more_children_than_tasks() -> Result<(), Box<dyn Error>> {
        let (ctx_distributed, _guard, _) = start_localhost_context(3, DefaultSessionBuilder).await;

        let query = r#"
        SELECT "MinTemp", "RainToday" FROM weather WHERE "MinTemp" > 10.0
        UNION ALL
        SELECT "MaxTemp", "RainToday" FROM weather WHERE "MaxTemp" < 30.0
        UNION ALL
        SELECT "Temp9am", "RainToday" FROM weather WHERE "Temp9am" > 15.0
        UNION ALL
        SELECT "Temp3pm", "RainToday" FROM weather WHERE "Temp3pm" < 25.0
        UNION ALL
        SELECT "Rainfall", "RainToday" FROM weather WHERE "Rainfall" > 5.0
        ORDER BY "MinTemp", "RainToday"
        "#;

        let ctx = SessionContext::default();
        *ctx.state_ref().write().config_mut() = ctx_distributed.copied_config();
        register_parquet_tables(&ctx).await?;
        let df = ctx.sql(query).await?;
        let physical = df.create_physical_plan().await?;

        register_parquet_tables(&ctx_distributed).await?;
        ctx_distributed
            .sql("SET distributed.children_isolator_unions=true;")
            .await?;
        let df_distributed = ctx_distributed.sql(query).await?;
        let physical_distributed = df_distributed.create_physical_plan().await?;
        let physical_distributed_str = display_plan_ascii(physical_distributed.as_ref(), false);

        assert_snapshot!(physical_distributed_str,
            @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, RainToday@1 ASC NULLS LAST]
        │   [Stage 1] => NetworkCoalesceExec: output_partitions=18, input_tasks=3
        └──────────────────────────────────────────────────
          ┌───── Stage 1 ── tasks=3, partitions=18
          │ DistributedUnionExec: t0:[c0, c3] t1:[c1, c4] t2:[c2]
          │   SortExec: expr=[MinTemp@0 ASC NULLS LAST, RainToday@1 ASC NULLS LAST], preserve_partitioning=[true]
          │     FilterExec: MinTemp@0 > 10
          │       DistributedLeafExec:
          │         t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MinTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 10, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 10, required_guarantees=[]
          │   ProjectionExec: expr=[MaxTemp@0 as MinTemp, RainToday@1 as RainToday]
          │     SortExec: expr=[MaxTemp@0 ASC NULLS LAST, RainToday@1 ASC NULLS LAST], preserve_partitioning=[true]
          │       FilterExec: MaxTemp@0 < 30
          │         DistributedLeafExec:
          │           t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MaxTemp, RainToday], file_type=parquet, predicate=MaxTemp@1 < 30, pruning_predicate=MaxTemp_null_count@1 != row_count@2 AND MaxTemp_min@0 < 30, required_guarantees=[]
          │   ProjectionExec: expr=[Temp9am@0 as MinTemp, RainToday@1 as RainToday]
          │     SortExec: expr=[Temp9am@0 ASC NULLS LAST, RainToday@1 ASC NULLS LAST], preserve_partitioning=[true]
          │       FilterExec: Temp9am@0 > 15
          │         DistributedLeafExec:
          │           t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[Temp9am, RainToday], file_type=parquet, predicate=Temp9am@17 > 15, pruning_predicate=Temp9am_null_count@1 != row_count@2 AND Temp9am_max@0 > 15, required_guarantees=[]
          │   ProjectionExec: expr=[Temp3pm@0 as MinTemp, RainToday@1 as RainToday]
          │     SortExec: expr=[Temp3pm@0 ASC NULLS LAST, RainToday@1 ASC NULLS LAST], preserve_partitioning=[true]
          │       FilterExec: Temp3pm@0 < 25
          │         DistributedLeafExec:
          │           t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[Temp3pm, RainToday], file_type=parquet, predicate=Temp3pm@18 < 25, pruning_predicate=Temp3pm_null_count@1 != row_count@2 AND Temp3pm_min@0 < 25, required_guarantees=[]
          │   ProjectionExec: expr=[Rainfall@0 as MinTemp, RainToday@1 as RainToday]
          │     SortExec: expr=[Rainfall@0 ASC NULLS LAST, RainToday@1 ASC NULLS LAST], preserve_partitioning=[true]
          │       FilterExec: Rainfall@0 > 5
          │         DistributedLeafExec:
          │           t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[Rainfall, RainToday], file_type=parquet, predicate=Rainfall@2 > 5, pruning_predicate=Rainfall_null_count@1 != row_count@2 AND Rainfall_max@0 > 5, required_guarantees=[]
          └──────────────────────────────────────────────────
        ",
        );

        exact_same_data(ctx.task_ctx(), physical, physical_distributed).await
    }

    #[tokio::test]
    async fn nested_unions() -> Result<(), Box<dyn Error>> {
        let (ctx_distributed, _guard, _) = start_localhost_context(3, DefaultSessionBuilder).await;

        // The LIMIT on the inner subqueries prevents the logical optimizer from
        // flattening the nested `UNION ALL`s into a single `Union`, so the resulting
        // physical plan contains a `UnionExec` whose child is another `UnionExec`.
        let query = r#"
        SELECT * FROM (
            SELECT "MinTemp", "RainToday" FROM weather WHERE "MinTemp" > 10.0
            UNION ALL
            SELECT "MaxTemp", "RainToday" FROM weather WHERE "MaxTemp" < 30.0
            LIMIT 1000000
        )
        UNION ALL
        SELECT * FROM (
            SELECT "Temp9am", "RainToday" FROM weather WHERE "Temp9am" > 15.0
            UNION ALL
            SELECT "Temp3pm", "RainToday" FROM weather WHERE "Temp3pm" < 25.0
            LIMIT 1000000
        )
        ORDER BY "MinTemp", "RainToday"
        "#;

        let ctx = SessionContext::default();
        *ctx.state_ref().write().config_mut() = ctx_distributed.copied_config();
        register_parquet_tables(&ctx).await?;
        let df = ctx.sql(query).await?;
        let physical = df.create_physical_plan().await?;

        register_parquet_tables(&ctx_distributed).await?;
        ctx_distributed
            .sql("SET distributed.children_isolator_unions=true;")
            .await?;
        let df_distributed = ctx_distributed.sql(query).await?;
        let physical_distributed = df_distributed.create_physical_plan().await?;
        let physical_distributed_str = display_plan_ascii(physical_distributed.as_ref(), false);

        assert_snapshot!(physical_distributed_str,
            @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [MinTemp@0 ASC NULLS LAST, RainToday@1 ASC NULLS LAST]
        │   [Stage 7] => NetworkCoalesceExec: output_partitions=2, input_tasks=2
        └──────────────────────────────────────────────────
          ┌───── Stage 7 ── tasks=2, partitions=2
          │ DistributedUnionExec: t0:[c0] t1:[c1]
          │   SortExec: expr=[MinTemp@0 ASC NULLS LAST, RainToday@1 ASC NULLS LAST], preserve_partitioning=[false]
          │     CoalescePartitionsExec: fetch=1000000
          │       [Stage 3] => NetworkCoalesceExec: output_partitions=2, input_tasks=2
          │   ProjectionExec: expr=[Temp9am@0 as MinTemp, RainToday@1 as RainToday]
          │     SortExec: expr=[Temp9am@0 ASC NULLS LAST, RainToday@1 ASC NULLS LAST], preserve_partitioning=[false]
          │       CoalescePartitionsExec: fetch=1000000
          │         [Stage 6] => NetworkCoalesceExec: output_partitions=2, input_tasks=2
          └──────────────────────────────────────────────────
            ┌───── Stage 3 ── tasks=2, partitions=2
            │ LocalLimitExec: fetch=1000000
            │   DistributedUnionExec: t0:[c0] t1:[c1]
            │     CoalescePartitionsExec: fetch=1000000
            │       [Stage 1] => NetworkCoalesceExec: output_partitions=9, input_tasks=3
            │     ProjectionExec: expr=[MaxTemp@0 as MinTemp, RainToday@1 as RainToday]
            │       CoalescePartitionsExec: fetch=1000000
            │         [Stage 2] => NetworkCoalesceExec: output_partitions=9, input_tasks=3
            └──────────────────────────────────────────────────
              ┌───── Stage 1 ── tasks=3, partitions=9
              │ FilterExec: MinTemp@0 > 10, fetch=1000000
              │   DistributedLeafExec:
              │     t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MinTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 10, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 10, required_guarantees=[]
              │     t1: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MinTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 10, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 10, required_guarantees=[]
              │     t2: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MinTemp, RainToday], file_type=parquet, predicate=MinTemp@0 > 10, pruning_predicate=MinTemp_null_count@1 != row_count@2 AND MinTemp_max@0 > 10, required_guarantees=[]
              └──────────────────────────────────────────────────
              ┌───── Stage 2 ── tasks=3, partitions=9
              │ FilterExec: MaxTemp@0 < 30, fetch=1000000
              │   DistributedLeafExec:
              │     t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MaxTemp, RainToday], file_type=parquet, predicate=MaxTemp@1 < 30, pruning_predicate=MaxTemp_null_count@1 != row_count@2 AND MaxTemp_min@0 < 30, required_guarantees=[]
              │     t1: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MaxTemp, RainToday], file_type=parquet, predicate=MaxTemp@1 < 30, pruning_predicate=MaxTemp_null_count@1 != row_count@2 AND MaxTemp_min@0 < 30, required_guarantees=[]
              │     t2: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MaxTemp, RainToday], file_type=parquet, predicate=MaxTemp@1 < 30, pruning_predicate=MaxTemp_null_count@1 != row_count@2 AND MaxTemp_min@0 < 30, required_guarantees=[]
              └──────────────────────────────────────────────────
            ┌───── Stage 6 ── tasks=2, partitions=2
            │ LocalLimitExec: fetch=1000000
            │   DistributedUnionExec: t0:[c0] t1:[c1]
            │     CoalescePartitionsExec: fetch=1000000
            │       [Stage 4] => NetworkCoalesceExec: output_partitions=9, input_tasks=3
            │     ProjectionExec: expr=[Temp3pm@0 as Temp9am, RainToday@1 as RainToday]
            │       CoalescePartitionsExec: fetch=1000000
            │         [Stage 5] => NetworkCoalesceExec: output_partitions=9, input_tasks=3
            └──────────────────────────────────────────────────
              ┌───── Stage 4 ── tasks=3, partitions=9
              │ FilterExec: Temp9am@0 > 15, fetch=1000000
              │   DistributedLeafExec:
              │     t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[Temp9am, RainToday], file_type=parquet, predicate=Temp9am@17 > 15, pruning_predicate=Temp9am_null_count@1 != row_count@2 AND Temp9am_max@0 > 15, required_guarantees=[]
              │     t1: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[Temp9am, RainToday], file_type=parquet, predicate=Temp9am@17 > 15, pruning_predicate=Temp9am_null_count@1 != row_count@2 AND Temp9am_max@0 > 15, required_guarantees=[]
              │     t2: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[Temp9am, RainToday], file_type=parquet, predicate=Temp9am@17 > 15, pruning_predicate=Temp9am_null_count@1 != row_count@2 AND Temp9am_max@0 > 15, required_guarantees=[]
              └──────────────────────────────────────────────────
              ┌───── Stage 5 ── tasks=3, partitions=9
              │ FilterExec: Temp3pm@0 < 25, fetch=1000000
              │   DistributedLeafExec:
              │     t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[Temp3pm, RainToday], file_type=parquet, predicate=Temp3pm@18 < 25, pruning_predicate=Temp3pm_null_count@1 != row_count@2 AND Temp3pm_min@0 < 25, required_guarantees=[]
              │     t1: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[Temp3pm, RainToday], file_type=parquet, predicate=Temp3pm@18 < 25, pruning_predicate=Temp3pm_null_count@1 != row_count@2 AND Temp3pm_min@0 < 25, required_guarantees=[]
              │     t2: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[Temp3pm, RainToday], file_type=parquet, predicate=Temp3pm@18 < 25, pruning_predicate=Temp3pm_null_count@1 != row_count@2 AND Temp3pm_min@0 < 25, required_guarantees=[]
              └──────────────────────────────────────────────────
        ",
        );

        exact_same_data(ctx.task_ctx(), physical, physical_distributed).await
    }

    #[test_case(false; "static_task_count")]
    #[test_case(true; "dynamic_task_count")]
    #[tokio::test]
    async fn nested_union_preserves_exact_task_counts(
        dynamic_task_count: bool,
    ) -> Result<(), Box<dyn Error>> {
        let (mut distributed, _guard, _) = start_localhost_context(4, DefaultSessionBuilder).await;
        distributed.set_distributed_broadcast_joins(true)?;
        distributed.set_distributed_dynamic_task_count(dynamic_task_count)?;
        distributed.set_distributed_desired_task_count_handler(|ev: DesiredTaskCountEvent| {
            let scan = ev.plan.downcast_ref::<DataSourceExec>()?;
            let config = scan.data_source().downcast_ref::<FileScanConfig>()?;
            let is_sibling = config.file_source.projection()?.iter().any(|expr| {
                expr.expr
                    .downcast_ref::<Column>()
                    .is_some_and(|col| col.name() == "Rainfall")
            });
            Some(Ok(if is_sibling {
                DesiredTaskCountEventResponse::soft(4.0)
            } else {
                DesiredTaskCountEventResponse::exact(NonZeroUsize::new(2).unwrap(), 0.0)
            }))
        });
        let local = SessionContext::default();
        *local.state_ref().write().config_mut() = distributed.copied_config();
        register_parquet_tables(&local).await?;
        register_parquet_tables(&distributed).await?;

        let query = r#"
            SELECT v FROM (VALUES (1), (2)) AS copies(n) CROSS JOIN (
                SELECT "MinTemp" AS v FROM weather
                UNION ALL
                SELECT "MaxTemp" AS v FROM weather
            ) AS inner_union
            UNION ALL
            SELECT "Rainfall" FROM weather
            ORDER BY v
        "#;
        let local_plan = local.sql(query).await?.create_physical_plan().await?;
        let distributed_plan = distributed.sql(query).await?.create_physical_plan().await?;
        exact_same_data(local.task_ctx(), local_plan, distributed_plan).await
    }

    #[test_case(false; "static_task_count")]
    #[test_case(true; "dynamic_task_count")]
    #[tokio::test]
    async fn flat_union_preserves_max_and_range_task_counts(
        dynamic_task_count: bool,
    ) -> Result<(), Box<dyn Error>> {
        let (mut distributed, _guard, _) = start_localhost_context(4, DefaultSessionBuilder).await;
        distributed.set_distributed_dynamic_task_count(dynamic_task_count)?;
        distributed.set_distributed_desired_task_count_handler(|ev: DesiredTaskCountEvent| {
            let scan = ev.plan.downcast_ref::<DataSourceExec>()?;
            let config = scan.data_source().downcast_ref::<FileScanConfig>()?;
            let column = config.file_source.projection()?.iter().find_map(|expr| {
                expr.expr
                    .downcast_ref::<Column>()
                    .map(|col| col.name().to_string())
            })?;
            Some(match column.as_str() {
                "MinTemp" => Ok(DesiredTaskCountEventResponse::max(NonZeroUsize::MIN, 4.0)),
                "MaxTemp" => DesiredTaskCountEventResponse::try_range(
                    NonZeroUsize::new(3).unwrap(),
                    NonZeroUsize::new(4).unwrap(),
                    0.5,
                ),
                _ => Ok(DesiredTaskCountEventResponse::soft(0.5)),
            })
        });
        let local = SessionContext::default();
        *local.state_ref().write().config_mut() = distributed.copied_config();
        register_parquet_tables(&local).await?;
        register_parquet_tables(&distributed).await?;

        let query = r#"
            SELECT "MinTemp" AS v FROM weather
            UNION ALL
            SELECT "MaxTemp" AS v FROM weather
            UNION ALL
            SELECT "Rainfall" AS v FROM weather
            ORDER BY v
        "#;
        let local_plan = local.sql(query).await?.create_physical_plan().await?;
        let distributed_plan = distributed.sql(query).await?.create_physical_plan().await?;
        exact_same_data(local.task_ctx(), local_plan, Arc::clone(&distributed_plan)).await?;

        // Render after execution so the dynamic variant shows the stages it actually ran.
        let distributed_plan_str = display_plan_ascii(distributed_plan.as_ref(), false);
        if !dynamic_task_count {
            assert_snapshot!(distributed_plan_str, @"
            ┌───── DistributedExec
            │ SortPreservingMergeExec: [v@0 ASC NULLS LAST]
            │   [Stage 1] => NetworkCoalesceExec: output_partitions=27, input_tasks=3
            └──────────────────────────────────────────────────
              ┌───── Stage 1 ── tasks=3, partitions=27
              │ DistributedUnionExec: t0:[c0, c1(2/3), c2] t1:[c1(0/3)] t2:[c1(1/3)]
              │   ProjectionExec: expr=[MinTemp@0 as v]
              │     SortExec: expr=[MinTemp@0 ASC NULLS LAST], preserve_partitioning=[true]
              │       DistributedLeafExec:
              │         t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MinTemp], file_type=parquet, sort_order_for_reorder=[MinTemp@0 ASC NULLS LAST]
              │   ProjectionExec: expr=[MaxTemp@0 as v]
              │     SortExec: expr=[MaxTemp@0 ASC NULLS LAST], preserve_partitioning=[true]
              │       DistributedLeafExec:
              │         t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MaxTemp], file_type=parquet, sort_order_for_reorder=[MaxTemp@0 ASC NULLS LAST]
              │         t1: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MaxTemp], file_type=parquet, sort_order_for_reorder=[MaxTemp@0 ASC NULLS LAST]
              │         t2: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MaxTemp], file_type=parquet, sort_order_for_reorder=[MaxTemp@0 ASC NULLS LAST]
              │   ProjectionExec: expr=[Rainfall@0 as v]
              │     SortExec: expr=[Rainfall@0 ASC NULLS LAST], preserve_partitioning=[true]
              │       DistributedLeafExec:
              │         t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[Rainfall], file_type=parquet, sort_order_for_reorder=[Rainfall@0 ASC NULLS LAST]
              └──────────────────────────────────────────────────
            ");
        } else {
            // The stage is read through a NetworkCoalesceExec, so it only gets a sampler to
            // start right away.
            assert_snapshot!(distributed_plan_str, @r"
            ┌───── DistributedExec
            │ SortPreservingMergeExec: [v@0 ASC NULLS LAST]
            │   [Stage 1] => NetworkCoalesceExec: output_partitions=27, input_tasks=3
            └──────────────────────────────────────────────────
              ┌───── Stage 1 ── tasks=3, partitions=27
              │ SamplerExec: partitions=9
              │   DistributedUnionExec: t0:[c0, c1(2/3), c2] t1:[c1(0/3)] t2:[c1(1/3)]
              │     ProjectionExec: expr=[MinTemp@0 as v]
              │       SortExec: expr=[MinTemp@0 ASC NULLS LAST], preserve_partitioning=[true]
              │         DistributedLeafExec:
              │           t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MinTemp], file_type=parquet, sort_order_for_reorder=[MinTemp@0 ASC NULLS LAST]
              │     ProjectionExec: expr=[MaxTemp@0 as v]
              │       SortExec: expr=[MaxTemp@0 ASC NULLS LAST], preserve_partitioning=[true]
              │         DistributedLeafExec:
              │           t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MaxTemp], file_type=parquet, sort_order_for_reorder=[MaxTemp@0 ASC NULLS LAST]
              │           t1: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MaxTemp], file_type=parquet, sort_order_for_reorder=[MaxTemp@0 ASC NULLS LAST]
              │           t2: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[MaxTemp], file_type=parquet, sort_order_for_reorder=[MaxTemp@0 ASC NULLS LAST]
              │     ProjectionExec: expr=[Rainfall@0 as v]
              │       SortExec: expr=[Rainfall@0 ASC NULLS LAST], preserve_partitioning=[true]
              │         DistributedLeafExec:
              │           t0: DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet:<int>..<int>], [/testdata/weather/result-000000.parquet:<int>..<int>, /testdata/weather/result-000001.parquet:<int>..<int>, /testdata/weather/result-000002.parquet:<int>..<int>], [/testdata/weather/result-000002.parquet:<int>..<int>]]}, projection=[Rainfall], file_type=parquet, sort_order_for_reorder=[Rainfall@0 ASC NULLS LAST]
              └──────────────────────────────────────────────────
            ");
        }
        Ok(())
    }

    #[tokio::test]
    async fn dynamic_union_soft_hint_does_not_inflate_task_count() -> Result<(), Box<dyn Error>> {
        // Storing updated child annotations on ChildrenIsolatorUnionExec during the walk must not
        // change its advertised output_partitioning before DynamicPlanBuilder computes the stage's
        // task count; otherwise soft(2.0) shrinks the union's partition count from 9 to 3 and
        // inflates the cost-based task count from 6 to 16.
        let (mut ctx, _guard, _) = start_localhost_context(16, DefaultSessionBuilder).await;
        ctx.set_distributed_dynamic_task_count(true)?;
        ctx.set_distributed_dynamic_bytes_per_partition(4096)?;
        ctx.set_distributed_desired_task_count_handler(|ev: DesiredTaskCountEvent| {
            ev.plan.downcast_ref::<DataSourceExec>()?;
            Some(Ok(DesiredTaskCountEventResponse::soft(2.0)))
        });
        register_parquet_tables(&ctx).await?;

        let query = r#"
            SELECT "MinTemp" AS v FROM weather
            UNION ALL SELECT "MaxTemp" FROM weather
            UNION ALL SELECT "Rainfall" FROM weather
            ORDER BY v
        "#;
        let plan = ctx.sql(query).await?.create_physical_plan().await?;
        let _: Vec<_> = execute_stream(Arc::clone(&plan), ctx.task_ctx())?
            .try_collect()
            .await?;

        let display = display_plan_ascii(plan.as_ref(), false);
        let stage_line = display
            .lines()
            .find(|l| l.contains(" tasks="))
            .unwrap()
            .trim();
        assert_eq!(stage_line, "┌───── Stage 1 ── tasks=6, partitions=18");
        Ok(())
    }

    #[tokio::test]
    async fn children_in_task_shows_a_shared_task() -> Result<(), Box<dyn Error>> {
        let (ctx_distributed, _guard, _) = start_localhost_context(3, DefaultSessionBuilder).await;
        register_parquet_tables(&ctx_distributed).await?;
        ctx_distributed
            .sql("SET distributed.children_isolator_unions=true;")
            .await?;

        // `VALUES` has no task count estimate, so it gets no task of its own: it shares the first
        // task with the last of the scan's three. Each child's task index is its own, not the
        // union's.
        let query = r#"
        SELECT * FROM (VALUES (100.0)) AS t("MinTemp")
        UNION ALL
        SELECT "MinTemp" FROM weather WHERE "MinTemp" > 10.0
        ORDER BY "MinTemp"
        "#;
        let physical_distributed = ctx_distributed
            .sql(query)
            .await?
            .create_physical_plan()
            .await?;

        // Read the children each task runs from the plan, before executing it.
        let mut tasks = vec![];
        physical_distributed.apply(|node| {
            let Some(stage) = node.as_network_boundary().map(|nb| nb.input_stage()) else {
                return Ok(TreeNodeRecursion::Continue);
            };
            let Some(union) = stage
                .local_plan()
                .and_then(|plan| plan.downcast_ref::<ChildrenIsolatorUnionExec>())
            else {
                return Ok(TreeNodeRecursion::Continue);
            };
            for task in 0..stage.task_count() {
                let children = union
                    .children_in_task(task)
                    .iter()
                    .map(|(child, ctx)| format!("c{child}({}/{})", ctx.task_index, ctx.task_count))
                    .collect::<Vec<_>>()
                    .join(", ");
                tasks.push(format!("t{task}: {children}"));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;

        assert_snapshot!(tasks.join("\n"), @"
        t0: c0(0/1), c1(2/3)
        t1: c1(0/3)
        t2: c1(1/3)
        ");
        Ok(())
    }

    async fn exact_same_data(
        task_ctx: Arc<TaskContext>,
        one: Arc<dyn ExecutionPlan>,
        other: Arc<dyn ExecutionPlan>,
    ) -> Result<(), Box<dyn Error>> {
        let batches = pretty_format_batches(
            &execute_stream(one, task_ctx.clone())?
                .try_collect::<Vec<_>>()
                .await?,
        )?;

        let batches_distributed = pretty_format_batches(
            &execute_stream(other, task_ctx)?
                .try_collect::<Vec<_>>()
                .await?,
        )?;

        // Verify that both plans produce the same results
        assert_eq!(batches.to_string(), batches_distributed.to_string());
        Ok(())
    }
}
