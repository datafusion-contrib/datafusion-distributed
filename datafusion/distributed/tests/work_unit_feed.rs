#[cfg(all(feature = "integration", test))]
mod tests {
    use datafusion::arrow::array::{AsArray, StringArray};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::error::DataFusionError;
    use datafusion::execution::SessionState;
    use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
    use datafusion::physical_plan::execute_stream;
    use datafusion_distributed::test_utils::localhost::start_localhost_context;
    use datafusion_distributed::test_utils::metrics::node_metrics;
    use datafusion_distributed::test_utils::test_work_unit_feed::{
        RowGeneratorExec, TestWorkUnitFeedExecCodec, TestWorkUnitFeedFunction,
        row_generator_desired_task_count_handler, row_generator_scale_up_leaf_node_handler,
    };
    use datafusion_distributed::{
        DistributedExec, DistributedExt, WorkerQueryContext, assert_snapshot, display_plan_ascii,
    };
    use futures::TryStreamExt;
    use std::sync::Arc;
    use std::time::{Duration, Instant};
    use tokio::time::timeout;

    #[tokio::test]
    async fn single_task_no_distribution() -> Result<(), Box<dyn std::error::Error>> {
        let (plan, results) = run_query(
            r#"
            SELECT * FROM test_work_unit('source', 1, 'rows(1),rows(1)', 'rows(2)')
            ORDER BY task, partition, letter
        "#,
        )
        .await?;

        assert_snapshot!(plan + &results,
            @r"
        SortPreservingMergeExec: [task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST]
          SortExec: expr=[task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST], preserve_partitioning=[true]
            RowGeneratorExec: tag=source, tasks=1, partition_ops=[[rows(1), rows(1)], [rows(2)]]
        +--------+------+-----------+--------+
        | tag    | task | partition | letter |
        +--------+------+-----------+--------+
        | source | 0    | 0         | a      |
        | source | 0    | 0         | a      |
        | source | 0    | 1         | a      |
        | source | 0    | 1         | b      |
        +--------+------+-----------+--------+
        ",
        );
        Ok(())
    }

    #[tokio::test]
    async fn two_tasks() -> Result<(), Box<dyn std::error::Error>> {
        let (plan, results) = run_query(
            r#"
            SELECT * FROM test_work_unit('source', 2, 'rows(1),rows(1)', 'rows(2)', 'rows(1)', 'rows(2),rows(1)')
            ORDER BY task, partition, letter
        "#,
        )
        .await?;

        assert_snapshot!(plan + &results,
            @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST]
        │   [Stage 1] => NetworkCoalesceExec: output_partitions=4, input_tasks=2
        └──────────────────────────────────────────────────
          ┌───── Stage 1 ── tasks=2, partitions=4
          │ SortExec: expr=[task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST], preserve_partitioning=[true]
          │   RowGeneratorExec: tag=source, tasks=2, partition_ops=[[rows(1), rows(1)], [rows(2)], [rows(1)], [rows(2), rows(1)]]
          └──────────────────────────────────────────────────
        +--------+------+-----------+--------+
        | tag    | task | partition | letter |
        +--------+------+-----------+--------+
        | source | 0    | 0         | a      |
        | source | 0    | 0         | a      |
        | source | 0    | 1         | a      |
        | source | 0    | 1         | b      |
        | source | 1    | 0         | a      |
        | source | 1    | 1         | a      |
        | source | 1    | 1         | a      |
        | source | 1    | 1         | b      |
        +--------+------+-----------+--------+
        ",
        );
        Ok(())
    }

    /// Tests that empty work unit feeds (no work units) produce no rows for that partition,
    /// while other partitions still work correctly through the distributed path.
    #[tokio::test]
    async fn empty_work_unit_feeds() -> Result<(), Box<dyn std::error::Error>> {
        let (plan, results) = run_query(
            r#"
            SELECT * FROM test_work_unit('source', 2, 'rows(3)', '', '', 'rows(1)')
            ORDER BY task, partition, letter
        "#,
        )
        .await?;

        assert_snapshot!(plan + &results,
            @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST]
        │   [Stage 1] => NetworkCoalesceExec: output_partitions=4, input_tasks=2
        └──────────────────────────────────────────────────
          ┌───── Stage 1 ── tasks=2, partitions=4
          │ SortExec: expr=[task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST], preserve_partitioning=[true]
          │   RowGeneratorExec: tag=source, tasks=2, partition_ops=[[rows(3)], [], [], [rows(1)]]
          └──────────────────────────────────────────────────
        +--------+------+-----------+--------+
        | tag    | task | partition | letter |
        +--------+------+-----------+--------+
        | source | 0    | 0         | a      |
        | source | 0    | 0         | b      |
        | source | 0    | 0         | c      |
        | source | 1    | 1         | a      |
        +--------+------+-----------+--------+
        ",
        );
        Ok(())
    }

    /// Tests distribution across three tasks.
    #[tokio::test]
    async fn three_tasks() -> Result<(), Box<dyn std::error::Error>> {
        let (plan, results) = run_query(
            r#"
            SELECT * FROM test_work_unit('source', 3, 'rows(2)', 'rows(1)', 'rows(3)', 'rows(1)', 'rows(2)', 'rows(1)')
            ORDER BY task, partition, letter
        "#,
        )
        .await?;

        assert_snapshot!(plan + &results,
            @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST]
        │   [Stage 1] => NetworkCoalesceExec: output_partitions=6, input_tasks=3
        └──────────────────────────────────────────────────
          ┌───── Stage 1 ── tasks=3, partitions=6
          │ SortExec: expr=[task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST], preserve_partitioning=[true]
          │   RowGeneratorExec: tag=source, tasks=3, partition_ops=[[rows(2)], [rows(1)], [rows(3)], [rows(1)], [rows(2)], [rows(1)]]
          └──────────────────────────────────────────────────
        +--------+------+-----------+--------+
        | tag    | task | partition | letter |
        +--------+------+-----------+--------+
        | source | 0    | 0         | a      |
        | source | 0    | 0         | b      |
        | source | 0    | 1         | a      |
        | source | 1    | 0         | a      |
        | source | 1    | 0         | b      |
        | source | 1    | 0         | c      |
        | source | 1    | 1         | a      |
        | source | 2    | 0         | a      |
        | source | 2    | 0         | b      |
        | source | 2    | 1         | a      |
        +--------+------+-----------+--------+
        ",
        );
        Ok(())
    }

    /// Tests a UNION ALL of two work unit feed sources — each produces an independent
    /// WorkUnitFeedExec node, and both must receive their feeds correctly in the same stage.
    #[tokio::test]
    async fn union_of_two_feeds() -> Result<(), Box<dyn std::error::Error>> {
        let (plan, results) = run_query(
            r#"
            SELECT * FROM test_work_unit('left', 2, 'rows(2)', 'rows(1)', 'rows(3)', 'rows(1)')
            UNION ALL
            SELECT * FROM test_work_unit('right', 2, 'rows(1)', 'rows(2)', 'rows(1)', 'rows(1)')
            ORDER BY tag, task, partition, letter
        "#,
        )
        .await?;

        assert_snapshot!(plan + &results,
            @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [tag@0 ASC NULLS LAST, task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST]
        │   [Stage 1] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
        └──────────────────────────────────────────────────
          ┌───── Stage 1 ── tasks=3, partitions=12
          │ DistributedUnionExec: t0:[c0(0/2)] t1:[c0(1/2)] t2:[c1]
          │   SortExec: expr=[tag@0 ASC NULLS LAST, task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST], preserve_partitioning=[true]
          │     RowGeneratorExec: tag=left, tasks=2, partition_ops=[[rows(2)], [rows(1)], [rows(3)], [rows(1)]]
          │   SortExec: expr=[tag@0 ASC NULLS LAST, task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST], preserve_partitioning=[true]
          │     RowGeneratorExec: tag=right, tasks=2, partition_ops=[[rows(1)], [rows(2)], [rows(1)], [rows(1)]]
          └──────────────────────────────────────────────────
        +-------+------+-----------+--------+
        | tag   | task | partition | letter |
        +-------+------+-----------+--------+
        | left  | 0    | 0         | a      |
        | left  | 0    | 0         | b      |
        | left  | 0    | 1         | a      |
        | left  | 1    | 0         | a      |
        | left  | 1    | 0         | b      |
        | left  | 1    | 0         | c      |
        | left  | 1    | 1         | a      |
        | right | 0    | 0         | a      |
        | right | 0    | 1         | a      |
        | right | 0    | 1         | b      |
        | right | 0    | 2         | a      |
        | right | 0    | 3         | a      |
        +-------+------+-----------+--------+
        ",
        );
        Ok(())
    }

    /// Tests aggregation over a work unit feed source — verifies that standard DataFusion
    /// operators correctly process rows produced from distributed work unit feeds.
    #[tokio::test]
    async fn aggregation_over_feed() -> Result<(), Box<dyn std::error::Error>> {
        let (plan, results) = run_query(
            r#"
            SELECT COUNT(*) as cnt, letter
            FROM test_work_unit('source', 2, 'rows(3)', 'rows(2)', 'rows(1)', 'rows(4)')
            GROUP BY letter
            ORDER BY letter
        "#,
        )
        .await?;

        assert_snapshot!(plan + &results,
            @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [letter@1 ASC NULLS LAST]
        │   [Stage 2] => NetworkCoalesceExec: output_partitions=6, input_tasks=2
        └──────────────────────────────────────────────────
          ┌───── Stage 2 ── tasks=2, partitions=3
          │ ProjectionExec: expr=[count(Int64(1))@1 as cnt, letter@0 as letter]
          │   SortExec: expr=[letter@0 ASC NULLS LAST], preserve_partitioning=[true]
          │     AggregateExec: mode=FinalPartitioned, gby=[letter@0 as letter], aggr=[count(Int64(1))]
          │       [Stage 1] => NetworkShuffleExec: output_partitions=3, input_tasks=2
          └──────────────────────────────────────────────────
            ┌───── Stage 1 ── tasks=2, partitions=6
            │ RepartitionExec: partitioning=Hash([letter@0], 6), input_partitions=2
            │   AggregateExec: mode=Partial, gby=[letter@0 as letter], aggr=[count(Int64(1))]
            │     RowGeneratorExec: tag=source, tasks=2, partition_ops=[[rows(3)], [rows(2)], [rows(1)], [rows(4)]]
            └──────────────────────────────────────────────────
        +-----+--------+
        | cnt | letter |
        +-----+--------+
        | 4   | a      |
        | 3   | b      |
        | 2   | c      |
        | 1   | d      |
        +-----+--------+
        ",
        );
        Ok(())
    }

    /// Tests a JOIN between two work unit feed sources — each side has its own
    /// WorkUnitFeedExec in a separate stage and feeds must be delivered independently to both.
    #[tokio::test]
    async fn join_of_two_feeds() -> Result<(), Box<dyn std::error::Error>> {
        let (plan, results) = run_query(
            r#"
            SET datafusion.optimizer.hash_join_single_partition_threshold = 0;
            SET datafusion.optimizer.hash_join_single_partition_threshold_rows = 0;
            SELECT a.task as a_task, a.letter as a_letter, b.task as b_task, b.letter as b_letter
            FROM test_work_unit('orders', 2, 'rows(2)', 'rows(1)', 'rows(1)', 'rows(2)') a
            INNER JOIN test_work_unit('customers', 2, 'rows(1)', 'rows(1)', 'rows(2)', 'rows(1)') b
            ON a.letter = b.letter
            ORDER BY a_task, a_letter, b_task, b_letter
        "#,
        )
        .await?;

        assert_snapshot!(plan + &results,
            @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [a_task@0 ASC NULLS LAST, a_letter@1 ASC NULLS LAST, b_task@2 ASC NULLS LAST, b_letter@3 ASC NULLS LAST]
        │   [Stage 3] => NetworkCoalesceExec: output_partitions=6, input_tasks=2
        └──────────────────────────────────────────────────
          ┌───── Stage 3 ── tasks=2, partitions=3
          │ ProjectionExec: expr=[task@2 as a_task, letter@3 as a_letter, task@0 as b_task, letter@1 as b_letter]
          │   SortExec: expr=[task@2 ASC NULLS LAST, letter@3 ASC NULLS LAST, task@0 ASC NULLS LAST], preserve_partitioning=[true]
          │     HashJoinExec: mode=Partitioned, join_type=Inner, on=[(letter@1, letter@1)]
          │       [Stage 1] => NetworkShuffleExec: output_partitions=3, input_tasks=2
          │       [Stage 2] => NetworkShuffleExec: output_partitions=3, input_tasks=2
          └──────────────────────────────────────────────────
            ┌───── Stage 1 ── tasks=2, partitions=6
            │ RepartitionExec: partitioning=Hash([letter@1], 6), input_partitions=2
            │   RowGeneratorExec: tag=customers, tasks=2, partition_ops=[[rows(1)], [rows(1)], [rows(2)], [rows(1)]]
            └──────────────────────────────────────────────────
            ┌───── Stage 2 ── tasks=2, partitions=6
            │ RepartitionExec: partitioning=Hash([letter@1], 6), input_partitions=2
            │   RowGeneratorExec: tag=orders, tasks=2, partition_ops=[[rows(2)], [rows(1)], [rows(1)], [rows(2)]]
            └──────────────────────────────────────────────────
        +--------+----------+--------+----------+
        | a_task | a_letter | b_task | b_letter |
        +--------+----------+--------+----------+
        | 0      | a        | 0      | a        |
        | 0      | a        | 0      | a        |
        | 0      | a        | 0      | a        |
        | 0      | a        | 0      | a        |
        | 0      | a        | 1      | a        |
        | 0      | a        | 1      | a        |
        | 0      | a        | 1      | a        |
        | 0      | a        | 1      | a        |
        | 0      | b        | 1      | b        |
        | 1      | a        | 0      | a        |
        | 1      | a        | 0      | a        |
        | 1      | a        | 0      | a        |
        | 1      | a        | 0      | a        |
        | 1      | a        | 1      | a        |
        | 1      | a        | 1      | a        |
        | 1      | a        | 1      | a        |
        | 1      | a        | 1      | a        |
        | 1      | b        | 1      | b        |
        +--------+----------+--------+----------+
        ",
        );
        Ok(())
    }

    /// UNION ALL of three feed sources — the ChildrenIsolatorUnionExec must map
    /// three children across tasks, each with its own WorkUnitFeedExec.
    #[tokio::test]
    async fn triple_union() -> Result<(), Box<dyn std::error::Error>> {
        let (plan, results) = run_query(
            r#"
            SELECT * FROM test_work_unit('x', 2, 'rows(2)', 'rows(1)')
            UNION ALL
            SELECT * FROM test_work_unit('y', 2, 'rows(1)', 'rows(3)')
            UNION ALL
            SELECT * FROM test_work_unit('z', 2, 'rows(1)', 'rows(1)')
            ORDER BY tag, task, partition, letter
        "#,
        )
        .await?;

        assert_snapshot!(plan + &results, @r"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [tag@0 ASC NULLS LAST, task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST]
        │   [Stage 1] => NetworkCoalesceExec: output_partitions=6, input_tasks=3
        └──────────────────────────────────────────────────
          ┌───── Stage 1 ── tasks=3, partitions=6
          │ DistributedUnionExec: t0:[c0] t1:[c1] t2:[c2]
          │   SortExec: expr=[tag@0 ASC NULLS LAST, task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST], preserve_partitioning=[true]
          │     RowGeneratorExec: tag=x, tasks=2, partition_ops=[[rows(2)], [rows(1)]]
          │   SortExec: expr=[tag@0 ASC NULLS LAST, task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST], preserve_partitioning=[true]
          │     RowGeneratorExec: tag=y, tasks=2, partition_ops=[[rows(1)], [rows(3)]]
          │   SortExec: expr=[tag@0 ASC NULLS LAST, task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST], preserve_partitioning=[true]
          │     RowGeneratorExec: tag=z, tasks=2, partition_ops=[[rows(1)], [rows(1)]]
          └──────────────────────────────────────────────────
        +-----+------+-----------+--------+
        | tag | task | partition | letter |
        +-----+------+-----------+--------+
        | x   | 0    | 0         | a      |
        | x   | 0    | 0         | b      |
        | x   | 0    | 1         | a      |
        | y   | 0    | 0         | a      |
        | y   | 0    | 1         | a      |
        | y   | 0    | 1         | b      |
        | y   | 0    | 1         | c      |
        | z   | 0    | 0         | a      |
        | z   | 0    | 1         | a      |
        +-----+------+-----------+--------+
        ");
        Ok(())
    }

    /// Two `UNION ALL`s nested under an outer `UNION ALL`. A `LIMIT` on each inner
    /// subquery prevents the logical optimizer from flattening them, so the physical
    /// plan ends up with `DistributedUnionExec` stages whose inputs are themselves
    /// `DistributedUnionExec` stages — each leaf still backed by an independent feed.
    #[tokio::test]
    async fn nested_unions_of_feeds() -> Result<(), Box<dyn std::error::Error>> {
        let (plan, results) = run_query(
            r#"
            SELECT * FROM (
                SELECT * FROM test_work_unit('a', 2, 'rows(2)', 'rows(1)', 'rows(1)', 'rows(2)')
                UNION ALL
                SELECT * FROM test_work_unit('b', 2, 'rows(1)', 'rows(2)', 'rows(2)', 'rows(1)')
                LIMIT 1000000
            )
            UNION ALL
            SELECT * FROM (
                SELECT * FROM test_work_unit('c', 2, 'rows(3)', 'rows(1)', 'rows(1)', 'rows(2)')
                UNION ALL
                SELECT * FROM test_work_unit('d', 2, 'rows(1)', 'rows(1)', 'rows(2)', 'rows(1)')
                LIMIT 1000000
            )
            ORDER BY tag, task, partition, letter
        "#,
        )
        .await?;

        assert_snapshot!(plan + &results, @"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [tag@0 ASC NULLS LAST, task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST]
        │   [Stage 7] => NetworkCoalesceExec: output_partitions=2, input_tasks=2
        └──────────────────────────────────────────────────
          ┌───── Stage 7 ── tasks=2, partitions=2
          │ DistributedUnionExec: t0:[c0] t1:[c1]
          │   SortExec: expr=[tag@0 ASC NULLS LAST, task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST], preserve_partitioning=[false]
          │     CoalescePartitionsExec: fetch=1000000
          │       [Stage 3] => NetworkCoalesceExec: output_partitions=2, input_tasks=2
          │   SortExec: expr=[tag@0 ASC NULLS LAST, task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST], preserve_partitioning=[false]
          │     CoalescePartitionsExec: fetch=1000000
          │       [Stage 6] => NetworkCoalesceExec: output_partitions=2, input_tasks=2
          └──────────────────────────────────────────────────
            ┌───── Stage 3 ── tasks=2, partitions=2
            │ LocalLimitExec: fetch=1000000
            │   DistributedUnionExec: t0:[c0] t1:[c1]
            │     CoalescePartitionsExec: fetch=1000000
            │       [Stage 1] => NetworkCoalesceExec: output_partitions=4, input_tasks=2
            │     CoalescePartitionsExec: fetch=1000000
            │       [Stage 2] => NetworkCoalesceExec: output_partitions=4, input_tasks=2
            └──────────────────────────────────────────────────
              ┌───── Stage 1 ── tasks=2, partitions=4
              │ LocalLimitExec: fetch=1000000
              │   RowGeneratorExec: tag=a, tasks=2, partition_ops=[[rows(2)], [rows(1)], [rows(1)], [rows(2)]]
              └──────────────────────────────────────────────────
              ┌───── Stage 2 ── tasks=2, partitions=4
              │ LocalLimitExec: fetch=1000000
              │   RowGeneratorExec: tag=b, tasks=2, partition_ops=[[rows(1)], [rows(2)], [rows(2)], [rows(1)]]
              └──────────────────────────────────────────────────
            ┌───── Stage 6 ── tasks=2, partitions=2
            │ LocalLimitExec: fetch=1000000
            │   DistributedUnionExec: t0:[c0] t1:[c1]
            │     CoalescePartitionsExec: fetch=1000000
            │       [Stage 4] => NetworkCoalesceExec: output_partitions=4, input_tasks=2
            │     CoalescePartitionsExec: fetch=1000000
            │       [Stage 5] => NetworkCoalesceExec: output_partitions=4, input_tasks=2
            └──────────────────────────────────────────────────
              ┌───── Stage 4 ── tasks=2, partitions=4
              │ LocalLimitExec: fetch=1000000
              │   RowGeneratorExec: tag=c, tasks=2, partition_ops=[[rows(3)], [rows(1)], [rows(1)], [rows(2)]]
              └──────────────────────────────────────────────────
              ┌───── Stage 5 ── tasks=2, partitions=4
              │ LocalLimitExec: fetch=1000000
              │   RowGeneratorExec: tag=d, tasks=2, partition_ops=[[rows(1)], [rows(1)], [rows(2)], [rows(1)]]
              └──────────────────────────────────────────────────
        +-----+------+-----------+--------+
        | tag | task | partition | letter |
        +-----+------+-----------+--------+
        | a   | 0    | 0         | a      |
        | a   | 0    | 0         | b      |
        | a   | 0    | 1         | a      |
        | a   | 1    | 0         | a      |
        | a   | 1    | 1         | a      |
        | a   | 1    | 1         | b      |
        | b   | 0    | 0         | a      |
        | b   | 0    | 1         | a      |
        | b   | 0    | 1         | b      |
        | b   | 1    | 0         | a      |
        | b   | 1    | 0         | b      |
        | b   | 1    | 1         | a      |
        | c   | 0    | 0         | a      |
        | c   | 0    | 0         | b      |
        | c   | 0    | 0         | c      |
        | c   | 0    | 1         | a      |
        | c   | 1    | 0         | a      |
        | c   | 1    | 1         | a      |
        | c   | 1    | 1         | b      |
        | d   | 0    | 0         | a      |
        | d   | 0    | 1         | a      |
        | d   | 1    | 0         | a      |
        | d   | 1    | 0         | b      |
        | d   | 1    | 1         | a      |
        +-----+------+-----------+--------+
        ");
        Ok(())
    }

    /// UNION ALL mixing a work unit feed source with a plain VALUES subquery.
    /// Only one child of the ChildrenIsolatorUnionExec has a WorkUnitFeedExec.
    #[tokio::test]
    async fn union_feed_with_non_feed() -> Result<(), Box<dyn std::error::Error>> {
        let (plan, results) = run_query(
            r#"
            SELECT * FROM test_work_unit('feed', 2, 'rows(2)', 'rows(1)', 'rows(1)', 'rows(2)')
            UNION ALL
            SELECT 'static' as tag, 0 as task, 0 as partition, 'x' as letter
            ORDER BY tag, task, partition, letter
        "#,
        )
        .await?;

        assert_snapshot!(plan + &results, @r"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [tag@0 ASC NULLS LAST, task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST]
        │   [Stage 1] => NetworkCoalesceExec: output_partitions=6, input_tasks=2
        └──────────────────────────────────────────────────
          ┌───── Stage 1 ── tasks=2, partitions=6
          │ DistributedUnionExec: t0:[c0(0/2), c1] t1:[c0(1/2)]
          │   SortExec: expr=[tag@0 ASC NULLS LAST, task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST], preserve_partitioning=[true]
          │     RowGeneratorExec: tag=feed, tasks=2, partition_ops=[[rows(2)], [rows(1)], [rows(1)], [rows(2)]]
          │   ProjectionExec: expr=[static as tag, 0 as task, 0 as partition, x as letter]
          │     PlaceholderRowExec
          └──────────────────────────────────────────────────
        +--------+------+-----------+--------+
        | tag    | task | partition | letter |
        +--------+------+-----------+--------+
        | feed   | 0    | 0         | a      |
        | feed   | 0    | 0         | b      |
        | feed   | 0    | 1         | a      |
        | feed   | 1    | 0         | a      |
        | feed   | 1    | 1         | a      |
        | feed   | 1    | 1         | b      |
        | static | 0    | 0         | x      |
        +--------+------+-----------+--------+
        ");
        Ok(())
    }

    /// Aggregation over a UNION of two feeds — combines CIU + multiple WorkUnitFeedExec
    /// nodes + aggregation, stressing the full pipeline.
    #[tokio::test]
    async fn aggregation_over_union_of_feeds() -> Result<(), Box<dyn std::error::Error>> {
        let (plan, results) = run_query(
            r#"
            SELECT tag, letter, COUNT(*) as cnt
            FROM (
                SELECT * FROM test_work_unit('left', 2, 'rows(3)', 'rows(2)', 'rows(1)', 'rows(2)')
                UNION ALL
                SELECT * FROM test_work_unit('right', 2, 'rows(2)', 'rows(1)', 'rows(1)', 'rows(3)')
            )
            GROUP BY tag, letter
            ORDER BY tag, letter
        "#,
        )
        .await?;

        assert_snapshot!(plan + &results, @r"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [tag@0 ASC NULLS LAST, letter@1 ASC NULLS LAST]
        │   [Stage 2] => NetworkCoalesceExec: output_partitions=9, input_tasks=3
        └──────────────────────────────────────────────────
          ┌───── Stage 2 ── tasks=3, partitions=3
          │ ProjectionExec: expr=[tag@0 as tag, letter@1 as letter, count(Int64(1))@2 as cnt]
          │   SortExec: expr=[tag@0 ASC NULLS LAST, letter@1 ASC NULLS LAST], preserve_partitioning=[true]
          │     AggregateExec: mode=FinalPartitioned, gby=[tag@0 as tag, letter@1 as letter], aggr=[count(Int64(1))]
          │       [Stage 1] => NetworkShuffleExec: output_partitions=3, input_tasks=3
          └──────────────────────────────────────────────────
            ┌───── Stage 1 ── tasks=3, partitions=9
            │ RepartitionExec: partitioning=Hash([tag@0, letter@1], 9), input_partitions=4
            │   AggregateExec: mode=Partial, gby=[tag@0 as tag, letter@1 as letter], aggr=[count(Int64(1))]
            │     DistributedUnionExec: t0:[c0(0/2)] t1:[c0(1/2)] t2:[c1]
            │       RowGeneratorExec: tag=left, tasks=2, partition_ops=[[rows(3)], [rows(2)], [rows(1)], [rows(2)]]
            │       RowGeneratorExec: tag=right, tasks=2, partition_ops=[[rows(2)], [rows(1)], [rows(1)], [rows(3)]]
            └──────────────────────────────────────────────────
        +-------+--------+-----+
        | tag   | letter | cnt |
        +-------+--------+-----+
        | left  | a      | 4   |
        | left  | b      | 3   |
        | left  | c      | 1   |
        | right | a      | 4   |
        | right | b      | 2   |
        | right | c      | 1   |
        +-------+--------+-----+
        ");
        Ok(())
    }

    /// JOIN where one side is a feed and the other is an aggregation over a different feed.
    /// Tests that feeds work correctly when placed at different depths in the plan tree.
    #[tokio::test]
    async fn join_feed_with_aggregated_feed() -> Result<(), Box<dyn std::error::Error>> {
        let (plan, results) = run_query(
            r#"
            SET datafusion.optimizer.hash_join_single_partition_threshold = 0;
            SET datafusion.optimizer.hash_join_single_partition_threshold_rows = 0;
            SELECT a.tag as a_tag, a.letter, b.cnt
            FROM test_work_unit('detail', 2, 'rows(2)', 'rows(1)', 'rows(1)', 'rows(2)') a
            INNER JOIN (
                SELECT letter, COUNT(*) as cnt
                FROM test_work_unit('summary', 2, 'rows(3)', 'rows(2)', 'rows(1)', 'rows(4)')
                GROUP BY letter
            ) b ON a.letter = b.letter
            ORDER BY a_tag, a.letter, b.cnt
        "#,
        )
        .await?;

        assert_snapshot!(plan + &results, @r"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [a_tag@0 ASC NULLS LAST, letter@1 ASC NULLS LAST, cnt@2 ASC NULLS LAST]
        │   [Stage 3] => NetworkCoalesceExec: output_partitions=6, input_tasks=2
        └──────────────────────────────────────────────────
          ┌───── Stage 3 ── tasks=2, partitions=3
          │ SortExec: expr=[a_tag@0 ASC NULLS LAST, letter@1 ASC NULLS LAST, cnt@2 ASC NULLS LAST], preserve_partitioning=[true]
          │   ProjectionExec: expr=[tag@0 as a_tag, letter@1 as letter, cnt@2 as cnt]
          │     HashJoinExec: mode=Partitioned, join_type=Inner, on=[(letter@1, letter@0)], projection=[tag@0, letter@1, cnt@3]
          │       [Stage 1] => NetworkShuffleExec: output_partitions=3, input_tasks=2
          │       ProjectionExec: expr=[letter@0 as letter, count(Int64(1))@1 as cnt]
          │         AggregateExec: mode=FinalPartitioned, gby=[letter@0 as letter], aggr=[count(Int64(1))]
          │           [Stage 2] => NetworkShuffleExec: output_partitions=3, input_tasks=2
          └──────────────────────────────────────────────────
            ┌───── Stage 1 ── tasks=2, partitions=6
            │ RepartitionExec: partitioning=Hash([letter@1], 6), input_partitions=2
            │   RowGeneratorExec: tag=detail, tasks=2, partition_ops=[[rows(2)], [rows(1)], [rows(1)], [rows(2)]]
            └──────────────────────────────────────────────────
            ┌───── Stage 2 ── tasks=2, partitions=6
            │ RepartitionExec: partitioning=Hash([letter@0], 6), input_partitions=2
            │   AggregateExec: mode=Partial, gby=[letter@0 as letter], aggr=[count(Int64(1))]
            │     RowGeneratorExec: tag=summary, tasks=2, partition_ops=[[rows(3)], [rows(2)], [rows(1)], [rows(4)]]
            └──────────────────────────────────────────────────
        +--------+--------+-----+
        | a_tag  | letter | cnt |
        +--------+--------+-----+
        | detail | a      | 4   |
        | detail | a      | 4   |
        | detail | a      | 4   |
        | detail | a      | 4   |
        | detail | b      | 3   |
        | detail | b      | 3   |
        +--------+--------+-----+
        ");
        Ok(())
    }

    #[tokio::test]
    async fn broadcast_join_over_feeds() -> Result<(), Box<dyn std::error::Error>> {
        let (plan, results) = run_query(
            r#"
            SET distributed.broadcast_joins=true;
            SELECT
                a.tag as a_tag, a.task as a_task, a.partition as a_partition, a.letter,
                b.tag as b_tag, b.task as b_task, b.partition as b_partition
            FROM test_work_unit('probe', 2, 'rows(3)', 'rows(1)', 'rows(2)', 'rows(1)') a
            INNER JOIN test_work_unit('build', 2, 'rows(1)', 'rows(2)', 'rows(1)', 'rows(3)') b
            ON a.letter = b.letter
            ORDER BY a_task, a_partition, a.letter, b_task, b_partition
        "#,
        )
        .await?;

        assert_snapshot!(plan + &results, @r"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [a_task@1 ASC NULLS LAST, a_partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST, b_task@5 ASC NULLS LAST, b_partition@6 ASC NULLS LAST]
        │   [Stage 2] => NetworkCoalesceExec: output_partitions=4, input_tasks=2
        └──────────────────────────────────────────────────
          ┌───── Stage 2 ── tasks=2, partitions=4
          │ SortExec: expr=[a_task@1 ASC NULLS LAST, a_partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST, b_task@5 ASC NULLS LAST, b_partition@6 ASC NULLS LAST], preserve_partitioning=[true]
          │   ProjectionExec: expr=[tag@0 as a_tag, task@1 as a_task, partition@2 as a_partition, letter@3 as letter, tag@4 as b_tag, task@5 as b_task, partition@6 as b_partition]
          │     HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(letter@3, letter@3)], projection=[tag@0, task@1, partition@2, letter@3, tag@4, task@5, partition@6]
          │       CoalescePartitionsExec
          │         [Stage 1] => NetworkBroadcastExec: partitions_per_consumer=2, stage_partitions=4, input_tasks=2
          │       RowGeneratorExec: tag=build, tasks=2, partition_ops=[[rows(1)], [rows(2)], [rows(1)], [rows(3)]]
          └──────────────────────────────────────────────────
            ┌───── Stage 1 ── tasks=2, partitions=8
            │ BroadcastExec: input_partitions=2, consumer_tasks=2, output_partitions=4
            │   RowGeneratorExec: tag=probe, tasks=2, partition_ops=[[rows(3)], [rows(1)], [rows(2)], [rows(1)]]
            └──────────────────────────────────────────────────
        +-------+--------+-------------+--------+-------+--------+-------------+
        | a_tag | a_task | a_partition | letter | b_tag | b_task | b_partition |
        +-------+--------+-------------+--------+-------+--------+-------------+
        | probe | 0      | 0           | a      | build | 0      | 0           |
        | probe | 0      | 0           | a      | build | 0      | 1           |
        | probe | 0      | 0           | a      | build | 1      | 0           |
        | probe | 0      | 0           | a      | build | 1      | 1           |
        | probe | 0      | 0           | b      | build | 0      | 1           |
        | probe | 0      | 0           | b      | build | 1      | 1           |
        | probe | 0      | 0           | c      | build | 1      | 1           |
        | probe | 0      | 1           | a      | build | 0      | 0           |
        | probe | 0      | 1           | a      | build | 0      | 1           |
        | probe | 0      | 1           | a      | build | 1      | 0           |
        | probe | 0      | 1           | a      | build | 1      | 1           |
        | probe | 1      | 0           | a      | build | 0      | 0           |
        | probe | 1      | 0           | a      | build | 0      | 1           |
        | probe | 1      | 0           | a      | build | 1      | 0           |
        | probe | 1      | 0           | a      | build | 1      | 1           |
        | probe | 1      | 0           | b      | build | 0      | 1           |
        | probe | 1      | 0           | b      | build | 1      | 1           |
        | probe | 1      | 1           | a      | build | 0      | 0           |
        | probe | 1      | 1           | a      | build | 0      | 1           |
        | probe | 1      | 1           | a      | build | 1      | 0           |
        | probe | 1      | 1           | a      | build | 1      | 1           |
        +-------+--------+-------------+--------+-------+--------+-------------+
        ");
        Ok(())
    }

    /// `wait()` ops in a feed must actually delay the producing stream.
    /// Verifies the [`crate::test_utils::test_work_unit_feed::WorkUnitOp::Wait`]
    /// op is wired into the producer's stream.
    #[tokio::test]
    async fn wait_op_delays_query() -> Result<(), Box<dyn std::error::Error>> {
        let start = Instant::now();
        let (_, results) =
            run_query(r#"SELECT * FROM test_work_unit('a', 1, 'rows(1), wait(800), rows(1)')"#)
                .await?;
        let elapsed = start.elapsed();
        assert!(
            elapsed >= Duration::from_millis(800),
            "expected query to take at least 800ms (the wait), but took {elapsed:?}"
        );
        // Sanity check that both rows came through after the wait.
        let data_rows = results.lines().filter(|l| l.starts_with("| a ")).count();
        assert_eq!(
            data_rows, 2,
            "expected 2 rows from feed 'a', got:\n{results}"
        );
        Ok(())
    }

    /// An `err()` op in the feed must surface as a query-level error.
    /// This exercises error propagation from a coordinator-side
    /// [`WorkUnitFeedProvider`] through the local + remote feed pipeline up
    /// to the user calling `try_collect` on the result stream.
    #[tokio::test]
    async fn err_op_in_single_task_propagates() -> Result<(), Box<dyn std::error::Error>> {
        let res =
            run_query(r#"SELECT * FROM test_work_unit('a', 1, 'rows(1), err(boom_single)')"#).await;
        let err = res.expect_err("query should have failed");
        let msg = err.to_string();
        assert!(
            msg.contains("boom_single"),
            "expected error to mention 'boom_single', got: {msg}"
        );
        Ok(())
    }

    /// Same as [`err_op_in_single_task_propagates`] but with two tasks, so the
    /// erroring feed actually goes through the coordinator → worker gRPC path.
    #[tokio::test]
    async fn err_op_in_distributed_feed_propagates() -> Result<(), Box<dyn std::error::Error>> {
        let query = r#"
            SELECT * FROM test_work_unit('a', 2, 'wait(30000), rows(1)', 'rows(1), err(boom_distributed)')
        "#;
        // Expect the query to fail fast rather than waitinng for the unrelated 30s feed.
        let res = timeout(Duration::from_secs(5), run_query(query))
            .await
            .expect("feed error waited for an unrelated pending feed");
        let err = res.expect_err("distributed query should have failed");
        let msg = err.to_string();
        assert!(
            msg.contains("boom_distributed"),
            "expected error to mention 'boom_distributed', got: {msg}"
        );
        Ok(())
    }

    /// An `err()` op in one of two independent feeds in the same query must still
    /// surface. The other feed is otherwise valid — we want to make sure the
    /// failing feed taints the whole query rather than the result silently
    /// missing the rows from the failing side.
    #[tokio::test]
    async fn err_in_one_of_two_feeds_propagates() -> Result<(), Box<dyn std::error::Error>> {
        let res = run_query(
            r#"
            SELECT * FROM test_work_unit('left', 2, 'rows(1)', 'rows(1)', 'rows(1)', 'rows(1)')
            UNION ALL
            SELECT * FROM test_work_unit('right', 2, 'rows(1)', 'err(boom_union)', 'rows(1)', 'rows(1)')
            "#,
        )
        .await;
        let err = res.expect_err("query should have failed because of the right feed");
        let msg = err.to_string();
        assert!(
            msg.contains("boom_union"),
            "expected error to mention 'boom_union', got: {msg}"
        );
        Ok(())
    }

    /// A `wait()` op in one feed should not stop another, independent feed in the
    /// same query from making progress, and the final result should still be
    /// correct. Acts as a regression guard against the producer side blocking
    /// other feeds while sleeping on a single partition.
    #[tokio::test]
    async fn wait_in_one_feed_does_not_corrupt_other_feed_results()
    -> Result<(), Box<dyn std::error::Error>> {
        let (plan, results) = run_query(
            r#"
            SELECT * FROM test_work_unit('fast', 2, 'rows(1)', 'rows(1)', 'rows(1)', 'rows(1)')
            UNION ALL
            SELECT * FROM test_work_unit('slow', 2, 'wait(500), rows(1)', 'rows(1)', 'rows(1)', 'rows(1)')
            ORDER BY tag, task, partition, letter
            "#,
        )
        .await?;

        assert_snapshot!(plan + &results, @r"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [tag@0 ASC NULLS LAST, task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST]
        │   [Stage 1] => NetworkCoalesceExec: output_partitions=12, input_tasks=3
        └──────────────────────────────────────────────────
          ┌───── Stage 1 ── tasks=3, partitions=12
          │ DistributedUnionExec: t0:[c0(0/2)] t1:[c0(1/2)] t2:[c1]
          │   SortExec: expr=[tag@0 ASC NULLS LAST, task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST], preserve_partitioning=[true]
          │     RowGeneratorExec: tag=fast, tasks=2, partition_ops=[[rows(1)], [rows(1)], [rows(1)], [rows(1)]]
          │   SortExec: expr=[tag@0 ASC NULLS LAST, task@1 ASC NULLS LAST, partition@2 ASC NULLS LAST, letter@3 ASC NULLS LAST], preserve_partitioning=[true]
          │     RowGeneratorExec: tag=slow, tasks=2, partition_ops=[[wait(500), rows(1)], [rows(1)], [rows(1)], [rows(1)]]
          └──────────────────────────────────────────────────
        +------+------+-----------+--------+
        | tag  | task | partition | letter |
        +------+------+-----------+--------+
        | fast | 0    | 0         | a      |
        | fast | 0    | 1         | a      |
        | fast | 1    | 0         | a      |
        | fast | 1    | 1         | a      |
        | slow | 0    | 0         | a      |
        | slow | 0    | 1         | a      |
        | slow | 0    | 2         | a      |
        | slow | 0    | 3         | a      |
        +------+------+-----------+--------+
        "
        );
        Ok(())
    }

    #[tokio::test]
    async fn nested_union_budget_exceeds_children_sum() -> Result<(), Box<dyn std::error::Error>> {
        let (plan, results) = run_query(
            r#"
            SET distributed.broadcast_joins = true;
            SELECT b.tag, a.tag
            FROM test_work_unit('big', 4, 'rows(1)', 'rows(1)', 'rows(1)', 'rows(1)') b
            INNER JOIN (
                SELECT * FROM test_work_unit('small_a', 1, 'rows(1)', 'rows(1)', 'rows(1)')
                UNION ALL
                SELECT * FROM test_work_unit('small_b', 1, 'rows(1)', 'rows(1)', 'rows(1)')
            ) a ON a.letter = b.letter
            ORDER BY a.tag, b.tag
            "#,
        )
        .await?;

        assert_snapshot!(plan + &results, @r"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [tag@1 ASC NULLS LAST, tag@0 ASC NULLS LAST]
        │   [Stage 2] => NetworkCoalesceExec: output_partitions=9, input_tasks=3
        └──────────────────────────────────────────────────
          ┌───── Stage 2 ── tasks=3, partitions=9
          │ SortExec: expr=[tag@1 ASC NULLS LAST, tag@0 ASC NULLS LAST], preserve_partitioning=[true]
          │   HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(letter@1, letter@1)], projection=[tag@0, tag@2]
          │     CoalescePartitionsExec
          │       [Stage 1] => NetworkBroadcastExec: partitions_per_consumer=1, stage_partitions=3, input_tasks=3
          │     DistributedUnionExec: t0:[c0(0/2)] t1:[c0(1/2)] t2:[c1]
          │       RowGeneratorExec: tag=small_a, tasks=1, partition_ops=[[rows(1)], [rows(1)], [rows(1)]]
          │       RowGeneratorExec: tag=small_b, tasks=1, partition_ops=[[rows(1)], [rows(1)], [rows(1)]]
          └──────────────────────────────────────────────────
            ┌───── Stage 1 ── tasks=3, partitions=9
            │ BroadcastExec: input_partitions=1, consumer_tasks=3, output_partitions=3
            │   RowGeneratorExec: tag=big, tasks=4, partition_ops=[[rows(1)], [rows(1)], [rows(1)], [rows(1)]]
            └──────────────────────────────────────────────────
        +-----+---------+
        | tag | tag     |
        +-----+---------+
        | big | small_a |
        | big | small_a |
        | big | small_a |
        | big | small_a |
        | big | small_a |
        | big | small_a |
        | big | small_b |
        | big | small_b |
        | big | small_b |
        | big | small_b |
        | big | small_b |
        | big | small_b |
        | big | small_b |
        | big | small_b |
        | big | small_b |
        +-----+---------+
        ");
        Ok(())
    }

    /// Verifies that a coordinator-side [`WorkUnitFeed`] receives merged dynamic filter updates
    /// produced by a remote worker stage, even when the leaf's codec does not serialize dynamic
    /// filters to workers.
    #[tokio::test]
    async fn work_unit_feed_consumes_remote_dynamic_filter()
    -> Result<(), Box<dyn std::error::Error>> {
        let (mut ctx, _guard, _) = start_localhost_context(3, build_state).await;
        ctx.set_distributed_work_unit_feed(|plan: &RowGeneratorExec| Some(&plan.feed));
        ctx.set_distributed_user_codec(TestWorkUnitFeedExecCodec);
        ctx.set_distributed_desired_task_count_handler(row_generator_desired_task_count_handler);
        ctx.set_distributed_scale_up_leaf_node_handler(row_generator_scale_up_leaf_node_handler);
        ctx.register_udtf("test_work_unit", Arc::new(TestWorkUnitFeedFunction));

        ctx.sql("SET datafusion.optimizer.enable_dynamic_filter_pushdown = true")
            .await?;
        ctx.sql("SET datafusion.optimizer.hash_join_single_partition_threshold = 0")
            .await?;
        ctx.sql("SET datafusion.optimizer.hash_join_single_partition_threshold_rows = 0")
            .await?;

        let plan = ctx
            .sql(
                r#"
                SELECT probe.tag, probe.letter
                FROM test_work_unit('build', 2, 'rows(1)', 'rows(2)') build
                INNER JOIN test_work_unit(
                    'probe',
                    2,
                    'wait_df(2000),rows(5)',
                    'wait_df(2000),rows(5)'
                ) probe
                ON build.letter = probe.letter
                ORDER BY probe.tag, probe.letter
                "#,
            )
            .await?
            .create_physical_plan()
            .await?;
        let plan_display = display_plan_ascii(plan.as_ref(), false);

        let batches = execute_stream(Arc::clone(&plan), ctx.task_ctx())?
            .try_collect::<Vec<_>>()
            .await?;
        let results = pretty_format_batches(&batches)?.to_string();

        let mut observed_filters = vec![];
        plan.apply(|node| {
            if node.downcast_ref::<RowGeneratorExec>().is_some() {
                node.apply_expressions(&mut |expr| {
                    if let Some(dynamic_filter) = expr.downcast_ref::<DynamicFilterPhysicalExpr>() {
                        assert!(dynamic_filter.is_complete());
                        let sample = RecordBatch::try_new(
                            node.schema(),
                            vec![
                                Arc::new(StringArray::from(vec!["probe", "probe", "probe"])),
                                Arc::new(StringArray::from(vec!["a", "b", "c"])),
                            ],
                        )?;
                        let evaluated =
                            dynamic_filter.current()?.evaluate(&sample)?.into_array(3)?;
                        let matched: Vec<bool> =
                            evaluated.as_boolean().iter().map(Option::unwrap).collect();
                        observed_filters.push(matched);
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(observed_filters, vec![vec![true, true, false]]);

        let updates_received =
            node_metrics::<DistributedExec>(&plan, "dynamic_filter_updates_received", 0);
        assert!(
            updates_received >= 2,
            "expected updates from both remote join tasks, got {updates_received}"
        );

        assert_snapshot!(plan_display + &results, @r"
        ┌───── DistributedExec
        │ SortPreservingMergeExec: [tag@0 ASC NULLS LAST, letter@1 ASC NULLS LAST]
        │   [Stage 3] => NetworkCoalesceExec: output_partitions=6, input_tasks=2
        └──────────────────────────────────────────────────
          ┌───── Stage 3 ── tasks=2, partitions=3
          │ HashJoinExec: mode=Partitioned, join_type=Inner, on=[(letter@0, letter@1)], projection=[tag@1, letter@2]
          │   [Stage 1] => NetworkShuffleExec: output_partitions=3, input_tasks=2
          │   SortExec: expr=[tag@0 ASC NULLS LAST, letter@1 ASC NULLS LAST], preserve_partitioning=[true]
          │     [Stage 2] => NetworkShuffleExec: output_partitions=3, input_tasks=2
          └──────────────────────────────────────────────────
            ┌───── Stage 1 ── tasks=2, partitions=6
            │ RepartitionExec: partitioning=Hash([letter@0], 6), input_partitions=1
            │   RowGeneratorExec: tag=build, tasks=2, partition_ops=[[rows(1)], [rows(2)]]
            └──────────────────────────────────────────────────
            ┌───── Stage 2 ── tasks=2, partitions=6
            │ RepartitionExec: partitioning=Hash([letter@1], 6), input_partitions=1
            │   RowGeneratorExec: tag=probe, tasks=2, partition_ops=[[wait_df(2000), rows(5)], [wait_df(2000), rows(5)]]
            └──────────────────────────────────────────────────
        +-------+--------+
        | tag   | letter |
        +-------+--------+
        | probe | a      |
        | probe | a      |
        | probe | a      |
        | probe | a      |
        | probe | b      |
        | probe | b      |
        +-------+--------+
        ");
        Ok(())
    }

    async fn run_query(sql: &str) -> Result<(String, String), DataFusionError> {
        let (mut ctx, _guard, _) = start_localhost_context(3, build_state).await;
        ctx.set_distributed_work_unit_feed(|p: &RowGeneratorExec| Some(&p.feed));
        ctx.set_distributed_user_codec(TestWorkUnitFeedExecCodec);
        ctx.set_distributed_desired_task_count_handler(row_generator_desired_task_count_handler);
        ctx.set_distributed_scale_up_leaf_node_handler(row_generator_scale_up_leaf_node_handler);
        ctx.register_udtf("test_work_unit", Arc::new(TestWorkUnitFeedFunction));

        let mut df_opt = None;
        for sql in sql.split(";") {
            if sql.trim().is_empty() {
                continue;
            }
            let df = ctx.sql(sql).await?;
            df_opt = Some(df);
        }
        let Some(df) = df_opt else {
            return Err(DataFusionError::Plan("Empty 'sql' parameter".to_string()));
        };
        let plan = df.create_physical_plan().await?;
        let plan_display = display_plan_ascii(plan.as_ref(), false);

        let batches = execute_stream(plan, ctx.task_ctx())?
            .try_collect::<Vec<_>>()
            .await?;
        let formatted = pretty_format_batches(&batches)?;

        Ok((plan_display, formatted.to_string()))
    }

    async fn build_state(ctx: WorkerQueryContext) -> Result<SessionState, DataFusionError> {
        Ok(ctx
            .builder
            .with_distributed_user_codec(TestWorkUnitFeedExecCodec)
            .build())
    }

    /// A plan whose WorkUnitFeed node the codec decodes into a form it cannot encode must reach
    /// remote workers encoded once, without being encoded again after a decode.
    mod single_encode {
        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::arrow::util::pretty::pretty_format_batches;
        use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
        use datafusion::common::{Result, internal_err};
        use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
        use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
        use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use datafusion::physical_plan::{
            DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, collect,
        };
        use datafusion::prelude::SessionContext;
        use datafusion_distributed::test_utils::localhost::start_localhost_context;
        use datafusion_distributed::test_utils::routing::UrlEmitterRouteTaskHandler;
        use datafusion_distributed::test_utils::test_work_unit_feed::{
            RowGeneratorExec, RowGeneratorFeedProvider, TestWorkUnitFeedExecCodec,
            TestWorkUnitFeedFunction, WorkUnitOp, row_generator_desired_task_count_handler,
            row_generator_scale_up_leaf_node_handler,
        };
        use datafusion_distributed::{
            DistributedExt, DistributedTaskContext, WorkUnitFeed, WorkUnitFeedProto,
            WorkerQueryContext, assert_snapshot,
        };
        use datafusion_proto::physical_plan::{
            PhysicalExtensionCodec, PhysicalProtoConverterExtension,
        };
        use datafusion_proto::protobuf::proto_error;
        use futures::StreamExt;
        use prost::Message;
        use std::fmt::Formatter;
        use std::sync::Arc;

        #[tokio::test]
        async fn feed_node_decoded_into_execution_only_form_on_remote_workers()
        -> Result<(), Box<dyn std::error::Error>> {
            let (mut ctx, _guard, _) = start_localhost_context(3, build_state).await;
            ctx.set_distributed_work_unit_feed(|p: &RowGeneratorExec| Some(&p.feed));
            ctx.set_distributed_work_unit_feed(|p: &FeedExec| Some(&p.feed));
            ctx.set_distributed_user_codec(TestWorkUnitFeedExecCodec);
            ctx.set_distributed_user_codec(FeedExecCodec);
            ctx.set_distributed_desired_task_count_handler(
                row_generator_desired_task_count_handler,
            );
            ctx.set_distributed_scale_up_leaf_node_handler(
                row_generator_scale_up_leaf_node_handler,
            );
            // Tasks go to the workers in reverse order, so neither lands on the coordinator's.
            ctx.set_distributed_route_task_handler(UrlEmitterRouteTaskHandler);
            ctx.register_udtf("test_work_unit", Arc::new(TestWorkUnitFeedFunction));

            let plan = feed_exec_plan(&ctx).await?;
            let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;

            let results = pretty_format_batches(&batches)?.to_string();
            assert_snapshot!(results, @r"
            +-------+------+-----------+--------+
            | tag   | task | partition | letter |
            +-------+------+-----------+--------+
            | outer | 0    | 0         | a      |
            | outer | 0    | 1         | a      |
            | outer | 0    | 1         | a      |
            | outer | 1    | 0         | a      |
            | outer | 1    | 1         | a      |
            | outer | 1    | 1         | a      |
            | outer | 1    | 1         | a      |
            +-------+------+-----------+--------+
            ");
            assert_eq!(metric(&plan, "local_coordinator_channels"), 0);
            assert_eq!(metric(&plan, "remote_coordinator_channels"), 2);
            Ok(())
        }

        /// Plans a stage of two tasks with two partitions each, then replaces its
        /// `RowGeneratorExec` with an encodable `FeedExec` tagged `outer`, whose feed has 1, 2, 1
        /// and 3 work units in its four partitions.
        async fn feed_exec_plan(ctx: &SessionContext) -> Result<Arc<dyn ExecutionPlan>> {
            let sql = "SELECT * FROM test_work_unit('placeholder', 2, 'rows(1)', 'rows(1)', \
                       'rows(1)', 'rows(1)') ORDER BY tag, task, partition";
            let plan = ctx.sql(sql).await?.create_physical_plan().await?;
            let outer_ops = [1, 2, 1, 3]
                .into_iter()
                .map(|units| vec![WorkUnitOp::Rows(1); units])
                .collect();
            let outer_feed = WorkUnitFeed::new(RowGeneratorFeedProvider::new(2, outer_ops));

            let mut replaced = 0;
            let plan = plan
                .transform_up(|node| {
                    if node.downcast_ref::<RowGeneratorExec>().is_none() {
                        return Ok(Transformed::no(node));
                    }
                    replaced += 1;
                    let feed_exec = FeedExec::new("outer", outer_feed.clone(), 2, true);
                    Ok(Transformed::yes(Arc::new(feed_exec) as _))
                })?
                .data;
            assert_eq!(replaced, 1, "expected one RowGeneratorExec in the plan");
            Ok(plan)
        }

        fn metric(plan: &Arc<dyn ExecutionPlan>, name: &str) -> usize {
            plan.metrics()
                .expect("DistributedExec has metrics")
                .sum(|metric| metric.value().name() == name)
                .map(|metric| metric.as_usize())
                .unwrap_or_default()
        }

        async fn build_state(ctx: WorkerQueryContext) -> Result<SessionState> {
            Ok(ctx
                .builder
                .with_distributed_user_codec(TestWorkUnitFeedExecCodec)
                .with_distributed_user_codec(FeedExecCodec)
                .build())
        }

        /// Same columns as `RowGeneratorExec`, so the nodes above it are unaffected.
        fn row_schema() -> SchemaRef {
            Arc::new(Schema::new(vec![
                Field::new("tag", DataType::Utf8, false),
                Field::new("task", DataType::Int64, false),
                Field::new("partition", DataType::Int64, false),
                Field::new("letter", DataType::Utf8, false),
            ]))
        }

        fn row(
            schema: &SchemaRef,
            tag: &str,
            task: usize,
            partition: usize,
        ) -> Result<RecordBatch> {
            let columns: Vec<ArrayRef> = vec![
                Arc::new(StringArray::from(vec![tag])),
                Arc::new(Int64Array::from(vec![task as i64])),
                Arc::new(Int64Array::from(vec![partition as i64])),
                Arc::new(StringArray::from(vec!["a"])),
            ];
            Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
        }

        /// Emits one row per work unit its feed delivers. [FeedExecCodec] encodes only the
        /// `encodable` form and decodes it into the execution-only one, like a worker-only
        /// operator, so the plan must not be encoded again after a decode.
        #[derive(Debug)]
        struct FeedExec {
            feed: WorkUnitFeed<RowGeneratorFeedProvider>,
            tag: String,
            encodable: bool,
            properties: Arc<PlanProperties>,
        }

        impl FeedExec {
            fn new(
                tag: &str,
                feed: WorkUnitFeed<RowGeneratorFeedProvider>,
                partitions: usize,
                encodable: bool,
            ) -> Self {
                Self {
                    feed,
                    tag: tag.to_string(),
                    encodable,
                    properties: Arc::new(PlanProperties::new(
                        EquivalenceProperties::new(row_schema()),
                        Partitioning::UnknownPartitioning(partitions),
                        EmissionType::Incremental,
                        Boundedness::Bounded,
                    )),
                }
            }
        }

        impl DisplayAs for FeedExec {
            fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
                write!(
                    f,
                    "FeedExec: tag={}, encodable={}",
                    self.tag, self.encodable
                )
            }
        }

        impl ExecutionPlan for FeedExec {
            fn name(&self) -> &str {
                "FeedExec"
            }

            fn properties(&self) -> &Arc<PlanProperties> {
                &self.properties
            }

            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![]
            }

            fn apply_expressions(
                &self,
                _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
            ) -> Result<TreeNodeRecursion> {
                Ok(TreeNodeRecursion::Continue)
            }

            fn with_new_children(
                self: Arc<Self>,
                _: Vec<Arc<dyn ExecutionPlan>>,
            ) -> Result<Arc<dyn ExecutionPlan>> {
                Ok(self)
            }

            fn execute(
                &self,
                partition: usize,
                context: Arc<TaskContext>,
            ) -> Result<SendableRecordBatchStream> {
                let units = self.feed.feed(partition, Arc::clone(&context))?;
                let task = DistributedTaskContext::from_ctx(&context).task_index;
                let schema = self.schema();
                let rows = {
                    let schema = Arc::clone(&schema);
                    let tag = self.tag.clone();
                    units.map(move |unit| {
                        unit?;
                        row(&schema, &tag, task, partition)
                    })
                };
                Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)))
            }
        }

        #[derive(Clone, PartialEq, ::prost::Message)]
        struct FeedExecProto {
            #[prost(uint64, tag = "1")]
            partitions: u64,
            #[prost(string, tag = "2")]
            tag: String,
            #[prost(message, optional, tag = "3")]
            feed: Option<WorkUnitFeedProto>,
        }

        #[derive(Debug)]
        struct FeedExecCodec;

        impl PhysicalExtensionCodec for FeedExecCodec {
            fn try_decode(
                &self,
                buf: &[u8],
                _inputs: &[Arc<dyn ExecutionPlan>],
                _ctx: &TaskContext,
                _proto_converter: &dyn PhysicalProtoConverterExtension,
            ) -> Result<Arc<dyn ExecutionPlan>> {
                let proto = FeedExecProto::decode(buf)
                    .map_err(|e| proto_error(format!("Failed to decode FeedExecProto: {e}")))?;
                let Some(feed) = proto.feed else {
                    return internal_err!("FeedExecProto without a feed");
                };
                Ok(Arc::new(FeedExec::new(
                    &proto.tag,
                    WorkUnitFeed::from_proto(feed)?,
                    proto.partitions as usize,
                    false,
                )))
            }

            fn try_encode(
                &self,
                node: Arc<dyn ExecutionPlan>,
                buf: &mut Vec<u8>,
                _proto_converter: &dyn PhysicalProtoConverterExtension,
            ) -> Result<()> {
                let Some(exec) = node.downcast_ref::<FeedExec>() else {
                    return internal_err!("FeedExecCodec cannot encode {}", node.name());
                };
                if !exec.encodable {
                    return internal_err!("execution-only FeedExec has no protobuf form");
                }
                let proto = FeedExecProto {
                    partitions: exec.properties.partitioning.partition_count() as u64,
                    tag: exec.tag.clone(),
                    feed: Some(exec.feed.to_proto()),
                };
                proto
                    .encode(buf)
                    .map_err(|e| proto_error(format!("Failed to encode FeedExecProto: {e}")))
            }
        }
    }
}
