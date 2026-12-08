#[cfg(all(feature = "integration", test))]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use datafusion::arrow::array::{AsArray, Int32Array};
    use datafusion::arrow::datatypes::Int32Type;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::Result;
    use datafusion::physical_plan::collect;
    use datafusion_distributed::test_utils::localhost::start_localhost_context;
    use datafusion_distributed::test_utils::session_context::register_temp_parquet_table;
    use datafusion_distributed::{
        DefaultSessionBuilder, DistributedExt, assert_snapshot, display_plan_ascii,
    };

    const ROWS: i32 = 32 * 1024;

    /// A global ORDER BY merges every sorted partition of a task, and those partitions share one
    /// Flight connection. The merge needs a first batch from each partition, so the connection
    /// must keep reading past its buffer budget when that batch is queued behind data from a
    /// sibling partition the merge is not consuming yet.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn order_by_merges_sorted_partitions_over_budget_limited_connection() -> Result<()> {
        let (ctx, _workers, _) = start_localhost_context(2, DefaultSessionBuilder).await;
        {
            let state = ctx.state_ref();
            let mut state = state.write();
            let options = state.config_mut().options_mut();
            options.execution.target_partitions = 4;
            // Split the small file so each task sorts several partitions.
            options.optimizer.repartition_file_min_size = 0;
        }
        // Any single message exceeds this budget, so a connection buffers one message at a time.
        let ctx = ctx.with_distributed_worker_connection_buffer_budget_bytes(128)?;

        // Eight row groups of descending ids, so every scan partition holds unsorted rows that
        // sort into several output batches.
        let batches = (0..8)
            .map(|group| {
                let ids = Int32Array::from_iter_values((group * ROWS..(group + 1) * ROWS).rev());
                RecordBatch::try_from_iter([("id", Arc::new(ids) as _)])
            })
            .collect::<Result<Vec<_>, _>>()?;
        let schema = batches[0].schema();
        let file = register_temp_parquet_table("unsorted", schema, batches, &ctx).await?;

        let plan = ctx
            .sql("SELECT id FROM unsorted ORDER BY id")
            .await?
            .create_physical_plan()
            .await?;
        let display = display_plan_ascii(plan.as_ref(), false);
        insta::with_settings!({
            filters => [(r"[^ \[\],]*unsorted_[^ /\\:]+\.parquet", "unsorted.parquet")],
        }, {
            assert_snapshot!(display, @"
            ┌───── DistributedExec
            │ SortPreservingMergeExec: [id@0 ASC NULLS LAST]
            │   [Stage 1] => NetworkCoalesceExec: output_partitions=8, input_tasks=2
            └──────────────────────────────────────────────────
              ┌───── Stage 1 ── tasks=2, partitions=8
              │ SortExec: expr=[id@0 ASC NULLS LAST], preserve_partitioning=[true]
              │   DistributedLeafExec:
              │     t0: DataSourceExec: file_groups={4 groups: [[unsorted.parquet:<int>..<int>], [unsorted.parquet:<int>..<int>], [unsorted.parquet:<int>..<int>], [unsorted.parquet:<int>..<int>]]}, projection=[id], file_type=parquet, sort_order_for_reorder=[id@0 ASC NULLS LAST]
              │     t1: DataSourceExec: file_groups={4 groups: [[unsorted.parquet:<int>..<int>, unsorted.parquet:<int>..<int>], [unsorted.parquet:<int>..<int>, unsorted.parquet:<int>..<int>], [unsorted.parquet:<int>..<int>, unsorted.parquet:<int>..<int>], [unsorted.parquet:<int>..<int>]]}, projection=[id], file_type=parquet, sort_order_for_reorder=[id@0 ASC NULLS LAST]
              └──────────────────────────────────────────────────
            ");
        });

        let result =
            tokio::time::timeout(Duration::from_secs(10), collect(plan, ctx.task_ctx())).await;
        std::fs::remove_file(file)?;
        let batches = result.expect("sorted partitions sharing a connection must not deadlock")?;
        let ids: Vec<i32> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int32Type>()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(ids, (0..8 * ROWS).collect::<Vec<_>>());
        Ok(())
    }
}
