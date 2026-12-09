#[cfg(all(feature = "integration", test))]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use datafusion::arrow::array::{AsArray, Int64Array};
    use datafusion::arrow::datatypes::Int64Type;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::{Result, exec_datafusion_err};
    use datafusion::physical_plan::collect;
    use datafusion_distributed::test_utils::localhost::start_localhost_context;
    use datafusion_distributed::test_utils::session_context::register_temp_parquet_table;
    use datafusion_distributed::{
        DefaultSessionBuilder, DistributedExt, assert_snapshot, display_plan_ascii,
    };

    /// A global ORDER BY merges every sorted partition of a task, and those partitions share one
    /// worker connection. The merge needs a first batch from each partition before it emits
    /// anything, so the connection must keep reading past its buffer budget when that batch is
    /// queued behind data from a sibling partition the merge is not consuming yet. Once started,
    /// the merge drains one partition at a time while the unread siblings keep sending, with more
    /// data in flight than hyper's default HTTP/2 windows (2 MiB per stream, 5 MiB per
    /// connection), and the data they send must not stop the partition being drained.
    #[ignore = "deadlocks until #984 is fixed"]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn order_by_merges_sorted_partitions_read_from_one_worker() -> Result<()> {
        /// 4 MiB of `Int64` per row group, above hyper's 2 MiB default HTTP/2 stream window.
        const ROWS: i64 = 512 * 1024;
        let (ctx, _workers, _) = start_localhost_context(2, DefaultSessionBuilder).await;
        {
            let state = ctx.state_ref();
            let mut state = state.write();
            let options = state.config_mut().options_mut();
            options.execution.target_partitions = 8;
            // Split the file so each task sorts eight partitions. Seven unread partitions can
            // buffer up to 14 MiB, well above hyper's 5 MiB default HTTP/2 connection window.
            options.optimizer.repartition_file_min_size = 0;
        }
        let ctx = ctx
            // Any single message exceeds this budget, so a connection buffers one message at a
            // time.
            .with_distributed_worker_connection_buffer_budget_bytes(128)?
            // Uncompressed, so the bytes on the wire match the row group size.
            .with_distributed_compression(None)?;

        // Sixteen row groups of descending ids, each sorting into many output batches. The ids of
        // different row groups do not overlap, so the merge drains one partition at a time.
        let batches = (0..16)
            .map(|group| {
                let ids = Int64Array::from_iter_values((group * ROWS..(group + 1) * ROWS).rev());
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
            │   [Stage 1] => NetworkCoalesceExec: output_partitions=16, input_tasks=2
            └──────────────────────────────────────────────────
              ┌───── Stage 1 ── tasks=2, partitions=16
              │ SortExec: expr=[id@0 ASC NULLS LAST], preserve_partitioning=[true]
              │   DistributedLeafExec:
              │     t0: DataSourceExec: file_groups={8 groups: [[unsorted.parquet:<int>..<int>], [unsorted.parquet:<int>..<int>], [unsorted.parquet:<int>..<int>], [unsorted.parquet:<int>..<int>], [unsorted.parquet:<int>..<int>], ...]}, projection=[id], file_type=parquet, sort_order_for_reorder=[id@0 ASC NULLS LAST]
              │     t1: DataSourceExec: file_groups={8 groups: [[unsorted.parquet:<int>..<int>], [unsorted.parquet:<int>..<int>], [unsorted.parquet:<int>..<int>], [unsorted.parquet:<int>..<int>], [unsorted.parquet:<int>..<int>], ...]}, projection=[id], file_type=parquet, sort_order_for_reorder=[id@0 ASC NULLS LAST]
              └──────────────────────────────────────────────────
            ");
        });

        let result =
            tokio::time::timeout(Duration::from_secs(30), collect(plan, ctx.task_ctx())).await;
        std::fs::remove_file(file)?;
        let batches = result.map_err(|_| {
            exec_datafusion_err!("sorted partitions read from one worker deadlocked")
        })??;
        let ids: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(ids, (0..16 * ROWS).collect::<Vec<_>>());
        Ok(())
    }
}
