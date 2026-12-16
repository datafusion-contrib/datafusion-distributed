//! Reproducer for a query that never finishes when a NestedLoopJoinExec that spills its build
//! side runs below a SamplerExec (dynamic task count).
//!
//! See https://github.com/datafusion-contrib/datafusion-distributed/issues/1014

#[cfg(all(feature = "integration", test))]
mod tests {
    use arrow::array::{Int64Array, RecordBatch, StringArray};
    use arrow::compute::concat_batches;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::util::display::array_value_to_string;
    use datafusion::error::Result;
    use datafusion::execution::SessionState;
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::ParquetReadOptions;
    use datafusion_distributed::test_utils::localhost::start_localhost_context;
    use datafusion_distributed::test_utils::workspace_root;
    use datafusion_distributed::{DistributedExt, WorkerQueryContext, assert_snapshot};
    use parquet::arrow::ArrowWriter;
    use std::fmt::Write;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::time::timeout;

    const FILES: i64 = 8;
    /// Smaller than the build side of the join, which holds every row of `wide`.
    const WORKER_MEMORY_POOL_BYTES: usize = 1536 * 1024;
    /// Applied to every run. A query takes well under a second when it finishes.
    const STALL_TIMEOUT: Duration = Duration::from_secs(10);

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn spilling_nested_loop_join_stalls_with_dynamic_task_count() -> Result<()> {
        write_wide_table();
        let (mut ctx, _workers, _) = start_localhost_context(2, small_memory_pool_worker).await;
        ctx.state_ref()
            .write()
            .config_mut()
            .options_mut()
            .execution
            .target_partitions = FILES as usize;
        // One partition per file.
        ctx.set_distributed_file_scan_config_bytes_per_partition(1)?;
        ctx.register_parquet(
            "wide",
            data_dir().to_str().unwrap(),
            ParquetReadOptions::default(),
        )
        .await?;

        let mut outcomes = String::new();
        for (join_type, join) in [
            (
                "inner",
                "JOIN wide probe ON build.id < probe.id AND build.id + probe.id >= 10050",
            ),
            (
                "full",
                "FULL JOIN wide probe ON build.id < probe.id AND probe.id >= 10000",
            ),
        ] {
            // The nested loop join is the input of the hash shuffle of the outer join, so with
            // a dynamic task count a SamplerExec runs right above it. Its output keeps the wide
            // column: otherwise the build side fits in the memory pool and the join does not
            // spill.
            let query = format!(
                "SELECT count(*) AS rows, sum(joined.pad_length) AS pad_length
                 FROM wide outer_side
                 LEFT JOIN (
                     SELECT probe.id, length(coalesce(build.pad, probe.pad)) AS pad_length
                     FROM wide build {join}
                 ) joined ON outer_side.id = joined.id"
            );
            for (task_count, dynamic) in [("static", false), ("dynamic", true)] {
                ctx.set_distributed_dynamic_task_count(dynamic)?;
                let outcome = match timeout(STALL_TIMEOUT, ctx.sql(&query).await?.collect()).await {
                    Ok(batches) => {
                        let batches = batches?;
                        let result = concat_batches(&batches[0].schema(), &batches)?;
                        format!("{} rows", array_value_to_string(result.column(0), 0)?)
                    }
                    Err(_) => format!("no result after {STALL_TIMEOUT:?}"),
                };
                writeln!(
                    outcomes,
                    "{join_type:5} join, {task_count:7} task count: {outcome}"
                )
                .unwrap();
            }
        }

        // Known failure: the two `no result` lines. Without the deadlock, they are the row
        // counts of the static runs.
        assert_snapshot!(outcomes, @"
        inner join, static  task count: 24565 rows
        inner join, dynamic task count: no result after 10s
        full  join, static  task count: 25840 rows
        full  join, dynamic task count: no result after 10s
        ");
        Ok(())
    }

    async fn small_memory_pool_worker(ctx: WorkerQueryContext) -> Result<SessionState> {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(WORKER_MEMORY_POOL_BYTES)))
            .build_arc()?;
        Ok(ctx.builder.with_runtime_env(runtime).build())
    }

    fn data_dir() -> PathBuf {
        workspace_root().join("target/nested_loop_join_spill/wide")
    }

    /// Writes `FILES` files of rows with an 8 KB `pad` column. Files 0 to 6 hold 40 ids below
    /// 280 each, and the last file holds ids 10000 to 10079.
    fn write_wide_table() {
        let dir = data_dir();
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("pad", DataType::Utf8, false),
        ]));
        for file in 0..FILES {
            let ids: Vec<i64> = if file == FILES - 1 {
                (10_000..10_080).collect()
            } else {
                (file * 40..(file + 1) * 40).collect()
            };
            // Every value is distinct, so the rows do not share one dictionary value once
            // they are read back.
            let pads: Vec<String> = ids
                .iter()
                .map(|id| format!("{id}{}", "x".repeat(8_000)))
                .collect();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(StringArray::from(pads)),
                ],
            )
            .unwrap();
            let file = fs::File::create(dir.join(format!("part-{file}.parquet"))).unwrap();
            let mut writer = ArrowWriter::try_new(file, schema.clone(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
    }
}
