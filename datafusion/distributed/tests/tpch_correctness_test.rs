#[cfg(all(feature = "integration", feature = "tpch", test))]
mod tests {
    use datafusion::common::DataFusionError;
    use datafusion::execution::{FunctionRegistry, SessionState};
    use datafusion::functions_aggregate::sum::sum_udaf;
    use datafusion::physical_plan::execute_stream;
    use datafusion::prelude::SessionContext;
    use datafusion_datasets::{
        output::TESTDATA_ROOT, parquet_layout::ParquetLayout, register_tables, tpch,
    };
    use datafusion_distributed::test_utils::in_memory_channel_resolver::start_in_memory_cluster;
    use datafusion_distributed::{
        DefaultSessionBuilder, DistributedExt, WorkerQueryContext, WorkerSessionBuilder,
    };
    use futures::TryStreamExt;
    use std::error::Error;
    use std::fmt::Display;
    use std::sync::Arc;
    use tokio::sync::OnceCell;

    const ADAPTIVE_ENV_VAR: &str = "ADAPTIVE";
    const NUM_WORKERS: usize = 4;
    const PARTITIONS: usize = 6;
    const FILE_SCAN_CONFIG_BYTES_PER_PARTITION: usize = 1;
    const CARDINALITY_TASK_COUNT_FACTOR: f64 = 1.5;
    const TPCH_SCALE_FACTOR: f64 = 1.0;
    const TPCH_MAX_FILE_SIZE: usize = 24_000_000;

    #[tokio::test]
    async fn test_tpch_1() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q1")?).await
    }

    #[tokio::test]
    async fn test_tpch_2() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q2")?).await
    }

    #[tokio::test]
    async fn test_tpch_3() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q3")?).await
    }

    #[tokio::test]
    async fn test_tpch_4() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q4")?).await
    }

    #[tokio::test]
    async fn test_tpch_5() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q5")?).await
    }

    #[tokio::test]
    async fn test_tpch_6() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q6")?).await
    }

    #[tokio::test]
    async fn test_tpch_7() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q7")?).await
    }

    #[tokio::test]
    async fn test_tpch_8() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q8")?).await
    }

    #[tokio::test]
    async fn test_tpch_9() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q9")?).await
    }

    #[tokio::test]
    async fn test_tpch_10() -> Result<(), Box<dyn Error>> {
        let sql = tpch::get_query("q10")?;
        // There is a chance that this query returns non-deterministic results if two entries
        // happen to have the exact same revenue. With small scales, this never happens, but with
        // bigger scales, this is very likely to happen.
        // This extra ordering accounts for it.
        let sql = sql.replace("revenue desc", "revenue, c_acctbal desc");
        test_tpch_query(sql).await
    }

    #[tokio::test]
    async fn test_tpch_11() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q11")?).await
    }

    #[tokio::test]
    async fn test_tpch_12() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q12")?).await
    }

    #[tokio::test]
    async fn test_tpch_13() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q13")?).await
    }

    #[tokio::test]
    async fn test_tpch_14() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q14")?).await
    }

    #[tokio::test]
    async fn test_tpch_15() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q15")?).await
    }

    #[tokio::test]
    async fn test_tpch_16() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q16")?).await
    }

    #[tokio::test]
    async fn test_tpch_17() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q17")?).await
    }

    #[tokio::test]
    async fn test_tpch_18() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q18")?).await
    }

    #[tokio::test]
    async fn test_tpch_18_worker_cannot_remove_internal_merge_udaf() -> Result<(), Box<dyn Error>> {
        async fn remove_internal_udaf(
            ctx: WorkerQueryContext,
        ) -> Result<SessionState, DataFusionError> {
            let mut state = ctx.builder.build();
            state.deregister_udaf("__datafusion_distributed_merge_sum")?;
            Ok(state)
        }

        test_tpch_query_with_worker(tpch::get_query("q18")?, remove_internal_udaf).await
    }

    #[tokio::test]
    async fn test_tpch_18_rejects_worker_udaf_name_collision() -> Result<(), Box<dyn Error>> {
        async fn replace_internal_udaf(
            ctx: WorkerQueryContext,
        ) -> Result<SessionState, DataFusionError> {
            let mut state = ctx.builder.build();
            let colliding = sum_udaf()
                .as_ref()
                .clone()
                .with_aliases(["__datafusion_distributed_merge_sum"]);
            state.register_udaf(Arc::new(colliding))?;
            Ok(state)
        }

        let error = test_tpch_query_with_worker(tpch::get_query("q18")?, replace_internal_udaf)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("aggregate function name __datafusion_distributed_merge_sum is reserved")
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_tpch_19() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q19")?).await
    }

    #[tokio::test]
    async fn test_tpch_20() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q20")?).await
    }

    #[tokio::test]
    async fn test_tpch_21() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q21")?).await
    }

    #[tokio::test]
    async fn test_tpch_22() -> Result<(), Box<dyn Error>> {
        test_tpch_query(tpch::get_query("q22")?).await
    }

    // test_tpch_query runs each TPC-H query twice - once in a distributed manner and once
    // in a non-distributed manner. For each query, it asserts that the results are identical.
    async fn test_tpch_query(sql: String) -> Result<(), Box<dyn Error>> {
        test_tpch_query_with_worker(sql, DefaultSessionBuilder).await
    }

    async fn test_tpch_query_with_worker(
        sql: String,
        worker_session_builder: impl WorkerSessionBuilder + Send + Sync + 'static,
    ) -> Result<(), Box<dyn Error>> {
        let d_ctx = start_in_memory_cluster(NUM_WORKERS, worker_session_builder).await;
        let mut d_ctx = d_ctx.with_distributed_broadcast_joins(true)?;
        if std::env::var(ADAPTIVE_ENV_VAR).unwrap_or_default() == "true" {
            d_ctx.set_distributed_dynamic_task_count(true)?;
        }

        let d_ctx = d_ctx
            .with_distributed_file_scan_config_bytes_per_partition(
                FILE_SCAN_CONFIG_BYTES_PER_PARTITION,
            )?
            .with_distributed_cardinality_effect_task_scale_factor(CARDINALITY_TASK_COUNT_FACTOR)?
            .with_distributed_broadcast_joins(true)?;
        let results_d = run_tpch_query(d_ctx, sql.clone()).await?;
        let results_s = run_tpch_query(SessionContext::new(), sql).await?;

        pretty_assertions::assert_eq!(results_d.to_string(), results_s.to_string(),);
        Ok(())
    }

    async fn run_tpch_query(
        ctx: SessionContext,
        sql: String,
    ) -> Result<impl Display, Box<dyn Error>> {
        let data_dir = ensure_tpch_data(TPCH_SCALE_FACTOR, TPCH_MAX_FILE_SIZE).await;
        ctx.state_ref()
            .write()
            .config_mut()
            .options_mut()
            .execution
            .target_partitions = PARTITIONS;

        register_tables(&ctx, &data_dir).await?;

        // Query 15 has three queries in it, one creating the view, the second
        // executing, which we want to capture the output of, and the third
        // tearing down the view
        let stream = if sql.starts_with("create view") {
            let queries: Vec<&str> = sql
                .split(';')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect();

            ctx.sql(queries[0]).await?.collect().await?;
            let df = ctx.sql(queries[1]).await?;
            let plan = df.create_physical_plan().await?;
            let stream = execute_stream(plan.clone(), ctx.task_ctx())?;
            ctx.sql(queries[2]).await?.collect().await?;

            stream
        } else {
            let df = ctx.sql(&sql).await?;
            let plan = df.create_physical_plan().await?;
            execute_stream(plan.clone(), ctx.task_ctx())?
        };

        let batches = stream.try_collect::<Vec<_>>().await?;

        Ok(arrow::util::pretty::pretty_format_batches(&batches)?)
    }

    // OnceCell to ensure TPCH tables are generated only once for tests
    static INIT_TEST_TPCH_TABLES: OnceCell<()> = OnceCell::const_new();

    pub async fn ensure_tpch_data(sf: f64, max_file_size: usize) -> std::path::PathBuf {
        let spec = tpch::TpchSpec {
            location: TESTDATA_ROOT.to_string(),
            scale_factor: sf,
            layout: ParquetLayout {
                max_file_size,
                ..ParquetLayout::default()
            },
        };
        let data_dir = std::path::PathBuf::from(spec.dataset());
        INIT_TEST_TPCH_TABLES
            .get_or_init(|| async {
                tpch::generate_data(&spec)
                    .await
                    .expect("Failed to generate TPC-H data");
            })
            .await;
        data_dir
    }
}
