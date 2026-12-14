//! # Broadcast
//!
//! ```shell
//! cargo bench -p datafusion-distributed-benchmarks --bench broadcast -- --save-baseline main
//! cargo bench -p datafusion-distributed-benchmarks --bench broadcast -- --baseline main
//! ```
//!
//! Broadcast-join queries over TPC-H SF0.1 spread across 32 in-memory workers, with
//! `distributed.broadcast_joins = true` and raised `CollectLeft` thresholds so the build side is
//! broadcast to every worker over in-memory gRPC. Each scenario is run with both `none` and `lz4`
//! wire compression to isolate repeated GC, Arrow IPC encoding, and compression across broadcast
//! consumers without localhost TCP loopback contention.

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use datafusion::common::tree_node::TreeNode;
use datafusion::error::{DataFusionError, Result};
use datafusion::physical_plan::execute_stream;
use datafusion::prelude::SessionContext;
use datafusion_datasets::output::TESTDATA_ROOT;
use datafusion_datasets::parquet_layout::ParquetLayout;
use datafusion_datasets::tpch::TpchSpec;
use datafusion_datasets::{register_tables, tpch};
use datafusion_distributed::test_utils::in_memory_channel_resolver::start_in_memory_cluster;
use datafusion_distributed::{DefaultSessionBuilder, NetworkBroadcastExec};
use futures::TryStreamExt;
use std::path::PathBuf;
use std::time::Duration;
use tokio::runtime::Builder as RuntimeBuilder;

const NUM_WORKERS: usize = 32;
const PARTITIONS: usize = 16;

const SCENARIOS: [(&str, &str); 4] = [
    (
        "wide_strings",
        "SELECT p_brand, count(*), sum(length(p_comment) + length(p_name) + length(p_type))
         FROM lineitem
         JOIN part ON l_partkey = p_partkey
         GROUP BY p_brand",
    ),
    (
        "large_build",
        "SELECT o_orderpriority, count(*), sum(length(o_comment) + length(o_clerk))
         FROM lineitem
         JOIN orders ON l_orderkey = o_orderkey
         GROUP BY o_orderpriority",
    ),
    (
        "filtered_build",
        "SELECT p_type, count(*), sum(length(p_comment) + length(p_name))
         FROM lineitem
         JOIN (
             SELECT p_partkey, p_type, p_comment, p_name
             FROM part
             WHERE p_size <= 25
         ) p ON l_partkey = p.p_partkey
         GROUP BY p_type",
    ),
    (
        "multi_broadcast",
        "SELECT n_name, p_brand, count(*)
         FROM lineitem
         JOIN part ON l_partkey = p_partkey
         JOIN supplier ON l_suppkey = s_suppkey
         JOIN orders ON l_orderkey = o_orderkey
         JOIN customer ON o_custkey = c_custkey
         JOIN nation ON c_nationkey = n_nationkey
         GROUP BY n_name, p_brand",
    ),
];

const COMPRESSIONS: [&str; 2] = ["none", "lz4"];

fn broadcast(c: &mut Criterion) {
    let rt = RuntimeBuilder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let mut group = c.benchmark_group("broadcast");
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));

    let tpch_spec = TpchSpec {
        location: TESTDATA_ROOT.to_string(),
        scale_factor: 0.1,
        layout: ParquetLayout {
            max_file_size: 512 * 1024,
            ..ParquetLayout::default()
        },
    };

    let ctx = rt
        .block_on(async {
            tpch::generate_data(&tpch_spec).await.unwrap();
            let ctx = start_in_memory_cluster(NUM_WORKERS, DefaultSessionBuilder).await;
            ctx.sql("SET distributed.file_scan_config_bytes_per_partition = 1")
                .await?;
            ctx.sql("SET distributed.broadcast_joins = true").await?;
            ctx.sql(&format!(
                "SET datafusion.execution.target_partitions = {PARTITIONS}"
            ))
            .await?;
            // Raise the CollectLeft threshold so DataFusion broadcasts larger TPC-H build sides
            // (e.g. `part`, `orders`) instead of falling back to partitioned hash joins.
            ctx.sql("SET datafusion.optimizer.hash_join_single_partition_threshold = 104857600")
                .await?;
            ctx.sql("SET datafusion.optimizer.hash_join_single_partition_threshold_rows = 1000000")
                .await?;
            register_tables(&ctx, &PathBuf::from(tpch_spec.dataset())).await?;
            Ok::<_, DataFusionError>(ctx)
        })
        .unwrap();

    for compression in COMPRESSIONS {
        rt.block_on(ctx.sql(&format!("SET distributed.compression = '{compression}'")))
            .unwrap();
        for (scenario, sql) in SCENARIOS {
            let plan = rt
                .block_on(async { ctx.sql(sql).await?.create_physical_plan().await })
                .unwrap();
            assert!(
                plan.exists(|node| Ok(node.is::<NetworkBroadcastExec>()))
                    .unwrap(),
                "scenario '{scenario}' did not plan a NetworkBroadcastExec"
            );

            group.bench_function(BenchmarkId::new(compression, scenario), |b| {
                b.iter(|| rt.block_on(run_query(&ctx, sql)).unwrap())
            });
        }
    }
    group.finish();
}

/// Plans and executes `sql`, draining the output without keeping it, and returns its row count.
async fn run_query(ctx: &SessionContext, sql: &str) -> Result<usize> {
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    execute_stream(plan, ctx.task_ctx())?
        .try_fold(0, |rows, batch| async move { Ok(rows + batch.num_rows()) })
        .await
}

criterion_group!(benches, broadcast);
criterion_main!(benches);
