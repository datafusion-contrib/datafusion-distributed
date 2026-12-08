//! Join range-partitioned tables whose split points differ.
//! Run from the repository root with:
//! cargo run --features integration --example range_shuffle

use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::{Result, ScalarValue, SplitPoint};
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::{Partitioning, RangePartitioning};
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext, col};
use datafusion_distributed::test_utils::in_memory_channel_resolver::{
    InMemoryChannelResolver, InMemoryWorkerResolver,
};
use datafusion_distributed::test_utils::testdata_path;
use datafusion_distributed::{DistributedExt, SessionStateBuilderExt, display_plan_ascii};
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<()> {
    let mut config = SessionConfig::new().with_target_partitions(2);
    // Keep the small fixture's join partitioned instead of collecting its build side.
    config
        .options_mut()
        .optimizer
        .hash_join_single_partition_threshold = 0;
    config
        .options_mut()
        .optimizer
        .hash_join_single_partition_threshold_rows = 0;

    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_config(config)
        .with_distributed_planner()
        .with_distributed_worker_resolver(InMemoryWorkerResolver::new(3))
        .with_distributed_channel_resolver(InMemoryChannelResolver::default())
        .with_distributed_desired_task_count_handler(3usize)
        .with_distributed_dynamic_task_count(false)?
        .build();
    let ctx = SessionContext::from(state);

    register_range_table(&ctx, "dim", "d_dkey", &["C", "E"]).await?;
    register_range_table(&ctx, "fact", "f_dkey", &["B", "C", "D", "E"]).await?;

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
    let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
    println!("{}", pretty_format_batches(&batches)?);
    println!("{}", display_plan_ascii(plan.as_ref(), false));
    Ok(())
}

async fn register_range_table(
    ctx: &SessionContext,
    name: &str,
    key: &str,
    split_points: &[&str],
) -> Result<()> {
    let partitioning = Partitioning::Range(RangePartitioning::try_new(
        vec![col(key).sort(true, false)],
        split_points
            .iter()
            .map(|value| SplitPoint::new(vec![ScalarValue::from(*value)]))
            .collect(),
    )?);
    let options = ListingOptions::new(Arc::new(ParquetFormat::default()))
        .with_table_partition_cols(vec![(key.to_string(), DataType::Utf8)])
        .with_output_partitioning(Some(partitioning));
    let config = ListingTableConfig::new(ListingTableUrl::parse(testdata_path(&format!(
        "join/parquet_multiple_files/{name}/"
    )))?)
    .with_listing_options(options)
    .infer_schema(&ctx.state())
    .await?;
    ctx.register_table(name, Arc::new(ListingTable::try_new(config)?))?;
    Ok(())
}
