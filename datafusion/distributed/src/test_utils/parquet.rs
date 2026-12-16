use crate::test_utils::testdata_path;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{ScalarValue, SplitPoint};
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{Partitioning, RangePartitioning, SortExpr};
use datafusion::prelude::{ParquetReadOptions, SessionContext, col};
use std::path::PathBuf;
use std::sync::Arc;
use uuid::Uuid;

/// Adds two test tables to the provided [SessionContext]:
/// - `flights_1m`: 1M rows of flight data.
/// - `weather`: smaller dataset with weather forecast.
///
/// Useful for testing queries using SQL directly.
pub async fn register_parquet_tables(ctx: &SessionContext) -> Result<(), DataFusionError> {
    ctx.register_parquet(
        "flights_1m",
        &testdata_path("flights-1m.parquet"),
        ParquetReadOptions::default(),
    )
    .await?;

    ctx.register_parquet(
        "weather",
        &testdata_path("weather"),
        ParquetReadOptions::default(),
    )
    .await?;

    Ok(())
}

/// Temporary multi-file copy of `testdata/join/parquet` with five Hive partitions (`A..E`),
/// two files per `dim` partition and three files per `fact` partition (`E` reuses `A`'s rows).
///
/// Cleaned up automatically on drop.
pub struct RangeJoinFixture {
    dir: PathBuf,
}

impl RangeJoinFixture {
    pub fn try_new() -> Result<Self, DataFusionError> {
        let dir = std::env::temp_dir().join(format!("dfd-range-join-{}", Uuid::new_v4()));
        for (table, key_col, files_per_key) in [("dim", "d_dkey", 2usize), ("fact", "f_dkey", 3)] {
            for key in ["A", "B", "C", "D", "E"] {
                let source_key = if key == "E" { "A" } else { key };
                let source = testdata_path(&format!(
                    "join/parquet/{table}/{key_col}={source_key}/data0.parquet"
                ));
                let target_dir = dir.join(table).join(format!("{key_col}={key}"));
                std::fs::create_dir_all(&target_dir)?;
                for idx in 0..files_per_key {
                    std::fs::copy(&source, target_dir.join(format!("{key}{idx}.parquet")))?;
                }
            }
        }
        Ok(Self { dir })
    }

    /// Returns a URL glob selecting files under this fixture's `name` table directory.
    pub fn table_url(&self, name: &str, file_pattern: &str) -> String {
        format!("{}/{name}/{file_pattern}", self.dir.display())
    }

    /// Registers a `dim` or `fact` table with range partitioning matching `split_points`.
    pub async fn register_table(
        &self,
        ctx: &SessionContext,
        name: &str,
        key: &str,
        file_pattern: &str,
        split_points: &[&str],
        sort_order: Vec<Vec<SortExpr>>,
    ) -> Result<(), DataFusionError> {
        let partitioning = Partitioning::Range(RangePartitioning::try_new(
            vec![col(key).sort(true, false)],
            split_points
                .iter()
                .map(|value| SplitPoint::new(vec![ScalarValue::from(*value)]))
                .collect(),
        )?);
        let options = ListingOptions::new(Arc::new(ParquetFormat::default()))
            .with_table_partition_cols(vec![(key.to_string(), DataType::Utf8)])
            .with_output_partitioning(Some(partitioning))
            .with_file_sort_order(sort_order);
        let config =
            ListingTableConfig::new(ListingTableUrl::parse(self.table_url(name, file_pattern))?)
                .with_listing_options(options)
                .infer_schema(&ctx.state())
                .await?;
        ctx.register_table(name, Arc::new(ListingTable::try_new(config)?))?;
        Ok(())
    }

    /// Replaces this fixture's unique temp-dir path in a formatted plan with a stable label.
    pub fn normalize_plan(&self, plan: String) -> String {
        let dir = self.dir.to_string_lossy();
        plan.replace(dir.trim_start_matches('/'), "testdata/range_join")
    }
}

impl Drop for RangeJoinFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}
