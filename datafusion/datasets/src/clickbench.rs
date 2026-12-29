use crate::common::{self, dataset_progress};
use crate::output::DatasetOutput;
use arrow::array::Array;
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{DataFusionError, Result, exec_datafusion_err, exec_err};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::arrow_writer::ArrowWriter;
use parquet::file::properties::WriterProperties;
use std::fs;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

const URL: &str =
    "https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{}.parquet";

/// The parameters a ClickBench dataset is prepared with: the range of the 100 source files to
/// download.
#[derive(Debug, Clone, PartialEq)]
pub struct ClickBenchSpec {
    pub location: String,
    pub partition_start: usize,
    pub partition_end: usize,
}

impl ClickBenchSpec {
    /// The location of the dataset: `location` followed by a path that encodes every parameter.
    pub fn dataset(&self) -> String {
        format!(
            "{}/clickbench_parquet/partition_start={}/partition_end={}",
            self.location.trim_end_matches('/'),
            self.partition_start,
            self.partition_end
        )
    }
}

pub fn get_queries() -> Vec<String> {
    common::get_queries("testdata/clickbench/queries")
}

pub fn get_query(id: &str) -> Result<String, DataFusionError> {
    common::get_query("testdata/clickbench/queries", id)
}

/// Downloads one source ClickBench partition.
async fn download_benchmark(dest_path: &Path, i: usize) -> Result<()> {
    if dest_path.exists() {
        return Ok(());
    }

    // Create directory if it doesn't exist
    if let Some(parent) = dest_path.parent() {
        fs::create_dir_all(parent)?;
    }

    // Download the file
    let response = reqwest::get(URL.replace("{}", &i.to_string()))
        .await
        .map_err(|e| exec_datafusion_err!("Failed to download ClickBench partition {i}: {e}"))?;
    let bytes = response
        .error_for_status()
        .map_err(|e| exec_datafusion_err!("Failed to download ClickBench partition {i}: {e}"))?
        .bytes()
        .await
        .map_err(|e| exec_datafusion_err!("Failed to read ClickBench partition {i}: {e}"))?;

    // Write to file
    let mut file = fs::File::create(dest_path)?;
    file.write_all(&bytes)?;

    Ok(())
}

/// Rewrites the `EventDate` column in every parquet file under `path/hits/` from its raw
/// integer type (UInt16, days since epoch) to `Date32`, so that comparisons with date string
/// literals like `'2013-07-01'` work correctly at planning time.
///
/// The function is idempotent: files whose `EventDate` column is already `Date32` are skipped.
fn fix_event_dates(path: &Path) -> Result<()> {
    let hits_dir = path.join("hits");

    for entry in fs::read_dir(&hits_dir)? {
        let file_path = entry?.path();
        if file_path.extension().and_then(|e| e.to_str()) != Some("parquet") {
            continue;
        }

        let file = fs::File::open(&file_path)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        let schema = builder.schema().clone();

        let Ok(event_date_idx) = schema.index_of("EventDate") else {
            continue;
        };
        if schema.field(event_date_idx).data_type() == &DataType::Date32 {
            continue; // already fixed
        }

        let batches: Vec<_> = builder.build()?.collect::<Result<_, _>>()?;

        // Build the new schema with EventDate → Date32.
        let new_fields: Vec<Field> = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| {
                if i == event_date_idx {
                    Field::new(f.name(), DataType::Date32, f.is_nullable())
                } else {
                    f.as_ref().clone()
                }
            })
            .collect();
        let new_schema = Arc::new(Schema::new(new_fields));

        // Write to a temp file, then atomically replace the original.
        let temp_path = file_path.with_extension("tmp");
        {
            let temp_file = fs::File::create(&temp_path)?;
            let props = WriterProperties::builder().build();
            let mut writer = ArrowWriter::try_new(temp_file, new_schema.clone(), Some(props))?;

            for batch in batches {
                let new_columns: Vec<Arc<dyn Array>> = batch
                    .columns()
                    .iter()
                    .enumerate()
                    .map(|(i, col)| {
                        if i == event_date_idx {
                            // Arrow does not support UInt16 → Date32 directly;
                            // go through Int32 (same underlying representation).
                            cast(col.as_ref(), &DataType::Int32)
                                .and_then(|c| cast(c.as_ref(), &DataType::Date32))
                        } else {
                            Ok(col.clone())
                        }
                    })
                    .collect::<Result<_, _>>()?;

                writer.write(&arrow::record_batch::RecordBatch::try_new(
                    new_schema.clone(),
                    new_columns,
                )?)?;
            }

            writer.close()?;
        }

        fs::rename(&temp_path, &file_path)?;
    }

    Ok(())
}

/// Prepares and uploads one source partition at a time, bounding temporary disk usage, unless
/// the output already holds the complete dataset.
pub async fn generate_data(spec: &ClickBenchSpec) -> Result<()> {
    let range = spec.partition_start..spec.partition_end;
    if range.is_empty() || range.end > 100 {
        return exec_err!("ClickBench requires a non-empty partition range within 0..100");
    }
    let output = DatasetOutput::new(&spec.dataset()).await?;
    let _guard = output.lock().await;
    eprintln!("Preparing {}", output.location());
    if output.is_complete().await? {
        return Ok(());
    }
    let progress = dataset_progress(range.len(), "files")?;
    for part in range {
        let relative = format!("hits/{part}.parquet");
        let staging = tempfile::tempdir()?;
        let staged_file = staging.path().join(&relative);
        progress.set_message(format!("{relative}: downloading"));
        download_benchmark(&staged_file, part).await?;
        progress.set_message(format!("{relative}: fixing EventDate"));
        fix_event_dates(staging.path())?;
        progress.set_message(format!("{relative}: uploading"));
        output.copy_file(&relative, &staged_file).await?;
        progress.inc(1);
    }
    progress.finish_with_message("done");
    output.mark_complete().await?;
    Ok(())
}
