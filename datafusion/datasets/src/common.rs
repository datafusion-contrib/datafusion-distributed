use datafusion::common::{
    DataFusionError, Result, exec_datafusion_err, internal_datafusion_err, internal_err,
};
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use indicatif::{ProgressBar, ProgressStyle};
use std::path::{Path, PathBuf};
use std::{env, fs};

/// Returns the workspace root directory (two levels above this crate).
pub(crate) fn workspace_root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("datasets crate should be at datafusion/datasets in the workspace")
}

/// A query directory beside the running binary, if present, or otherwise the
/// workspace this crate was built in.
fn queries_dir(path: &str) -> PathBuf {
    let beside_binary = env::current_exe()
        .ok()
        .and_then(|exe| Some(exe.parent()?.join(path)));
    match beside_binary {
        Some(dir) if dir.is_dir() => dir,
        _ => workspace_root().join(path),
    }
}

pub fn get_queries(path: &str) -> Vec<String> {
    let queries_dir = queries_dir(path);
    let mut result = vec![];
    let files = queries_dir
        .read_dir()
        .unwrap_or_else(|e| panic!("{}: {e}", queries_dir.display()));
    for file in files {
        let file = file.unwrap();
        let file_name = file.file_name().display().to_string();
        if file_name.ends_with(".sql") {
            result.push(file_name.trim_end_matches(".sql").to_string());
        }
    }

    // Each element might be something like q12.sql or custom2.sql.
    // This orders the string list by the parsed integer number inside an arbitrary string.
    result.sort_by(|a, b| {
        // Extract numbers from both strings
        let extract_number = |s: &str| -> Option<u32> {
            s.chars()
                .filter(|c| c.is_ascii_digit())
                .collect::<String>()
                .parse::<u32>()
                .ok()
        };

        match (extract_number(a), extract_number(b)) {
            (Some(num_a), Some(num_b)) => num_a.cmp(&num_b),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => a.cmp(b), // Fall back to lexicographic ordering
        }
    });
    result
}

pub fn get_query(path: &str, id: &str) -> Result<String, DataFusionError> {
    let queries_dir = queries_dir(path);

    if !queries_dir.exists() {
        return internal_err!(
            "Benchmark queries directory not found: {}",
            queries_dir.display()
        );
    }

    let query_file = queries_dir.join(format!("{id}.sql"));

    if !query_file.exists() {
        return internal_err!("Query file not found: {}", query_file.display());
    }

    let query_sql = fs::read_to_string(&query_file)
        .map_err(|e| {
            internal_datafusion_err!("Failed to read query file {}: {e}", query_file.display())
        })?
        .trim()
        .to_string();

    Ok(query_sql)
}

pub async fn register_tables(
    ctx: &SessionContext,
    data_path: &Path,
) -> Result<(), DataFusionError> {
    for entry in fs::read_dir(data_path)? {
        let path = entry?.path();
        if path.is_dir() {
            let table_name = path.file_name().unwrap().to_str().unwrap();
            let _ = ctx
                .register_parquet(
                    table_name,
                    path.to_str().unwrap(),
                    ParquetReadOptions::default(),
                )
                .await;
        }
    }
    Ok(())
}

/// A progress bar on stderr over the `len` tables or files of a dataset, hidden when stderr is
/// not a terminal so that it never mixes with the dataset path printed on stdout.
pub(crate) fn dataset_progress(len: usize, unit: &str) -> Result<ProgressBar> {
    let style = ProgressStyle::with_template(&format!(
        "[{{elapsed_precise}}] {{bar:30}} {{pos}}/{{len}} {unit}  {{msg}}"
    ))
    .map_err(|e| exec_datafusion_err!("Invalid progress bar template: {e}"))?;
    Ok(ProgressBar::new(len as u64).with_style(style))
}
