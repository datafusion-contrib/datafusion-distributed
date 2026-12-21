use datafusion::common::Result;
use datafusion_datasets::clickbench::{self, ClickBenchSpec};
use datafusion_datasets::output::TESTDATA_ROOT;
use datafusion_datasets::parquet_layout::ParquetLayout;
use datafusion_datasets::tpcds::{self, TpcdsSpec};
use datafusion_datasets::tpch::{self, TpchSpec};
use structopt::StructOpt;

#[derive(Debug, StructOpt, PartialEq)]
#[structopt(
    name = "datafusion-datasets",
    about = "Generate benchmark datasets (TPC-H, TPC-DS, ClickBench)"
)]
enum Options {
    /// Generate TPC-H Parquet files
    Tpch(TpchOpt),
    /// Generate TPC-DS Parquet files
    Tpcds(TpcdsOpt),
    /// Download and prepare ClickBench Parquet files
    Clickbench(ClickBenchOpt),
}

/// Generate TPC-H Parquet files
#[derive(Debug, StructOpt, PartialEq)]
struct TpchOpt {
    /// Local directory or s3://bucket/prefix under which the dataset path is created
    #[structopt(long, default_value = TESTDATA_ROOT.as_str())]
    root: String,

    /// Scale factor (e.g. 1, 10, 100)
    #[structopt(short = "s", long = "scale-factor", alias = "sf", default_value = "1")]
    scale_factor: f64,

    #[structopt(flatten)]
    layout: ParquetLayout,
}

/// Generate TPC-DS Parquet files
#[derive(Debug, StructOpt, PartialEq)]
struct TpcdsOpt {
    /// Local directory or s3://bucket/prefix under which the dataset path is created
    #[structopt(long, default_value = TESTDATA_ROOT.as_str())]
    root: String,

    /// Scale factor (e.g. 1, 10, 100)
    #[structopt(short = "s", long = "scale-factor", alias = "sf", default_value = "1")]
    scale_factor: f64,

    #[structopt(flatten)]
    layout: ParquetLayout,
}

/// Download and prepare ClickBench Parquet files
#[derive(Debug, StructOpt, PartialEq)]
struct ClickBenchOpt {
    /// Local directory or s3://bucket/prefix under which the dataset path is created
    #[structopt(long, default_value = TESTDATA_ROOT.as_str())]
    root: String,

    /// ClickBench dataset is partitioned in 100 files. You may not want to use all the files for
    /// the benchmark, so this allows setting from which file partition to start.
    #[structopt(long, default_value = "0")]
    partition_start: usize,

    /// ClickBench dataset is partitioned in 100 files. You may not want to use all the files for
    /// the benchmark, so this allows setting a maximum in the file partition index.
    #[structopt(long, default_value = "100")]
    partition_end: usize,
}

impl TpchOpt {
    async fn run(self) -> Result<()> {
        let spec = TpchSpec {
            location: self.root,
            scale_factor: self.scale_factor,
            layout: self.layout,
        };
        tpch::generate_data(&spec).await?;
        // The only output on stdout, so that `DATASET=$(datafusion-datasets ...)` captures it.
        println!("{}", spec.dataset());
        Ok(())
    }
}

impl TpcdsOpt {
    async fn run(self) -> Result<()> {
        let spec = TpcdsSpec {
            location: self.root,
            scale_factor: self.scale_factor,
            layout: self.layout,
        };
        tpcds::generate_data(&spec).await?;
        // The only output on stdout, so that `DATASET=$(datafusion-datasets ...)` captures it.
        println!("{}", spec.dataset());
        Ok(())
    }
}

impl ClickBenchOpt {
    async fn run(self) -> Result<()> {
        let spec = ClickBenchSpec {
            location: self.root,
            partition_start: self.partition_start,
            partition_end: self.partition_end,
        };
        clickbench::generate_data(&spec).await?;
        // The only output on stdout, so that `DATASET=$(datafusion-datasets ...)` captures it.
        println!("{}", spec.dataset());
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    match Options::from_args() {
        Options::Tpch(opt) => opt.run().await?,
        Options::Tpcds(opt) => opt.run().await?,
        Options::Clickbench(opt) => opt.run().await?,
    };
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion_datasets::parquet_layout::Dictionary;

    #[test]
    fn parse_tpch_defaults() {
        let opts = Options::from_iter_safe(["datafusion-datasets", "tpch"]).unwrap();
        assert_eq!(
            opts,
            Options::Tpch(TpchOpt {
                root: TESTDATA_ROOT.clone(),
                scale_factor: 1.0,
                layout: ParquetLayout::default(),
            })
        );
    }

    #[test]
    fn parse_tpch_flags_and_alias() {
        let opts = Options::from_iter_safe([
            "datafusion-datasets",
            "tpch",
            "--root",
            "s3://my-bucket/prefix",
            "--sf",
            "10",
            "--max-file-size",
            "67108864",
            "--dictionary",
            "arrow",
            "--sorted",
        ])
        .unwrap();
        assert_eq!(
            opts,
            Options::Tpch(TpchOpt {
                root: "s3://my-bucket/prefix".to_string(),
                scale_factor: 10.0,
                layout: ParquetLayout {
                    max_file_size: 67_108_864,
                    dictionary: Dictionary::Arrow,
                    sorted: true,
                },
            })
        );
    }

    #[test]
    fn parse_tpcds_flags() {
        let opts = Options::from_iter_safe([
            "datafusion-datasets",
            "tpcds",
            "--scale-factor",
            "0.5",
            "--dictionary",
            "none",
        ])
        .unwrap();
        assert_eq!(
            opts,
            Options::Tpcds(TpcdsOpt {
                root: TESTDATA_ROOT.clone(),
                scale_factor: 0.5,
                layout: ParquetLayout {
                    dictionary: Dictionary::None,
                    ..ParquetLayout::default()
                },
            })
        );
    }

    #[test]
    fn parse_clickbench_flags() {
        let opts = Options::from_iter_safe([
            "datafusion-datasets",
            "clickbench",
            "--root",
            "/tmp/bench",
            "--partition-start",
            "2",
            "--partition-end",
            "5",
        ])
        .unwrap();
        assert_eq!(
            opts,
            Options::Clickbench(ClickBenchOpt {
                root: "/tmp/bench".to_string(),
                partition_start: 2,
                partition_end: 5,
            })
        );
    }
}
