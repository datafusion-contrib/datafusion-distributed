//! Local Iceberg benchmark preparation and execution.

use datafusion::error::Result;
use datafusion_distributed_benchmarks::{dial9_telemetry, run::RunOpt};
use datafusion_distributed_iceberg_benchmarks::{
    backend::IcebergBenchmarkBackend, prepare::PrepareIcebergOpt,
};
use dial9::Dial9TokioHandle;
use dial9::memory::Dial9Allocator;
use std::time::Duration;
use structopt::StructOpt;

#[global_allocator]
static ALLOC: Dial9Allocator = Dial9Allocator::system();

#[derive(Debug, StructOpt)]
#[structopt(about = "Iceberg benchmark command")]
enum Options {
    /// Convert a local Parquet dataset to Iceberg.
    Prepare(PrepareIcebergOpt),
    /// Run benchmarks against a prepared Iceberg dataset.
    Run(RunOpt),
}

#[dial9::main(
    config = dial9_telemetry::recorder_from_env,
    graceful_shutdown = Duration::from_secs(5)
)]
async fn main() -> Result<()> {
    env_logger::init();

    // `main` is driven by `block_on`, not as a Tokio task, so dial9 cannot trace it. Benchmark runs
    // are spawned as traced tasks instead; `unwrap` re-raises their panics.
    let handle = Dial9TokioHandle::current();

    match Options::from_args() {
        Options::Prepare(options) => options.run().await?,
        Options::Run(options) => handle
            .spawn(async move { options.run(IcebergBenchmarkBackend).await })
            .await
            .unwrap()?,
    };
    Ok(())
}
