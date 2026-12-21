//! DataFusion Distributed benchmark runner

use datafusion::error::Result;
use datafusion_distributed_benchmarks::{
    backend::ParquetBenchmarkBackend, compare, dial9_telemetry, run,
};
use dial9::Dial9TokioHandle;
use dial9::memory::Dial9Allocator;
use std::time::Duration;
use structopt::StructOpt;

#[global_allocator]
static ALLOC: Dial9Allocator = Dial9Allocator::system();

#[derive(Debug, StructOpt)]
#[structopt(about = "benchmark command")]
enum Options {
    Run(run::RunOpt),
    /// Compare two saved benchmark states.
    Compare {
        /// Two `dataset[@branch]` states; omitted branches default to the current branch.
        /// With --dataset, both arguments are branch names instead.
        #[structopt(name = "STATES")]
        states: Vec<String>,

        /// Shared dataset for the existing two-branch comparison shorthand.
        #[structopt(long)]
        dataset: Option<String>,
    },
}

// Main benchmark runner entrypoint
#[dial9::main(
    config = dial9_telemetry::recorder_from_env,
    graceful_shutdown = Duration::from_secs(5)
)]
pub async fn main() -> Result<()> {
    env_logger::init();

    // `main` is driven by `block_on`, not as a Tokio task, so dial9 cannot trace it. Benchmark runs
    // are spawned as traced tasks instead; `unwrap` re-raises their panics.
    let handle = Dial9TokioHandle::current();

    match Options::from_args() {
        Options::Run(opt) => handle
            .spawn(async move { opt.run(ParquetBenchmarkBackend).await })
            .await
            .unwrap()?,
        Options::Compare { states, dataset } => {
            compare::run(compare::parse_comparison_args(states, dataset)?)?
        }
    };
    Ok(())
}
