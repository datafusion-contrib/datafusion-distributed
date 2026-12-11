// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use crate::backend::BenchmarkBackend;
use crate::dial9_telemetry::{
    record_query_iteration_completed, record_query_iteration_start, record_query_plan_completed,
};
use crate::local_workers::LocalWorkers;
use crate::results::{BenchResult, BenchmarkRun, QueryIter, dataset_path};
use crate::stats::stats_estimation_q_error;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::instant::Instant;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{
    config_datafusion_err, config_err, exec_datafusion_err, exec_err, not_impl_err,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::*;
use datafusion_datasets::{clickbench, tpcds, tpch};
use datafusion_distributed::test_utils::localhost::LocalHostWorkerResolver;
use datafusion_distributed::test_utils::work_unit_file_scan::{
    WorkUnitFileScanCodec, WorkUnitFileScanConfig, WorkUnitFileScanRule,
    work_unit_file_scan_desired_task_count, work_unit_file_scan_scale_up_leaf_node,
};
use datafusion_distributed::{
    DistributedConfig, DistributedExt, DistributedMetricsFormat, GeneratePlanDumpOptions,
    NetworkBoundaryExt, SessionStateBuilderExt, display_plan_ascii, generate_plan_dump,
    rewrite_distributed_plan_with_metrics,
};
use serde_yaml_ng::{Mapping, Value};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use structopt::StructOpt;
use url::Url;

/// Run the tpch benchmark.
///
/// This benchmarks is derived from the [TPC-H][1] version
/// [2.17.1]. The data and answers are generated using `tpch-gen` from
/// [2].
///
/// [1]: http://www.tpc.org/tpch/
/// [2]: https://github.com/databricks/tpch-dbgen.git
/// [2.17.1]: https://www.tpc.org/tpc_documents_current_versions/pdf/tpc-h_v2.17.1.pdf
#[derive(Debug, StructOpt, Clone)]
#[structopt(verbatim_doc_comment)]
pub struct RunOpt {
    /// Query number. If not specified, runs all queries
    #[structopt(short, long, alias = "query", use_delimiter = true)]
    pub queries: Vec<String>,

    /// Path to data files
    #[structopt(long)]
    dataset: String,

    /// Number of localhost workers to start in this same process, on the same Tokio runtime as
    /// the benchmark runner. Use 0 for running the benchmarks in single-node mode.
    #[structopt(long, default_value = "0")]
    workers: usize,

    /// Number of iterations of each test run
    #[structopt(short = "i", long = "iterations")]
    iterations: Option<usize>,

    /// Activate debug mode to see more details
    #[structopt(short, long)]
    debug: bool,

    /// Replace each `FileScanConfig` data source with a `WorkUnitFileScanConfig`
    /// that streams its `FileGroup`s through the work-unit feed pipeline. Used
    /// to measure the latency overhead introduced by that path.
    #[structopt(long = "work-unit-file-scan")]
    work_unit_file_scan: bool,

    /// YAML file with DataFusion and distributed config options as flat `key: value` pairs, such
    /// as `datafusion.execution.target_partitions: 8` or `distributed.broadcast_joins: true`.
    /// Defaults to `.df-bench.yaml` in the current directory, which is skipped if it doesn't exist.
    #[structopt(long)]
    config_path: Option<PathBuf>,

    /// A DataFusion or distributed config option as `key=value`, such as
    /// `-c distributed.dynamic_task_count=true`. Can be repeated, and takes precedence over the
    /// values in the config file.
    #[structopt(short = "c", long = "config", parse(try_from_str = parse_config_entry))]
    config: Vec<(String, String)>,
}

/// The query suite of a dataset path such as `tpch_parquet/scale_factor=1/...`: the benchmark
/// name in its last component that is not a `key=value` parameter.
fn dataset_suite(dataset: &str) -> &str {
    let suite = Path::new(dataset)
        .components()
        .rev()
        .filter_map(|component| component.as_os_str().to_str())
        .find(|name| !name.contains('='))
        .unwrap_or("");
    suite
        .split_once('_')
        .map_or(suite, |(suite, _format)| suite)
}

fn queries_for_dataset(dataset: &str) -> Result<Vec<(String, String)>, DataFusionError> {
    match dataset {
        "tpch" => tpch::get_queries()
            .into_iter()
            .map(|id| Ok((id.clone(), tpch::get_query(&id)?)))
            .collect(),
        "tpcds" => tpcds::get_queries()
            .into_iter()
            .filter(|id| id != "q72") // 72 is terribly slow
            .map(|id| Ok((id.clone(), tpcds::get_query(&id)?)))
            .collect(),
        "clickbench" => clickbench::get_queries()
            .into_iter()
            .map(|id| Ok((id.clone(), clickbench::get_query(&id)?)))
            .collect(),
        _ => not_impl_err!("Unknown benchmark dataset {dataset}"),
    }
}

/// The default `--config-path`, relative to the current directory.
const DEFAULT_CONFIG_PATH: &str = ".df-bench.yaml";

fn parse_config_entry(entry: &str) -> Result<(String, String), String> {
    let (key, value) = entry
        .split_once('=')
        .ok_or_else(|| format!("expected `key=value`, got `{entry}`"))?;
    Ok((key.trim().to_string(), value.trim().to_string()))
}

/// Reads the flat `key: value` config entries of a YAML file, in file order.
fn read_config_file(path: &Path) -> Result<Vec<(String, String)>> {
    let yaml = fs::read_to_string(path)
        .map_err(|e| config_datafusion_err!("Cannot read {}: {e}", path.display()))?;
    // A file with only comments is a null document.
    let entries: Option<Mapping> = serde_yaml_ng::from_str(&yaml)
        .map_err(|e| config_datafusion_err!("Invalid YAML in {}: {e}", path.display()))?;
    entries
        .unwrap_or_default()
        .into_iter()
        .map(|(key, value)| {
            let Value::String(key) = key else {
                return config_err!("Config keys in {} must be strings", path.display());
            };
            let value = match value {
                Value::Bool(v) => v.to_string(),
                Value::Number(v) => v.to_string(),
                Value::String(v) => v,
                v => return config_err!("Config value of {key} must be a scalar, got {v:?}"),
            };
            Ok((key, value))
        })
        .collect()
}

impl RunOpt {
    /// The config entries of the config file followed by the `--config` ones, so that applying
    /// them in order makes the `--config` ones take precedence.
    fn config_entries(&self) -> Result<Vec<(String, String)>> {
        let mut entries = match &self.config_path {
            Some(path) => read_config_file(path)?,
            None if Path::new(DEFAULT_CONFIG_PATH).exists() => {
                read_config_file(Path::new(DEFAULT_CONFIG_PATH))?
            }
            None => vec![],
        };
        entries.extend(self.config.iter().cloned());
        Ok(entries)
    }

    pub async fn run<B: BenchmarkBackend + Clone>(self, mut backend: B) -> Result<()> {
        let local_workers = LocalWorkers::start(self.workers, &backend).await?;
        let result = self.run_local(&mut backend, &local_workers).await;
        local_workers.shutdown().await;
        result
    }

    async fn run_local(
        self,
        backend: &mut impl BenchmarkBackend,
        local_workers: &LocalWorkers,
    ) -> Result<()> {
        let mut builder = SessionStateBuilder::new()
            .with_default_features()
            .with_config(SessionConfig::from_env()?)
            .with_distributed_worker_resolver(LocalHostWorkerResolver::new(
                local_workers.ports.to_vec(),
            ))
            .with_distributed_planner()
            .with_distributed_user_codec(WorkUnitFileScanCodec)
            .with_distributed_desired_task_count_handler(work_unit_file_scan_desired_task_count)
            .with_distributed_scale_up_leaf_node_handler(work_unit_file_scan_scale_up_leaf_node)
            .with_distributed_work_unit_feed(|dse: &DataSourceExec| {
                dse.data_source()
                    .downcast_ref::<WorkUnitFileScanConfig>()
                    .map(|v| &v.feed)
            })
            .with_distributed_metrics_collection(true)?;

        let config_entries = self.config_entries()?;
        let options = builder.config().get_or_insert_default().options_mut();
        for (key, value) in &config_entries {
            options.set(key, value)?;
        }

        if let Some(local_worker) = local_workers.workers.first() {
            let url = Url::parse(&format!("http://127.0.0.1:{}", local_workers.ports[0])).unwrap();
            builder.set_distributed_local_worker_context(local_worker.to_local_worker_context(url))
        }

        if self.work_unit_file_scan {
            builder = builder.with_physical_optimizer_rule(Arc::new(WorkUnitFileScanRule))
        }

        let state = backend.configure_session(builder).build();
        let ctx = SessionContext::new_with_state(state);
        backend.register_tables(&ctx, &self.get_path()?).await?;
        let dataset_suite = dataset_suite(&self.dataset);

        eprintln!("Running benchmarks with the following options: {self:?}");
        eprintln!("Config: {config_entries:?}");
        let mut benchmark_run = BenchmarkRun::new(self.dataset.clone(), local_workers.ports.len());

        let dataset_queries = queries_for_dataset(dataset_suite)?;

        let mut bench_queries = BTreeMap::new();
        for (id, _) in &dataset_queries {
            bench_queries.insert(
                id,
                BenchResult {
                    id: id.to_string(),
                    dataset: self.dataset.clone(),
                    iterations: vec![],
                },
            );
        }

        let mut iterations = 5; // Default to 5 iterations.
        if self.debug {
            iterations = 1;
        }
        if let Some(value) = self.iterations {
            iterations = value
        }

        for i in 0..iterations {
            for (id, sql) in &dataset_queries {
                if !self.queries.is_empty() && !self.queries.contains(&id.to_string()) {
                    continue;
                }
                let query_run = self.benchmark_query(&id, i, &sql, &ctx).await;
                if let Err(e) = &query_run {
                    eprintln!("{id} failed: {e:?}");
                }
                bench_queries
                    .get_mut(id)
                    .unwrap()
                    .iterations
                    .push(query_run?);
            }
        }
        for bench_query in bench_queries.into_values() {
            if !bench_query.iterations.is_empty() {
                benchmark_run.results.push(bench_query);
            }
        }

        benchmark_run.compare_with_previous()?;
        benchmark_run.store()?;
        Ok(())
    }

    async fn benchmark_query(
        &self,
        id: &str,
        i: usize,
        sql: &str,
        ctx: &SessionContext,
    ) -> Result<QueryIter> {
        let dynamic =
            DistributedConfig::from_session_config(&ctx.copied_config())?.dynamic_task_count;

        let start = Instant::now();
        record_query_iteration_start(id, i);

        let mut query_iter = None;
        for query in sql.split(";").map(|v| v.trim()) {
            if query.starts_with("create") || query.starts_with("drop") {
                // `SessionContext::sql` runs DDL eagerly, so there is nothing to plan or
                // collect, and no `QueryPlanCompleted` event is emitted for it.
                ctx.sql(query).await?;
                continue;
            } else if query.is_empty() {
                continue;
            }

            query_iter = Some(match self.execute_query(ctx, id, i, query).await {
                Ok((result, n_tasks, physical_plan)) => {
                    let elapsed = start.elapsed();
                    let ms = elapsed.as_secs_f64() * 1000.0;
                    let row_count = result.iter().map(|b| b.num_rows()).sum();
                    record_query_iteration_completed(
                        id,
                        i,
                        elapsed.as_micros() as u64,
                        row_count,
                        n_tasks,
                        None,
                    );
                    let physical_plan = if self.debug || dynamic {
                        rewrite_distributed_plan_with_metrics(
                            physical_plan,
                            DistributedMetricsFormat::PerTask,
                        )
                        .await?
                    } else {
                        physical_plan
                    };
                    let stats_q_error = match dynamic {
                        true => stats_estimation_q_error(&physical_plan),
                        false => None,
                    };
                    if let Some(q_error) = stats_q_error {
                        eprintln!(
                            "Query {id} iteration {i} took {ms:.1} ms, stats q-error P50 {:.2}x, P95 {:.2}x and returned {row_count} rows",
                            q_error.p50, q_error.p95
                        );
                    } else {
                        eprintln!(
                            "Query {id} iteration {i} took {ms:.1} ms and returned {row_count} rows"
                        );
                    }
                    if self.debug {
                        eprintln!(
                            "=== Physical plan with metrics ===\n{}\n",
                            display_plan_ascii(physical_plan.as_ref(), true)
                        );
                        println!(
                            "{}",
                            generate_plan_dump(&physical_plan, GeneratePlanDumpOptions::default())?
                        );
                    }

                    QueryIter {
                        elapsed,
                        row_count,
                        n_tasks,
                        stats_q_error_p50: stats_q_error.map(|q_error| q_error.p50),
                        stats_q_error_p95: stats_q_error.map(|q_error| q_error.p95),
                        error: None,
                    }
                }
                Err(err) => {
                    let elapsed = start.elapsed();
                    record_query_iteration_completed(
                        id,
                        i,
                        elapsed.as_micros() as u64,
                        0,
                        0,
                        Some(err.to_string()),
                    );
                    eprintln!("Query {id} iteration {i} failed: {err}");
                    QueryIter {
                        elapsed: Duration::from_millis(0),
                        row_count: 0,
                        n_tasks: 0,
                        stats_q_error_p50: None,
                        stats_q_error_p95: None,
                        error: Some(err.to_string()),
                    }
                }
            });
        }

        query_iter.ok_or_else(|| exec_datafusion_err!("No query run"))
    }

    async fn execute_query(
        &self,
        ctx: &SessionContext,
        query_id: &str,
        iteration: usize,
        sql: &str,
    ) -> Result<(Vec<RecordBatch>, usize, Arc<dyn ExecutionPlan>)> {
        let plan_start = Instant::now();
        let plan = ctx.sql(sql).await?;
        let (state, plan) = plan.into_parts();

        let plan = state.optimize(&plan)?;
        let physical_plan = state.create_physical_plan(&plan).await?;
        let mut n_tasks = 0;
        physical_plan.clone().transform_down(|node| {
            if let Some(node) = node.as_network_boundary() {
                n_tasks += node.input_stage().task_count()
            }
            Ok(Transformed::no(node))
        })?;
        record_query_plan_completed(
            query_id,
            iteration,
            plan_start.elapsed().as_micros() as u64,
            n_tasks,
        );
        let result = collect(physical_plan.clone(), state.task_ctx()).await?;
        Ok((result, n_tasks, physical_plan))
    }

    fn get_path(&self) -> Result<PathBuf> {
        let data_path = dataset_path(&self.dataset);
        if !data_path.exists() {
            return exec_err!(
                "--dataset {} doesn't exist. Was it generated?",
                self.dataset
            );
        }

        let entries = fs::read_dir(&data_path)?.collect::<Result<Vec<_>, _>>()?;
        if entries.is_empty() {
            return exec_err!("Dataset {} is empty", self.dataset);
        }
        Ok(data_path)
    }
}
