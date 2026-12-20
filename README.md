# DataFusion Distributed

[![Crates.io][crates-badge]][crates-url]
[![Docs][docs-badge]][docs-url]
[![Apache licensed][license-badge]][license-url]
[![Discord chat][discord-badge]][discord-url]

A library that adds distributed query execution to
[Apache DataFusion](https://github.com/apache/datafusion).

> [!NOTE]
> This project is not part of Apache DataFusion.

DataFusion Distributed is a library for embedding distributed execution into an
existing DataFusion application, not a standalone query engine. A distributed
plan is still a regular DataFusion physical plan, with a few extra nodes that
stream Arrow batches between machines over gRPC using Arrow Flight data streams.
It does not impose a deployment or networking model, so your existing UDFs,
table providers, optimizers, and cluster infrastructure keep working as-is.

## How it works

DataFusion Distributed runs as a post-physical optimization step, after
DataFusion has finished all logical and physical planning and optimization.
Because it operates on the final optimized physical plan, it is automatically
compatible with every logical or physical rule, custom optimizer, or plan
transformation already applied to the plan.

```text
Logical Plan & Opt. ──▶ Physical Plan & Opt. ──▶ Distributed Plan
╰─────────── vanilla DataFusion ───────────╯     ╰─ post-physical step
```

Take a simple aggregation query:

```sql
SELECT region, count(*) FROM sales GROUP BY region ORDER BY count(*)
```

The distributed planner inserts network boundaries where data needs to cross
machines, and wraps the root in a `DistributedExec` to run the remote stages:

```rust
// Single-node DataFusion plan
SortPreservingMergeExec
└─ SortExec
   └─ AggregateExec: FinalPartitioned
      └─ RepartitionExec: Hash([region])
         └─ AggregateExec: Partial
            └─ DataSourceExec: sales

// Distributed DataFusion plan
DistributedExec                                       ┐ // <- added (coordinates the query)
└─ SortPreservingMergeExec                            │ // Head stage
   └─ [Stage 2] NetworkCoalesceExec: tasks=2          ┘ // <- added (gathers streams)
      └─ SortExec                                     ┐
         └─ AggregateExec: FinalPartitioned           │ // Stage 2 (workers)
            └─ [Stage 1] NetworkShuffleExec: tasks=3  ┘ // <- added (shuffles keys)
               └─ RepartitionExec: Hash([region])     ┐
                  └─ AggregateExec: Partial           │ // Stage 1 (workers)
                     └─ DataSourceExec: sales         ┘ // <- files split across tasks
```

At execution time, each stage runs as a set of parallel tasks across your
workers, streaming Arrow IPC batches over gRPC (Arrow Flight data streams)
between network boundaries:

```text
         ┌───────────────────────┐
         │      Coordinator      │           Head stage (coordinator)
         │  NetworkCoalesceExec  │
         └───────────▲───────────┘
            ┌────────┴────────┐              gRPC (coalesces 2 producers to 1 consumer)
      ┌─────┴─────┐     ┌─────┴─────┐
      │  Task 0   │     │  Task 1   │        Stage 2 (workers)
      │ Worker A  │     │ Worker B  │
      └─────▲─────┘     └─────▲─────┘
            └────────┬────────┘              gRPC (shuffles 3 producers to 2 consumers)
      ┌──────────────┼──────────────┐
┌─────┴─────┐  ┌─────┴─────┐  ┌─────┴─────┐
│  Task 0   │  │  Task 1   │  │  Task 2   │  Stage 1 (workers)
│ Worker A  │  │ Worker B  │  │ Worker C  │
└───────────┘  └───────────┘  └───────────┘
```

## Getting started

### Embed it in your app

Enabling distribution takes two calls on DataFusion's `SessionStateBuilder`,
plus mounting the worker gRPC service on a
[Tonic](https://github.com/hyperium/tonic) server:

```rust
// Coordinator: a regular DataFusion SessionContext
let state = SessionStateBuilder::new()
    .with_default_features()
    .with_distributed_worker_resolver(worker_resolver) // where your workers are
    .with_distributed_planner()                        // enable distribution
    .build();

let ctx = SessionContext::from(state);
```

```rust
// Worker: mount on an existing Tonic server or its own port
tonic::transport::Server::builder()
    .with_distributed_datafusion_defaults()
    .add_service(Worker::default().into_worker_server())
    .serve(addr)
    .await?;
```

See the [Quick start](https://datafusion-contrib.github.io/datafusion-distributed/user-guide/01-quick-start.html)
for a full runnable example.

### Try it with the CLI

Install [`dfd`](./datafusion/distributed-cli/README.md) from crates.io to run
distributed SQL locally across 16 in-memory workers:

```bash
cargo install datafusion-distributed-cli
```

Query a public Parquet file over HTTPS and print the distributed stages with
per-node metrics:

```bash
dfd query -c "SET distributed.file_scan_config_bytes_per_partition = 1;" \
  "CREATE EXTERNAL TABLE trips STORED AS PARQUET LOCATION 'https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet';" \
  "EXPLAIN ANALYZE SELECT payment_type, count(*) FROM trips GROUP BY payment_type;"
```

Run `dfd query` without `-c` to open an interactive SQL shell, or `dfd plan` to
inspect logged [plan dumps](https://datafusion-contrib.github.io/datafusion-distributed/advanced/09-plan-dumps.html).

## Features

- **Automatic and [manual stage planning](https://datafusion-contrib.github.io/datafusion-distributed/advanced/05-custom-distributed-plans.html)**:
  splits DataFusion physical plans into stages automatically, or lets you place
  network boundaries yourself.
- **[Distributed dynamic filtering](https://datafusion-contrib.github.io/datafusion-distributed/blog/distributed-dynamic-filtering.html)**:
  forwards runtime filters from joins, sorts, and aggregates across network
  boundaries to remote scans.
- **[Shuffles and broadcasts](https://datafusion-contrib.github.io/datafusion-distributed/blog/reducing-shuffle-fanout.html)**:
  Arrow IPC streaming over gRPC (`FlightData`), configurable compression,
  two-phase shuffles, and broadcast joins.
- **Distributed lifecycle event handlers**:
  - [`DesiredTaskCountHandler`](https://datafusion-contrib.github.io/datafusion-distributed/user-guide/04-distribute-custom-plan.html):
    sets task-count hints or bounds for a node.
  - [`ScaleUpLeafNodeHandler`](https://datafusion-contrib.github.io/datafusion-distributed/user-guide/04-distribute-custom-plan.html):
    splits a leaf node across tasks once its stage size is fixed.
  - [`RouteTaskHandler`](https://datafusion-contrib.github.io/datafusion-distributed/advanced/06-worker-routing.html):
    picks which worker runs a task and opens its connection.
  - [`WorkerPlanRewriteHandler`](https://datafusion-contrib.github.io/datafusion-distributed/advanced/03-plan-hooks.html):
    rewrites a decoded stage plan on the worker before execution.
  - [`TaskFinishedHandler`](https://datafusion-contrib.github.io/datafusion-distributed/advanced/03-plan-hooks.html#task-finished-handlers):
    inspects task outcomes on workers and attaches custom task metrics.
- **Custom infrastructure**: bring your own
  [`WorkerResolver`](https://datafusion-contrib.github.io/datafusion-distributed/user-guide/02-worker-resolver.html),
  [`ChannelResolver`](https://datafusion-contrib.github.io/datafusion-distributed/user-guide/06-channel-resolver.html),
  [`ExecutionPlan` codecs](https://datafusion-contrib.github.io/datafusion-distributed/user-guide/04-distribute-custom-plan.html),
  [passthrough headers](https://datafusion-contrib.github.io/datafusion-distributed/advanced/01-passthrough-headers.html),
  and [config extensions](https://datafusion-contrib.github.io/datafusion-distributed/advanced/02-config-extensions.html).
- **[Work unit feeds](https://datafusion-contrib.github.io/datafusion-distributed/advanced/04-work-unit-feeds.html)**:
  stream work discovered at runtime from the coordinator to worker partitions.
- **Observability and CLI**:
  [distributed 
  metrics](https://datafusion-contrib.github.io/datafusion-distributed/user-guide/05-metrics.html) and
  single-line [plan dumps](https://datafusion-contrib.github.io/datafusion-distributed/advanced/09-plan-dumps.html)
  with [`dfd`](./datafusion/distributed-cli/README.md).
- **[Worker versioning](https://datafusion-contrib.github.io/datafusion-distributed/advanced/07-worker-versioning.html)**:
  versioned worker discovery for rolling deploys, with no coordinator/worker
  split.
- **[Adaptive Query Execution (AQE)](https://datafusion-contrib.github.io/datafusion-distributed/advanced/08-adaptive-query-execution.html)**:
  sizes stage task counts at runtime by sampling producer stages.
- **[Apache Iceberg](./datafusion/distributed-iceberg/README.md)**: read-only
  distributed Iceberg scans with lazy and eager file planning.

## Benchmarks

The following results compare specific versions and configurations on the
workloads and hardware described below. They are a historical snapshot, rather
than a general performance ranking. The chart shows relative query times,
normalized to DataFusion Distributed (lower is better):

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./docs/source/_static/images/summary_relative_dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="./docs/source/_static/images/summary_relative_light.svg">
  <img alt="Relative query time compared to DataFusion Distributed" src="./docs/source/_static/images/summary_relative_light.svg">
</picture>

<details>
<summary>Per-dataset totals</summary>

| Dataset     | df-dist | Spark | Trino | Queries compared |
|-------------|--------:|------:|------:|-----------------:|
| TPC-H SF1   |  **7s** |   30s |   18s |               22 |
| TPC-H SF10  | **10s** |   51s |   33s |               22 |
| TPC-H SF100 | **42s** |  261s |   93s |               19 |
| TPC-DS SF1  | **29s** |  101s |   85s |               67 |

![TPC-H SF1](./docs/source/_static/images/tpch_sf1.png)
![TPC-H SF10](./docs/source/_static/images/tpch_sf10.png)
![TPC-H SF100](./docs/source/_static/images/tpch_sf100.png)
![TPC-DS SF1](./docs/source/_static/images/tpcds_sf1.png)

</details>

**Conditions.** All engines ran on the same cluster: 12 AWS EC2 `c5n.2xlarge`
instances (8 vCPUs and 21 GiB of memory each, with up to 25 Gbps networking)
reading Parquet files stored in Amazon S3. Each engine's total is the sum of
per-query median (p50) latencies over the queries that all compared engines
completed successfully; lower is better.

The benchmarking code is public and open for anyone to easily reproduce. It uses
AWS CDK for automating the creation of the benchmarking cluster so that anyone
can reproduce the same results in their own AWS account. The code can be found
in the [datafusion-distributed-dev-tools](https://github.com/gabotechs/datafusion-distributed-dev-tools)
repository.

## Core tenets of the project

- Be as close as possible to vanilla DataFusion, providing a familiar API and
  easy integration with existing DataFusion systems.
- Unopinionated about networking. This crate does not impose a networking
  stack; users bring their own infrastructure for hosting DataFusion nodes.
- No coordinator-worker split. To keep infrastructure simple, any node can act
  as a coordinator or a worker.
- A library, not an engine. The goal is to provide the tools to build
  distributed engines, not to be one.

## Differences with Apache DataFusion Ballista

[Apache DataFusion Ballista](https://datafusion.apache.org/ballista/) is a
distributed query engine with a scheduler, executors, clients, and operational
tooling. Its components can be customized to build specialized engines. It
supports staged execution and experimental pipelined execution for
latency-sensitive queries.

DataFusion Distributed is a library for embedding distribution into an existing
DataFusion application, leaving worker management, networking, and deployment
to that application. It does not persist intermediate stage results for
recovery; failed queries must restart from scratch.

Consider Ballista if:

- You want to adopt an existing distributed engine as your foundation.
- You are comfortable adopting its deployment and networking model.
- Your workload benefits from materialized intermediate results and the task
  recovery provided by its staged execution model.

## Documentation

- [User guide](https://datafusion-contrib.github.io/datafusion-distributed)
- [How a distributed plan is built](https://datafusion-contrib.github.io/datafusion-distributed/learn/02-how-a-distributed-plan-is-built.html)
- [How Adaptive Query Execution works](https://datafusion-contrib.github.io/datafusion-distributed/learn/03-how-adaptive-query-execution-works.html)
- [Contributor guide](https://datafusion-contrib.github.io/datafusion-distributed/contributor-guide/01-index.html)

[crates-badge]: https://img.shields.io/crates/v/datafusion-distributed.svg
[crates-url]: https://crates.io/crates/datafusion-distributed
[docs-badge]: https://img.shields.io/badge/docs-online-blue
[docs-url]: https://datafusion-contrib.github.io/datafusion-distributed
[license-badge]: https://img.shields.io/badge/license-Apache%202.0-blue.svg
[license-url]: https://github.com/datafusion-contrib/datafusion-distributed/blob/main/LICENSE.txt
[discord-badge]: https://img.shields.io/badge/Chat-Discord-purple
[discord-url]: https://discord.com/invite/Qw5gKqHxUM
