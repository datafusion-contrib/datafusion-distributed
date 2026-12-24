---
name: benchmark
description: Run and compare the local dfbench benchmarks (TPC-H, TPC-DS, ClickBench, over Parquet or Iceberg) and the criterion benches. Use when asked to benchmark a change, compare branches or flag configurations, or verify a performance claim. For finding where time goes, see the samply-profiling skill.
metadata:
  # Only for contributors to this repository, so `npx skills add` does not offer it.
  internal: true
---

# Benchmarking DataFusion Distributed

What counts as evidence for a performance claim is defined in
`docs/source/contributor-guide/04-benchmarks.md`. CPU profiles are covered by the
`samply-profiling` skill.

## Keeping runs short

A run should give feedback in about two minutes. Long runs block the session, and a few cases
that exercise the change answer most questions.

- Pick a handful of cases: a few queries (`-q q1,q18`) at a small `--scale-factor` for `dfbench`,
  or a filter for criterion benches (`-- 'plan_dump/generate/(0|7|13)$'`).
- Before running every case of a suite (all TPC-H or TPC-DS queries, an unfiltered criterion
  bench), ask the human first: say how many cases it runs and roughly how long it takes.
- A run that goes past about two minutes is stopped and narrowed down, with fewer cases, a smaller
  scale factor, a lower `-i`, or shorter criterion `--warm-up-time` and `--measurement-time`,
  instead of waited out.
- A baseline from another worktree or checkout reuses this checkout's build: point
  `CARGO_TARGET_DIR` at this checkout's `target/`, so only the crates that differ recompile.
  Criterion keeps its saved baselines in `target/criterion`, so both sides see them.

## Running

```shell
cargo build -p datafusion-datasets -p datafusion-distributed-benchmarks --release
DATASET=$(target/release/datafusion-datasets tpch --scale-factor 10)   # only the path goes to stdout
target/release/dfbench run --dataset $DATASET --workers 8 -i 5 -q q1,q18
```

`dfbench run --help` lists all options. Config options (`datafusion.*`, `distributed.*`) come from
a local, gitignored `.df-bench.yaml` in the current directory (or `--config-path <file>`),
overridden by repeated `-c key=value` flags, e.g. `-c distributed.dynamic_task_count=true`.

## Plan dumps

`--debug` prints a plan dump per iteration to stdout (everything else goes to stderr), which
`dfd plan` (`-p datafusion-distributed-cli`) inspects. Split that stdout into one file per dump
right after the run and write the `NOTES.md` that goes with them, as the `plan-dump` skill
describes, before analysing anything.

## Iceberg

The same benchmarks run over Iceberg tables with the `dfbench-iceberg` binary, which takes the
same `run` options:

```shell
cargo build -p datafusion-distributed-iceberg-benchmarks --release
ICEBERG=$(target/release/dfbench-iceberg prepare --input $DATASET)
target/release/dfbench-iceberg run --dataset $ICEBERG --workers 8 -i 5
target/release/dfbench compare $DATASET $ICEBERG                     # Parquet vs Iceberg results
```

`prepare` converts an existing Parquet dataset; converting into a complete dataset is a no-op, so
remove the Iceberg copy after regenerating its source. Iceberg runs always load manifest column
statistics. `prepare --partitioned` partitions each table by the columns its benchmark declares;
only TPC-DS declares them, for its fact tables' date keys. See
`datafusion/distributed-benchmarks/README.md` for S3 output and other options.

## Things worth knowing

- Datasets live in `testdata/<suite>_<format>/<key>=<value>/...` directories that record every
  generation parameter; `datafusion-datasets` prints the absolute path, and `--dataset` takes it
  absolute or relative to the current directory. Generating a complete dataset again is a
  no-op; an interrupted one must be removed before regenerating. Layout options
  (`--max-file-size`, `--dictionary`, `--sorted`) are listed in `datafusion/datasets/README.md`.
- DuckDB and Spark treat the `key=value` directories as Hive partitions and add them as columns;
  pass `hive_partitioning=false` when inspecting files with DuckDB.
- Query ids are `q1`, `q18`, … (`-q q1,q18`). An unknown id silently runs nothing.
- `--workers N` runs N localhost workers in the same process and Tokio runtime as the runner.
- Each run stores results under `testdata/<dataset>/.results/<current git branch>/` and compares
  against the previous run. Running on `main` overwrites `main`'s baseline.
- `dfbench run` already repeats every query `-i` times and reports the p50, so one run per
  configuration is enough; never repeat whole runs in rounds. For more reliable numbers, raise
  `-i` (e.g. `-i 10`).
- Background load (other builds or tests, indexing) skews results heavily. Check it before
  trusting numbers.
- Criterion benches (`cargo bench -p datafusion-distributed-benchmarks --bench <name>`) already
  take many samples per case, so run each side once instead of repeating runs: filter to the
  case you care about (e.g. `-- 'plan_dump/generate/0$'`), save one side with
  `-- --save-baseline <name>` and compare the other with `-- --baseline <name>`. Benches build
  their fixtures for every case even when filtered, so a full run is much slower than one case.
