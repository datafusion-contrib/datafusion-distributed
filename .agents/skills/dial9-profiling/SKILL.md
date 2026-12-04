---
name: dial9-profiling
description: Record and analyze dial9 Tokio runtime traces of `dfbench` and `dfbench-iceberg` (poll spans, scheduling delays, worker utilization, queue depth, rusage, and on Linux: CPU/off-CPU stacks, heap allocations, socket accept queues, and task dumps). Use when asked why async tasks are delayed, blocked, or under-utilizing workers, or to inspect runtime behavior alongside query iterations. For pure macOS CPU flamegraphs, see the samply-profiling skill.
metadata:
  # Only for contributors to this repository, so `npx skills add` does not offer it.
  internal: true
---

# Profiling with dial9

`dfbench` and `dfbench-iceberg` are wired up with `dial9::recorder_from_env` (disabled by default).
Build into a separate `CARGO_TARGET_DIR` with `tokio_unstable`, frame pointers, and the `profiling`
profile so normal builds and caches stay untouched:

```shell
CARGO_TARGET_DIR=target/dial9 \
RUSTFLAGS="--cfg tokio_unstable -C force-frame-pointers=yes" \
  cargo build -p datafusion-distributed-benchmarks --profile profiling --bin dfbench
```

Record a short run (a few queries and iterations, as the `benchmark` skill describes):

```shell
TRACE_DIR=/tmp/dial9-traces
mkdir -p "$TRACE_DIR"

DIAL9_ENABLED=true \
DIAL9_TRACE_DIR="$TRACE_DIR" \
DIAL9_GC_DEAD_NAMESPACES=false \
DIAL9_PROCESS_RESOURCE_USAGE_ENABLED=true \
DIAL9_MEMORY_PROFILE_ENABLED=true \
DIAL9_MEMORY_TRACK_LIVESET=false \
DIAL9_CPU_PROFILE_ENABLED=true \
DIAL9_SCHEDULE_PROFILE_ENABLED=true \
DIAL9_SOCKET_ACCEPT_QUEUES_ENABLED=true \
  target/dial9/profiling/dfbench run --dataset "$DATASET" --workers 4 -i 2 -q q1,q18
```

## Reading traces

Traces land in `$TRACE_DIR/<boot_id>/trace.<N>.bin`. Use the JS tools shipped in the locked `dial9` crate:

```shell
SKILLS="$(dirname "$(cargo metadata --format-version 1 | jq -r '.packages[] | select(.name=="dial9") | .manifest_path')")/skills"
```

- `node "$SKILLS/dial9-toolkit/scripts/analyze.js" "$TRACE"` — start here; runs `diagnose_setup.js`
  and prints worker utilization, long polls, scheduling delays, poll durations by spawn site, task
  counts, and queue depth.
- `node "$SKILLS/dial9-red-flags/scripts/red_flag_scan.js" "$TRACE"` — automated health checks
  (`long-poll`, `sched-delay`, `worker-imbalance`, `queue-depth`, `task-leak`, `blocking-calls`).
- `node "$SKILLS/dial9-diagnose-long-poll/scripts/diagnose_long_poll.js" "$TRACE" --top 5` —
  calibrates long polls against `3× p99` and separates on-CPU work from off-CPU blocking (Linux).
- `node "$SKILLS/dial9-zoom-window/scripts/zoom.js" "$TRACE" <centerMs> [halfMs]` — cross-worker
  poll timeline, per-worker busy %, and a ready-made `viewer.html` deep-link window.
- `parseTrace()` in `$SKILLS/dial9-toolkit/scripts/trace_parser.js` — slice traces by `dfbench`'s
  custom events (`QueryIterationStart`, `QueryPlanCompleted`, `QueryIterationCompleted`).

## Showing findings to the user

Back every finding with the command behind it, a slice of its raw output, and a viewer link so the
user can verify it and keep exploring themselves:

- **Hand off the viewer first** with one copyable `bash` block for `dial9 serve --local-dir <abs-dir>`
  and the direct `viewer.html?trace=...` URL (`index.html` expects S3-shaped paths and shows
  "No services found" for local runs). When citing a specific window or poll, include a deep link
  with `start`/`end` (from `zoom.js`) or `poll=<start>:<taskId>&inspector=poll`.
- **One command per fenced `bash` block** so each can be copied and run on its own. Use real
  absolute paths (never `<trace>` or `<temp dir>` placeholders).
- **Paste the raw output, not a description of it.** Show the exact lines from `analyze.js`,
  `red_flag_scan.js`, `diagnose_long_poll.js`, or `zoom.js` that carry the finding, trimmed with
  `...` where lines are skipped. When comparing before vs after, stack the two raw output slices
  vertically under short labels (`before` / `after`) instead of summarizing the delta in prose.

## Things worth knowing

- Never commit a `.cargo/config.toml` with these `rustflags`.
- On macOS, CPU/off-CPU sampling, memory profiling, and socket queues are skipped automatically
  (so `diagnose_long_poll.js` reports "no samples" for every poll on macOS — pair with `samply`
  for CPU stacks). On Linux, off-CPU sched events need `perf_event_paranoid <= 1`, async task dumps
  require `--features taskdump` + `DIAL9_TASK_DUMP_ENABLED=true`, and `DIAL9_MEMORY_TRACK_LIVESET=true`
  adds per-dealloc overhead (~8%) that shows up in CPU samples — leave it `false` unless hunting leaks.
- DataFusion's `SpawnedTask`/`JoinSet` tasks get wake tracking through a `JoinSetTracer`, but
  dial9 has no public API to mark a task as instrumented when someone else spawns it. They show up
  under the viewer's `uninstrumented` issue filter anyway; ignore that filter for them.
- `dfbench run --workers N` runs coordinator and workers on the same Tokio runtime, so one trace
  sees everything.
- On DataFusion <= 56, `datafusion-common-runtime` omits `#[track_caller]` on `SpawnedTask` and
  `JoinSet` (`apache/datafusion#28001`), attributing tasks to `common.rs:35` / `join_set.rs:56`. To
  get real call sites, copy `~/.cargo/registry/src/*/datafusion-common-runtime-*` to a temp dir,
  add `#[track_caller]` to its `spawn*` methods, build with
  `--config "patch.crates-io.datafusion-common-runtime.path=\"$PATCH_DIR\""`, and run
  `git checkout Cargo.lock` right after.
