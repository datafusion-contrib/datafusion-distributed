---
name: samply-profiling
description: Record CPU profiles of this workspace's binaries and benches with samply, and read them from the terminal with profiler-cli. Use when asked where time goes in a query, a benchmark or a criterion bench, or which code a regression spends its time in.
metadata:
  # Only for contributors to this repository, so `npx skills add` does not offer it.
  internal: true
---

# Profiling with samply

Record with [samply](https://github.com/mstange/samply) and query the profile from the terminal
with Mozilla's [profiler-cli](https://github.com/firefox-devtools/profiler/tree/main/profiler-cli)
(`npm install -g @firefox-devtools/profiler-cli@latest`; run `profiler-cli guide` first):

```shell
samply record --save-only -o /tmp/x.json.gz "$PWD"/target/release/dfbench run --dataset $DATASET ...
profiler-cli load /tmp/x.json.gz --with-samply
```

Keep what is recorded as short as a benchmark run, as the `benchmark` skill describes: a few
queries or bench cases, not a whole suite.

## Things worth knowing

- The profile stores the binary path as given, and `--with-samply` resolves symbols from it, so
  use an absolute path (the same applies to `dfbench-iceberg`) or its frames show up as bare
  addresses.
- `dfbench run --workers N` runs the workers in the same process as the runner, so one profile
  sees everything. Workers share Tokio's threads, so select all busy `tokio-rt-worker` threads at
  once (`profiler-cli thread select t-1,t-2,...`) to see the whole process.
- `cargo bench ... -- --profile-time <secs> <filter>` loops a criterion bench without analysis,
  which is what to record. Set `CARGO_PROFILE_BENCH_DEBUG=line-tables-only` for inlined frames.
- Call-tree output, including `--json`, is truncated to `--max-lines` (default 100).

## Reading profiles

Answer profile questions with profiler-cli itself, not ad-hoc scripts over its `--json` output:

- To break CPU time into categories (IPC, transport, joins...), filter by function handles:
  `--includes-function f-1,f-2` keeps samples containing any of them, and pushing earlier
  categories as `--excludes-function` filters (`filter push`) makes the next count exclusive.
  `thread functions --search <name>` lists the handles; generic code has one per instantiation.
- `--includes-suffix f-N` with `samples-bottom-up` shows who reaches a hot leaf, such as a lock
  wait in `__ulock_wait2`.
