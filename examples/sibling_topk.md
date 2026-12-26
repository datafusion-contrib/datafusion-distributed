# Sharing Top-K bounds between tasks

Run from the repository root after checking out the Git LFS test data:

```bash
git lfs checkout
cargo run --features integration --example sibling_topk
```

The example uses the existing in-memory worker harness to run an `ORDER BY ...
LIMIT 10` query with two simulated workers. It enables sharing with
`SET distributed.sibling_topk_filter_pushdown = true`; workers receive the
setting through the existing configuration headers.
The printed plan and rows illustrate configuration and query execution, not a
measurement of pruning or performance.

Each task keeps its own Top-K bound and receives other tasks' bounds through a
separate dynamic filter. The coordinator retains the tightest compatible Top-K
bound across tasks (falling back to `AND` for unrecognized predicates) and
avoids echoing a task's own winning bound back to it. The final merge still
selects the query result.

See [the feature guide](../docs/source/advanced/10-sibling-topk.md) for prerequisites,
unsupported pushdown paths, and deployment considerations.
