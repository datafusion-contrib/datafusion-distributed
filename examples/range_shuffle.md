# Range shuffles

Run the example from the repository root, with the Parquet fixtures checked out:

```sh
git lfs checkout
cargo run --features integration --example range_shuffle
```

The dimension and fact tables declare different range layouts through
`ListingOptions::with_output_partitioning`. The fixtures' path-ordered file
groups already match those declarations. DataFusion aligns the smaller
dimension with the fact table's ranges; the distributed planner turns that
range repartition into a network shuffle.

Each producer partitions against the complete set of split points. Consumers
own contiguous groups of those global partitions, using the same assignment as
prepartitioned scans. Five partitions across three tasks look like this:

| Task | Owned global partitions | Local split points | Local partitions |
| --- | --- | --- | --- |
| 0 | 0, 1 | B | A, B |
| 1 | 2, 3 | D | C, D |
| 2 | 4 | E | empty, E |

Every consumer retains the full original layout `[B, C, D, E]` as well as its
task-local layout. Padding keeps join inputs' local partition counts aligned;
padded partitions return empty streams without fetching another task's data.
When inputs are ordered, the shuffle sort-merges producer streams to preserve
that ordering.

The example prints the joined row counts and the distributed plan. The producer
`RepartitionExec` shows all five global ranges.
