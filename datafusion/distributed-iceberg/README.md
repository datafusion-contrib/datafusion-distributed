# DataFusion Distributed Iceberg

Read-only Apache Iceberg tables for DataFusion Distributed, using the upstream
DataFusion–Iceberg source, task provider and physical codec.

```rust
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use datafusion_distributed_iceberg::{IcebergExt, IcebergIntegrationOptions};

async fn example() -> datafusion::error::Result<()> {
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_iceberg_integration(IcebergIntegrationOptions::default())
        .build();
    let ctx = SessionContext::new_with_state(state);
    ctx.sql("CREATE EXTERNAL TABLE taxi STORED AS ICEBERG \
        LOCATION 's3://warehouse/taxi/metadata/v1.metadata.json'")
        .await?.collect().await?;
    Ok(())
}
```

The default storage factory supports local files, S3 and GCS. Supply custom
storage, an Iceberg runtime, or a FileIO codec through `IcebergIntegrationOptions`.
The same integration must be installed on the coordinator and workers.

## One scan path

```text
Coordinator discovery → upstream provider → per-task file assignment → upstream codec → worker reads
```

File discovery completes during physical planning on the configured I/O runtime.
Dropping planning cancels discovery. Workers receive their native file tasks;
they do not reopen tables or repeat discovery. There is no distributed lazy feed,
DFD-specific data source, or DFD Iceberg protobuf plan format.

DFD sizes tasks from selected input file lengths, bounded by file count. For
multiple tasks it assigns largest files to the least-loaded task, then cycles
that task's local partitions. File identity breaks size ties; file count and task
index break equal-load ties. Routing sees these assigned variants before they
are serialized. Single-task scans retain upstream grouping; empty discovery has
one empty partition.

`IcebergDataSource` and `EagerFileScanTaskProvider` are upstream types re-exported
by this crate. Inspect `file_scan_task_provider()`, downcast it through `Any`, and
use `tasks()` or `groups()` for routing and assignment inspection.
`IcebergCodec` only adapts process-local runtime, storage and reader configuration
to upstream `IcebergPhysicalCodec`.

## Configuration and statistics

The DFD reader options remain available:

- `iceberg.data_file_concurrency_limit` (default 8)
- `iceberg.row_group_filtering_enabled` (default true)
- `iceberg.row_selection_enabled` (default false)
- `iceberg.column_stats_enabled` (default false)

Reader settings are translated to upstream `ArrowReaderOptions`. A typed session
extension overrides them; install typed overrides on every participant because
they are not automatically transported. Explicit reader objects are not serialized.

Rows come from assigned file record counts. Optional column metrics travel with
the tasks and are aggregated for each assignment and partition. Predicates,
deletes and splits make row counts inexact and suppress column estimates for the
affected assignment. Missing metrics stay unknown. Fixed-width byte estimates
use Arrow output widths, not compressed file lengths; fetch is per partition.

Selected-snapshot Theta metadata NDVs remain on the complete coordinator provider.
They are not copied into worker assignments or decoded providers. No Puffin file
is read to obtain these metadata estimates.

## Custom FileIO

Set `IcebergIntegrationOptions::file_io_codec` on all participants. Implement
`IcebergFileIOCodec::encode` and `decode` to transport opaque bytes and rebuild
storage with the worker's `TaskContext`. Otherwise, the adapter transports storage
properties and uses the worker's configured storage factory. A missing required
custom decoder is an error.

## Draft limitations

This draft pins a companion upstream branch combining codec PR #158 and eager
column statistics. Replace the temporary Git pin after those changes land.

- Distributed lazy streaming and Iceberg dynamic-filter consumption are removed.
  Static predicate pushdown and DataFusion residual filters still apply.
- Retained file descriptors are not charged to the query memory pool.
- Metrics use upstream `bytes_scanned` and output metrics, not `files_opened`.
- The plan wire format is incompatible with the previous DFD sources. Upgrade
  coordinators and workers together and regenerate persisted plans. Plans may
  contain storage credentials or decryption keys; use trusted encrypted transport.

```bash
cargo test -p datafusion-distributed-iceberg -p datafusion-distributed-iceberg-test-tools
```

Tests generate real tables through `datafusion-distributed-iceberg-test-tools`.
Local benchmarks remain in `datafusion-distributed-iceberg-benchmarks`.
