# DataFusion Distributed Iceberg

Read-only Apache Iceberg tables for DataFusion Distributed, using the upstream
DataFusion–Iceberg table provider, factory, source, task provider and physical codec.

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
DFD-specific table provider or data source, or DFD Iceberg protobuf plan format.

DFD sizes tasks from selected input file lengths, bounded by file count. For
multiple tasks it assigns largest files to the least-loaded task, then cycles
that task's local partitions. File identity breaks size ties; file count and task
index break equal-load ties. Routing sees these assigned variants before they
are serialized. Single-task scans retain upstream grouping; empty discovery has
one empty partition.

`IcebergDataSource` and `EagerFileScanTaskProvider` are upstream types re-exported
by this crate. Inspect `file_scan_task_provider()`, downcast it through `Any`, and
use `tasks()` or `groups()` for routing and assignment inspection.
The integration registers upstream `IcebergPhysicalCodec` directly with the
process-local runtime. Its default FileIO serialization carries the storage
configuration and factory to workers. DFD does not implement a physical-plan
codec, a FileIO codec, or a storage serialization envelope.

## Configuration and statistics

The integration registers upstream `IcebergDataFusionConfig` and enables
`iceberg.execution.eager_file_planning`. It defaults
`iceberg.execution.data_file_concurrency_limit` to 8 when installing a new config;
`iceberg.execution.column_stats_enabled` enables column metrics. Reader pruning,
page indexes and bloom filters follow DataFusion's Parquet settings and defaults.
There is no separate DFD Iceberg config or reader translation.

A typed `ArrowReaderOptions` session extension overrides reader settings; install
it on every participant because typed extensions are not automatically transported.
Explicit reader objects are not serialized.

For programmatic tables use the re-exported upstream `IcebergTableProvider` and
`IcebergCatalogProvider`. Configure them with `IcebergTableProviderOptions`:

```rust
let catalog = IcebergCatalogProvider::catalog_builder(client)
    .with_table_options(IcebergTableProviderOptions {
        runtime: Some(runtime),
        read_only: true,
    })
    .build().await?;
```

The SQL factory is also upstream and receives these options during integration
registration. It handles `iceberg.snapshot_id` without passing it to storage.
Manually registered live catalogs must explicitly disable writes when used for
this read-only distributed integration.

Rows come from assigned file record counts. Optional column metrics travel with
the tasks and are aggregated for each assignment and partition. Predicates,
deletes and splits make row counts inexact and suppress column estimates for the
affected assignment. Missing metrics stay unknown. Fixed-width byte estimates
use Arrow output widths, not compressed file lengths; fetch is per partition.

Selected-snapshot Theta metadata NDVs remain on the complete coordinator provider.
They are not copied into worker assignments or decoded providers. No Puffin file
is read to obtain these metadata estimates.

## Custom FileIO

The default uses upstream FileIO serialization without any custom hook.
`IcebergIntegrationOptions::storage_factory` configures the upstream SQL table
factory; it is not substituted for the serialized factory during worker decoding.

If an application needs custom FileIO reconstruction, implement upstream
`FileIOCodec::try_encode` and `try_decode` and supply it through
`IcebergIntegrationOptions::file_io_codec` on all participants. The trait is
re-exported unchanged, and its decoder receives the worker's `TaskContext`.

## Draft limitations

This draft pins a companion upstream branch combining codec PR #158, eager
column statistics, and table/catalog configuration. Replace the temporary Git pin after those changes land.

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
