//! Read-only Apache Iceberg integration for DataFusion Distributed.
//!
//! Scans use datafusion-iceberg's data source, task provider and physical codec.
//! This crate supplies distributed assignment and process-local storage/runtime
//! configuration. File discovery completes on the coordinator before distribution.

mod assignment;
mod distributed_desired_task_count_handler;
mod distributed_scale_up_handler;
mod iceberg_ext;

pub use distributed_desired_task_count_handler::iceberg_desired_task_count;
pub use distributed_scale_up_handler::iceberg_scale_up;
pub use iceberg_datafusion::codec::{FileIOCodec, IcebergPhysicalCodec};
pub use iceberg_datafusion::read::{EagerFileScanTaskProvider, IcebergDataSource};
pub use iceberg_datafusion::{
    IcebergCatalogProvider, IcebergDataFusionConfig, IcebergTableProvider,
    IcebergTableProviderFactory, IcebergTableProviderOptions,
};
pub use iceberg_ext::{IcebergExt, IcebergIntegrationOptions};

pub use iceberg;
