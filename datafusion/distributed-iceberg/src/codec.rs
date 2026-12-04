use std::sync::Arc;

use datafusion::common::Result;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::physical_plan::{PhysicalExtensionCodec, PhysicalProtoConverterExtension};
use iceberg::io::StorageFactory;
use iceberg_datafusion::codec::IcebergPhysicalCodec;
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;

use crate::IcebergFileIOCodec;
use crate::config::{reader_config, task_context_with_config};
use crate::file_io_codec::FileIOCodec;

/// Adapts DFD's storage and reader configuration to the upstream eager codec.
/// The plan format, task serialization and data source belong to datafusion-iceberg.
#[derive(Debug, Clone)]
pub struct IcebergCodec {
    iceberg_runtime: iceberg::Runtime,
    file_io_codec: FileIOCodec,
}

impl IcebergCodec {
    /// Creates a codec using storage and runtime configured on this process.
    pub fn new(
        storage_factory: Arc<dyn StorageFactory>,
        iceberg_runtime: iceberg::Runtime,
    ) -> Self {
        Self {
            iceberg_runtime,
            file_io_codec: FileIOCodec::new(storage_factory),
        }
    }

    /// Overrides storage serialization while retaining upstream plan serialization.
    pub fn with_file_io_codec(mut self, codec: Arc<dyn IcebergFileIOCodec>) -> Self {
        self.file_io_codec.custom = Some(codec);
        self
    }

    fn upstream(&self) -> IcebergPhysicalCodec {
        IcebergPhysicalCodec::new(self.iceberg_runtime.clone())
            .with_file_io_codec(Arc::new(self.file_io_codec.clone()))
    }
}

impl Default for IcebergCodec {
    fn default() -> Self {
        Self::new(
            Arc::new(OpenDalResolvingStorageFactory::new()),
            iceberg::Runtime::current(),
        )
    }
}

impl PhysicalExtensionCodec for IcebergCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let context = task_context_with_config(ctx, reader_config(ctx.session_config()));
        self.upstream()
            .try_decode(buf, inputs, &context, proto_converter)
    }

    fn try_encode(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        self.upstream().try_encode(node, buf, proto_converter)
    }
}
