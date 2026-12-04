use std::sync::Arc;

use datafusion::common::Result;
use datafusion::datasource::source::{DataSource, DataSourceExec};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_distributed::{
    DistributedLeafExec, ScaleUpLeafNodeEvent, ScaleUpLeafNodeEventResponse,
};

use iceberg_datafusion::read::IcebergDataSource;

use crate::assignment::{assign_files, eager_provider, with_file_groups};

/// Like DFD's FileScanConfig scale-up handler, build one scan variant per task
/// before routing. This handler chooses task assignments; each source retains
/// the resulting local groups for routing, transport, and execution.
///
/// ```
/// use datafusion::execution::SessionStateBuilder;
/// use datafusion_distributed::DistributedExt;
/// use datafusion_distributed_iceberg::iceberg_scale_up;
///
/// let builder = SessionStateBuilder::new()
///     .with_distributed_scale_up_leaf_node_handler(iceberg_scale_up);
/// ```
pub fn iceberg_scale_up(ev: ScaleUpLeafNodeEvent) -> Option<Result<ScaleUpLeafNodeEventResponse>> {
    let exec = ev.plan.downcast_ref::<DataSourceExec>()?;
    let source = exec.data_source().downcast_ref::<IcebergDataSource>()?;
    let provider = eager_provider(source)?;
    if ev.task_count <= 1 {
        return None;
    }
    Some((|| {
        let partitions_per_task = source.output_partitioning().partition_count();
        let assignments = assign_files(provider.tasks(), ev.task_count, partitions_per_task)?;
        let sources = assignments
            .into_iter()
            .map(|groups| with_file_groups(source, groups))
            .collect::<Result<Vec<_>>>()?;
        let variants = sources
            .into_iter()
            .map(|source| DataSourceExec::from_data_source(source) as Arc<dyn ExecutionPlan>);
        let plan = DistributedLeafExec::try_new(Arc::clone(ev.plan), variants)?;
        Ok(ScaleUpLeafNodeEventResponse::new(Arc::new(plan)))
    })())
}
