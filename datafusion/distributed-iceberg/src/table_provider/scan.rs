use crate::IcebergConfig;
use crate::config::{reader_config, task_context_with_config};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{Result, exec_err};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::Expr;
use iceberg::arrow::ArrowReaderBuilder;
use iceberg::table::Table;
use iceberg_datafusion::IcebergDataFusionConfig;
use iceberg_datafusion::read::{FileScanTaskProviderBuilder, IcebergDataSource};
use iceberg_datafusion::to_datafusion_error;
use std::sync::Arc;
use tokio::sync::oneshot;

/// Options for planning an upstream Iceberg scan.
#[derive(Default, Clone)]
pub(crate) struct IcebergDataSourceOptions<'a> {
    pub(crate) snapshot_id: Option<i64>,
    pub(crate) projection: Option<&'a [usize]>,
    pub(crate) fetch: Option<usize>,
    pub(crate) filters: &'a [Expr],
    pub(crate) iceberg_runtime: Option<iceberg::Runtime>,
}

pub(crate) async fn plan_scan(
    table: Table,
    schema: SchemaRef,
    opts: IcebergDataSourceOptions<'_>,
    context: Arc<TaskContext>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let output_schema = match opts.projection {
        None => schema,
        Some(projection) => Arc::new(schema.project(projection)?),
    };
    let runtime = opts
        .iceberg_runtime
        .unwrap_or_else(iceberg::Runtime::current);
    let file_io = table.file_io().clone();
    let config = reader_config(context.session_config());
    // Upstream discovery settings apply only to this planning context. Workers
    // receive the discovered tasks and retain DFD's registered reader options.
    let planning_config = config
        .clone()
        .with_option_extension(IcebergDataFusionConfig::default())
        .set_bool("iceberg.execution.eager_file_planning", true)
        .set_bool(
            "iceberg.execution.column_stats_enabled",
            IcebergConfig::from_task_context(&context).column_stats_enabled,
        );
    let builder = FileScanTaskProviderBuilder::new(
        Arc::new(task_context_with_config(&context, planning_config)),
        table.with_runtime(runtime.clone()),
        Arc::clone(&output_schema),
    )
    .with_snapshot_id(opts.snapshot_id)
    .with_filters(opts.filters);
    // Discovery runs on the configured I/O runtime and stops if planning is dropped.
    let (_cancel_on_drop, canceled) = oneshot::channel::<()>();
    let task = runtime.io().spawn(async move {
        tokio::select! {
            _ = canceled => exec_err!("Iceberg scan planning canceled"),
            provider = builder.build() => provider,
        }
    });
    let provider = task.await.map_err(to_datafusion_error)??;
    let reader = ArrowReaderBuilder::new(file_io.clone(), runtime);
    let source = IcebergDataSource::builder(&config, output_schema, file_io, reader, provider)
        .with_fetch(opts.fetch)
        .build()?;
    // Keep the complete provider (including snapshot NDVs) on the coordinator.
    // The scale-up handler replaces it with per-worker assignments when needed.
    Ok(DataSourceExec::from_data_source(source))
}
