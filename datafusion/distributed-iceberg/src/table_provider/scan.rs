use crate::common::df_err;
use crate::common::scan_config::ScanConfig;
use crate::eager::assign_files;
use crate::eager::planned_files::PlannedFiles;
use crate::table_provider::column_statistics::{
    column_stats_names, compute_column_stats, selected_column_statistics,
};
use crate::{EagerIcebergDataSource, IcebergConfig, IcebergWorkUnitFeed, LazyIcebergDataSource};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::stats::Precision;
use datafusion::common::{Result, config_err, exec_err};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::Expr;
use datafusion_distributed::WorkUnitFeed;
use iceberg::table::Table;
use iceberg_datafusion::read::convert_filters_to_predicate;
use std::sync::Arc;
use tokio::sync::oneshot;

/// Optional fields for planning an eager or lazy Iceberg scan.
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
        None => schema.clone(),
        Some(projection) => Arc::new(schema.project(projection)?),
    };
    let projection = opts.projection.map(|v| {
        v.iter()
            .map(|p| schema.field(*p).name().clone())
            .collect::<Vec<String>>()
    });
    // Necessary for time-travel queries
    let table_snapshot = match opts.snapshot_id {
        Some(snapshot_id) => table.metadata().snapshot_by_id(snapshot_id),
        None => table.metadata().current_snapshot(),
    }
    .cloned();
    let predicates = convert_filters_to_predicate(opts.filters);
    let partitioning =
        Partitioning::UnknownPartitioning(context.session_config().target_partitions());
    let scan = ScanConfig::new(
        output_schema,
        partitioning.clone(),
        opts.fetch,
        table.file_io().clone(),
        opts.iceberg_runtime
            .unwrap_or_else(iceberg::Runtime::current),
        &context,
    );
    // The columns whose statistics are requested, with the schema that names them.
    let stats_fields = if IcebergConfig::from_task_context(&context).column_stats_enabled {
        let schema = match &table_snapshot {
            Some(snap) => snap.schema(table.metadata()).map_err(df_err)?,
            // empty table
            None => table.metadata().current_schema().clone(),
        };
        let fields = schema.as_struct().fields();
        let fields: Vec<_> = match opts.projection {
            Some(projection) => projection
                .iter()
                .map(|&idx| Arc::clone(&fields[idx]))
                .collect(),
            None => fields.to_vec(),
        };
        Some((schema, fields))
    } else {
        None
    };
    if IcebergConfig::from_task_context(&context).eager_file_planning {
        if partitioning.partition_count() == 0 {
            return config_err!("Iceberg scan requires at least one output partition");
        }
        let mut builder = table.scan();
        if let Some(snapshot_id) = opts.snapshot_id {
            builder = builder.snapshot_id(snapshot_id);
        }
        if let Some(columns) = &projection {
            builder = builder.select(columns);
        }
        if let Some(predicates) = &predicates {
            builder = builder.with_filter(predicates.clone());
        }
        if let Some((schema, fields)) = &stats_fields {
            // Keep each file's metrics on its task, so statistics need no second manifest pass.
            builder = builder.with_column_stats(column_stats_names(schema, fields)?);
        }
        let table_scan = builder.build().map_err(df_err)?;
        // File discovery runs on Iceberg's I/O runtime and is canceled if planning is dropped.
        let (_cancel_on_drop, canceled) = oneshot::channel::<()>();
        let planning_context = Arc::clone(&context);
        let task = scan.iceberg_runtime.io().spawn(async move {
            tokio::select! {
                _ = canceled => exec_err!("Iceberg scan planning canceled"),
                planned = PlannedFiles::collect(table_scan, &planning_context) => planned,
            }
        });
        let planned = Arc::new(task.await.map_err(df_err)??);
        let may_filter_rows = predicates.is_some()
            || planned
                .tasks()
                .iter()
                .any(|task| !task.deletes().is_empty());
        let mut statistics = planned.statistics(&scan.schema, may_filter_rows);
        if let Some((_, fields)) = &stats_fields
            && let Some(snapshot) = &table_snapshot
        {
            let column_stats =
                selected_column_statistics(&table, snapshot, fields, planned.tasks());
            if let Some(bytes) = column_stats.iter().try_fold(0_usize, |total, column| {
                total.checked_add(*column.byte_size.get_value()?)
            }) {
                statistics.total_byte_size = Precision::Inexact(bytes);
            }
            statistics.column_statistics = column_stats;
        }
        let partitions = assign_files(planned.tasks().iter(), 1, partitioning.partition_count())?
            .pop()
            .expect("one task was assigned");
        return Ok(DataSourceExec::from_data_source(EagerIcebergDataSource {
            scan,
            statistics: Arc::new(statistics),
            files: planned,
            partitions: partitions.into(),
        }));
    }
    let column_stats = if let Some((_, fields)) = stats_fields {
        let field_ids = fields.iter().map(|field| field.id).collect();
        Some(compute_column_stats(table.clone(), field_ids, table_snapshot.clone()).await?)
    } else {
        None
    };
    let feed = WorkUnitFeed::new(IcebergWorkUnitFeed {
        iceberg_table: table,
        snapshot_id: opts.snapshot_id,
        projection,
        predicates,
        partitioning,
        sync_manager: Default::default(),
    });
    Ok(DataSourceExec::from_data_source(LazyIcebergDataSource {
        scan,
        feed,
        table_snapshot,
        column_stats,
    }))
}
