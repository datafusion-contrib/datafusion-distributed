use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{Result, exec_datafusion_err, plan_datafusion_err};
use datafusion::datasource::TableType;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use iceberg::arrow::schema_to_arrow_schema;

use super::scan::{IcebergDataSourceOptions, plan_scan};
use iceberg_datafusion::to_datafusion_error as df_err;

/// Static, read-only provider for a table or a specific snapshot.
#[derive(Debug, Clone)]
pub struct IcebergStaticTableProvider {
    table: iceberg::table::Table,
    snapshot_id: Option<i64>,
    schema: SchemaRef,
    iceberg_runtime: iceberg::Runtime,
}

impl IcebergStaticTableProvider {
    /// Creates a provider that reads the provided table snapshot, or the current snapshot
    /// if none provided.
    pub fn try_new(
        table: iceberg::table::Table,
        snapshot_id: Option<i64>,
        iceberg_runtime: iceberg::Runtime,
    ) -> Result<Self> {
        let table_schema = if let Some(snapshot_id) = snapshot_id {
            let snapshot = table
                .metadata()
                .snapshot_by_id(snapshot_id)
                .ok_or_else(|| {
                    plan_datafusion_err!(
                        "snapshot id {snapshot_id} not found in table {}",
                        table.identifier().name()
                    )
                })?;
            snapshot.schema(table.metadata()).map_err(df_err)?
        } else {
            Arc::clone(table.metadata().current_schema())
        };

        Ok(Self {
            table,
            snapshot_id,
            schema: Arc::new(schema_to_arrow_schema(&table_schema).map_err(df_err)?),
            iceberg_runtime,
        })
    }
}

#[async_trait]
impl TableProvider for IcebergStaticTableProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Guard for invalid snapshot id's
        if let Some(id) = self.snapshot_id
            && self.table.metadata().snapshot_by_id(id).is_none()
        {
            return Err(exec_datafusion_err!(
                "Snapshot {id} not found in table's metadata"
            ));
        }
        plan_scan(
            self.table.clone(),
            self.schema.clone(),
            IcebergDataSourceOptions {
                snapshot_id: self.snapshot_id,
                projection,
                filters,
                fetch: limit,
                iceberg_runtime: Some(self.iceberg_runtime.clone()),
            },
            state.task_ctx(),
        )
        .await
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }
}
