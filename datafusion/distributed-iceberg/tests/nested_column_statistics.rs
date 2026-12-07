mod tests {
    use std::error::Error;
    use std::sync::Arc;

    use datafusion::arrow::array::{Int32Array, RecordBatch, StructArray};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::ColumnStatistics;
    use datafusion::common::stats::Precision;
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
    use datafusion_distributed_iceberg::IcebergExt;
    use datafusion_distributed_iceberg_test_tools::{FixtureCatalog, IcebergTestHarness};
    use iceberg::TableIdent;
    use iceberg::spec::{NestedField, PrimitiveType, Schema, StructType, Type};

    #[tokio::test]
    async fn eager_struct_size_sums_its_leaf_sizes() -> Result<(), Box<dyn Error>> {
        let pair = StructType::new(vec![
            NestedField::optional(2, "x", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(3, "y", Type::Primitive(PrimitiveType::Int)).into(),
        ]);
        let schema = Schema::builder()
            .with_fields([NestedField::optional(1, "point", Type::Struct(pair)).into()])
            .build()?;
        let mut table = FixtureCatalog::try_new()
            .await?
            .table(TableIdent::from_strs(["default", "points"])?, schema)
            .create()
            .await?;
        let point = StructArray::new(
            vec![
                Field::new("x", DataType::Int32, true),
                Field::new("y", DataType::Int32, true),
            ]
            .into(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![3, 4])),
            ],
            None,
        );
        let batch = RecordBatch::try_from_iter([("point", Arc::new(point) as _)])?;
        let files = table.append().file(batch).commit().await?;
        let sizes = files[0].column_sizes();
        assert_eq!(sizes.len(), 2);

        let harness = IcebergTestHarness::builder()
            .with_session_extension(|state| state.with_iceberg_integration(Default::default()))
            .with_table(table)
            .with_config_option("iceberg.eager_file_planning", true)
            .with_config_option("iceberg.column_stats_enabled", true)
            .build()
            .await?;
        let plan = harness.scan().await?;
        let stats = StatisticsContext::new().compute(plan.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(
            stats.column_statistics,
            [ColumnStatistics {
                byte_size: Precision::Inexact(sizes.values().sum::<u64>() as usize),
                ..ColumnStatistics::new_unknown()
            }]
        );
        Ok(())
    }
}
