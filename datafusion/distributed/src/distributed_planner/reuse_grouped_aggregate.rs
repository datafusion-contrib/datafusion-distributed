// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Reuse a grouped aggregate that both qualifies keys and is aggregated again.

use std::mem::size_of_val;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{ArrayRef, ArrowNativeTypeOp, ArrowNumericType, AsArray};
use datafusion::arrow::datatypes::{
    ArrowNativeType, DataType, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type,
    Int64Type, UInt64Type,
};
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{
    Column, DFSchemaRef, NullEquality, Result, ScalarValue, exec_err, internal_err, not_impl_err,
    plan_err,
};
use datafusion::datasource::DefaultTableSource;
use datafusion::datasource::listing::ListingTable;
use datafusion::execution::{FunctionRegistry, SessionState, SessionStateBuilder};
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::expr::{AggregateFunction, BinaryExpr};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, Aggregate, AggregateUDF, AggregateUDFImpl, Coercion, DistinctHandling, Expr,
    ExprSchemable, Join, JoinConstraint, JoinType, LogicalPlan, Operator, Projection, Signature,
    TableScan, TableType, TypeSignature, TypeSignatureClass, Volatility,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

const MERGE_SUM_NAME: &str = "__datafusion_distributed_merge_sum";

pub(crate) fn with_grouped_aggregate_result_merger(
    mut builder: SessionStateBuilder,
) -> SessionStateBuilder {
    let functions = builder.aggregate_functions().get_or_insert_with(Vec::new);
    if !functions
        .iter()
        .any(|function| function.name() == MERGE_SUM_NAME)
    {
        functions.push(merge_sum_udaf());
    }
    builder
}

pub(crate) fn register_grouped_aggregate_result_merger(state: &mut SessionState) -> Result<()> {
    let merger = merge_sum_udaf();
    match state.udaf(MERGE_SUM_NAME) {
        Ok(registered) if registered.as_ref() == merger.as_ref() => Ok(()),
        Ok(_) => plan_err!(
            "aggregate function name {MERGE_SUM_NAME} is reserved by datafusion-distributed"
        ),
        Err(_) => {
            state.register_udaf(merger)?;
            Ok(())
        }
    }
}

pub(crate) fn with_reuse_grouped_aggregate(builder: SessionStateBuilder) -> SessionStateBuilder {
    with_grouped_aggregate_result_merger(builder)
        .with_optimizer_rule(Arc::new(ReuseGroupedAggregate::new()))
}

fn supports_exact_result_reaggregation(arg_types: &[DataType]) -> bool {
    matches!(
        arg_types,
        [DataType::Int64
            | DataType::UInt64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)]
    )
}

fn merge_sum_udaf() -> Arc<AggregateUDF> {
    static INSTANCE: LazyLock<Arc<AggregateUDF>> =
        LazyLock::new(|| Arc::new(AggregateUDF::from(MergeSum::new())));
    Arc::clone(&INSTANCE)
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct MergeSum {
    signature: Signature,
}

impl MergeSum {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Exact(vec![DataType::Int64]),
                    TypeSignature::Exact(vec![DataType::UInt64]),
                    TypeSignature::Coercible(vec![Coercion::new_exact(
                        TypeSignatureClass::Decimal,
                    )]),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl AggregateUDFImpl for MergeSum {
    fn name(&self) -> &str {
        MERGE_SUM_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if supports_exact_result_reaggregation(arg_types) {
            Ok(arg_types[0].clone())
        } else {
            exec_err!("{MERGE_SUM_NAME} does not support argument types {arg_types:?}")
        }
    }

    fn accumulator(
        &self,
        args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> Result<Box<dyn Accumulator>> {
        if args.is_distinct {
            return not_impl_err!("{MERGE_SUM_NAME}(DISTINCT) is not available");
        }
        macro_rules! accumulator {
            ($ty:ty, $data_type:expr) => {
                Ok(Box::new(MergeSumAccumulator::<$ty>::new($data_type)) as Box<dyn Accumulator>)
            };
        }
        match args.return_field.data_type().clone() {
            DataType::Int64 => accumulator!(Int64Type, DataType::Int64),
            DataType::UInt64 => accumulator!(UInt64Type, DataType::UInt64),
            data_type @ DataType::Decimal32(_, _) => {
                accumulator!(Decimal32Type, data_type)
            }
            data_type @ DataType::Decimal64(_, _) => {
                accumulator!(Decimal64Type, data_type)
            }
            data_type @ DataType::Decimal128(_, _) => {
                accumulator!(Decimal128Type, data_type)
            }
            data_type @ DataType::Decimal256(_, _) => {
                accumulator!(Decimal256Type, data_type)
            }
            data_type => not_impl_err!("{MERGE_SUM_NAME} does not support {data_type}"),
        }
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }

    fn distinct_handling(&self) -> DistinctHandling {
        DistinctHandling::Unsupported
    }
}

struct MergeSumAccumulator<T: ArrowNumericType> {
    sum: Option<T::Native>,
    data_type: DataType,
}

impl<T: ArrowNumericType> std::fmt::Debug for MergeSumAccumulator<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("MergeSumAccumulator")
            .field(&self.data_type)
            .finish()
    }
}

impl<T: ArrowNumericType> MergeSumAccumulator<T> {
    fn new(data_type: DataType) -> Self {
        Self {
            sum: None,
            data_type,
        }
    }
}

impl<T: ArrowNumericType> Accumulator for MergeSumAccumulator<T> {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = values[0].as_primitive::<T>();
        if let Some(value) = datafusion::arrow::compute::sum(values) {
            let sum = self.sum.get_or_insert_with(|| T::Native::usize_as(0));
            *sum = sum.add_wrapping(value);
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        ScalarValue::new_primitive::<T>(self.sum, &self.data_type)
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }
}

/// Reuses a grouped aggregate behind a semi join instead of scanning and
/// aggregating the same input again.
#[derive(Debug, Default)]
struct ReuseGroupedAggregate;

impl ReuseGroupedAggregate {
    fn new() -> Self {
        Self
    }
}

impl OptimizerRule for ReuseGroupedAggregate {
    fn name(&self) -> &str {
        "reuse_grouped_aggregate"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Aggregate(aggregate) = &plan else {
            return Ok(Transformed::no(plan));
        };
        match rewrite_aggregate(aggregate, config).transpose()? {
            Some(rewritten) => Ok(Transformed::yes(rewritten)),
            None => Ok(Transformed::no(plan)),
        }
    }
}

/// Returns `None` when the strict pattern does not match. Once it does match,
/// construction errors are returned to the optimizer rather than hidden.
fn rewrite_aggregate(
    outer: &Aggregate,
    config: &dyn OptimizerConfig,
) -> Option<Result<LogicalPlan>> {
    let [outer_expr] = outer.aggr_expr.as_slice() else {
        return None;
    };
    let (outer_function, outer_value) = plain_reaggregatable(outer_expr)?;

    let LogicalPlan::Join(semi_join) = outer.input.as_ref() else {
        return None;
    };
    if !simple_join(semi_join, JoinType::LeftSemi) {
        return None;
    }
    let [(semi_left_expr, semi_right_expr)] = semi_join.on.as_slice() else {
        return None;
    };
    let (Expr::Column(semi_left), Expr::Column(semi_right)) = (semi_left_expr, semi_right_expr)
    else {
        return None;
    };

    let (projection, inner_join) = match semi_join.left.as_ref() {
        LogicalPlan::Projection(projection) => {
            let LogicalPlan::Join(inner_join) = projection.input.as_ref() else {
                return None;
            };
            (Some(projection), inner_join)
        }
        LogicalPlan::Join(inner_join) => (None, inner_join),
        _ => return None,
    };
    let (dimension_key, fact_key) = single_equi_join_columns(inner_join)?;
    let fact = FactInput::try_new(inner_join.right.as_ref())?;

    if !inner_join
        .left
        .schema()
        .is_column_from_schema(dimension_key)
        || fact.schema.is_column_from_schema(dimension_key)
        || !fact.schema.is_column_from_schema(fact_key)
        || inner_join.left.schema().is_column_from_schema(fact_key)
    {
        return None;
    }

    let projected_semi_key = projection_input_column(projection, semi_left)?;
    if &projected_semi_key != dimension_key {
        return None;
    }
    let projected_value = projection_input_column(projection, outer_value)?;
    if !fact.schema.is_column_from_schema(&projected_value)
        || inner_join
            .left
            .schema()
            .is_column_from_schema(&projected_value)
    {
        return None;
    }

    // Grouping by a fact-side expression would not survive replacing fact rows
    // with one partial result per key.
    for group_expr in &outer.group_expr {
        let Expr::Column(group_column) = unalias(group_expr) else {
            return None;
        };
        let input_column = projection_input_column(projection, group_column)?;
        if !inner_join
            .left
            .schema()
            .is_column_from_schema(&input_column)
            || fact.schema.is_column_from_schema(&input_column)
        {
            return None;
        }
    }

    let fact_key_index = fact.schema.index_of_column(fact_key).ok()?;
    let fact_value_index = fact.schema.index_of_column(&projected_value).ok()?;
    if fact_key_index == fact_value_index {
        return None;
    }

    // The rebuilt fact input contains only the join key and aggregate result.
    // Reject projections that would need any other fact column or expression.
    if let Some(projection) = projection {
        for expr in &projection.expr {
            let Expr::Column(column) = unalias(expr) else {
                return None;
            };
            let in_dimension = inner_join.left.schema().is_column_from_schema(column);
            let in_fact = fact.schema.is_column_from_schema(column);
            if in_dimension == in_fact {
                return None;
            }
            if in_fact {
                let index = fact.schema.index_of_column(column).ok()?;
                if index != fact_key_index && index != fact_value_index {
                    return None;
                }
            }
        }
    }

    let LogicalPlan::SubqueryAlias(qualifier_alias) = semi_join.right.as_ref() else {
        return None;
    };
    let LogicalPlan::Projection(qualifier_projection) = qualifier_alias.input.as_ref() else {
        return None;
    };
    if qualifier_projection.expr.len() != 1 {
        return None;
    }
    let qualifier_key_index = qualifier_alias.schema.index_of_column(semi_right).ok()?;
    let qualifier_projected_key = qualifier_projection
        .expr
        .get(qualifier_key_index)
        .and_then(unalias_column)?;

    let LogicalPlan::Filter(qualifier_filter) = qualifier_projection.input.as_ref() else {
        return None;
    };
    let LogicalPlan::Aggregate(qualifier_aggregate) = qualifier_filter.input.as_ref() else {
        return None;
    };
    let [qualifier_group] = qualifier_aggregate.group_expr.as_slice() else {
        return None;
    };
    let Expr::Column(qualifier_group) = unalias(qualifier_group) else {
        return None;
    };
    if qualifier_aggregate
        .schema
        .index_of_column(qualifier_projected_key)
        .ok()?
        != 0
        || qualifier_projected_key != qualifier_group
    {
        return None;
    }
    let [qualifier_expr] = qualifier_aggregate.aggr_expr.as_slice() else {
        return None;
    };
    let (qualifier_function, qualifier_value) = plain_reaggregatable(qualifier_expr)?;
    if outer_function.func != qualifier_function.func {
        return None;
    }
    let LogicalPlan::TableScan(qualifier_scan) = qualifier_aggregate.input.as_ref() else {
        return None;
    };
    if !same_scan(fact.scan, qualifier_scan) {
        return None;
    }

    let fact_key_scan_index = fact.scan_index(fact_key)?;
    let fact_value_scan_index = fact.scan_index(&projected_value)?;
    if fact_key_scan_index != scan_column_index(qualifier_scan, qualifier_group)?
        || fact_value_scan_index != scan_column_index(qualifier_scan, qualifier_value)?
    {
        return None;
    }

    let outer_type = Expr::Column(projected_value.clone())
        .get_type(inner_join.schema.as_ref())
        .ok()?;
    let qualifier_type = Expr::Column(qualifier_value.clone())
        .get_type(qualifier_scan.projected_schema.as_ref())
        .ok()?;
    if outer_type != qualifier_type {
        return None;
    }
    if outer_function.func.as_ref() != sum_udaf().as_ref()
        || !supports_exact_result_reaggregation(std::slice::from_ref(&outer_type))
    {
        return None;
    }
    let result_merger = merge_sum_udaf();
    let result_merger = registered_result_merger(&result_merger, config.function_registry())?;

    Some(build_replacement(Replacement {
        outer,
        result_merger: &result_merger,
        projection,
        inner_join,
        fact_schema: fact.schema,
        fact_key_index,
        fact_value_index,
        qualifier_filter,
    }))
}

fn registered_result_merger(
    result_merger: &Arc<AggregateUDF>,
    registry: Option<&dyn datafusion::logical_expr::registry::FunctionRegistry>,
) -> Option<Arc<AggregateUDF>> {
    let registry = registry?;
    let registered = registry.udaf(result_merger.name()).ok()?;
    (registered.as_ref() == result_merger.as_ref()).then_some(registered)
}

fn plain_reaggregatable(expr: &Expr) -> Option<(&AggregateFunction, &Column)> {
    let Expr::AggregateFunction(function) = unalias(expr) else {
        return None;
    };
    if function.params.distinct
        || function.params.filter.is_some()
        || !function.params.order_by.is_empty()
        || function.params.null_treatment.is_some()
    {
        return None;
    }
    let [Expr::Column(column)] = function.params.args.as_slice() else {
        return None;
    };
    if function.func.as_ref() != sum_udaf().as_ref() {
        return None;
    }
    Some((function, column))
}

fn simple_join(join: &Join, join_type: JoinType) -> bool {
    simple_join_semantics(join, join_type) && join.filter.is_none()
}

fn simple_join_semantics(join: &Join, join_type: JoinType) -> bool {
    join.join_type == join_type
        && join.join_constraint == JoinConstraint::On
        && join.null_equality == NullEquality::NullEqualsNothing
        && !join.null_aware
        && join.null_aware_value_keys == 0
}

/// Accepts either a canonical equijoin key or the strict residual form emitted
/// by `PushDownFilter` for comma joins. The returned columns are oriented as
/// `(dimension, fact)` regardless of the predicate's operand order.
fn single_equi_join_columns(join: &Join) -> Option<(&Column, &Column)> {
    if !simple_join_semantics(join, JoinType::Inner) {
        return None;
    }

    let (first, second) = match (join.on.as_slice(), &join.filter) {
        ([(Expr::Column(first), Expr::Column(second))], None) => (first, second),
        (
            [],
            Some(Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::Eq,
                right,
            })),
        ) => {
            let (Expr::Column(first), Expr::Column(second)) = (left.as_ref(), right.as_ref())
            else {
                return None;
            };
            (first, second)
        }
        _ => return None,
    };

    if join.left.schema().is_column_from_schema(first)
        && join.right.schema().is_column_from_schema(second)
    {
        Some((first, second))
    } else if join.left.schema().is_column_from_schema(second)
        && join.right.schema().is_column_from_schema(first)
    {
        Some((second, first))
    } else {
        None
    }
}

fn unalias(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(alias) = expr {
        expr = &alias.expr;
    }
    expr
}

fn unalias_column(expr: &Expr) -> Option<&Column> {
    let Expr::Column(column) = unalias(expr) else {
        return None;
    };
    Some(column)
}

fn projection_input_column(projection: Option<&Projection>, output: &Column) -> Option<Column> {
    let Some(projection) = projection else {
        return Some(output.clone());
    };
    let index = projection.schema.index_of_column(output).ok()?;
    projection.expr.get(index).and_then(unalias_column).cloned()
}

struct FactInput<'a> {
    schema: &'a DFSchemaRef,
    scan: &'a TableScan,
}

impl<'a> FactInput<'a> {
    fn try_new(plan: &'a LogicalPlan) -> Option<Self> {
        match plan {
            LogicalPlan::TableScan(scan) => Some(Self {
                schema: &scan.projected_schema,
                scan,
            }),
            LogicalPlan::SubqueryAlias(alias) => {
                let LogicalPlan::TableScan(scan) = alias.input.as_ref() else {
                    return None;
                };
                Some(Self {
                    schema: &alias.schema,
                    scan,
                })
            }
            _ => None,
        }
    }

    fn scan_index(&self, column: &Column) -> Option<usize> {
        let projected_index = self.schema.index_of_column(column).ok()?;
        Some(
            self.scan
                .projection
                .as_ref()
                .map_or(projected_index, |projection| projection[projected_index]),
        )
    }
}

fn scan_column_index(scan: &TableScan, column: &Column) -> Option<usize> {
    let projected_index = scan.projected_schema.index_of_column(column).ok()?;
    Some(
        scan.projection
            .as_ref()
            .map_or(projected_index, |projection| projection[projected_index]),
    )
}

fn same_scan(left: &TableScan, right: &TableScan) -> bool {
    // Reusing one scan also reuses its expression evaluation and row selection.
    // Keep the first version deliberately strict: only base tables, with no
    // pushed filters or order-sensitive fetch/skip semantics. Views and
    // streams can produce different rows each time they are evaluated.
    left.source.table_type() == TableType::Base
        && left
            .source
            .downcast_ref::<DefaultTableSource>()
            .is_some_and(|source| {
                source
                    .table_provider
                    .downcast_ref::<ListingTable>()
                    .is_some()
            })
        && left.source.get_logical_plan().is_none()
        && left.filters.is_empty()
        && left.fetch.is_none()
        && left.skip.is_none()
        && left.statistics_requests == right.statistics_requests
        && left == right
        && Arc::ptr_eq(&left.source, &right.source)
}

#[derive(Clone, Copy)]
struct Replacement<'a> {
    outer: &'a Aggregate,
    result_merger: &'a Arc<AggregateUDF>,
    projection: Option<&'a Projection>,
    inner_join: &'a Join,
    fact_schema: &'a DFSchemaRef,
    fact_key_index: usize,
    fact_value_index: usize,
    qualifier_filter: &'a datafusion::logical_expr::Filter,
}

fn build_replacement(replacement: Replacement<'_>) -> Result<LogicalPlan> {
    let Replacement {
        outer,
        result_merger,
        projection,
        inner_join,
        fact_schema,
        fact_key_index,
        fact_value_index,
        qualifier_filter,
    } = replacement;
    let filtered = Arc::new(LogicalPlan::Filter(qualifier_filter.clone()));
    let key = Expr::Column(Column::from(filtered.schema().qualified_field(0)));
    let value = Expr::Column(Column::from(filtered.schema().qualified_field(1)));
    let (key_qualifier, key_field) = fact_schema.qualified_field(fact_key_index);
    let (value_qualifier, value_field) = fact_schema.qualified_field(fact_value_index);
    let grouped_fact = LogicalPlan::Projection(Projection::try_new(
        vec![
            key.alias_qualified_with_metadata(
                key_qualifier.cloned(),
                key_field.name(),
                Some(FieldMetadata::from(key_field.as_ref())),
            ),
            value.alias_qualified_with_metadata(
                value_qualifier.cloned(),
                value_field.name(),
                Some(FieldMetadata::from(value_field.as_ref())),
            ),
        ],
        filtered,
    )?);

    let joined = LogicalPlan::Join(
        Join::try_new(
            Arc::clone(&inner_join.left),
            Arc::new(grouped_fact),
            inner_join.on.clone(),
            inner_join.filter.clone(),
            JoinType::Inner,
            JoinConstraint::On,
            NullEquality::NullEqualsNothing,
            false,
        )?
        .with_null_aware_value_keys(inner_join.null_aware_value_keys),
    );
    let aggregate_input = if let Some(projection) = projection {
        Arc::new(LogicalPlan::Projection(Projection::try_new(
            projection.expr.clone(),
            Arc::new(joined),
        )?))
    } else {
        Arc::new(joined)
    };
    let [outer_expr] = outer.aggr_expr.as_slice() else {
        return internal_err!("expected one outer aggregate expression");
    };
    let Expr::AggregateFunction(mut merged_function) = unalias(outer_expr).clone() else {
        return internal_err!("expected an outer aggregate function");
    };
    merged_function.func = Arc::clone(result_merger);
    let aggregate_index = outer.schema.fields().len() - 1;
    let (qualifier, field) = outer.schema.qualified_field(aggregate_index);
    let merged_expr = Expr::AggregateFunction(merged_function).alias_qualified_with_metadata(
        qualifier.cloned(),
        field.name(),
        Some(FieldMetadata::from(field.as_ref())),
    );
    let rewritten = LogicalPlan::Aggregate(Aggregate::try_new(
        aggregate_input,
        outer.group_expr.clone(),
        vec![merged_expr],
    )?);

    if rewritten.schema() != &outer.schema {
        return internal_err!(
            "result reaggregation changed the aggregate schema from {:?} to {:?}",
            outer.schema,
            rewritten.schema()
        );
    }
    Ok(rewritten)
}

#[cfg(test)]
mod tests {
    use super::*;

    use datafusion::arrow::array::Decimal128Array;
    use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
    use datafusion::datasource::file_format::csv::CsvFormat;
    use datafusion::datasource::listing::{ListingOptions, ListingTableConfig, ListingTableUrl};
    use datafusion::datasource::provider_as_source;
    use datafusion::logical_expr::{TableScanBuilder, TableSource};

    #[derive(Debug)]
    struct CustomSource(SchemaRef);

    impl TableSource for CustomSource {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.0)
        }
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]))
    }

    fn scan(source: Arc<dyn TableSource>) -> TableScan {
        TableScanBuilder::new("t", source).build().unwrap()
    }

    fn listing_source() -> Arc<dyn TableSource> {
        let options = ListingOptions::new(Arc::new(CsvFormat::default()));
        let config = ListingTableConfig::new(
            ListingTableUrl::parse("file:///unused/reuse-grouped-aggregate-test").unwrap(),
        )
        .with_listing_options(options)
        .with_schema(schema());
        provider_as_source(Arc::new(ListingTable::try_new(config).unwrap()))
    }

    #[test]
    fn same_scan_requires_built_in_listing_source_and_identity() {
        let custom: Arc<dyn TableSource> = Arc::new(CustomSource(schema()));
        let custom = scan(custom);
        assert!(!same_scan(&custom, &custom));

        let source = listing_source();
        let left = scan(Arc::clone(&source));
        let right = scan(source);
        assert!(same_scan(&left, &right));

        let nonidentical = scan(listing_source());
        assert_eq!(left, nonidentical);
        assert!(!same_scan(&left, &nonidentical));
    }

    #[test]
    fn merge_sum_preserves_decimal_null_and_wrapping_semantics() {
        let data_type = DataType::Decimal128(38, 2);
        let mut accumulator = MergeSumAccumulator::<Decimal128Type>::new(data_type.clone());
        let max_decimal = 10_i128.pow(38) - 1;
        let first = Decimal128Array::from(vec![Some(max_decimal), None])
            .with_precision_and_scale(38, 2)
            .unwrap();
        let second = Decimal128Array::from(vec![Some(max_decimal)])
            .with_precision_and_scale(38, 2)
            .unwrap();

        accumulator.update_batch(&[Arc::new(first)]).unwrap();
        accumulator.update_batch(&[Arc::new(second)]).unwrap();
        assert_eq!(
            accumulator.evaluate().unwrap(),
            ScalarValue::Decimal128(Some(max_decimal.wrapping_add(max_decimal)), 38, 2)
        );

        let mut nulls = MergeSumAccumulator::<Decimal128Type>::new(data_type);
        let null = Decimal128Array::from(vec![None])
            .with_precision_and_scale(38, 2)
            .unwrap();
        nulls.update_batch(&[Arc::new(null)]).unwrap();
        assert_eq!(
            nulls.evaluate().unwrap(),
            ScalarValue::Decimal128(None, 38, 2)
        );
    }
}
