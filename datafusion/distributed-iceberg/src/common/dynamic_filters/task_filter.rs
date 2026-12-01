//! Adds a filter to a `FileScanTask`.
//!
//! iceberg-rust has no API for this. A task's filter can't be changed, and iceberg-rust has no
//! public way to AND two bound filters. So we turn the task's filter back into an unbound one,
//! AND ours onto it, bind the result, and build a new task with it.

use iceberg::Result;
use iceberg::expr::{
    BinaryExpression, Bind, BoundPredicate, BoundReference, Predicate, Reference, SetExpression,
    UnaryExpression,
};
use iceberg::scan::FileScanTask;
use iceberg::spec::Schema;

/// Returns a copy of `task` whose filter is its existing filter AND `predicate`. Returns `None`
/// if that fails.
pub(crate) fn and_predicate(task: &FileScanTask, predicate: Predicate) -> Option<FileScanTask> {
    let combined = match task.predicate() {
        Some(existing) => unbind(existing, task.schema())?.and(predicate),
        None => predicate,
    };
    let combined = combined
        .bind(task.schema_ref(), task.case_sensitive())
        .ok()?;
    with_predicate(task, combined).ok()
}

/// Turns a bound predicate back into an unbound one, so we can AND it with another predicate and
/// bind it again.
/// Returns `None` if a column isn't in `schema`.
fn unbind(predicate: &BoundPredicate, schema: &Schema) -> Option<Predicate> {
    let reference = |column: &BoundReference| {
        schema
            .name_by_field_id(column.field().id)
            .map(Reference::new)
    };
    Some(match predicate {
        BoundPredicate::AlwaysTrue => Predicate::AlwaysTrue,
        BoundPredicate::AlwaysFalse => Predicate::AlwaysFalse,
        BoundPredicate::And(expr) => {
            let [left, right] = expr.inputs();
            unbind(left, schema)?.and(unbind(right, schema)?)
        }
        BoundPredicate::Or(expr) => {
            let [left, right] = expr.inputs();
            unbind(left, schema)?.or(unbind(right, schema)?)
        }
        BoundPredicate::Not(expr) => {
            let [inner] = expr.inputs();
            !unbind(inner, schema)?
        }
        BoundPredicate::Unary(expr) => {
            Predicate::Unary(UnaryExpression::new(expr.op(), reference(expr.term())?))
        }
        BoundPredicate::Binary(expr) => Predicate::Binary(BinaryExpression::new(
            expr.op(),
            reference(expr.term())?,
            expr.literal().clone(),
        )),
        BoundPredicate::Set(expr) => Predicate::Set(SetExpression::new(
            expr.op(),
            reference(expr.term())?,
            expr.literals().clone(),
        )),
    })
}

/// Returns a copy of `task` with `predicate` as its filter. Every other field is copied as is.
/// This is only required because iceberg-rust doesn't provide a way to add predicates to an existing FileScanTask
fn with_predicate(task: &FileScanTask, predicate: BoundPredicate) -> Result<FileScanTask> {
    FileScanTask::builder()
        .with_file_size_in_bytes(task.file_size_in_bytes())
        .with_start(task.start())
        .with_length(task.length())
        .with_record_count(task.record_count())
        .with_first_row_id(task.first_row_id())
        .with_data_sequence_number(task.data_sequence_number())
        .with_data_file_path(task.data_file_path().to_string())
        .with_data_file_format(task.data_file_format())
        .with_schema(task.schema_ref())
        .with_project_field_ids(task.project_field_ids().to_vec())
        .with_predicate(Some(predicate))
        .with_deletes(task.deletes().to_vec())
        .with_partition(task.partition().cloned())
        .with_partition_spec(task.partition_spec().cloned())
        .with_name_mapping(task.name_mapping().cloned())
        .with_unified_partition_type(task.unified_partition_type().cloned())
        .with_sort_order_id(task.sort_order_id())
        .with_sort_order(task.sort_order().cloned())
        .with_case_sensitive(task.case_sensitive())
        .with_key_metadata(task.key_metadata().map(Box::from))
        .build()
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::spec::{Datum, NestedField, PrimitiveType, StructType, Type};
    use std::error::Error;
    use std::sync::Arc;

    #[test]
    fn unbinding_and_binding_again_gives_the_same_predicate()
    -> std::result::Result<(), Box<dyn Error>> {
        let location = StructType::new(vec![
            NestedField::optional(3, "lat", Type::Primitive(PrimitiveType::Int)).into(),
        ]);
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
                    NestedField::optional(4, "location", Type::Struct(location)).into(),
                ])
                .build()?,
        );
        let id = || Reference::new("id");
        let predicate = id()
            .less_than(Datum::long(5))
            .and(!id().is_in([Datum::long(1), Datum::long(2)]))
            .or(Reference::new("name").starts_with(Datum::string("a")))
            .or(Reference::new("location.lat").is_null())
            .bind(Arc::clone(&schema), true)?;

        let unbound = unbind(&predicate, &schema).ok_or("a column isn't in the schema")?;

        assert_eq!(unbound.bind(schema, true)?, predicate);
        Ok(())
    }
}
