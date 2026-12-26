use crate::MaybeEncoded;
use crate::codec::decode_physical_expr;
use datafusion::arrow::datatypes::Schema;
use datafusion::common::{Result, internal_err};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use std::sync::Arc;

/// Applies a `source` dynamic filter expression to a `target` dynamic filter expression.
///
/// `expected_source_id` identifies the producer on the wire. The target can have a different
/// runtime ID when remote updates use independent state from a task-local producer.
///
/// A decoded source with the same ID as the target takes the native fast path. For a sibling
/// receiver, the wire ID is adapted only while decoding the protobuf; `update_from` then copies
/// the predicate and completion state while preserving the target consumer's column mapping.
pub(crate) fn apply_dynamic_filter_update(
    expected_source_id: u64,
    target: &Arc<DynamicFilterPhysicalExpr>,
    source: &MaybeEncoded<Arc<dyn PhysicalExpr>>,
    source_schema: &Schema,
    task_ctx: &TaskContext,
) -> Result<()> {
    if let MaybeEncoded::Decoded(source) = source {
        let Some(source) = source.downcast_ref::<DynamicFilterPhysicalExpr>() else {
            return internal_err!("expected a dynamic filter update");
        };
        if source.expression_id() != Some(expected_source_id) {
            return internal_err!("dynamic filter update has a mismatched expression ID");
        }
        if source.expression_id() == target.expression_id() {
            return target.update_from(source);
        }
    }

    let mut source_proto = source.to_proto(task_ctx)?;
    if source_proto.expr_id != Some(expected_source_id) {
        return internal_err!("dynamic filter update has a mismatched expression ID");
    }
    source_proto.expr_id = target.expression_id();
    let source = decode_physical_expr(&source_proto, source_schema, task_ctx)?;
    let Some(source) = source.downcast_ref::<DynamicFilterPhysicalExpr>() else {
        return internal_err!("expected a dynamic filter update");
    };
    target.update_from(source)
}
