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
/// Copies the predicate in its original producer column space and its completion state,
/// preserving the target consumer's column mapping. Using `source.current()` instead would
/// apply the source consumer's mapping before the target's mapping.
pub(crate) fn apply_dynamic_filter_update(
    target: &Arc<DynamicFilterPhysicalExpr>,
    source: &MaybeEncoded<Arc<dyn PhysicalExpr>>,
    source_schema: &Schema,
    task_ctx: &TaskContext,
) -> Result<()> {
    let source = match source {
        MaybeEncoded::Decoded(source) => Arc::clone(source),
        MaybeEncoded::Encoded(_) => {
            decode_physical_expr(&source.to_proto(task_ctx)?, source_schema, task_ctx)?
        }
    };
    let Some(source) = source.downcast_ref::<DynamicFilterPhysicalExpr>() else {
        return internal_err!("expected a dynamic filter update");
    };
    target.update_from(source)
}
