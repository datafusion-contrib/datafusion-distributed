use crate::dynamic_filtering::is_remote_dynamic_filtering_enabled;
use crate::{DistributedConfig, NetworkBoundaryExt, NetworkCoalesceExec};
use datafusion::arrow::compute::SortOptions;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{HashMap, HashSet, Result, ScalarValue, internal_err};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr, lit};
use datafusion::physical_expr::{LexOrdering, Partitioning, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterPushdownResult, ChildPushdownResult, FilterPushdownPhase, PushedDown,
};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{ExecutionPlan, replace_children_if_necessary};
use datafusion::prelude::SessionConfig;
use datafusion_proto::protobuf::physical_expr_node::ExprType;
use datafusion_proto::protobuf::{PhysicalDynamicFilterNode, PhysicalExprNode};
use std::sync::Arc;

pub(crate) type SiblingTopKConsumers = HashMap<u64, Arc<DynamicFilterPhysicalExpr>>;

pub(crate) fn sibling_topk_enabled(config: &SessionConfig) -> Result<bool> {
    Ok(
        DistributedConfig::from_session_config(config)?.sibling_topk_filter_pushdown
            && config
                .options()
                .optimizer
                .enable_topk_dynamic_filter_pushdown
            && is_remote_dynamic_filtering_enabled(config)?,
    )
}

/// Identify local sorts whose candidates feed one global merge with the same ordering.
/// Static plans already contain the coalesce boundary; adaptive plans acquire it later.
pub(crate) fn global_topk_producers(plan: &dyn ExecutionPlan) -> HashSet<u64> {
    struct GlobalMerge {
        ordering: LexOrdering,
        fetch: usize,
    }

    fn visit(
        plan: &dyn ExecutionPlan,
        tasks: usize,
        merge: Option<&GlobalMerge>,
        producers: &mut HashMap<u64, bool>,
    ) {
        if let Some(boundary) = plan.as_network_boundary() {
            let stage = boundary.input_stage();
            if let Some(input) = stage.local_plan() {
                let merge = merge.filter(|_| plan.downcast_ref::<NetworkCoalesceExec>().is_some());
                visit(input.as_ref(), stage.task_count(), merge, producers);
            }
            return;
        }

        let children = plan.children();
        if delegates_to_child(plan, &children) {
            for child in children {
                visit(child.as_ref(), tasks, merge, producers);
            }
            return;
        }

        let eligible = merge
            .zip(plan.downcast_ref::<SortExec>())
            .is_some_and(|(merge, sort)| {
                &merge.ordering == sort.expr()
                    && sort.fetch().is_some_and(|local| merge.fetch <= local)
            });
        for producer in plan.dynamic_expressions_produced() {
            if let Some(id) = producer.expression_id() {
                producers
                    .entry(id)
                    .and_modify(|unique| *unique = false)
                    .or_insert(eligible);
            }
        }
        let owned_merge = if tasks == 1
            && let Some(spm) = plan.downcast_ref::<SortPreservingMergeExec>()
            && let Some(fetch) = spm.fetch()
        {
            Some(GlobalMerge {
                ordering: spm.expr().clone(),
                fetch,
            })
        } else if let Some(merge) = merge
            && let Some(projection) = plan.downcast_ref::<ProjectionExec>()
        {
            unproject_ordering(&merge.ordering, projection).map(|ordering| GlobalMerge {
                ordering,
                fetch: merge.fetch,
            })
        } else {
            None
        };
        let next_merge = owned_merge.as_ref().or_else(|| {
            is_transparent_passthrough(plan, &children)
                .then_some(merge)
                .flatten()
        });
        for child in children {
            visit(child.as_ref(), tasks, next_merge, producers);
        }
    }

    let mut producers = HashMap::new();
    visit(plan, 1, None, &mut producers);
    producers
        .into_iter()
        .filter_map(|(id, eligible)| eligible.then_some(id))
        .collect()
}

fn unproject_ordering(order: &LexOrdering, projection: &ProjectionExec) -> Option<LexOrdering> {
    let proj_exprs = projection.expr();
    let rewritten = order
        .iter()
        .map(|sort_expr| {
            let expr = Arc::clone(&sort_expr.expr)
                .transform_up(|node| {
                    if let Some(col) = node.downcast_ref::<Column>() {
                        match proj_exprs.get(col.index()) {
                            Some(proj) if !is_volatile(&proj.expr) => {
                                Ok(Transformed::yes(Arc::clone(&proj.expr)))
                            }
                            _ => internal_err!("cannot unproject column"),
                        }
                    } else {
                        Ok(Transformed::no(node))
                    }
                })
                .ok()?
                .data;
            Some(PhysicalSortExpr::new(expr, sort_expr.options))
        })
        .collect::<Option<Vec<_>>>()?;
    LexOrdering::new(rewritten)
}

fn delegates_to_child(plan: &dyn ExecutionPlan, children: &[&Arc<dyn ExecutionPlan>]) -> bool {
    std::iter::successors(plan.downcast_delegate(), |inner| inner.downcast_delegate()).any(
        |inner| {
            children.iter().any(|child| {
                std::ptr::eq(
                    child.as_ref() as *const dyn ExecutionPlan as *const (),
                    inner as *const dyn ExecutionPlan as *const (),
                )
            })
        },
    )
}

fn is_transparent_passthrough(
    plan: &dyn ExecutionPlan,
    children: &[&Arc<dyn ExecutionPlan>],
) -> bool {
    let [child] = children else {
        return false;
    };
    if plan.downcast_ref::<GlobalLimitExec>().is_some()
        || plan.downcast_ref::<LocalLimitExec>().is_some()
        || !plan.dynamic_expressions_produced().is_empty()
    {
        return false;
    }
    let mut has_exprs = false;
    if plan
        .apply_expressions(&mut |_| {
            has_exprs = true;
            Ok(TreeNodeRecursion::Stop)
        })
        .is_err()
        || has_exprs
    {
        return false;
    }
    plan.schema() == child.schema()
        && same_partitioning(
            &plan.properties().partitioning,
            &child.properties().partitioning,
        )
        && plan.properties().output_ordering() == child.properties().output_ordering()
        && plan.fetch() == child.fetch()
}

/// Give sibling updates their own state and runtime ID, leaving the local producer intact.
///
/// `local_consumer_ids` must be discovered from `plan` before calling this function so newly
/// allocated synthetic receiver IDs cannot be confused with wire-addressed plan consumers.
pub(crate) fn attach_sibling_topk_consumers(
    plan: Arc<dyn ExecutionPlan>,
    task_ctx: &TaskContext,
    requested_producer_ids: &[u64],
    local_consumer_ids: &HashSet<u64>,
) -> Result<(Arc<dyn ExecutionPlan>, SiblingTopKConsumers)> {
    let mut consumers = HashMap::new();
    if requested_producer_ids.is_empty() {
        return Ok((plan, consumers));
    }
    let mut requested_producers: Vec<(u64, Arc<dyn PhysicalExpr>)> = vec![];
    let mut seen_producers = HashSet::new();
    let mut eligible = HashSet::new();
    plan.apply(|node| {
        let is_fetched = node
            .downcast_ref::<SortExec>()
            .is_some_and(|sort| sort.fetch().is_some());
        for producer in node.dynamic_expressions_produced() {
            if !producer.is::<DynamicFilterPhysicalExpr>() {
                continue;
            }
            let Some(id) = producer.expression_id() else {
                return internal_err!("Top-K dynamic filter is missing its expression ID");
            };
            if !requested_producer_ids.contains(&id) {
                continue;
            }
            let has_local_consumer = local_consumer_ids.contains(&id);
            // Any requested local producer that also has a local consumer (even under a custom
            // wrapper that does not implement `downcast_delegate`) must receive remote updates
            // into an isolated target so wire updates can never overwrite local producer state.
            if (is_fetched || has_local_consumer) && seen_producers.insert(id) {
                requested_producers.push((id, producer));
            }
            if is_fetched && has_local_consumer {
                eligible.insert(id);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if requested_producers.is_empty() {
        return Ok((plan, consumers));
    }
    let mut occupied = expression_ids(&plan)?;
    occupied.extend(requested_producer_ids.iter().copied());
    occupied.extend(local_consumer_ids.iter().copied());
    for (id, producer) in requested_producers {
        consumers.insert(id, new_remote_filter(&producer, &mut occupied)?);
    }
    // Keep separate targets even if worker customization removed a consumer or disabled
    // pushdown. Requested updates must never fall through to the local producer state.
    let plan = if eligible.is_empty() || !sibling_topk_enabled(task_ctx.session_config())? {
        plan
    } else {
        attach_to_sources(
            plan,
            vec![],
            &eligible,
            &consumers,
            task_ctx.session_config().options(),
        )?
    };
    Ok((plan, consumers))
}

/// Route only optional sibling predicates. Existing producers and their pushed filters
/// remain untouched; unsupported paths need no residual FilterExec.
fn attach_to_sources(
    plan: Arc<dyn ExecutionPlan>,
    mut filters: Vec<Arc<dyn PhysicalExpr>>,
    eligible: &HashSet<u64>,
    consumers: &SiblingTopKConsumers,
    config: &ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    filters.retain(|filter| !is_volatile(filter));
    let children = plan.children();
    if children.is_empty() {
        if filters.is_empty() || plan.downcast_ref::<DataSourceExec>().is_none() {
            return Ok(plan);
        }
        // Route through `handle_child_pushdown_result` so transparent delegating wrappers
        // around `DataSourceExec` can forward filter pushdown and re-wrap the updated scan.
        let child_pushdown_result = ChildPushdownResult {
            parent_filters: filters
                .into_iter()
                .map(|filter| ChildFilterPushdownResult {
                    filter,
                    child_results: vec![],
                })
                .collect(),
            self_filters: vec![],
        };
        return Ok(
            match plan
                .handle_child_pushdown_result(
                    FilterPushdownPhase::Post,
                    child_pushdown_result,
                    config,
                )?
                .updated_node
            {
                Some(updated)
                    if updated.children().is_empty()
                        && updated.schema() == plan.schema()
                        && same_partitioning(
                            &updated.properties().partitioning,
                            &plan.properties().partitioning,
                        ) =>
                {
                    updated
                }
                // Task output partitions and schema were assigned before worker attachment.
                _ => plan,
            },
        );
    }
    let filter_count = filters.len();
    let mut child_filters = if filters.is_empty() {
        vec![vec![]; children.len()]
    } else {
        let description =
            plan.gather_filters_for_pushdown(FilterPushdownPhase::Post, filters, config)?;
        let parent_filters = description.parent_filters();
        if parent_filters.len() != children.len()
            || parent_filters
                .iter()
                .any(|filters| filters.len() != filter_count)
        {
            return internal_err!("{} returned invalid sibling filter routes", plan.name());
        }
        parent_filters
            .into_iter()
            .map(|filters| {
                filters
                    .into_iter()
                    .filter_map(|filter| {
                        matches!(filter.discriminant, PushedDown::Yes).then_some(filter.predicate)
                    })
                    .collect()
            })
            .collect()
    };
    // A wrapper that exposes its delegate as a child will visit that delegate directly.
    let delegates_to_child = delegates_to_child(plan.as_ref(), &children);
    if !delegates_to_child && let Some(sort) = plan.downcast_ref::<SortExec>() {
        for producer in sort.dynamic_expressions_produced() {
            if producer.is::<DynamicFilterPhysicalExpr>()
                && let Some(id) = producer.expression_id()
                && eligible.contains(&id)
                && let Some(remote) = consumers.get(&id)
            {
                child_filters[0].push(Arc::clone(remote) as _);
            }
        }
    }
    let updated_children = children
        .into_iter()
        .zip(child_filters)
        .map(|(child, filters)| {
            attach_to_sources(Arc::clone(child), filters, eligible, consumers, config)
        })
        .collect::<Result<_>>()?;
    replace_children_if_necessary(plan, updated_children)
}

fn expression_ids(plan: &Arc<dyn ExecutionPlan>) -> Result<HashSet<u64>> {
    let mut ids = HashSet::new();
    plan.apply(|node| {
        node.apply_expressions(&mut |root| {
            root.apply(|expression| {
                if let Some(id) = expression.expression_id() {
                    ids.insert(id);
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(ids)
}

fn new_remote_filter(
    producer: &Arc<dyn PhysicalExpr>,
    occupied: &mut HashSet<u64>,
) -> Result<Arc<DynamicFilterPhysicalExpr>> {
    // Decoded expression IDs do not necessarily advance the process-local ID generator.
    for _ in 0..=occupied.len() {
        let remote = Arc::new(DynamicFilterPhysicalExpr::new(
            producer.children().into_iter().map(Arc::clone).collect(),
            lit(true),
        ));
        if remote.expression_id().is_some_and(|id| occupied.insert(id)) {
            return Ok(remote);
        }
    }
    internal_err!("could not allocate a distinct sibling Top-K filter ID")
}

fn same_partitioning(left: &Partitioning, right: &Partitioning) -> bool {
    match (left, right) {
        (Partitioning::UnknownPartitioning(a), Partitioning::UnknownPartitioning(b)) => a == b,
        _ => left == right,
    }
}

/// Returns `true` if `expr` is a literal boolean `true`.
pub(crate) fn is_literal_true(expr: &PhysicalExprNode) -> bool {
    extract_scalar(expr).is_some_and(|scalar| matches!(scalar, ScalarValue::Boolean(Some(true))))
}

/// Decode a standard Top-K cutoff once, checking its keys against the producer's sort keys.
pub(crate) fn topk_threshold(
    filter: &PhysicalDynamicFilterNode,
    sort_options: &[SortOptions],
) -> Option<Arc<[ScalarValue]>> {
    if sort_options.is_empty() || sort_options.len() != filter.children.len() {
        return None;
    }
    let mut disjuncts = Vec::new();
    flatten_binary(filter.inner_expr.as_deref()?, "Or", &mut disjuncts);
    let (first_key, first_val, consumed) = parse_leading_comparison(&disjuncts, sort_options[0])?;
    if first_key.is_some_and(|key| key != &filter.children[0]) {
        return None;
    }
    let remaining = &disjuncts[consumed..];
    if remaining.len() != sort_options.len() - 1 {
        return None;
    }
    let mut values = Vec::with_capacity(sort_options.len());
    values.push(first_val);
    for (branch, &opts) in remaining.iter().zip(&sort_options[1..]) {
        let col_idx = values.len();
        let mut conjuncts = Vec::new();
        flatten_binary(branch, "And", &mut conjuncts);
        if conjuncts.len() != col_idx + 1 {
            return None;
        }
        for prev_idx in 0..col_idx {
            let eq_key = parse_equality_branch(conjuncts[prev_idx], &values[prev_idx])?;
            if eq_key != &filter.children[prev_idx] {
                return None;
            }
        }
        let (key, val) = parse_comparison_with_null(conjuncts[col_idx], opts)?;
        if key.is_some_and(|key| key != &filter.children[col_idx]) {
            return None;
        }
        values.push(val);
    }

    Some(values.into())
}

fn parse_leading_comparison<'a>(
    disjuncts: &[&'a PhysicalExprNode],
    opts: SortOptions,
) -> Option<(Option<&'a PhysicalExprNode>, ScalarValue, usize)> {
    let first = *disjuncts.first()?;
    if opts.nulls_first {
        if is_literal_false(first) {
            return Some((None, ScalarValue::Null, 1));
        }
        let is_null_key = extract_is_null(first)?;
        let second = *disjuncts.get(1)?;
        let (cmp_key, value) = extract_strict_comparison(second, opts.descending)?;
        if is_null_key != cmp_key || value.is_null() {
            return None;
        }
        Some((Some(cmp_key), value, 2))
    } else if let Some(is_not_null_key) = extract_is_not_null(first) {
        Some((Some(is_not_null_key), ScalarValue::Null, 1))
    } else {
        let (cmp_key, value) = extract_strict_comparison(first, opts.descending)?;
        if value.is_null() {
            return None;
        }
        Some((Some(cmp_key), value, 1))
    }
}

fn parse_comparison_with_null(
    expr: &PhysicalExprNode,
    opts: SortOptions,
) -> Option<(Option<&PhysicalExprNode>, ScalarValue)> {
    if opts.nulls_first {
        if is_literal_false(expr) {
            return Some((None, ScalarValue::Null));
        }
        let mut disjuncts = Vec::new();
        flatten_binary(expr, "Or", &mut disjuncts);
        if disjuncts.len() != 2 {
            return None;
        }
        let is_null_key = extract_is_null(disjuncts[0])?;
        let (cmp_key, value) = extract_strict_comparison(disjuncts[1], opts.descending)?;
        if is_null_key != cmp_key || value.is_null() {
            return None;
        }
        Some((Some(cmp_key), value))
    } else if let Some(is_not_null_key) = extract_is_not_null(expr) {
        Some((Some(is_not_null_key), ScalarValue::Null))
    } else {
        let (cmp_key, value) = extract_strict_comparison(expr, opts.descending)?;
        if value.is_null() {
            return None;
        }
        Some((Some(cmp_key), value))
    }
}

fn parse_equality_branch<'a>(
    expr: &'a PhysicalExprNode,
    expected: &ScalarValue,
) -> Option<&'a PhysicalExprNode> {
    if expected.is_null() {
        let mut disjuncts = Vec::new();
        flatten_binary(expr, "Or", &mut disjuncts);
        if disjuncts.len() != 2 {
            return None;
        }
        let is_null_key = extract_is_null(disjuncts[0])?;
        let (eq_key, value) = extract_binary_literal(disjuncts[1], "Eq")?;
        if is_null_key != eq_key || !value.is_null() {
            return None;
        }
        Some(eq_key)
    } else {
        let (eq_key, value) = extract_binary_literal(expr, "Eq")?;
        if &value != expected {
            return None;
        }
        Some(eq_key)
    }
}

fn flatten_binary<'a>(
    expr: &'a PhysicalExprNode,
    expected_op: &str,
    out: &mut Vec<&'a PhysicalExprNode>,
) {
    if let Some(ExprType::BinaryExpr(bin)) = &expr.expr_type
        && bin.op == expected_op
    {
        if !bin.operands.is_empty() {
            for operand in &bin.operands {
                flatten_binary(operand, expected_op, out);
            }
            return;
        }
        if let (Some(left), Some(right)) = (bin.l.as_deref(), bin.r.as_deref()) {
            flatten_binary(left, expected_op, out);
            flatten_binary(right, expected_op, out);
            return;
        }
    }
    out.push(expr);
}

fn extract_strict_comparison(
    expr: &PhysicalExprNode,
    descending: bool,
) -> Option<(&PhysicalExprNode, ScalarValue)> {
    extract_binary_literal(expr, if descending { "Gt" } else { "Lt" })
}

fn extract_binary_literal<'a>(
    expr: &'a PhysicalExprNode,
    expected_op: &str,
) -> Option<(&'a PhysicalExprNode, ScalarValue)> {
    let Some(ExprType::BinaryExpr(bin)) = &expr.expr_type else {
        return None;
    };
    if bin.op != expected_op {
        return None;
    }
    let (left, right) = if bin.operands.len() == 2 {
        (&bin.operands[0], &bin.operands[1])
    } else if bin.operands.is_empty() {
        (bin.l.as_deref()?, bin.r.as_deref()?)
    } else {
        return None;
    };
    Some((left, extract_scalar(right)?))
}

fn extract_is_null(expr: &PhysicalExprNode) -> Option<&PhysicalExprNode> {
    match &expr.expr_type {
        Some(ExprType::IsNullExpr(node)) => node.expr.as_deref(),
        _ => None,
    }
}

fn extract_is_not_null(expr: &PhysicalExprNode) -> Option<&PhysicalExprNode> {
    match &expr.expr_type {
        Some(ExprType::IsNotNullExpr(node)) => node.expr.as_deref(),
        _ => None,
    }
}

fn is_literal_false(expr: &PhysicalExprNode) -> bool {
    extract_scalar(expr).is_some_and(|scalar| matches!(scalar, ScalarValue::Boolean(Some(false))))
}

fn extract_scalar(expr: &PhysicalExprNode) -> Option<ScalarValue> {
    let scalar_proto = match &expr.expr_type {
        Some(ExprType::Literal(scalar)) => scalar,
        Some(ExprType::LiteralWithMetadata(node)) => node.value.as_ref()?,
        _ => return None,
    };
    let value = ScalarValue::try_from(scalar_proto).ok()?;
    match &value {
        ScalarValue::Float16(Some(value)) if value.is_nan() => None,
        ScalarValue::Float32(Some(value)) if value.is_nan() => None,
        ScalarValue::Float64(Some(value)) if value.is_nan() => None,
        _ => Some(value),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::encode_physical_expr;
    use crate::dynamic_filtering::apply_dynamic_filter_update;
    use crate::dynamic_filtering::discover_dynamic_filter_consumers;
    use crate::{DistributedExt, MaybeEncoded};
    use datafusion::arrow::array::{BooleanArray, Int32Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::BinaryExpr;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::filter_pushdown::{
        FilterDescription, FilterPushdownPropagation,
    };
    use datafusion::physical_plan::projection::ProjectionExpr;
    use datafusion::physical_plan::{
        ChildrenPropertiesMode, DisplayAs, DisplayFormatType, PlanProperties,
        ReplaceChildrenOptions, SendableRecordBatchStream,
    };
    use futures::FutureExt;
    use prost::Message;
    use std::any::Any;
    use std::fmt::Formatter;

    #[test]
    fn global_fetch_cannot_exceed_the_local_heap_size() {
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, false)]));
        let key = PhysicalSortExpr::new_default(Arc::new(Column::new("key", 0)));
        let order = LexOrdering::new([key]).unwrap();
        let sort =
            SortExec::new(order.clone(), Arc::new(EmptyExec::new(schema))).with_fetch(Some(5));
        let id = sort.dynamic_expressions_produced()[0]
            .expression_id()
            .unwrap();
        let merge = SortPreservingMergeExec::new(order, Arc::new(sort));
        assert_eq!(
            global_topk_producers(&merge.clone().with_fetch(Some(5))),
            HashSet::from_iter([id])
        );
        assert!(global_topk_producers(&merge.with_fetch(Some(10))).is_empty());
    }

    #[test]
    fn global_topk_producers_traverses_transparent_and_passthrough_wrappers() {
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("key", 0));
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, true)]));
        let order = LexOrdering::new(vec![PhysicalSortExpr::new_default(key)]).unwrap();
        let sort =
            SortExec::new(order.clone(), Arc::new(EmptyExec::new(schema))).with_fetch(Some(5));
        let id = sort.dynamic_expressions_produced()[0]
            .expression_id()
            .unwrap();
        let sort: Arc<dyn ExecutionPlan> = Arc::new(sort);

        // Delegating wrapper hiding its child (`TransparentWrapper`)
        let transparent_merge = TransparentWrapper(Arc::new(
            SortPreservingMergeExec::new(order.clone(), Arc::new(TransparentWrapper(sort.clone())))
                .with_fetch(Some(5)),
        ));
        assert_eq!(
            global_topk_producers(&transparent_merge),
            HashSet::from_iter([id])
        );

        // Child-exposing delegating wrapper (`SortWrapper`)
        let child_delegated =
            SortPreservingMergeExec::new(order.clone(), Arc::new(SortWrapper(sort.clone())))
                .with_fetch(Some(5));
        assert_eq!(
            global_topk_producers(&child_delegated),
            HashSet::from_iter([id])
        );

        // Non-delegating transparent passthrough (e.g. operator tracing decorator)
        let traced = SortPreservingMergeExec::new(order, Arc::new(PassthroughWrapper(sort)))
            .with_fetch(Some(5));
        assert_eq!(global_topk_producers(&traced), HashSet::from_iter([id]));
    }

    #[test]
    fn global_topk_producers_unprojects_column_reordering_projections() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Int64, true),
            Field::new("severity", DataType::Int32, true),
        ]));
        let sort_order = LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::new(
            Column::new("ts", 0),
        ))])
        .unwrap();
        let sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(sort_order, Arc::new(EmptyExec::new(schema))).with_fetch(Some(5)),
        );
        let id = sort.dynamic_expressions_produced()[0]
            .expression_id()
            .unwrap();
        let projected = Arc::new(ProjectionExec::try_new(
            vec![
                ProjectionExpr::new(Arc::new(Column::new("severity", 1)), "severity"),
                ProjectionExpr::new(Arc::new(Column::new("ts", 0)), "ts"),
            ],
            Arc::new(PassthroughWrapper(sort)),
        )?);
        let merge_order = LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::new(
            Column::new("ts", 1),
        ))])
        .unwrap();
        let merge =
            SortPreservingMergeExec::new(merge_order, Arc::new(PassthroughWrapper(projected)))
                .with_fetch(Some(5));
        assert_eq!(global_topk_producers(&merge), HashSet::from_iter([id]));
        Ok(())
    }

    #[derive(Debug)]
    struct PassthroughWrapper(Arc<dyn ExecutionPlan>);

    impl DisplayAs for PassthroughWrapper {
        fn fmt_as(&self, format: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
            self.0.fmt_as(format, f)
        }
    }

    impl ExecutionPlan for PassthroughWrapper {
        fn name(&self) -> &str {
            "PassthroughWrapper"
        }
        fn properties(&self) -> &Arc<PlanProperties> {
            self.0.properties()
        }
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.0]
        }
        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }
        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(Self(children[0].clone())))
        }
        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            self.0.execute(partition, context)
        }
        fn fetch(&self) -> Option<usize> {
            self.0.fetch()
        }
    }

    #[test]
    fn sharing_requires_remote_and_both_dynamic_filter_pushdown_settings() -> Result<()> {
        let mut config =
            SessionConfig::new().with_distributed_option_extension(DistributedConfig {
                sibling_topk_filter_pushdown: true,
                ..Default::default()
            });
        assert!(sibling_topk_enabled(&config)?);

        config
            .options_mut()
            .optimizer
            .enable_topk_dynamic_filter_pushdown = false;
        assert!(!sibling_topk_enabled(&config)?);
        config
            .options_mut()
            .optimizer
            .enable_topk_dynamic_filter_pushdown = true;

        config
            .options_mut()
            .optimizer
            .enable_dynamic_filter_pushdown = false;
        assert!(!sibling_topk_enabled(&config)?);
        config
            .options_mut()
            .optimizer
            .enable_dynamic_filter_pushdown = true;

        DistributedConfig::from_config_options_mut(config.options_mut())?.remote_dynamic_filters =
            false;
        assert!(!sibling_topk_enabled(&config)?);
        Ok(())
    }

    #[test]
    fn delegated_sort_identity_does_not_replace_the_wrappers_child_with_sort_input() -> Result<()> {
        let config = SessionConfig::new().with_distributed_option_extension(DistributedConfig {
            sibling_topk_filter_pushdown: true,
            ..Default::default()
        });
        let context = TaskContext::default().with_session_config(config);
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("key", 0));
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, true)]));
        let order = LexOrdering::new(vec![PhysicalSortExpr::new_default(key)]).unwrap();
        let sort = Arc::new(
            SortExec::new(order, Arc::new(EmptyExec::new(schema.clone()))).with_fetch(Some(1)),
        );
        let local = sort.dynamic_expressions_produced().pop().unwrap();
        let source = Arc::new(ParquetSource::new(schema).with_predicate(local.clone()));
        let input = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
                .with_file(PartitionedFile::new("unused.parquet", 1))
                .build(),
        );
        let sort = sort.replace_children(
            vec![input],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let wrapped: Arc<dyn ExecutionPlan> = Arc::new(SortWrapper(sort));
        let id = local.expression_id().unwrap();
        let local_consumers = consumer_ids(&wrapped)?;

        let (updated, targets) =
            attach_sibling_topk_consumers(wrapped, &context, &[id], &local_consumers)?;

        let wrapper = (updated.as_ref() as &dyn Any)
            .downcast_ref::<SortWrapper>()
            .unwrap();
        let child = wrapper.children()[0];
        assert!((child.as_ref() as &dyn Any).is::<SortExec>());
        let producer = child.dynamic_expressions_produced().pop().unwrap();
        assert!(Arc::ptr_eq(&producer, &local));
        let remote_id = targets[&id].expression_id().unwrap();
        assert_ne!(id, remote_id);
        assert!(
            discover_dynamic_filter_consumers(child)?
                .iter()
                .any(|consumer| consumer.id == remote_id)
        );
        Ok(())
    }

    #[test]
    fn source_update_cannot_replace_the_assigned_partition_count() -> Result<()> {
        let config = SessionConfig::new().with_distributed_option_extension(DistributedConfig {
            sibling_topk_filter_pushdown: true,
            ..Default::default()
        });
        let context = TaskContext::default().with_session_config(config);
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("key", 0));
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, true)]));
        let order = LexOrdering::new(vec![PhysicalSortExpr::new_default(key)]).unwrap();
        let sort = Arc::new(
            SortExec::new(order, Arc::new(EmptyExec::new(schema.clone()))).with_fetch(Some(1)),
        );
        let local = sort.dynamic_expressions_produced().pop().unwrap();
        let source = Arc::new(ParquetSource::new(schema).with_predicate(local.clone()));
        let source = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
            .with_file(PartitionedFile::new("unused.parquet", 1))
            .build();
        // Replacing the source would recompute this assigned interface from its one group.
        let scan = DataSourceExec::new(Arc::new(source))
            .with_partitioning(Partitioning::UnknownPartitioning(2));
        let plan = sort.replace_children(
            vec![Arc::new(scan)],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let id = local.expression_id().unwrap();
        let local_consumers = consumer_ids(&plan)?;
        assert!(local_consumers.contains(&id));

        let (updated, targets) =
            attach_sibling_topk_consumers(plan.clone(), &context, &[id], &local_consumers)?;

        assert!(Arc::ptr_eq(&plan, &updated));
        assert_eq!(targets.len(), 1);
        let remote_id = targets[&id].expression_id().unwrap();
        assert_ne!(id, remote_id);
        assert!(
            discover_dynamic_filter_consumers(&updated)?
                .iter()
                .all(|consumer| consumer.id != remote_id)
        );
        Ok(())
    }

    #[tokio::test]
    async fn requested_producer_keeps_a_sink_when_worker_disables_sharing_and_removes_its_consumer()
    -> Result<()> {
        let config =
            SessionConfig::new().with_distributed_option_extension(DistributedConfig::default());
        let context = TaskContext::default().with_session_config(config);
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("key", 0));
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, true)]));
        let order = LexOrdering::new(vec![PhysicalSortExpr::new_default(key)]).unwrap();
        let sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(order, Arc::new(EmptyExec::new(schema.clone()))).with_fetch(Some(1)),
        );
        let local = sort.dynamic_expressions_produced().pop().unwrap();
        let local = local.downcast_ref::<DynamicFilterPhysicalExpr>().unwrap();
        let id = local.expression_id().unwrap();
        let local_consumers = consumer_ids(&sort)?;
        assert!(local_consumers.is_empty());

        let (updated, targets) =
            attach_sibling_topk_consumers(sort.clone(), &context, &[id], &local_consumers)?;

        assert!(Arc::ptr_eq(&sort, &updated));
        assert!(discover_dynamic_filter_consumers(&updated)?.is_empty());
        let bound = Arc::new(DynamicFilterPhysicalExpr::new(vec![], lit(false)));
        bound.mark_complete();
        let mut proto = MaybeEncoded::Decoded(bound as Arc<dyn PhysicalExpr>).to_proto(&context)?;
        proto.expr_id = Some(id);
        apply_dynamic_filter_update(
            id,
            &targets[&id],
            &MaybeEncoded::Encoded(proto.encode_to_vec()),
            &schema,
            &context,
        )?;
        assert_eq!(targets[&id].current()?.as_ref(), lit(false).as_ref());
        assert_eq!(local.current()?.as_ref(), lit(true).as_ref());
        assert!(futures::poll!(local.wait_complete().boxed()).is_pending());
        Ok(())
    }

    #[tokio::test]
    async fn remote_completion_preserves_local_updates_and_projection_remapping() -> Result<()> {
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("key", 0));
        let source = Arc::new(DynamicFilterPhysicalExpr::new(vec![key.clone()], lit(true)));
        let local = Arc::new(DynamicFilterPhysicalExpr::new(vec![key.clone()], lit(true)));
        let remote = Arc::new(DynamicFilterPhysicalExpr::new(vec![key.clone()], lit(true)));
        let remapped = remote
            .clone()
            .with_new_children(vec![Arc::new(Column::new("alias", 1))])?;
        source.update(Arc::new(BinaryExpr::new(
            key.clone(),
            Operator::GtEq,
            lit(10_i32),
        )))?;
        source.mark_complete();
        let id = source.expression_id().unwrap();
        let source = MaybeEncoded::Decoded(source as Arc<dyn PhysicalExpr>);
        let context = TaskContext::default();
        let schema = Schema::new(vec![Field::new("key", DataType::Int32, true)]);
        assert!(
            apply_dynamic_filter_update(
                remote.expression_id().unwrap(),
                &remote,
                &source,
                &schema,
                &context,
            )
            .is_err()
        );
        assert_eq!(remote.current()?.as_ref(), lit(true).as_ref());
        apply_dynamic_filter_update(id, &remote, &source, &schema, &context)?;
        assert!(futures::poll!(local.wait_complete().boxed()).is_pending());
        local.update(Arc::new(BinaryExpr::new(key, Operator::GtEq, lit(20_i32))))?;
        assert_ne!(local.current()?.to_string(), remote.current()?.to_string());

        let batch = RecordBatch::try_from_iter(vec![
            ("ignored", Arc::new(Int32Array::from(vec![0, 0, 0, 0])) as _),
            (
                "alias",
                Arc::new(Int32Array::from(vec![Some(9), Some(10), None, Some(11)])) as _,
            ),
        ])?;
        let evaluated = remapped.evaluate(&batch)?.into_array(4)?;
        assert_eq!(
            evaluated.as_any().downcast_ref::<BooleanArray>().unwrap(),
            &BooleanArray::from(vec![Some(false), Some(true), None, Some(true)])
        );
        Ok(())
    }

    /// Unlike a transparent wrapper, this wrapper exposes the wrapped sort as its child.
    #[derive(Debug)]
    struct SortWrapper(Arc<dyn ExecutionPlan>);

    impl DisplayAs for SortWrapper {
        fn fmt_as(&self, format: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
            self.0.fmt_as(format, f)
        }
    }

    impl ExecutionPlan for SortWrapper {
        fn name(&self) -> &str {
            "SortWrapper"
        }
        fn properties(&self) -> &Arc<PlanProperties> {
            self.0.properties()
        }
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.0]
        }
        fn apply_expressions(
            &self,
            f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            self.0.apply_expressions(f)
        }
        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(Self(children[0].clone())))
        }
        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            self.0.execute(partition, context)
        }
        fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
            self.0.dynamic_expressions_produced()
        }
        fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
            Some(self.0.as_ref())
        }
    }

    #[test]
    fn transparent_delegating_wrappers_attach_and_preserve_wrappers() -> Result<()> {
        let config = SessionConfig::new().with_distributed_option_extension(DistributedConfig {
            sibling_topk_filter_pushdown: true,
            ..Default::default()
        });
        let context = TaskContext::default().with_session_config(config);
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("key", 0));
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, true)]));
        let order = LexOrdering::new(vec![PhysicalSortExpr::new_default(key)]).unwrap();
        let sort = Arc::new(
            SortExec::new(order, Arc::new(EmptyExec::new(schema.clone()))).with_fetch(Some(1)),
        );
        let local = sort.dynamic_expressions_produced().pop().unwrap();
        let source = Arc::new(ParquetSource::new(schema).with_predicate(local.clone()));
        let scan: Arc<dyn ExecutionPlan> =
            Arc::new(TransparentWrapper(DataSourceExec::from_data_source(
                FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
                    .with_file(PartitionedFile::new("unused.parquet", 1))
                    .build(),
            )));
        let sort = sort.replace_children(
            vec![scan],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let wrapped: Arc<dyn ExecutionPlan> = Arc::new(TransparentWrapper(sort));
        let id = local.expression_id().unwrap();
        let local_consumers = consumer_ids(&wrapped)?;

        let (updated, targets) =
            attach_sibling_topk_consumers(wrapped, &context, &[id], &local_consumers)?;

        assert!((updated.as_ref() as &dyn Any).is::<TransparentWrapper>());
        assert!((updated.children()[0].as_ref() as &dyn Any).is::<TransparentWrapper>());
        let remote_id = targets[&id].expression_id().unwrap();
        assert_ne!(id, remote_id);
        let consumer_ids: Vec<_> = discover_dynamic_filter_consumers(&updated)?
            .into_iter()
            .map(|consumer| consumer.id)
            .collect();
        assert!(consumer_ids.contains(&id));
        assert!(consumer_ids.contains(&remote_id));
        Ok(())
    }

    #[test]
    fn non_delegating_sort_wrapper_still_isolates_requested_producer() -> Result<()> {
        let config = SessionConfig::new().with_distributed_option_extension(DistributedConfig {
            sibling_topk_filter_pushdown: true,
            ..Default::default()
        });
        let context = TaskContext::default().with_session_config(config);
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("key", 0));
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, true)]));
        let order = LexOrdering::new(vec![PhysicalSortExpr::new_default(key)]).unwrap();
        let sort = Arc::new(
            SortExec::new(order, Arc::new(EmptyExec::new(schema.clone()))).with_fetch(Some(1)),
        );
        let local = sort.dynamic_expressions_produced().pop().unwrap();
        let source = Arc::new(ParquetSource::new(schema).with_predicate(local.clone()));
        let scan = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
                .with_file(PartitionedFile::new("unused.parquet", 1))
                .build(),
        );
        let sort = sort.replace_children(
            vec![scan],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let wrapped: Arc<dyn ExecutionPlan> = Arc::new(OpaqueSortWrapper(sort));
        let id = local.expression_id().unwrap();
        let local_consumers = consumer_ids(&wrapped)?;

        let (updated, targets) =
            attach_sibling_topk_consumers(wrapped.clone(), &context, &[id], &local_consumers)?;

        assert!(Arc::ptr_eq(&wrapped, &updated));
        let remote = targets.get(&id).expect("must isolate local producer");
        assert_ne!(remote.expression_id(), Some(id));
        Ok(())
    }

    #[test]
    fn leaf_update_that_inserts_children_or_changes_partitioning_is_rejected() -> Result<()> {
        let config = SessionConfig::new().with_distributed_option_extension(DistributedConfig {
            sibling_topk_filter_pushdown: true,
            ..Default::default()
        });
        let context = TaskContext::default().with_session_config(config);
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("key", 0));
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, true)]));
        let order = LexOrdering::new(vec![PhysicalSortExpr::new_default(key.clone())]).unwrap();
        let sort = Arc::new(
            SortExec::new(order, Arc::new(EmptyExec::new(schema.clone()))).with_fetch(Some(1)),
        );
        let local = sort.dynamic_expressions_produced().pop().unwrap();
        let source = Arc::new(ParquetSource::new(schema).with_predicate(local.clone()));
        let file_scan = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
            .with_file(PartitionedFile::new("unused.parquet", 1))
            .build();
        // Same partition count (1), different partitioning scheme (Hash vs Unknown).
        let hash_scan = DataSourceExec::new(Arc::new(file_scan.clone()))
            .with_partitioning(Partitioning::Hash(vec![key], 1));
        let plan = sort.clone().replace_children(
            vec![Arc::new(hash_scan)],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let id = local.expression_id().unwrap();
        let local_consumers = consumer_ids(&plan)?;
        let (updated, _) =
            attach_sibling_topk_consumers(plan.clone(), &context, &[id], &local_consumers)?;
        assert!(Arc::ptr_eq(&plan, &updated));

        // Leaf wrapper that wraps the updated leaf in a FilterExec (changing topology).
        let leaf: Arc<dyn ExecutionPlan> = Arc::new(FilterInsertingLeafWrapper(
            DataSourceExec::from_data_source(file_scan),
        ));
        let plan = sort.replace_children(
            vec![leaf],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let local_consumers = consumer_ids(&plan)?;
        let (updated, _) =
            attach_sibling_topk_consumers(plan.clone(), &context, &[id], &local_consumers)?;
        assert!(Arc::ptr_eq(&plan, &updated));
        Ok(())
    }

    #[test]
    fn extracts_null_and_compound_cutoffs_only_for_declared_sort_keys() -> Result<()> {
        let ctx = TaskContext::default();
        let k1: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k1", 0));
        let k2: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k2", 1));
        let threshold =
            |expr, keys: &[Arc<dyn PhysicalExpr>], options: &[SortOptions]| -> Result<_> {
                let filter = PhysicalDynamicFilterNode {
                    children: keys
                        .iter()
                        .map(|key| encode_physical_expr(key, &ctx))
                        .collect::<Result<_>>()?,
                    inner_expr: Some(Box::new(expr)),
                    ..Default::default()
                };
                Ok(topk_threshold(&filter, options))
            };
        let desc_nl = vec![SortOptions {
            descending: true,
            nulls_first: false,
        }];
        let p_null = encode_physical_expr(
            &datafusion::physical_expr::expressions::is_not_null(k1.clone())?,
            &ctx,
        )?;
        assert_eq!(
            threshold(p_null, std::slice::from_ref(&k1), &desc_nl)?.as_deref(),
            Some([ScalarValue::Null].as_slice())
        );

        // Single column ASC NULLS FIRST: lit(false) (NULL threshold) beats any finite threshold.
        let asc_nf = vec![SortOptions {
            descending: false,
            nulls_first: true,
        }];
        let p_false = encode_physical_expr(&lit(false), &ctx)?;
        assert_eq!(
            threshold(p_false, std::slice::from_ref(&k1), &asc_nf)?.as_deref(),
            Some([ScalarValue::Null].as_slice())
        );

        // Multi-column: k1 DESC NULLS LAST, k2 ASC NULLS FIRST.
        let multi = vec![
            SortOptions {
                descending: true,
                nulls_first: false,
            },
            SortOptions {
                descending: false,
                nulls_first: true,
            },
        ];
        let build_multi = |v1: i32, v2: i32| -> Result<PhysicalExprNode> {
            let f0: Arc<dyn PhysicalExpr> =
                Arc::new(BinaryExpr::new(k1.clone(), Operator::Gt, lit(v1)));
            let eq0: Arc<dyn PhysicalExpr> =
                Arc::new(BinaryExpr::new(k1.clone(), Operator::Eq, lit(v1)));
            let cmp1: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                datafusion::physical_expr::expressions::is_null(k2.clone())?,
                Operator::Or,
                Arc::new(BinaryExpr::new(k2.clone(), Operator::Lt, lit(v2))),
            ));
            let f1: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(eq0, Operator::And, cmp1));
            let expr: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(f0, Operator::Or, f1));
            encode_physical_expr(&expr, &ctx)
        };
        let p_100_1 = build_multi(100, 1)?;
        assert_eq!(
            threshold(p_100_1.clone(), &[k1.clone(), k2.clone()], &multi)?.as_deref(),
            Some([ScalarValue::from(100), ScalarValue::from(1)].as_slice())
        );
        assert!(threshold(p_100_1, &[k2, k1.clone()], &multi)?.is_none());

        // NaN or unrecognized predicates fall back to None (AND merge).
        let p_nan = encode_physical_expr(
            &(Arc::new(BinaryExpr::new(k1.clone(), Operator::Gt, lit(f64::NAN)))
                as Arc<dyn PhysicalExpr>),
            &ctx,
        )?;
        assert!(threshold(p_nan, &[k1], &desc_nl)?.is_none());
        Ok(())
    }

    /// Wrapper that exposes produced dynamic filters without implementing `downcast_delegate`.
    #[derive(Debug)]
    struct OpaqueSortWrapper(Arc<dyn ExecutionPlan>);

    impl DisplayAs for OpaqueSortWrapper {
        fn fmt_as(&self, format: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
            self.0.fmt_as(format, f)
        }
    }

    impl ExecutionPlan for OpaqueSortWrapper {
        fn name(&self) -> &str {
            "OpaqueSortWrapper"
        }
        fn properties(&self) -> &Arc<PlanProperties> {
            self.0.properties()
        }
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            self.0.children()
        }
        fn apply_expressions(
            &self,
            f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            self.0.apply_expressions(f)
        }
        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(Self(self.0.clone().replace_children(
                children,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?)))
        }
        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            self.0.execute(partition, context)
        }
        fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
            self.0.dynamic_expressions_produced()
        }
    }

    /// Leaf wrapper that violates topology invariance by wrapping the updated leaf in a `FilterExec`.
    #[derive(Debug)]
    struct FilterInsertingLeafWrapper(Arc<dyn ExecutionPlan>);

    impl DisplayAs for FilterInsertingLeafWrapper {
        fn fmt_as(&self, format: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
            self.0.fmt_as(format, f)
        }
    }

    impl ExecutionPlan for FilterInsertingLeafWrapper {
        fn name(&self) -> &str {
            "FilterInsertingLeafWrapper"
        }
        fn properties(&self) -> &Arc<PlanProperties> {
            self.0.properties()
        }
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }
        fn apply_expressions(
            &self,
            f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            self.0.apply_expressions(f)
        }
        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }
        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            self.0.execute(partition, context)
        }
        fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
            Some(self.0.as_ref())
        }
        fn handle_child_pushdown_result(
            &self,
            _phase: FilterPushdownPhase,
            _child_pushdown_result: ChildPushdownResult,
            _config: &ConfigOptions,
        ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
            let wrapped = datafusion::physical_plan::filter::FilterExec::try_new(
                lit(true),
                Arc::clone(&self.0),
            )?;
            Ok(FilterPushdownPropagation {
                filters: vec![PushedDown::Yes],
                updated_node: Some(Arc::new(wrapped)),
            })
        }
    }

    fn consumer_ids(plan: &Arc<dyn ExecutionPlan>) -> Result<HashSet<u64>> {
        Ok(discover_dynamic_filter_consumers(plan)?
            .into_iter()
            .map(|consumer| consumer.id)
            .collect())
    }

    /// Transparent wrapper that delegates children and pushdown hooks to its inner node.
    #[derive(Debug)]
    struct TransparentWrapper(Arc<dyn ExecutionPlan>);

    impl DisplayAs for TransparentWrapper {
        fn fmt_as(&self, format: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
            self.0.fmt_as(format, f)
        }
    }

    impl ExecutionPlan for TransparentWrapper {
        fn name(&self) -> &str {
            self.0.name()
        }
        fn properties(&self) -> &Arc<PlanProperties> {
            self.0.properties()
        }
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            self.0.children()
        }
        fn apply_expressions(
            &self,
            f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            self.0.apply_expressions(f)
        }
        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(Self(self.0.clone().replace_children(
                children,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?)))
        }
        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            self.0.execute(partition, context)
        }
        fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
            self.0.dynamic_expressions_produced()
        }
        fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
            Some(self.0.as_ref())
        }
        fn gather_filters_for_pushdown(
            &self,
            phase: FilterPushdownPhase,
            parent_filters: Vec<Arc<dyn PhysicalExpr>>,
            config: &ConfigOptions,
        ) -> Result<FilterDescription> {
            self.0
                .gather_filters_for_pushdown(phase, parent_filters, config)
        }
        fn handle_child_pushdown_result(
            &self,
            phase: FilterPushdownPhase,
            child_pushdown_result: ChildPushdownResult,
            config: &ConfigOptions,
        ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
            let propagation =
                self.0
                    .handle_child_pushdown_result(phase, child_pushdown_result, config)?;
            Ok(FilterPushdownPropagation {
                filters: propagation.filters,
                updated_node: propagation
                    .updated_node
                    .map(|inner| Arc::new(Self(inner)) as Arc<dyn ExecutionPlan>),
            })
        }
    }
}
