use crate::DistributedConfig;
use crate::dynamic_filtering::is_remote_dynamic_filtering_enabled;
use datafusion::arrow::compute::SortOptions;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{HashMap, HashSet, Result, ScalarValue, internal_err};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::{DynamicFilterPhysicalExpr, lit};
use datafusion::physical_expr::{Partitioning, PhysicalExpr};
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterPushdownResult, ChildPushdownResult, FilterPushdownPhase, PushedDown,
};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, replace_children_if_necessary};
use datafusion::prelude::SessionConfig;
use datafusion_proto::protobuf::PhysicalExprNode;
use datafusion_proto::protobuf::physical_expr_node::ExprType;
use std::cmp::Ordering;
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

/// Returns the sort options of `plan` when it is (or delegates to) a fetched [`SortExec`].
pub(crate) fn fetched_sort_options(plan: &dyn ExecutionPlan) -> Option<Vec<SortOptions>> {
    plan.downcast_ref::<SortExec>()
        .filter(|sort| sort.fetch().is_some())
        .map(|sort| sort.expr().iter().map(|expr| expr.options).collect())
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
        let is_fetched = fetched_sort_options(node.as_ref()).is_some();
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
    let delegates_to_child =
        std::iter::successors(plan.downcast_delegate(), |inner| inner.downcast_delegate()).any(
            |inner| {
                children.iter().any(|child| {
                    std::ptr::eq(
                        child.as_ref() as *const dyn ExecutionPlan as *const (),
                        inner as *const dyn ExecutionPlan as *const (),
                    )
                })
            },
        );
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

/// Selects the single tightest Top-K predicate when every input predicate matches DataFusion's
/// `TopK::build_filter_expression` shape for `sort_options` over identical sort key expressions.
///
/// Returns `None` if any predicate has an unrecognized shape, nested/incomparable values (such as
/// `NaN`), or mismatched sort key expressions, so callers can safely fall back to `AND` merging.
pub(crate) fn select_tightest_topk_predicate<'a>(
    predicates: &[&'a PhysicalExprNode],
    sort_options: &[SortOptions],
) -> Option<&'a PhysicalExprNode> {
    if predicates.is_empty() || sort_options.is_empty() {
        return None;
    }
    let mut best_expr = predicates[0];
    let (mut best_keys, mut best_values) = extract_topk_threshold(best_expr, sort_options)?;
    for &expr in &predicates[1..] {
        let (keys, values) = extract_topk_threshold(expr, sort_options)?;
        if !compatible_key_exprs(&best_keys, &keys) {
            return None;
        }
        let ordering = compare_topk_thresholds(&values, &best_values, sort_options)?;
        if ordering == Ordering::Less {
            best_expr = expr;
            best_keys = keys;
            best_values = values;
        } else {
            for (best_key, key) in best_keys.iter_mut().zip(keys) {
                if best_key.is_none() {
                    *best_key = key;
                }
            }
        }
    }
    Some(best_expr)
}

type ExtractedThreshold<'a> = (Vec<Option<&'a PhysicalExprNode>>, Vec<ScalarValue>);

fn extract_topk_threshold<'a>(
    expr: &'a PhysicalExprNode,
    sort_options: &[SortOptions],
) -> Option<ExtractedThreshold<'a>> {
    let mut disjuncts = Vec::new();
    flatten_binary(expr, "Or", &mut disjuncts);
    let mut pos = 0;
    let mut keys = Vec::with_capacity(sort_options.len());
    let mut values = Vec::with_capacity(sort_options.len());

    let (first_key, first_val, consumed) =
        parse_leading_comparison(&disjuncts[pos..], sort_options[0])?;
    pos += consumed;
    keys.push(first_key);
    values.push(first_val);

    for (col_idx, &opts) in sort_options.iter().enumerate().skip(1) {
        let branch = *disjuncts.get(pos)?;
        pos += 1;
        let mut conjuncts = Vec::new();
        flatten_binary(branch, "And", &mut conjuncts);
        if conjuncts.len() != col_idx + 1 {
            return None;
        }
        for prev_idx in 0..col_idx {
            let eq_key = parse_equality_branch(conjuncts[prev_idx], &values[prev_idx])?;
            match keys[prev_idx] {
                Some(existing) if existing != eq_key => return None,
                None => keys[prev_idx] = Some(eq_key),
                Some(_) => {}
            }
        }
        let (key, val) = parse_comparison_with_null(conjuncts[col_idx], opts)?;
        keys.push(key);
        values.push(val);
    }

    if pos != disjuncts.len() {
        return None;
    }
    Some((keys, values))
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
    ScalarValue::try_from(scalar_proto).ok()
}

fn compatible_key_exprs(
    left: &[Option<&PhysicalExprNode>],
    right: &[Option<&PhysicalExprNode>],
) -> bool {
    left.len() == right.len()
        && left.iter().zip(right.iter()).all(|(l, r)| match (l, r) {
            (Some(l), Some(r)) => l == r,
            _ => true,
        })
}

fn compare_topk_thresholds(
    left: &[ScalarValue],
    right: &[ScalarValue],
    sort_options: &[SortOptions],
) -> Option<Ordering> {
    if left.len() != right.len() || left.len() != sort_options.len() {
        return None;
    }
    for ((l, r), opts) in left.iter().zip(right.iter()).zip(sort_options.iter()) {
        let ord = match (l.is_null(), r.is_null()) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if opts.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if opts.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, false) => {
                let raw = compare_non_null_scalar(l, r)?;
                if opts.descending { raw.reverse() } else { raw }
            }
        };
        if ord != Ordering::Equal {
            return Some(ord);
        }
    }
    Some(Ordering::Equal)
}

fn compare_non_null_scalar(left: &ScalarValue, right: &ScalarValue) -> Option<Ordering> {
    match (left, right) {
        (ScalarValue::Float16(Some(l)), ScalarValue::Float16(Some(r))) => {
            if l.is_nan() || r.is_nan() {
                return None;
            }
            l.partial_cmp(r)
        }
        (ScalarValue::Float32(Some(l)), ScalarValue::Float32(Some(r))) => {
            if l.is_nan() || r.is_nan() {
                return None;
            }
            l.partial_cmp(r)
        }
        (ScalarValue::Float64(Some(l)), ScalarValue::Float64(Some(r))) => {
            if l.is_nan() || r.is_nan() {
                return None;
            }
            l.partial_cmp(r)
        }
        _ => left.partial_cmp(right),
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
    use datafusion::physical_expr::expressions::{BinaryExpr, Column};
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::filter_pushdown::{
        FilterDescription, FilterPushdownPropagation,
    };
    use datafusion::physical_plan::{
        ChildrenPropertiesMode, DisplayAs, DisplayFormatType, PlanProperties,
        ReplaceChildrenOptions, SendableRecordBatchStream,
    };
    use futures::FutureExt;
    use prost::Message;
    use std::any::Any;
    use std::fmt::Formatter;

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
    fn selects_tightest_topk_predicate_for_single_and_multi_column_orders() -> Result<()> {
        let ctx = TaskContext::default();
        let k1: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k1", 0));
        let k2: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k2", 1));

        // Single column DESC NULLS LAST: higher value is tighter; NULL is weakest.
        let desc_nl = vec![SortOptions {
            descending: true,
            nulls_first: false,
        }];
        let p_null = encode_physical_expr(
            &datafusion::physical_expr::expressions::is_not_null(k1.clone())?,
            &ctx,
        )?;
        let p_50 = encode_physical_expr(
            &(Arc::new(BinaryExpr::new(k1.clone(), Operator::Gt, lit(50_i32)))
                as Arc<dyn PhysicalExpr>),
            &ctx,
        )?;
        let p_100 = encode_physical_expr(
            &(Arc::new(BinaryExpr::new(k1.clone(), Operator::Gt, lit(100_i32)))
                as Arc<dyn PhysicalExpr>),
            &ctx,
        )?;
        assert_eq!(
            select_tightest_topk_predicate(&[&p_null, &p_50, &p_100], &desc_nl),
            Some(&p_100)
        );

        // Single column ASC NULLS FIRST: lit(false) (NULL threshold) beats any finite threshold.
        let asc_nf = vec![SortOptions {
            descending: false,
            nulls_first: true,
        }];
        let p_false = encode_physical_expr(&lit(false), &ctx)?;
        let p_nf_5 = encode_physical_expr(
            &(Arc::new(BinaryExpr::new(
                datafusion::physical_expr::expressions::is_null(k1.clone())?,
                Operator::Or,
                Arc::new(BinaryExpr::new(k1.clone(), Operator::Lt, lit(5_i32))),
            )) as Arc<dyn PhysicalExpr>),
            &ctx,
        )?;
        assert_eq!(
            select_tightest_topk_predicate(&[&p_nf_5, &p_false], &asc_nf),
            Some(&p_false)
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
        let p_100_5 = build_multi(100, 5)?;
        let p_100_1 = build_multi(100, 1)?;
        let p_90_0 = build_multi(90, 0)?;
        assert_eq!(
            select_tightest_topk_predicate(&[&p_90_0, &p_100_5, &p_100_1], &multi),
            Some(&p_100_1)
        );

        // NaN or unrecognized predicates fall back to None (AND merge).
        let p_nan = encode_physical_expr(
            &(Arc::new(BinaryExpr::new(k1.clone(), Operator::Gt, lit(f64::NAN)))
                as Arc<dyn PhysicalExpr>),
            &ctx,
        )?;
        let p_1 = encode_physical_expr(
            &(Arc::new(BinaryExpr::new(k1, Operator::Gt, lit(1.0_f64))) as Arc<dyn PhysicalExpr>),
            &ctx,
        )?;
        assert_eq!(
            select_tightest_topk_predicate(&[&p_1, &p_nan], &desc_nl),
            None
        );
        assert!(is_literal_true(&encode_physical_expr(&lit(true), &ctx)?));
        assert!(!is_literal_true(&p_false));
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
