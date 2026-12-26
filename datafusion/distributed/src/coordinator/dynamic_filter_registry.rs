use crate::dynamic_filtering::{
    DiscoveredDynamicFilter, apply_dynamic_filter_update, discover_dynamic_filter_consumers,
    dynamic_filter_producer_schema, is_literal_true, topk_threshold,
};
use crate::{
    ApplyDynamicFilter, CoordinatorToWorkerMsg, MaybeEncoded, NetworkBoundaryExt,
    ProducedDynamicFilter, TaskKey,
};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::utils::compare_rows;
use datafusion::common::{HashMap, HashSet, Result, ScalarValue, exec_err, internal_err};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion::physical_expr_common::metrics::{ExecutionPlanMetricsSet, MetricBuilder};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::metrics::Count;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion_proto::protobuf::physical_expr_node::ExprType;
use datafusion_proto::protobuf::{
    PhysicalBinaryExprNode, PhysicalDynamicFilterNode, PhysicalExprNode,
};
use prost::Message;
use std::cmp::Ordering;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc::UnboundedSender;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Task key used for the coordinator's head stage in [`DynamicFilterRegistry`].
/// All remote stages start at stage ID 1.
pub(super) const HEAD_TASK_KEY: TaskKey = TaskKey {
    query_id: Uuid::nil(),
    stage_id: 0,
    task_number: 0,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DynamicFilterMergePolicy {
    /// Wait for every planned producer task to report a complete dynamic filter, then
    /// union and forward the filter. Used for partitioned joins.
    UnionWhenAllComplete,
    /// Wait for any producer to report a complete dynamic filter and forward it.
    /// Used for collect left joins.
    ForwardFirstComplete,
    /// Intersect all updates from producers and immediately forward them. Used
    /// for TopK and Min/Max aggregate dynamic filters where intersecting updates
    /// is safe.
    IntersectOnUpdate,
}

pub(super) struct ProducerReport {
    proto: PhysicalDynamicFilterNode,
    threshold: Option<Arc<[ScalarValue]>>,
    /// Preserved in-memory expression when the update arrived decoded.
    decoded: Option<Arc<dyn PhysicalExpr>>,
}

impl ProducerReport {
    fn compare_threshold(&self, other: &Self, options: &[SortOptions]) -> Option<Ordering> {
        if self.proto.children != other.proto.children {
            return None;
        }
        compare_rows(
            self.threshold.as_deref()?,
            other.threshold.as_deref()?,
            options,
        )
        .ok()
    }
}

fn tightest_report<'a>(
    mut reports: impl Iterator<Item = (&'a TaskKey, &'a ProducerReport)>,
    options: &[SortOptions],
) -> Option<(&'a TaskKey, &'a ProducerReport)> {
    let first = reports.next()?;
    first.1.threshold.as_ref()?;
    reports.try_fold(first, |best, next| {
        Some(if best.1.compare_threshold(next.1, options)?.is_gt() {
            next
        } else {
            best
        })
    })
}

#[derive(Default)]
pub(super) struct PlannedDynamicFilter {
    // Producer and consumer tasks for a dynamic filter.
    //
    // Note that it is not guaranteed that every task within a stage produces / consumes dynamic filters. For
    // example, a distributed union may prevent a dynamic filter from appearing in all tasks. So, we
    // store task keys rather than stage ids.
    //
    /// Registered producers and their latest accepted snapshots, if any.
    pub(super) producers: HashMap<TaskKey, Option<ProducerReport>>,
    pub(super) consumer_tasks: HashSet<TaskKey>,
    /// Coordinator-side consumer (such as a [`crate::WorkUnitFeed`] provider) that executes on
    /// the coordinator instead of on a worker task. This consumer may have remote (worker) or
    /// local (head-stage) producers. Note that this does not track head-stage consumers, which
    /// automatically receive updates from head-stage producers via shared memory. All coordinator
    /// consumers for the same expression ID share the same underlying filter state, so updating
    /// one updates all of them.
    local_consumer: Option<Arc<DynamicFilterPhysicalExpr>>,
    /// Whether the latest [`Self::merged`] snapshot has been applied to [`Self::local_consumer`].
    local_delivered: bool,
    /// Eligible producers receive updates through independent remote filter state.
    sibling_tasks: HashSet<TaskKey>,
    /// Sort key options for fetched `SortExec` producers so compatible bounds collapse to one.
    sort_options: Option<Vec<SortOptions>>,
    winner: Option<(TaskKey, Arc<[ScalarValue]>)>,

    /// Populated upon task registration when a producer is found.
    ///
    /// The behavior to take when an update arrives from a producer.
    merge_mode: Option<DynamicFilterMergePolicy>,
    /// Schema of the original producer arguments, shared by all producer tasks.
    pub(super) producer_schema: Option<SchemaRef>,

    /// Populated when an update is ready to be sent to consumers.
    ///
    /// Full dynamic filter containing the merged predicate and its completion state.
    pub(super) merged: Option<PhysicalDynamicFilterNode>,
    /// What consumers receive for `merged`, set once per change.
    ///
    /// Holds the producer's decoded expression when `merged` is permanently represented by that
    /// single producer, so encoding is deferred to the network boundary and non-serializable
    /// state (like a hash join's build-side key range bitmap) is preserved in-process.
    /// Otherwise holds `merged` encoded to protobuf bytes.
    merged_expression: Option<MaybeEncoded<Arc<dyn PhysicalExpr>>>,
}

#[derive(Default)]
pub(super) struct DynamicFilterRegistryState {
    pub(super) filters: HashMap<u64, PlannedDynamicFilter>,
    /// Track which stages have registered all of their tasks.
    pub(super) sealed_stages: HashSet<usize>,
    task_senders: HashMap<TaskKey, UnboundedSender<CoordinatorToWorkerMsg>>,
    delivered: HashSet<(u64, TaskKey)>,
}

/// Query-scoped hub for distributed dynamic filtering.
///
/// It stores the locations of dynamic filters and their runtime state. Informs the coordinator
/// - where dynamic filter updates are coming from
/// - how/if dynamic filter updates should be merged
/// - where dynamic filter updates should be forwarded
pub(crate) struct DynamicFilterRegistry {
    global_topks: HashSet<u64>,
    pub(super) state: Mutex<DynamicFilterRegistryState>,
    dynamic_filter_updates_received: Count,
    query_finished: CancellationToken,
}

impl DynamicFilterRegistry {
    pub(crate) fn new(
        metrics: &ExecutionPlanMetricsSet,
        query_finished: CancellationToken,
        global_topks: HashSet<u64>,
    ) -> Self {
        Self {
            global_topks,
            state: Mutex::new(DynamicFilterRegistryState::default()),
            dynamic_filter_updates_received: MetricBuilder::new(metrics)
                .global_counter("dynamic_filter_updates_received"),
            query_finished,
        }
    }

    pub(crate) fn record_update_received(&self) {
        self.dynamic_filter_updates_received.add(1);
    }

    /// Registers coordinator-side dynamic-filter consumers (such as [`crate::WorkUnitFeed`]
    /// providers) so remote producer updates are merged and applied to them in-process.
    pub(crate) fn register_local_consumers(
        &self,
        consumers: Vec<DiscoveredDynamicFilter>,
        task_ctx: &TaskContext,
    ) -> Result<()> {
        let mut state = self.state.lock().expect("dynamic filter registry poisoned");
        let mut ids = Vec::with_capacity(consumers.len());
        for consumer in consumers {
            let filter = state.filters.entry(consumer.id).or_default();
            if filter.local_consumer.is_none() {
                filter.local_consumer = Some(consumer.expression);
                filter.local_delivered = false;
                ids.push(consumer.id);
            }
        }
        for id in ids {
            self.dispatch(&mut state, id, task_ctx)?;
        }
        Ok(())
    }

    /// Registers a task's dynamic filters and returns the producer IDs to stream to the coordinator.
    ///
    /// Input stages are registered before their consumers' stages in both planning modes, so
    /// remote filter consumers below this task have already been registered. Same-stage
    /// consumers normally need only task-local updates unless a coordinator-side consumer depends
    /// on the filter or sibling Top-K sharing is enabled.
    pub(crate) fn register_task(
        &self,
        task_specialized_plan: &Arc<dyn ExecutionPlan>,
        task_key: TaskKey,
        share_sibling_topk: bool,
    ) -> Result<Vec<u64>> {
        self.register_plan(task_specialized_plan, task_key, share_sibling_topk)
    }

    /// Registers the coordinator's head-stage dynamic-filter producers, seals the head stage,
    /// and returns the producer IDs that have remote worker consumers needing updates.
    pub(crate) fn register_head_stage(
        &self,
        head_stage: &Arc<dyn ExecutionPlan>,
    ) -> Result<Vec<u64>> {
        self.register_plan(head_stage, HEAD_TASK_KEY, false)
    }

    fn register_plan(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        task_key: TaskKey,
        share_sibling_topk: bool,
    ) -> Result<Vec<u64>> {
        let is_head_stage = task_key == HEAD_TASK_KEY;
        let mut producers = vec![];
        let consumers = if is_head_stage {
            vec![]
        } else {
            discover_dynamic_filter_consumers(plan)?
        };

        plan.apply(|node| {
            if node.is_network_boundary() {
                return Ok(TreeNodeRecursion::Jump);
            }
            // `CollectLeft` joins broadcast an equivalent build side to every producer task,
            // so we can forward the first completed dynamic filter.
            //
            // TopK and MIN/MAX bounds are independently useful and incremental, so we can use
            // all updates.
            //
            // Any remaining dynamic filter should wait for completion and should be merged
            // at the coordinator before being applied.
            let merge_mode = if node
                .downcast_ref::<HashJoinExec>()
                .is_some_and(|join| matches!(join.partition_mode(), PartitionMode::CollectLeft))
            {
                DynamicFilterMergePolicy::ForwardFirstComplete
            } else if node.is::<SortExec>() || node.is::<AggregateExec>() {
                DynamicFilterMergePolicy::IntersectOnUpdate
            } else {
                DynamicFilterMergePolicy::UnionWhenAllComplete
            };
            let produced_ids: HashSet<_> = node
                .dynamic_expressions_produced()
                .into_iter()
                .filter_map(|expression| {
                    expression
                        .downcast_ref::<DynamicFilterPhysicalExpr>()
                        .map(|_| expression.expression_id())
                })
                .map(|id| match id {
                    Some(id) => Ok(id),
                    None => {
                        internal_err!("DynamicFilterPhysicalExpr did not have an expression ID")
                    }
                })
                .collect::<Result<_>>()?;
            if !produced_ids.is_empty() {
                let schema = dynamic_filter_producer_schema(node.as_ref())?;
                producers.extend(produced_ids.iter().map(|id| {
                    let share = share_sibling_topk
                        && self.global_topks.contains(id)
                        && consumers.iter().any(|consumer| consumer.id == *id);
                    let sort_options = node
                        .downcast_ref::<SortExec>()
                        .filter(|sort| share && sort.fetch().is_some())
                        .map(|sort| sort.expr().iter().map(|expr| expr.options).collect());
                    (*id, merge_mode, Arc::clone(&schema), sort_options)
                }));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;

        let mut state = self.state.lock().expect("dynamic filter registry poisoned");
        let mut remote_producer_ids = vec![];
        for (id, merge_mode, producer_schema, sort_options) in producers {
            let filter = state.filters.entry(id).or_default();
            if let Some(existing) = &filter.producer_schema
                && existing != &producer_schema
            {
                return internal_err!("Dynamic filter {id} has conflicting producer schemas");
            }
            filter.producer_schema.get_or_insert(producer_schema);
            let share = sort_options.is_some();
            if let Some(sort_options) = sort_options {
                filter.sort_options.get_or_insert(sort_options);
                filter.sibling_tasks.insert(task_key);
            }
            filter.merge_mode = Some(match filter.merge_mode {
                Some(existing) if existing != merge_mode => {
                    return internal_err!(
                        "Dynamic filter {id} has conflicting merge modes: \
                         {existing:?} and {merge_mode:?}"
                    );
                }
                Some(existing) => existing,
                None => merge_mode,
            });
            let has_remote_worker_consumer = filter
                .consumer_tasks
                .iter()
                .any(|consumer| consumer.stage_id != task_key.stage_id);
            let needs_local_consumer_delivery = !is_head_stage && filter.local_consumer.is_some();
            let streams_remotely =
                share || has_remote_worker_consumer || needs_local_consumer_delivery;
            if is_head_stage || streams_remotely {
                filter.producers.entry(task_key).or_insert(None);
            }
            if streams_remotely {
                remote_producer_ids.push(id);
            }
        }
        if is_head_stage {
            state.sealed_stages.insert(task_key.stage_id);
        }
        for consumer in consumers {
            state
                .filters
                .entry(consumer.id)
                .or_default()
                .consumer_tasks
                .insert(task_key);
        }
        remote_producer_ids.sort_unstable();
        remote_producer_ids.dedup();
        Ok(remote_producer_ids)
    }

    pub(crate) fn register_sender(
        &self,
        task_key: TaskKey,
        sender: UnboundedSender<CoordinatorToWorkerMsg>,
        task_ctx: &TaskContext,
    ) -> Result<()> {
        let mut state = self.state.lock().expect("dynamic filter registry poisoned");
        state.task_senders.insert(task_key, sender);
        state.delivered.retain(|(_, task)| *task != task_key);
        let ids = state.filters.keys().copied().collect::<Vec<_>>();
        for id in ids {
            self.dispatch(&mut state, id, task_ctx)?;
        }
        Ok(())
    }

    /// Mark that a stage has registered all of its tasks.
    pub(crate) fn seal_stage(&self, stage_id: usize, task_ctx: &TaskContext) -> Result<()> {
        let mut state = self.state.lock().expect("dynamic filter registry poisoned");
        state.sealed_stages.insert(stage_id);
        let ids = state.filters.keys().copied().collect::<Vec<_>>();
        for id in ids {
            if Self::merge(&mut state, id, None) {
                self.dispatch(&mut state, id, task_ctx)?;
            }
        }
        Ok(())
    }

    /// Records a producer's latest dynamic-filter update and recomputes the merged filter.
    pub(crate) fn record_dynamic_filter_update(
        &self,
        task_key: TaskKey,
        report: ProducedDynamicFilter,
        task_ctx: &TaskContext,
    ) -> Result<()> {
        self.record_update_received();
        let expression = report.expression.to_proto(task_ctx)?;
        if expression.expr_id != Some(report.expression_id) {
            return exec_err!(
                "Dynamic filter {} from task {task_key:?} has mismatched expression ID {:?}",
                report.expression_id,
                expression.expr_id
            );
        }
        let Some(ExprType::DynamicFilter(dynamic_filter)) = expression.expr_type else {
            return exec_err!(
                "Expected dynamic filter expression for filter {} from task {task_key:?}",
                report.expression_id
            );
        };
        if dynamic_filter.inner_expr.is_none() {
            return exec_err!(
                "Missing inner expression for dynamic filter {} from task {task_key:?}",
                report.expression_id
            );
        }

        let mut state = self.state.lock().expect("dynamic filter registry poisoned");
        let Some(filter) = state.filters.get_mut(&report.expression_id) else {
            return exec_err!(
                "Received update for unregistered dynamic filter {} from task {task_key:?}",
                report.expression_id
            );
        };
        let Some(previous) = filter.producers.get_mut(&task_key) else {
            return exec_err!(
                "Task {task_key:?} is not a registered producer of dynamic filter {}",
                report.expression_id
            );
        };
        if (filter.merge_mode != Some(DynamicFilterMergePolicy::IntersectOnUpdate)
            && !dynamic_filter.is_complete)
            || previous
                .as_ref()
                .is_some_and(|previous| previous.proto.is_complete)
        {
            return Ok(());
        }
        let threshold = filter
            .sort_options
            .as_ref()
            .and_then(|options| topk_threshold(&dynamic_filter, options));
        if previous.as_ref().is_some_and(|previous| {
            previous.proto == *dynamic_filter && previous.threshold == threshold
        }) {
            return Ok(());
        }
        let decoded = match report.expression {
            MaybeEncoded::Decoded(expression) => Some(expression),
            MaybeEncoded::Encoded(_) => None,
        };
        *previous = Some(ProducerReport {
            proto: *dynamic_filter,
            decoded,
            threshold,
        });
        if Self::merge(&mut state, report.expression_id, Some(task_key)) {
            self.dispatch(&mut state, report.expression_id, task_ctx)?;
        }
        Ok(())
    }

    /// Merges partial dynamic filters together for the provided dynamic filter
    /// id only if there are enough updates present.
    fn merge(state: &mut DynamicFilterRegistryState, id: u64, updated_by: Option<TaskKey>) -> bool {
        let Some(filter) = state.filters.get_mut(&id) else {
            return false;
        };
        let previous = filter.merged.as_ref();
        if previous.is_some_and(|filter| filter.is_complete) {
            return false;
        }
        let Some(mode) = filter.merge_mode else {
            return false;
        };
        if updated_by.is_some_and(|task| filter.winner_dominates(task)) {
            return false;
        }
        let mut winner = None;
        let all_complete = !filter.producers.is_empty()
            && filter.producers.iter().all(|(task, report)| {
                state.sealed_stages.contains(&task.stage_id)
                    && report
                        .as_ref()
                        .is_some_and(|report| report.proto.is_complete)
            });

        let mut reports: Vec<_> = filter
            .producers
            .iter()
            .filter_map(|(task, report)| report.as_ref().map(|report| (task, report)))
            .collect();
        reports.sort_unstable_by_key(|(key, _)| (key.stage_id, key.task_number));

        // Forwarding a producer's live `Arc<dyn PhysicalExpr>` is safe only when that one
        // producer permanently represents the merged filter (so any later in-place mutations
        // such as `mark_complete()` remain valid for consumers).
        let (template, inner_expr, is_complete, decoded) = match mode {
            DynamicFilterMergePolicy::ForwardFirstComplete => {
                let Some((_, report)) = reports.first() else {
                    return false;
                };
                let inner_expr = report.proto.inner_expr.clone();
                (*report, inner_expr, true, report.decoded.clone())
            }
            DynamicFilterMergePolicy::UnionWhenAllComplete => {
                if !all_complete {
                    return false;
                }
                let Some((_, template)) = reports.first() else {
                    return false;
                };
                let inner_expr = merge_predicates(
                    reports
                        .iter()
                        .filter_map(|(_, report)| report.proto.inner_expr.as_deref().cloned())
                        .collect(),
                    "Or",
                )
                .map(Box::new);
                // `all_complete` guarantees every producer's stage is sealed and has reported,
                // so a single report here means a single producer overall.
                let decoded = match reports.as_slice() {
                    [(_, report)] => report.decoded.as_ref().map(Arc::clone),
                    _ => None,
                };
                (*template, inner_expr, true, decoded)
            }
            DynamicFilterMergePolicy::IntersectOnUpdate => {
                let Some((_, template)) = reports.first() else {
                    return false;
                };
                let candidates = reports.iter().copied().filter(|(_, report)| {
                    filter.sort_options.is_none()
                        || !report
                            .proto
                            .inner_expr
                            .as_deref()
                            .is_some_and(is_literal_true)
                });
                let best = filter
                    .sort_options
                    .as_ref()
                    .and_then(|options| tightest_report(candidates.clone(), options));
                let inner_expr = if let Some((task, report)) = best {
                    winner = report
                        .threshold
                        .as_ref()
                        .map(|bound| (*task, Arc::clone(bound)));
                    report.proto.inner_expr.clone()
                } else {
                    merge_predicates(
                        candidates
                            .filter_map(|(_, report)| report.proto.inner_expr.as_deref().cloned())
                            .collect(),
                        "And",
                    )
                    .map(Box::new)
                    .or_else(|| template.proto.inner_expr.clone())
                };
                let decoded = match reports.as_slice() {
                    [(task, report)]
                        if filter.producers.len() == 1
                            && state.sealed_stages.contains(&task.stage_id) =>
                    {
                        report.decoded.clone()
                    }
                    _ => None,
                };
                (*template, inner_expr, all_complete, decoded)
            }
        };

        let same_threshold = filter.winner.as_ref().map(|(_, bound)| bound)
            == winner.as_ref().map(|(_, bound)| bound);
        filter.winner = winner;
        if same_threshold
            && previous.is_some_and(|previous| {
                previous.inner_expr == inner_expr && previous.is_complete == is_complete
            })
        {
            return false;
        }
        let mut merged = template.proto.clone();
        merged.inner_expr = inner_expr;
        merged.is_complete = is_complete;
        // Use a synthetic generation number for the merged filter. Each partial update has it's own generation
        // is not useful here.
        merged.generation = previous.map_or(0, |previous| previous.generation + 1);
        filter.merged_expression = Some(match decoded {
            Some(expression) => MaybeEncoded::Decoded(expression),
            None => MaybeEncoded::Encoded(
                PhysicalExprNode {
                    expr_id: Some(id),
                    expr_type: Some(ExprType::DynamicFilter(Box::new(merged.clone()))),
                }
                .encode_to_vec(),
            ),
        });
        filter.merged = Some(merged);
        filter.local_delivered = false;
        let preserve_sender =
            updated_by.filter(|task| !is_complete && filter.sibling_tasks.contains(task));
        state
            .delivered
            .retain(|(expression_id, task)| *expression_id != id || preserve_sender == Some(*task));
        true
    }

    // Merge and enqueue under the same lock so successive snapshots cannot overtake each other.
    // Unbounded channel sends do not wait for the network or the receiving worker.
    fn dispatch(
        &self,
        state: &mut DynamicFilterRegistryState,
        id: u64,
        task_ctx: &TaskContext,
    ) -> Result<()> {
        if self.query_finished.is_cancelled() {
            return Ok(());
        }
        let Some(filter) = state.filters.get_mut(&id) else {
            return Ok(());
        };
        let Some(expression) = &filter.merged_expression else {
            return Ok(());
        };
        let Some(merged) = &filter.merged else {
            return Ok(());
        };
        let Some(producer_schema) = &filter.producer_schema else {
            return internal_err!(
                "Dynamic filter {id} has a merged predicate but no producer schema"
            );
        };
        // A head-stage producer already updates coordinator-side consumers directly in-memory.
        if !filter.producers.contains_key(&HEAD_TASK_KEY)
            && let Some(local_consumer) = &filter.local_consumer
            && !filter.local_delivered
        {
            apply_dynamic_filter_update(
                id,
                local_consumer,
                expression,
                producer_schema.as_ref(),
                task_ctx,
            )?;
            filter.local_delivered = true;
        }
        for &task_key in &filter.consumer_tasks {
            // Ordinary task-local consumers are already updated directly by their producer.
            // Eligible Top-K producers receive into separate remote state, skipping updates
            // that are identical to their own latest report until completion.
            let is_sibling = filter.sibling_tasks.contains(&task_key);
            let redundant_with_own_report = !merged.is_complete
                && is_sibling
                && filter
                    .producers
                    .get(&task_key)
                    .and_then(|report| report.as_ref())
                    .is_some_and(|report| {
                        report.proto.inner_expr == merged.inner_expr
                            && filter
                                .winner
                                .as_ref()
                                .is_none_or(|(_, bound)| report.threshold.as_ref() == Some(bound))
                    });
            if (filter.producers.contains_key(&task_key) && !is_sibling)
                || redundant_with_own_report
                || state.delivered.contains(&(id, task_key))
            {
                continue;
            }
            let Some(sender) = state.task_senders.get(&task_key) else {
                continue;
            };
            let update = CoordinatorToWorkerMsg::ApplyDynamicFilter(Box::new(ApplyDynamicFilter {
                expression_id: id,
                expression: expression.clone(),
                producer_schema: Arc::clone(producer_schema),
            }));
            if sender.send(update).is_err() {
                // Closing the channel is expected only once query shutdown has started.
                if !self.query_finished.is_cancelled() {
                    return exec_err!(
                        "Failed to send dynamic filter {id} to task {task_key:?}: channel closed"
                    );
                }
                return Ok(());
            }
            state.delivered.insert((id, task_key));
        }
        Ok(())
    }
}

impl PlannedDynamicFilter {
    fn winner_dominates(&self, task: TaskKey) -> bool {
        let (Some((winner, _)), Some(options)) = (&self.winner, &self.sort_options) else {
            return false;
        };
        let (Some(Some(report)), Some(Some(best))) =
            (self.producers.get(&task), self.producers.get(winner))
        else {
            return false;
        };
        task != *winner
            && !report.proto.is_complete
            && best
                .compare_threshold(report, options)
                .is_some_and(|order| !order.is_gt())
    }
}

/// Merges [`PhysicalExprNode`] predicates together using the given binary operator (e.g. `"And"` or `"Or"`).
fn merge_predicates(mut predicates: Vec<PhysicalExprNode>, op: &str) -> Option<PhysicalExprNode> {
    match predicates.len() {
        0 => None,
        1 => predicates.pop(),
        _ => Some(PhysicalExprNode {
            expr_id: None,
            expr_type: Some(ExprType::BinaryExpr(Box::new(PhysicalBinaryExprNode {
                l: None,
                r: None,
                op: op.to_owned(),
                operands: predicates,
                fail_on_overflow: false,
            }))),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::encode_physical_expr;
    use crate::dynamic_filtering::discover_dynamic_filter_producers;
    use crate::test_utils::plans::TestPlanBuilder;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::internal_datafusion_err;
    use datafusion::physical_expr::expressions::{Column, lit};
    use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
    use datafusion::prelude::SessionContext;
    use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
    use uuid::Uuid;

    #[tokio::test]
    async fn task_local_consumers_do_not_enable_remote_updates() -> Result<()> {
        let plan = TestPlanBuilder::new()
            .target_partitions(2)
            .physical_plan(r#"SELECT MIN("MinTemp") FROM weather WHERE "RainToday" = 'Yes'"#)
            .await;
        assert!(!discover_dynamic_filter_producers(&plan)?.is_empty());
        assert!(!discover_dynamic_filter_consumers(&plan)?.is_empty());
        let registry = DynamicFilterRegistry::new(
            &ExecutionPlanMetricsSet::new(),
            CancellationToken::new(),
            HashSet::new(),
        );
        let first_task = TaskKey {
            query_id: Uuid::new_v4(),
            stage_id: 1,
            task_number: 0,
        };
        assert!(registry.register_task(&plan, first_task, false)?.is_empty());
        // Another task in the same stage has its own local producer/consumer relationship.
        assert!(
            registry
                .register_task(
                    &plan,
                    TaskKey {
                        task_number: 1,
                        ..first_task
                    },
                    false,
                )?
                .is_empty()
        );
        Ok(())
    }

    #[tokio::test]
    async fn input_stage_consumers_enable_remote_updates() -> Result<()> {
        let plan = TestPlanBuilder::new()
            .target_partitions(2)
            .physical_plan(r#"SELECT MIN("MinTemp") FROM weather WHERE "RainToday" = 'Yes'"#)
            .await;
        let producers = discover_dynamic_filter_producers(&plan)?;
        assert_eq!(producers.len(), 1);
        let registry = DynamicFilterRegistry::new(
            &ExecutionPlanMetricsSet::new(),
            CancellationToken::new(),
            HashSet::new(),
        );
        let consumer_task = TaskKey {
            query_id: Uuid::new_v4(),
            stage_id: 1,
            task_number: 0,
        };
        let mut consumer_count = 0;
        plan.apply(|node| {
            if node.children().is_empty() && !discover_dynamic_filter_consumers(node)?.is_empty() {
                consumer_count += 1;
                assert!(
                    registry
                        .register_task(node, consumer_task, false)?
                        .is_empty()
                );
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(consumer_count, 1);

        // Keep the local consumer too: a producer can serve both local and remote consumers.
        let remote_producers = registry.register_task(
            &plan,
            TaskKey {
                stage_id: 2,
                ..consumer_task
            },
            false,
        )?;
        assert_eq!(remote_producers, vec![producers[0].id]);
        Ok(())
    }

    /// A sole producer's decoded update is forwarded encoded while its stage is still
    /// unsealed, and forwarded as the producer's filter itself once the stage seals.
    #[tokio::test]
    async fn single_producer_update_is_forwarded_decoded() -> Result<()> {
        let plan = TestPlanBuilder::new()
            .target_partitions(2)
            .physical_plan(r#"SELECT MIN("MinTemp") FROM weather WHERE "RainToday" = 'Yes'"#)
            .await;
        let query_id = Uuid::new_v4();
        let task_ctx = SessionContext::new().task_ctx();
        let registry = DynamicFilterRegistry::new(
            &ExecutionPlanMetricsSet::new(),
            CancellationToken::new(),
            HashSet::new(),
        );

        let consumer_task = TaskKey {
            query_id,
            stage_id: 1,
            task_number: 0,
        };
        plan.apply(|node| {
            if node.children().is_empty() && !discover_dynamic_filter_consumers(node)?.is_empty() {
                registry.register_task(node, consumer_task, false)?;
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        registry.seal_stage(1, &task_ctx)?;
        let (tx, mut consumer_rx) = tokio::sync::mpsc::unbounded_channel();
        registry.register_sender(consumer_task, tx, &task_ctx)?;

        let producer_task = TaskKey {
            query_id,
            stage_id: 2,
            task_number: 0,
        };
        registry.register_task(&plan, producer_task, false)?;

        let [producer] = discover_dynamic_filter_producers(&plan)?
            .try_into()
            .map_err(|_| internal_datafusion_err!("expected one dynamic filter producer"))?;
        let Some(dynamic_filter) = producer
            .expression
            .downcast_ref::<DynamicFilterPhysicalExpr>()
        else {
            return internal_err!("expected a DynamicFilterPhysicalExpr");
        };
        dynamic_filter.update(lit(true))?;
        dynamic_filter.mark_complete();

        let produced = producer.expression;
        registry.record_dynamic_filter_update(
            producer_task,
            ProducedDynamicFilter {
                expression_id: producer.id,
                expression: MaybeEncoded::Decoded(Arc::clone(&produced)),
            },
            &task_ctx,
        )?;

        let Ok(CoordinatorToWorkerMsg::ApplyDynamicFilter(update)) = consumer_rx.try_recv() else {
            return internal_err!("expected an encoded update before stage 2 is sealed");
        };
        assert!(matches!(update.expression, MaybeEncoded::Encoded(_)));

        registry.seal_stage(2, &task_ctx)?;

        let Ok(CoordinatorToWorkerMsg::ApplyDynamicFilter(update)) = consumer_rx.try_recv() else {
            return internal_err!("expected a decoded update after stage 2 is sealed");
        };
        let MaybeEncoded::Decoded(expression) = update.expression else {
            return internal_err!("expected the producer's filter, got an encoded one");
        };
        assert!(Arc::ptr_eq(&expression, &produced));
        Ok(())
    }

    #[test]
    fn ordinary_remote_topk_keeps_its_cross_stage_intersection() -> Result<()> {
        let ctx = TaskContext::default();
        let (plan, id) = topk_plan()?;
        let registry = DynamicFilterRegistry::new(
            &ExecutionPlanMetricsSet::new(),
            CancellationToken::new(),
            HashSet::new(),
        );
        let consumer = TaskKey {
            query_id: Uuid::new_v4(),
            stage_id: 1,
            task_number: 0,
        };
        registry.register_task(plan.children()[0], consumer, false)?;
        let (sender, mut updates) = unbounded_channel();
        registry.register_sender(consumer, sender, &ctx)?;
        let first = TaskKey {
            stage_id: 2,
            ..consumer
        };
        let second = TaskKey {
            task_number: 1,
            ..first
        };
        for task in [first, second] {
            assert_eq!(registry.register_task(&plan, task, true)?, [id]);
        }
        registry.seal_stage(2, &ctx)?;
        registry.record_dynamic_filter_update(first, report(id, false, false)?, &ctx)?;
        let _ = receive(&mut updates)?;
        registry.record_dynamic_filter_update(second, report(id, true, true)?, &ctx)?;
        let merged = receive(&mut updates)?.inner_expr.unwrap();
        let Some(ExprType::BinaryExpr(binary)) = merged.expr_type else {
            panic!("expected the ordinary AND merge")
        };
        assert_eq!(binary.op, "And");
        assert_eq!(binary.operands.len(), 2);
        Ok(())
    }

    #[test]
    fn producer_without_a_local_consumer_does_not_receive_sibling_updates() -> Result<()> {
        let (eligible_plan, id) = topk_plan()?;
        let registry = DynamicFilterRegistry::new(
            &ExecutionPlanMetricsSet::new(),
            CancellationToken::new(),
            HashSet::from_iter([id]),
        );
        let without_consumer = eligible_plan.clone().replace_children(
            vec![Arc::new(EmptyExec::new(eligible_plan.schema()))],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let eligible = TaskKey {
            query_id: Uuid::new_v4(),
            stage_id: 1,
            task_number: 0,
        };
        let ineligible = TaskKey {
            task_number: 1,
            ..eligible
        };
        assert_eq!(
            registry.register_task(&eligible_plan, eligible, true)?,
            vec![id]
        );
        assert!(
            registry
                .register_task(&without_consumer, ineligible, true)?
                .is_empty()
        );
        registry.seal_stage(1, &TaskContext::default())?;
        let (sender, mut eligible_updates) = unbounded_channel();
        registry.register_sender(eligible, sender, &TaskContext::default())?;
        let (sender, mut ineligible_updates) = unbounded_channel();
        registry.register_sender(ineligible, sender, &TaskContext::default())?;

        // Incomplete self-updates are not echoed back to the sole reporting sibling.
        registry.record_dynamic_filter_update(
            eligible,
            report(id, false, false)?,
            &TaskContext::default(),
        )?;
        assert!(ineligible_updates.try_recv().is_err());
        assert!(eligible_updates.try_recv().is_err());

        // Ineligible task never streamed, so eligible completion still completes the filter.
        registry.record_dynamic_filter_update(
            eligible,
            report(id, false, true)?,
            &TaskContext::default(),
        )?;

        let update = receive(&mut eligible_updates)?;
        assert!(update.is_complete);
        assert!(ineligible_updates.try_recv().is_err());
        Ok(())
    }

    #[test]
    fn sibling_topk_keeps_tightest_bound_skips_self_echo_and_strips_literal_true() -> Result<()> {
        let ctx = TaskContext::default();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "key",
            DataType::Float64,
            true,
        )]));
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("key", 0));
        let input = Arc::new(EmptyExec::new(schema));
        let order = LexOrdering::new(vec![PhysicalSortExpr::new(
            key.clone(),
            SortOptions {
                descending: true,
                nulls_first: false,
            },
        )])
        .unwrap();
        let sort = Arc::new(SortExec::new(order, input.clone()).with_fetch(Some(1)));
        let dynamic = sort.dynamic_expressions_produced().pop().unwrap();
        let id = dynamic.expression_id().unwrap();
        let registry = DynamicFilterRegistry::new(
            &ExecutionPlanMetricsSet::new(),
            CancellationToken::new(),
            HashSet::from_iter([id]),
        );
        let input = Arc::new(FilterExec::try_new(dynamic, input)?);
        let plan = sort.replace_children(
            vec![input],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let query_id = Uuid::new_v4();
        let task0 = TaskKey {
            query_id,
            stage_id: 1,
            task_number: 0,
        };
        let task1 = TaskKey {
            task_number: 1,
            ..task0
        };
        assert_eq!(registry.register_task(&plan, task0, true)?, vec![id]);
        assert_eq!(registry.register_task(&plan, task1, true)?, vec![id]);
        registry.seal_stage(1, &ctx)?;
        let (tx0, mut rx0) = unbounded_channel();
        let (tx1, mut rx1) = unbounded_channel();
        registry.register_sender(task0, tx0, &ctx)?;
        registry.register_sender(task1, tx1, &ctx)?;

        let gt = |val: f64| -> Result<Arc<dyn PhysicalExpr>> {
            Ok(Arc::new(
                datafusion::physical_expr::expressions::BinaryExpr::new(
                    key.clone(),
                    datafusion::logical_expr::Operator::Gt,
                    lit(val),
                ),
            ))
        };
        let report_expr =
            |expr: Arc<dyn PhysicalExpr>, complete: bool| -> Result<ProducedDynamicFilter> {
                let df = Arc::new(DynamicFilterPhysicalExpr::new(vec![key.clone()], expr));
                if complete {
                    df.mark_complete();
                }
                let mut proto = encode_physical_expr(&(df as Arc<dyn PhysicalExpr>), &ctx)?;
                proto.expr_id = Some(id);
                Ok(ProducedDynamicFilter {
                    expression_id: id,
                    expression: MaybeEncoded::Encoded(proto.encode_to_vec()),
                })
            };

        registry.record_dynamic_filter_update(task0, report_expr(gt(-0.0)?, false)?, &ctx)?;
        assert!(!receive(&mut rx1)?.is_complete);
        registry.record_dynamic_filter_update(task1, report_expr(gt(0.0)?, false)?, &ctx)?;
        assert_eq!(
            receive(&mut rx0)?.inner_expr.unwrap().encode_to_vec(),
            encode_physical_expr(&gt(0.0)?, &ctx)?.encode_to_vec()
        );
        assert!(rx1.try_recv().is_err());

        // Task 0 reports key > 100: only Task 1 receives it (no self-echo to Task 0).
        registry.record_dynamic_filter_update(task0, report_expr(gt(100.0)?, false)?, &ctx)?;
        assert!(rx0.try_recv().is_err());
        let expected_100 = Some(Box::new(encode_physical_expr(&gt(100.0)?, &ctx)?));
        assert_eq!(receive(&mut rx1)?.inner_expr, expected_100);

        // Task 1 reports weaker key > 50: tightest bound stays key > 100 -> zero broadcasts.
        registry.record_dynamic_filter_update(task1, report_expr(gt(50.0)?, false)?, &ctx)?;
        assert!(rx0.try_recv().is_err());
        assert!(rx1.try_recv().is_err());

        // Task 1 completes with lit(true): stripped from AND -> zero broadcasts while Task 0 runs.
        registry.record_dynamic_filter_update(task1, report_expr(lit(true), true)?, &ctx)?;
        assert!(rx0.try_recv().is_err());
        assert!(rx1.try_recv().is_err());

        // Task 0 completes with key > 200: both tasks receive completion with single tightest bound.
        registry.record_dynamic_filter_update(task0, report_expr(gt(200.0)?, true)?, &ctx)?;
        let expected_200 = Some(Box::new(encode_physical_expr(&gt(200.0)?, &ctx)?));
        let final0 = receive(&mut rx0)?;
        let final1 = receive(&mut rx1)?;
        assert!(final0.is_complete && final1.is_complete);
        assert_eq!(final0.inner_expr, expected_200);
        assert_eq!(final1.inner_expr, expected_200);
        Ok(())
    }

    fn topk_plan() -> Result<(Arc<dyn ExecutionPlan>, u64)> {
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, true)]));
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("key", 0));
        let input = Arc::new(EmptyExec::new(schema));
        let order = LexOrdering::new(vec![PhysicalSortExpr::new_default(key)]).unwrap();
        let sort = Arc::new(SortExec::new(order, input.clone()).with_fetch(Some(1)));
        let dynamic = sort.dynamic_expressions_produced().pop().unwrap();
        let input = Arc::new(FilterExec::try_new(dynamic.clone(), input)?);
        let sort = sort.replace_children(
            vec![input],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        Ok((sort, dynamic.expression_id().unwrap()))
    }

    fn report(id: u64, value: bool, complete: bool) -> Result<ProducedDynamicFilter> {
        let expression = Arc::new(DynamicFilterPhysicalExpr::new(vec![], lit(value)));
        if complete {
            expression.mark_complete();
        }
        let expression: Arc<dyn PhysicalExpr> = expression;
        let mut proto = encode_physical_expr(&expression, &TaskContext::default())?;
        proto.expr_id = Some(id);
        Ok(ProducedDynamicFilter {
            expression_id: id,
            expression: MaybeEncoded::Encoded(proto.encode_to_vec()),
        })
    }

    fn receive(
        receiver: &mut UnboundedReceiver<CoordinatorToWorkerMsg>,
    ) -> Result<PhysicalDynamicFilterNode> {
        let CoordinatorToWorkerMsg::ApplyDynamicFilter(update) = receiver.try_recv().unwrap()
        else {
            panic!("expected a dynamic-filter update");
        };
        let Some(ExprType::DynamicFilter(filter)) = update
            .expression
            .to_proto(&TaskContext::default())?
            .expr_type
        else {
            panic!("expected a dynamic-filter expression");
        };
        Ok(*filter)
    }
}
