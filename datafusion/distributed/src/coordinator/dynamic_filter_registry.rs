use crate::dynamic_filtering::{
    DiscoveredDynamicFilter, apply_dynamic_filter_update, discover_dynamic_filter_consumers,
    dynamic_filter_producer_schema,
};
use crate::{
    ApplyDynamicFilter, CoordinatorToWorkerMsg, MaybeEncoded, NetworkBoundaryExt,
    ProducedDynamicFilter, TaskKey,
};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{HashMap, HashSet, Result, exec_err, internal_err};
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

#[derive(Default)]
pub(super) struct PlannedDynamicFilter {
    // Producer and consumer tasks for a dynamic filter.
    //
    // Note that it is not guaranteed that every task within a stage produces / consumes dynamic filters. For
    // example, a distributed union may prevent a dynamic filter from appearing in all tasks. So, we
    // store task keys rather than stage ids.
    //
    /// Registered producers and their latest accepted snapshots, if any.
    pub(super) producers: HashMap<TaskKey, Option<PhysicalDynamicFilterNode>>,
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
    /// In-memory producer filters, kept from the updates that arrive decoded.
    decoded_reports: HashMap<TaskKey, Arc<dyn PhysicalExpr>>,
    /// What consumers receive for `merged`, set once per change. It is the producer filter that
    /// `merged` equals, when one does, so that it is only encoded if it travels over the network:
    /// encoding drops what has no protobuf form, like a hash join's build-side key range bitmap.
    /// Otherwise it is `merged`, encoded.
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
    pub(super) state: Mutex<DynamicFilterRegistryState>,
    dynamic_filter_updates_received: Count,
    query_finished: CancellationToken,
}

impl DynamicFilterRegistry {
    pub(crate) fn new(
        metrics: &ExecutionPlanMetricsSet,
        query_finished: CancellationToken,
    ) -> Self {
        Self {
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
    /// remote filter consumers below this task have already been registered. Consumers in the
    /// same stage receive task-local updates and do not require coordinator delivery unless a
    /// coordinator-side consumer (such as a [`crate::WorkUnitFeed`]) also depends on the filter.
    pub(crate) fn register_task(
        &self,
        task_specialized_plan: &Arc<dyn ExecutionPlan>,
        task_key: TaskKey,
    ) -> Result<Vec<u64>> {
        self.register_plan(task_specialized_plan, task_key)
    }

    /// Registers the coordinator's head-stage dynamic-filter producers, seals the head stage,
    /// and returns the producer IDs that have remote worker consumers needing updates.
    pub(crate) fn register_head_stage(
        &self,
        head_stage: &Arc<dyn ExecutionPlan>,
    ) -> Result<Vec<u64>> {
        self.register_plan(head_stage, HEAD_TASK_KEY)
    }

    fn register_plan(&self, plan: &Arc<dyn ExecutionPlan>, task_key: TaskKey) -> Result<Vec<u64>> {
        let is_head_stage = task_key == HEAD_TASK_KEY;
        let mut producers = vec![];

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
                producers.extend(
                    produced_ids
                        .iter()
                        .map(|id| (*id, merge_mode, Arc::clone(&schema))),
                );
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let consumers = if is_head_stage {
            vec![]
        } else {
            discover_dynamic_filter_consumers(plan)?
        };

        let mut state = self.state.lock().expect("dynamic filter registry poisoned");
        let mut remote_producer_ids = vec![];
        for (id, merge_mode, producer_schema) in producers {
            let filter = state.filters.entry(id).or_default();
            if let Some(existing) = &filter.producer_schema
                && existing != &producer_schema
            {
                return internal_err!("Dynamic filter {id} has conflicting producer schemas");
            }
            filter.producer_schema.get_or_insert(producer_schema);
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
            filter.producers.entry(task_key).or_insert(None);
            let has_remote_worker_consumer = filter
                .consumer_tasks
                .iter()
                .any(|consumer| consumer.stage_id != task_key.stage_id);
            let needs_local_consumer_delivery = !is_head_stage && filter.local_consumer.is_some();
            if has_remote_worker_consumer || needs_local_consumer_delivery {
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
            if Self::merge(&mut state, id) {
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
                .is_some_and(|previous| previous.is_complete || previous == dynamic_filter.as_ref())
        {
            return Ok(());
        }
        *previous = Some(*dynamic_filter);
        match report.expression {
            MaybeEncoded::Decoded(expression) => {
                filter.decoded_reports.insert(task_key, expression);
            }
            MaybeEncoded::Encoded(_) => {
                filter.decoded_reports.remove(&task_key);
            }
        }
        if Self::merge(&mut state, report.expression_id) {
            self.dispatch(&mut state, report.expression_id, task_ctx)?;
        }
        Ok(())
    }

    /// Merges partial dynamic filters together for the provided dynamic filter
    /// id only if there are enough updates present.
    fn merge(state: &mut DynamicFilterRegistryState, id: u64) -> bool {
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
        let all_complete = !filter.producers.is_empty()
            && filter.producers.iter().all(|(task, report)| {
                state.sealed_stages.contains(&task.stage_id)
                    && report.as_ref().is_some_and(|report| report.is_complete)
            });
        if mode == DynamicFilterMergePolicy::UnionWhenAllComplete && !all_complete {
            return false;
        }

        let mut reports: Vec<_> = filter
            .producers
            .iter()
            .filter_map(|(task, report)| report.as_ref().map(|report| (task, report)))
            .collect();
        reports.sort_unstable_by_key(|(key, _)| (key.stage_id, key.task_number));
        if mode == DynamicFilterMergePolicy::ForwardFirstComplete {
            reports.truncate(1);
        }
        // The merged filter is a single producer's filter when only its report is forwarded,
        // or when it is the only producer and its stage has registered all of its tasks.
        let single_report = match reports.as_slice() {
            [(task, _)]
                if mode == DynamicFilterMergePolicy::ForwardFirstComplete
                    || (filter.producers.len() == 1
                        && state.sealed_stages.contains(&task.stage_id)) =>
            {
                Some(**task)
            }
            _ => None,
        };
        let Some((_, template)) = reports.first() else {
            return false;
        };
        let inner_expr = merge_predicates(
            reports
                .iter()
                .filter_map(|(_, report)| report.inner_expr.as_deref().cloned())
                .collect(),
            mode,
        )
        .map(Box::new);
        let is_complete = mode == DynamicFilterMergePolicy::ForwardFirstComplete || all_complete;
        if previous.is_some_and(|previous| {
            previous.inner_expr == inner_expr && previous.is_complete == is_complete
        }) {
            return false;
        }
        let mut merged = (*template).clone();
        merged.inner_expr = inner_expr;
        merged.is_complete = is_complete;
        // Use a synthetic generation number for the merged filter. Each partial update has it's own generation
        // is not useful here.
        merged.generation = previous.map_or(0, |previous| previous.generation + 1);
        let decoded = single_report.and_then(|task| filter.decoded_reports.get(&task));
        filter.merged_expression = Some(match decoded {
            Some(expression) => MaybeEncoded::Decoded(Arc::clone(expression)),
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
        state
            .delivered
            .retain(|(expression_id, _)| *expression_id != id);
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
                local_consumer,
                &MaybeEncoded::Encoded(expression.clone()),
                producer_schema.as_ref(),
                task_ctx,
            )?;
            filter.local_delivered = true;
        }
        for &task_key in &filter.consumer_tasks {
            // A task-local consumer is already updated directly by its producer.
            if filter.producers.contains_key(&task_key) || state.delivered.contains(&(id, task_key))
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

/// Merges [`PhysicalExprNode`] together. Merge behavior (ex. AND vs OR) is determined
/// by the provided [`DynamicFilterMergePolicy`].
fn merge_predicates(
    mut predicates: Vec<PhysicalExprNode>,
    mode: DynamicFilterMergePolicy,
) -> Option<PhysicalExprNode> {
    match predicates.len() {
        0 => None,
        1 => predicates.pop(),
        _ => Some(PhysicalExprNode {
            expr_id: None,
            expr_type: Some(ExprType::BinaryExpr(Box::new(PhysicalBinaryExprNode {
                l: None,
                r: None,
                op: if mode == DynamicFilterMergePolicy::IntersectOnUpdate {
                    "And"
                } else {
                    "Or"
                }
                .to_owned(),
                operands: predicates,
                fail_on_overflow: false,
            }))),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dynamic_filtering::discover_dynamic_filter_producers;
    use crate::test_utils::plans::TestPlanBuilder;
    use datafusion::common::internal_datafusion_err;
    use datafusion::physical_expr::expressions::lit;
    use datafusion::prelude::SessionContext;
    use tokio::sync::mpsc::UnboundedReceiver;
    use uuid::Uuid;

    #[tokio::test]
    async fn task_local_consumers_do_not_enable_remote_updates() -> Result<()> {
        let plan = TestPlanBuilder::new()
            .target_partitions(2)
            .physical_plan(r#"SELECT MIN("MinTemp") FROM weather WHERE "RainToday" = 'Yes'"#)
            .await;
        assert!(!discover_dynamic_filter_producers(&plan)?.is_empty());
        assert!(!discover_dynamic_filter_consumers(&plan)?.is_empty());
        let registry =
            DynamicFilterRegistry::new(&ExecutionPlanMetricsSet::new(), CancellationToken::new());
        let first_task = TaskKey {
            query_id: Uuid::new_v4(),
            stage_id: 1,
            task_number: 0,
        };
        assert!(registry.register_task(&plan, first_task)?.is_empty());
        // Another task in the same stage has its own local producer/consumer relationship.
        assert!(
            registry
                .register_task(
                    &plan,
                    TaskKey {
                        task_number: 1,
                        ..first_task
                    }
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
        let registry =
            DynamicFilterRegistry::new(&ExecutionPlanMetricsSet::new(), CancellationToken::new());
        let consumer_task = TaskKey {
            query_id: Uuid::new_v4(),
            stage_id: 1,
            task_number: 0,
        };
        let mut consumer_count = 0;
        plan.apply(|node| {
            if node.children().is_empty() && !discover_dynamic_filter_consumers(node)?.is_empty() {
                consumer_count += 1;
                assert!(registry.register_task(node, consumer_task)?.is_empty());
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
        )?;
        assert_eq!(remote_producers, vec![producers[0].id]);
        Ok(())
    }

    /// The update of the only producer reaches a remote consumer as the producer's filter itself,
    /// so it is only encoded if a transport sends it over the network.
    #[tokio::test]
    async fn single_producer_update_is_forwarded_decoded() -> Result<()> {
        let plan = TestPlanBuilder::new()
            .target_partitions(2)
            .physical_plan(r#"SELECT MIN("MinTemp") FROM weather WHERE "RainToday" = 'Yes'"#)
            .await;
        let query_id = Uuid::new_v4();
        let (registry, mut consumer_rx) = register_remote_consumer(&plan, query_id)?;
        let producer_task = TaskKey {
            query_id,
            stage_id: 2,
            task_number: 0,
        };
        registry.register_task(&plan, producer_task)?;
        registry.seal_stage(2)?;

        let producer = complete_producer_update(&plan)?;
        registry.record_dynamic_filter_update(
            producer_task,
            producer.clone(),
            &SessionContext::new().task_ctx(),
        )?;

        let Ok(CoordinatorToWorkerMsg::ApplyDynamicFilter(update)) = consumer_rx.try_recv() else {
            return internal_err!("expected a dynamic filter update for the consumer");
        };
        let MaybeEncoded::Decoded(expression) = update.expression else {
            return internal_err!("expected the producer's filter, got an encoded one");
        };
        let MaybeEncoded::Decoded(produced) = producer.expression else {
            return internal_err!("expected a decoded producer update");
        };
        assert!(Arc::ptr_eq(&expression, &produced));
        Ok(())
    }

    /// Updates merged from several producers reach a remote consumer encoded.
    #[tokio::test]
    async fn merged_producer_updates_are_forwarded_encoded() -> Result<()> {
        let plan = TestPlanBuilder::new()
            .target_partitions(2)
            .physical_plan(r#"SELECT MIN("MinTemp") FROM weather WHERE "RainToday" = 'Yes'"#)
            .await;
        let query_id = Uuid::new_v4();
        let (registry, mut consumer_rx) = register_remote_consumer(&plan, query_id)?;
        let producer_tasks = [0, 1].map(|task_number| TaskKey {
            query_id,
            stage_id: 2,
            task_number,
        });
        for task in producer_tasks {
            registry.register_task(&plan, task)?;
        }
        registry.seal_stage(2)?;

        registry.record_dynamic_filter_update(
            producer_tasks[0],
            complete_producer_update(&plan)?,
            &SessionContext::new().task_ctx(),
        )?;

        let Ok(CoordinatorToWorkerMsg::ApplyDynamicFilter(update)) = consumer_rx.try_recv() else {
            return internal_err!("expected a dynamic filter update for the consumer");
        };
        assert!(matches!(update.expression, MaybeEncoded::Encoded(_)));
        Ok(())
    }

    /// Registers the scan of `plan` as a consumer task in stage 1, returning what it receives.
    fn register_remote_consumer(
        plan: &Arc<dyn ExecutionPlan>,
        query_id: Uuid,
    ) -> Result<(
        DynamicFilterRegistry,
        UnboundedReceiver<CoordinatorToWorkerMsg>,
    )> {
        let registry =
            DynamicFilterRegistry::new(&ExecutionPlanMetricsSet::new(), CancellationToken::new());
        let consumer_task = TaskKey {
            query_id,
            stage_id: 1,
            task_number: 0,
        };
        plan.apply(|node| {
            if node.children().is_empty() && !discover_dynamic_filter_consumers(node)?.is_empty() {
                registry.register_task(node, consumer_task)?;
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        registry.seal_stage(1)?;
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        registry.register_sender(consumer_task, tx)?;
        Ok((registry, rx))
    }

    /// Completes the dynamic filter `plan` produces and returns it as a decoded update.
    fn complete_producer_update(plan: &Arc<dyn ExecutionPlan>) -> Result<ProducedDynamicFilter> {
        let [producer] = discover_dynamic_filter_producers(plan)?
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
        Ok(ProducedDynamicFilter {
            expression_id: producer.id,
            expression: MaybeEncoded::Decoded(producer.expression),
        })
    }
}
