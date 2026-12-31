#[cfg(test)]
use super::parquet::register_parquet_tables;
use crate::coordinator::DistributedExec;
#[cfg(test)]
use crate::events::{
    DesiredTaskCountHandlers, ScaleUpLeafNodeHandlers, file_scan_config_desired_task_count,
    file_scan_config_scale_up_leaf_node,
};
use crate::stage::Stage;
#[cfg(test)]
use crate::{
    DesiredTaskCountEvent, DesiredTaskCountEventResponse, DesiredTaskCountHandler,
    DistributedConfig, DistributedExt, DistributedMetricsFormat, SessionStateBuilderExt,
    display_plan_ascii, rewrite_distributed_plan_with_metrics,
    test_utils::in_memory_channel_resolver::{InMemoryChannelResolver, InMemoryWorkerResolver},
};
use crate::{NetworkBoundaryExt, TaskKey};
#[cfg(test)]
use datafusion::{
    arrow::array::RecordBatch,
    arrow::util::pretty::pretty_format_batches,
    common::Result,
    execution::{SessionState, context::SessionContext, session_state::SessionStateBuilder},
    physical_plan::{collect, displayable},
    prelude::SessionConfig,
};
use datafusion::{
    common::{HashMap, HashSet},
    physical_plan::ExecutionPlan,
};
use std::sync::Arc;

/// count_plan_nodes counts the number of execution plan nodes in a plan using BFS traversal.
/// This does NOT traverse child stages, only the execution plan tree within this stage.
/// Network boundary nodes are counted but their children (which belong to child stages) are not traversed.
pub fn count_plan_nodes_up_to_network_boundary(plan: &Arc<dyn ExecutionPlan>) -> usize {
    let mut count = 0;
    let mut queue = vec![plan];

    while let Some(plan) = queue.pop() {
        // Include the network boundary in the count.
        count += 1;

        // Stop at network boundaries - don't traverse into child stages
        if plan.as_ref().is_network_boundary() {
            continue;
        }

        // Add children to the queue for BFS traversal
        for child in plan.children() {
            queue.push(child);
        }
    }
    count
}

/// Returns
/// - a map of all stages
/// - a set of all the task keys (one per task)
pub fn get_stages_and_task_keys(
    stage: &DistributedExec,
) -> (HashMap<usize, &Stage>, HashSet<TaskKey>) {
    let mut i = 0;
    let mut queue = find_input_stages(stage);
    let mut task_keys = HashSet::new();
    let mut stages_map = HashMap::new();

    while i < queue.len() {
        let stage = queue[i];
        stages_map.insert(stage.num(), stage);
        i += 1;

        // Add each task.
        for j in 0..stage.task_count() {
            task_keys.insert(TaskKey {
                query_id: stage.query_id(),
                stage_id: stage.num(),
                task_number: j,
            });
        }

        // Add any child stages
        queue.extend(find_input_stages(stage.local_plan().unwrap().as_ref()));
    }
    (stages_map, task_keys)
}

fn find_input_stages(plan: &dyn ExecutionPlan) -> Vec<&Stage> {
    let mut result = vec![];
    for child in plan.children() {
        if let Some(plan) = child.as_network_boundary() {
            result.push(plan.input_stage());
        } else {
            result.extend(find_input_stages(child.as_ref()));
        }
    }
    result
}

/// Create a plan from a context and queries
///
/// NOTE: some functionality wrapped and available in TestPlanBuilder
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct TestPlan {
    ctx: SessionContext,
}

#[cfg(test)]
impl TestPlan {
    /// get the physical plan of a query
    pub async fn physical_plan(&self, query: &str) -> Arc<dyn ExecutionPlan> {
        let df = self.ctx.sql(query).await.unwrap();
        df.create_physical_plan().await.unwrap()
    }

    /// Executes a query and returns its plan with the metrics of every task, labeled by task.
    pub async fn executed_physical_plan(&self, query: &str) -> Arc<dyn ExecutionPlan> {
        let plan = self.physical_plan(query).await;
        collect(Arc::clone(&plan), self.ctx.task_ctx())
            .await
            .unwrap();
        rewrite_distributed_plan_with_metrics(plan, DistributedMetricsFormat::PerTask)
            .await
            .unwrap()
    }

    /// gets the physical plan of a query after execution
    pub async fn execute(&self, query: &str) -> (Vec<RecordBatch>, Arc<dyn ExecutionPlan>) {
        let plan = self.physical_plan(query).await;
        let results = collect(Arc::clone(&plan), self.ctx.task_ctx())
            .await
            .expect("Error executing stream");
        (results, plan)
    }

    /// get the physical plan of a query as a string
    pub async fn physical_plan_as_string(&self, query: &str) -> String {
        let plan = self.physical_plan(query).await;
        displayable(plan.as_ref()).indent(true).to_string()
    }

    pub fn get_ctx(&self) -> &SessionContext {
        &self.ctx
    }
}

/// Ergonomic builder for constructing a [TestPlan] in unit tests.
///
/// Wraps [SessionConfig] and [SessionStateBuilder] behind named knobs so tests can
/// declare *what* they want (workers, broadcast, a task estimator) without managing
/// the order distributed settings must be applied in. [`TestPlanBuilder::build`]
/// resolves that order: config, then default features, then the distributed planner
/// and any [DistributedConfig] modifiers.
#[cfg(test)]
pub(crate) struct TestPlanBuilder {
    target_partitions: Option<usize>,
    num_workers: Option<usize>,
    distributed_planner: bool,
    distributed_cardinality_effect_task_scale_factor: Option<f64>,
    distributed_file_scan_config_bytes_per_partition: Option<usize>,
    information_schema: Option<bool>,
    broadcast_joins: bool,
    desired_task_count_handler: Option<Arc<dyn DesiredTaskCountHandler>>,
    distributed_partial_reduce: Option<bool>,
    distributed_children_isolator_unions: Option<bool>,
    distributed_max_tasks_per_stage: Option<usize>,
    distributed_dynamic_bytes_ready_sample_percentage: Option<f64>,
    distributed_dynamic_broadcast_join_threshold_bytes: Option<usize>,
    distributed_dynamic_broadcast_join_min_probe_ratio: Option<f64>,
    distributed_dynamic_bytes_per_partition: Option<usize>,
    join_reordering: Option<bool>,
    hash_join_single_partition_threshold: Option<usize>,
    hash_join_single_partition_threshold_rows: Option<usize>,
    repartition_file_min_size: Option<usize>,
    distributed_blacklisted_nodes: Vec<fn(&mut SessionConfig)>,
    dynamic_filters: bool,
    distributed_dynamic_task_count: bool,
    distributed_dynamic_plan_remainder_replanning: bool,
}

#[cfg(test)]
impl TestPlanBuilder {
    pub fn new() -> Self {
        Self {
            target_partitions: None,
            num_workers: None,
            distributed_planner: false,
            distributed_cardinality_effect_task_scale_factor: None,
            distributed_file_scan_config_bytes_per_partition: Some(1),
            information_schema: None,
            broadcast_joins: false,
            desired_task_count_handler: None,
            distributed_partial_reduce: None,
            distributed_children_isolator_unions: None,
            distributed_max_tasks_per_stage: None,
            distributed_dynamic_bytes_ready_sample_percentage: None,
            distributed_dynamic_broadcast_join_threshold_bytes: None,
            distributed_dynamic_broadcast_join_min_probe_ratio: None,
            distributed_dynamic_bytes_per_partition: None,
            join_reordering: None,
            hash_join_single_partition_threshold: None,
            hash_join_single_partition_threshold_rows: None,
            repartition_file_min_size: None,
            distributed_blacklisted_nodes: vec![],
            dynamic_filters: true,
            distributed_dynamic_task_count: false,
            distributed_dynamic_plan_remainder_replanning: false,
        }
    }

    pub fn target_partitions(mut self, target_partitions: usize) -> Self {
        self.target_partitions = Some(target_partitions);
        self
    }

    pub fn num_workers(mut self, num_workers: usize) -> Self {
        self.num_workers = Some(num_workers);
        self
    }

    pub fn without_workers(mut self) -> Self {
        self.num_workers = None;
        self
    }

    pub fn distributed_planner(mut self, enabled: bool) -> Self {
        self.distributed_planner = enabled;
        self
    }

    pub fn distributed_cardinality_effect_task_scale_factor(mut self, factor: f64) -> Self {
        self.distributed_cardinality_effect_task_scale_factor = Some(factor);
        self
    }

    pub fn distributed_file_scan_config_bytes_per_partition(
        mut self,
        bytes_per_partition: usize,
    ) -> Self {
        self.distributed_file_scan_config_bytes_per_partition = Some(bytes_per_partition);
        self
    }

    pub fn information_schema(mut self, enabled: bool) -> Self {
        self.information_schema = Some(enabled);
        self
    }

    pub fn join_reordering(mut self, enabled: bool) -> Self {
        self.join_reordering = Some(enabled);
        self
    }

    pub fn hash_join_single_partition_threshold(mut self, v: usize) -> Self {
        self.hash_join_single_partition_threshold = Some(v);
        self
    }

    pub fn hash_join_single_partition_threshold_rows(mut self, v: usize) -> Self {
        self.hash_join_single_partition_threshold_rows = Some(v);
        self
    }

    pub fn repartition_file_min_size(mut self, v: usize) -> Self {
        self.repartition_file_min_size = Some(v);
        self
    }

    pub fn broadcast_joins(mut self, enabled: bool) -> Self {
        self.broadcast_joins = enabled;
        self
    }

    pub fn desired_task_count_handler(mut self, handler: impl DesiredTaskCountHandler) -> Self {
        self.desired_task_count_handler = Some(Arc::new(handler));
        self
    }

    pub fn distributed_partial_reduce(mut self, enabled: bool) -> Self {
        self.distributed_partial_reduce = Some(enabled);
        self
    }

    pub fn distributed_children_isolator_unions(mut self, enabled: bool) -> Self {
        self.distributed_children_isolator_unions = Some(enabled);
        self
    }

    pub fn distributed_max_tasks_per_stage(mut self, n: usize) -> Self {
        self.distributed_max_tasks_per_stage = Some(n);
        self
    }

    pub fn distributed_dynamic_task_count(mut self, enabled: bool) -> Self {
        self.distributed_dynamic_task_count = enabled;
        self
    }

    pub fn distributed_dynamic_bytes_ready_sample_percentage(mut self, pct: f64) -> Self {
        self.distributed_dynamic_bytes_ready_sample_percentage = Some(pct);
        self
    }

    pub fn distributed_dynamic_broadcast_join_threshold_bytes(mut self, bytes: usize) -> Self {
        self.distributed_dynamic_broadcast_join_threshold_bytes = Some(bytes);
        self
    }

    pub fn distributed_dynamic_broadcast_join_min_probe_ratio(mut self, ratio: f64) -> Self {
        self.distributed_dynamic_broadcast_join_min_probe_ratio = Some(ratio);
        self
    }

    pub fn distributed_dynamic_bytes_per_partition(mut self, bytes: usize) -> Self {
        self.distributed_dynamic_bytes_per_partition = Some(bytes);
        self
    }

    pub fn distributed_dynamic_plan_remainder_replanning(mut self, enabled: bool) -> Self {
        self.distributed_dynamic_plan_remainder_replanning = enabled;
        self
    }

    pub fn dynamic_filters(mut self, enabled: bool) -> Self {
        self.dynamic_filters = enabled;
        self
    }

    pub fn with_distributed_blacklisted_node<T: ExecutionPlan>(mut self) -> Self {
        self.distributed_blacklisted_nodes
            .push(|cfg| cfg.set_distributed_blacklisted_node::<T>());
        self
    }

    fn build_config(&self) -> SessionConfig {
        let mut d_cfg = DistributedConfig {
            broadcast_joins: self.broadcast_joins,
            ..Default::default()
        };
        // Option fields: Some overrides, None inherits the DistributedConfig default
        if let Some(x) = self.distributed_children_isolator_unions {
            d_cfg.children_isolator_unions = x;
        }
        if let Some(x) = self.distributed_partial_reduce {
            d_cfg.partial_reduce = x;
        }
        if let Some(n) = self.distributed_file_scan_config_bytes_per_partition {
            d_cfg.file_scan_config_bytes_per_partition = n;
        }
        if let Some(f) = self.distributed_cardinality_effect_task_scale_factor {
            d_cfg.cardinality_task_count_factor = f; // note: the real field name
        }
        if let Some(n) = self.distributed_max_tasks_per_stage {
            d_cfg.max_tasks_per_stage = n
        }
        if let Some(pct) = self.distributed_dynamic_bytes_ready_sample_percentage {
            d_cfg.dynamic_bytes_ready_sample_percentage = pct
        }
        if let Some(bytes) = self.distributed_dynamic_broadcast_join_threshold_bytes {
            d_cfg.dynamic_broadcast_join_threshold_bytes = bytes
        }
        if let Some(ratio) = self.distributed_dynamic_broadcast_join_min_probe_ratio {
            d_cfg.dynamic_broadcast_join_min_probe_ratio = ratio
        }
        if let Some(bytes) = self.distributed_dynamic_bytes_per_partition {
            d_cfg.dynamic_bytes_per_partition = bytes
        }
        d_cfg.dynamic_task_count = self.distributed_dynamic_task_count;
        d_cfg.dynamic_plan_remainder_replanning =
            self.distributed_dynamic_plan_remainder_replanning;

        let mut config = SessionConfig::new();
        config.set_distributed_option_extension(d_cfg);
        if let Some(n) = self.target_partitions {
            config = config.with_target_partitions(n);
        }
        if let Some(enabled) = self.information_schema {
            config = config.with_information_schema(enabled);
        }
        let opts = config.options_mut();
        if let Some(enabled) = self.join_reordering {
            opts.optimizer.join_reordering = enabled
        }
        if let Some(value) = self.hash_join_single_partition_threshold {
            opts.optimizer.hash_join_single_partition_threshold = value
        }
        if let Some(value) = self.hash_join_single_partition_threshold_rows {
            opts.optimizer.hash_join_single_partition_threshold_rows = value
        }
        if let Some(value) = self.repartition_file_min_size {
            opts.optimizer.repartition_file_min_size = value
        }
        opts.optimizer.enable_aggregate_dynamic_filter_pushdown = self.dynamic_filters;
        opts.optimizer.enable_dynamic_filter_pushdown = self.dynamic_filters;
        opts.optimizer.enable_join_dynamic_filter_pushdown = self.dynamic_filters;
        opts.optimizer.enable_topk_dynamic_filter_pushdown = self.dynamic_filters;
        for blacklist in &self.distributed_blacklisted_nodes {
            blacklist(&mut config);
        }
        config
    }

    fn build_state(&self, config: SessionConfig) -> SessionState {
        let mut state = SessionStateBuilder::new()
            .with_default_features()
            .with_config(config);
        if let Some(n) = self.num_workers {
            state = state
                .with_distributed_worker_resolver(InMemoryWorkerResolver::new(n))
                .with_distributed_channel_resolver(InMemoryChannelResolver::default());
        }
        if self.distributed_planner {
            state = state.with_distributed_planner();
        } else {
            let cfg = state.config().get_or_insert_default();
            DesiredTaskCountHandlers::push_builtin(
                cfg,
                Arc::new(file_scan_config_desired_task_count),
            );
            ScaleUpLeafNodeHandlers::push_builtin(
                cfg,
                Arc::new(file_scan_config_scale_up_leaf_node),
            );
        }
        if let Some(handler) = self.desired_task_count_handler.clone() {
            state = state.with_distributed_desired_task_count_handler(handler);
        }
        state.build()
    }

    pub async fn build(&self) -> TestPlan {
        let config = self.build_config();
        let state = self.build_state(config);
        let ctx = SessionContext::new_with_state(state);
        register_parquet_tables(&ctx).await.unwrap();
        TestPlan { ctx }
    }

    /// sugar around TestPlan to lessen `.await` calls
    pub async fn physical_plan(&self, query: &str) -> Arc<dyn ExecutionPlan> {
        // build TestPlan, then get physical_plan
        self.build().await.physical_plan(query).await
    }

    /// sugar around [TestPlan::executed_physical_plan]
    pub async fn executed_physical_plan(&self, query: &str) -> Arc<dyn ExecutionPlan> {
        self.build().await.executed_physical_plan(query).await
    }

    /// get the physical plan of a query as a string
    pub async fn physical_plan_as_string(&self, query: &str) -> String {
        let plan = self.physical_plan(query).await;
        displayable(plan.as_ref()).indent(true).to_string()
    }

    /// get the physical plan of a query as an ascii string
    pub async fn physical_plan_as_ascii(&self, query: &str, show_metrics: bool) -> String {
        display_plan_ascii(self.physical_plan(query).await.as_ref(), show_metrics)
    }

    /// gets the physical plan of a query after execution as a string
    pub async fn executed_plan_as_string(&self, query: &str) -> (String, String) {
        let (results, plan) = self.build().await.execute(query).await;
        let plan = if let Some(d_exec) = plan.downcast_ref::<DistributedExec>() {
            // TODO: For dynamic plans, we need to this otherwise only the original un-distributed
            //  plan is shown. This should not be the case, we should fix this.
            d_exec.plan_for_viz().unwrap()
        } else {
            plan
        };
        let formatted_batches = pretty_format_batches(&results)
            .expect("failed to format")
            .to_string();
        (
            formatted_batches,
            displayable(plan.as_ref()).indent(true).to_string(),
        )
    }
}

#[cfg(test)]
impl Default for TestPlanBuilder {
    fn default() -> Self {
        Self {
            target_partitions: Some(4),
            num_workers: Some(3),
            distributed_planner: true,
            distributed_cardinality_effect_task_scale_factor: None,
            distributed_file_scan_config_bytes_per_partition: Some(1),
            information_schema: Some(false),
            broadcast_joins: false,
            desired_task_count_handler: None,
            distributed_partial_reduce: None,
            distributed_children_isolator_unions: None,
            distributed_max_tasks_per_stage: None,
            distributed_dynamic_bytes_ready_sample_percentage: None,
            distributed_dynamic_broadcast_join_threshold_bytes: None,
            distributed_dynamic_broadcast_join_min_probe_ratio: None,
            distributed_dynamic_bytes_per_partition: None,
            join_reordering: None,
            hash_join_single_partition_threshold: None,
            hash_join_single_partition_threshold_rows: None,
            repartition_file_min_size: None,
            distributed_blacklisted_nodes: vec![],
            dynamic_filters: true,
            distributed_dynamic_task_count: false,
            distributed_dynamic_plan_remainder_replanning: false,
        }
    }
}

#[cfg(test)]
pub(crate) fn build_side_one_desired_task_count_handler(
    ev: DesiredTaskCountEvent,
) -> Option<Result<DesiredTaskCountEventResponse>> {
    let plan = ev.plan;
    if !plan.children().is_empty() {
        return None;
    }
    let schema = plan.schema();
    let has_min_temp = schema.fields().iter().any(|f| f.name() == "MinTemp");
    let has_max_temp = schema.fields().iter().any(|f| f.name() == "MaxTemp");
    if has_min_temp && !has_max_temp {
        Some(Ok(DesiredTaskCountEventResponse::exactly_one()))
    } else {
        None
    }
}
