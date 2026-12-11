use crate::{
    DesiredTaskCountEvent, DesiredTaskCountEventResponse, DistributedTaskContext,
    DistributedWorkUnitFeedContext, ScaleUpLeafNodeEvent, ScaleUpLeafNodeEventResponse,
    WorkUnitFeed, WorkUnitFeedProto, WorkUnitFeedProvider,
};
use async_trait::async_trait;
use datafusion::arrow::array::{Array, AsArray, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::{Session, TableFunctionImpl};
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{
    Result, ScalarValue, Statistics, exec_err, internal_err, plan_datafusion_err, plan_err,
};
use datafusion::config::ConfigOptions;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_expr_common::metrics::MetricsSet;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, apply_expression_roots,
};
use datafusion_proto::physical_plan::{PhysicalExtensionCodec, PhysicalProtoConverterExtension};
use datafusion_proto::protobuf::proto_error;
use futures::StreamExt;
use futures::stream::BoxStream;
use prost::Message;
use std::fmt::{Display, Formatter};
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct RowGeneratorWorkUnit {
    #[prost(uint64, tag = "1")]
    n_rows: u64,
    #[prost(bool, tag = "2")]
    filtered: bool,
    #[prost(string, repeated, tag = "3")]
    letters: Vec<String>,
}

/// A scripted operation that the [`RowGeneratorFeedProvider`] performs on the
/// coordinator side while producing its per-partition work unit stream.
///
/// `WorkUnitOp` is a tiny DSL used by the test harness to drive specific
/// timing and error scenarios through the feed pipeline. Ops are written as
/// comma-separated strings in the `test_work_unit` table function:
///
/// - `rows(N)` — emit a [`RowGeneratorWorkUnit`] that produces N rows.
/// - `wait(MS)` — sleep for MS milliseconds before the next op.
/// - `err(MSG)` — yield a [`DataFusionError::Execution`] with the given
///   message and terminate the stream.
/// - `wait_df(MS)` — wait up to MS milliseconds for pushed-down dynamic filters to complete,
///   then prune subsequent `rows(N)` outputs using those filters on the coordinator.
#[derive(Debug, Clone)]
pub enum WorkUnitOp {
    Rows(u64),
    Wait(Duration),
    Err(String),
    WaitDynamicFilter(Duration),
}

impl Display for WorkUnitOp {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match self {
            WorkUnitOp::Rows(n) => write!(f, "rows({n})"),
            WorkUnitOp::Wait(d) => write!(f, "wait({})", d.as_millis()),
            WorkUnitOp::Err(msg) => write!(f, "err({msg})"),
            WorkUnitOp::WaitDynamicFilter(timeout) => write!(f, "wait_df({})", timeout.as_millis()),
        }
    }
}

fn parse_partition_ops(s: &str) -> Result<Vec<WorkUnitOp>> {
    if s.trim().is_empty() {
        return Ok(vec![]);
    }
    s.split(',').map(|item| parse_op(item.trim())).collect()
}

fn parse_op(s: &str) -> Result<WorkUnitOp> {
    let Some(open) = s.find('(') else {
        return plan_err!("expected `name(arg)` op, got {s:?}");
    };
    if !s.ends_with(')') {
        return plan_err!("expected closing `)` in op {s:?}");
    }
    let name = &s[..open];
    let arg = &s[open + 1..s.len() - 1];
    match name {
        "rows" => {
            let n: u64 = arg
                .parse()
                .map_err(|e| DataFusionError::Plan(format!("invalid rows arg in {s:?}: {e}")))?;
            Ok(WorkUnitOp::Rows(n))
        }
        "wait" => {
            let n: u64 = arg
                .parse()
                .map_err(|e| DataFusionError::Plan(format!("invalid wait arg in {s:?}: {e}")))?;
            Ok(WorkUnitOp::Wait(Duration::from_millis(n)))
        }
        "err" => Ok(WorkUnitOp::Err(arg.to_string())),
        "wait_df" => {
            let timeout_ms: u64 = arg
                .parse()
                .map_err(|err| plan_datafusion_err!("invalid wait_df arg in {s:?}: {err}"))?;
            Ok(WorkUnitOp::WaitDynamicFilter(Duration::from_millis(
                timeout_ms,
            )))
        }
        other => plan_err!("unknown op {other:?} in {s:?}"),
    }
}

#[derive(Debug, Clone)]
pub struct RowGeneratorFeedProvider {
    per_partition_ops: Vec<Vec<WorkUnitOp>>,
    task_count: usize,
    tag: String,
    projection: Option<Vec<usize>>,
    schema: SchemaRef,
    dynamic_filters: Vec<Arc<dyn PhysicalExpr>>,
    metrics: ExecutionPlanMetricsSet,
}

impl RowGeneratorFeedProvider {
    pub fn new(task_count: usize, per_partition_ops: Vec<Vec<WorkUnitOp>>) -> Self {
        Self {
            per_partition_ops,
            task_count,
            tag: String::new(),
            projection: None,
            schema: row_generator_schema(),
            dynamic_filters: vec![],
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    fn with_output(mut self, tag: String, projection: Option<Vec<usize>>) -> Self {
        self.schema = match &projection {
            Some(indices) => Arc::new(row_generator_schema().project(indices).unwrap()),
            None => row_generator_schema(),
        };
        self.tag = tag;
        self.projection = projection;
        self
    }

    fn has_wait_dynamic_filter(&self) -> bool {
        self.per_partition_ops
            .iter()
            .flatten()
            .any(|op| matches!(op, WorkUnitOp::WaitDynamicFilter(_)))
    }
}

struct FeedStreamState {
    iter: std::vec::IntoIter<WorkUnitOp>,
    counter: Count,
    pruned_rows: Option<Count>,
    tag: String,
    task_index: i64,
    partition_idx: i64,
    projection: Option<Vec<usize>>,
    schema: SchemaRef,
    dynamic_filters: Vec<Arc<dyn PhysicalExpr>>,
    filter_rows: bool,
    done: bool,
}

impl WorkUnitFeedProvider for RowGeneratorFeedProvider {
    type WorkUnit = RowGeneratorWorkUnit;

    fn feed(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<BoxStream<'static, Result<Self::WorkUnit>>> {
        let counter: Count =
            MetricBuilder::new(&self.metrics).counter("work_units_sent", partition);
        let pruned_rows = self.has_wait_dynamic_filter().then(|| {
            MetricBuilder::new(&self.metrics).counter("rows_pruned_by_dynamic_filter", partition)
        });
        let fan_out_tasks = DistributedWorkUnitFeedContext::from_ctx(&ctx)
            .fan_out_tasks
            .max(1);
        let partitions_per_task = (self.per_partition_ops.len() / fan_out_tasks).max(1);
        let task_index = (partition / partitions_per_task) as i64;
        let partition_idx = (partition % partitions_per_task) as i64;
        let ops = self
            .per_partition_ops
            .get(partition)
            .cloned()
            .unwrap_or_default();
        let state = FeedStreamState {
            iter: ops.into_iter(),
            counter,
            pruned_rows,
            tag: self.tag.clone(),
            task_index,
            partition_idx,
            projection: self.projection.clone(),
            schema: Arc::clone(&self.schema),
            dynamic_filters: self.dynamic_filters.clone(),
            filter_rows: false,
            done: false,
        };
        let stream = futures::stream::unfold(state, |mut state| async move {
            if state.done {
                return None;
            }
            loop {
                let op = state.iter.next()?;
                match op {
                    WorkUnitOp::Rows(n) => {
                        if state.filter_rows {
                            let candidate_letters: Vec<&str> =
                                (0..n as usize).map(|idx| ABC[idx % ABC.len()]).collect();
                            let filtered_letters = match filter_letters_by_dynamic_filters(
                                &state.tag,
                                state.task_index,
                                state.partition_idx,
                                &candidate_letters,
                                state.projection.as_deref(),
                                &state.schema,
                                &state.dynamic_filters,
                            ) {
                                Ok(letters) => letters,
                                Err(err) => {
                                    state.done = true;
                                    return Some((Err(err), state));
                                }
                            };
                            if let Some(pruned_rows) = &state.pruned_rows {
                                pruned_rows.add(candidate_letters.len() - filtered_letters.len());
                            }
                            state.counter.add(1);
                            let work_unit = RowGeneratorWorkUnit {
                                n_rows: filtered_letters.len() as u64,
                                filtered: true,
                                letters: filtered_letters,
                            };
                            return Some((Ok(work_unit), state));
                        }
                        state.counter.add(1);
                        let work_unit = RowGeneratorWorkUnit {
                            n_rows: n,
                            filtered: false,
                            letters: vec![],
                        };
                        return Some((Ok(work_unit), state));
                    }
                    WorkUnitOp::Wait(d) => {
                        tokio::time::sleep(d).await;
                        continue;
                    }
                    WorkUnitOp::Err(msg) => {
                        state.done = true;
                        return Some((Err(DataFusionError::Execution(msg)), state));
                    }
                    WorkUnitOp::WaitDynamicFilter(timeout) => {
                        if state.dynamic_filters.is_empty() {
                            state.done = true;
                            return Some((
                                exec_err!("wait_df expected at least one dynamic filter"),
                                state,
                            ));
                        }
                        for expr in &state.dynamic_filters {
                            let Some(dynamic_filter) =
                                expr.downcast_ref::<DynamicFilterPhysicalExpr>()
                            else {
                                continue;
                            };
                            if tokio::time::timeout(timeout, dynamic_filter.wait_complete())
                                .await
                                .is_err()
                            {
                                state.done = true;
                                return Some((
                                    exec_err!(
                                        "timed out waiting for dynamic filter after {}ms",
                                        timeout.as_millis()
                                    ),
                                    state,
                                ));
                            }
                        }
                        state.filter_rows = true;
                        continue;
                    }
                }
            }
        });
        Ok(stream.boxed())
    }
}

fn filter_letters_by_dynamic_filters(
    tag: &str,
    task_index: i64,
    partition_idx: i64,
    candidate_letters: &[&str],
    projection: Option<&[usize]>,
    schema: &SchemaRef,
    dynamic_filters: &[Arc<dyn PhysicalExpr>],
) -> Result<Vec<String>> {
    let batch = build_row_generator_batch(
        tag,
        task_index,
        partition_idx,
        candidate_letters,
        projection,
        schema,
    )?;
    let mut keep = vec![true; candidate_letters.len()];
    for expr in dynamic_filters {
        let evaluated = expr.evaluate(&batch)?.into_array(candidate_letters.len())?;
        let mask = evaluated.as_boolean();
        for (idx, keep_slot) in keep.iter_mut().enumerate() {
            *keep_slot &= !mask.is_null(idx) && mask.value(idx);
        }
    }
    Ok(candidate_letters
        .iter()
        .zip(keep)
        .filter(|(_, matched)| *matched)
        .map(|(letter, _)| (*letter).to_string())
        .collect())
}

fn build_row_generator_batch(
    tag: &str,
    task_index: i64,
    partition_idx: i64,
    letters: &[&str],
    projection: Option<&[usize]>,
    schema: &SchemaRef,
) -> Result<RecordBatch> {
    let n_rows = letters.len();
    let all_columns: Vec<Arc<dyn Array>> = vec![
        Arc::new(StringArray::from(vec![tag; n_rows])),
        Arc::new(Int64Array::from(vec![task_index; n_rows])),
        Arc::new(Int64Array::from(vec![partition_idx; n_rows])),
        Arc::new(StringArray::from(letters.to_vec())),
    ];
    let columns = match projection {
        Some(indices) => indices
            .iter()
            .map(|&idx| Arc::clone(&all_columns[idx]))
            .collect(),
        None => all_columns,
    };
    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}

/// Leaf execution plan that holds a [`WorkUnitFeed`] directly. During execution, it pulls
/// its per-partition stream from the feed and turns each [`RowGeneratorWorkUnit`] into a
/// [`RecordBatch`] of `n_rows` rows.
#[derive(Debug, Clone)]
pub struct RowGeneratorExec {
    pub feed: WorkUnitFeed<RowGeneratorFeedProvider>,
    properties: Arc<PlanProperties>,
    tag: String,
    projection: Option<Vec<usize>>,
    /// Total number of rows this exec will produce across all partitions.
    total_rows: usize,
}

impl RowGeneratorExec {
    pub fn new(
        feed: WorkUnitFeed<RowGeneratorFeedProvider>,
        tag: String,
        partitions: usize,
        projection: Option<Vec<usize>>,
        total_rows: usize,
    ) -> Self {
        let schema = match &projection {
            Some(indices) => Arc::new(row_generator_schema().project(indices).unwrap()),
            None => row_generator_schema(),
        };
        Self {
            feed,
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(partitions),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            tag,
            projection,
            total_rows,
        }
    }
}

fn row_generator_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("tag", DataType::Utf8, false),
        Field::new("task", DataType::Int64, false),
        Field::new("partition", DataType::Int64, false),
        Field::new("letter", DataType::Utf8, false),
    ]))
}

/// Table function that creates a [`RowGeneratorExec`].
///
/// Called in SQL as:
/// `SELECT * FROM test_work_unit('my_tag', 2, 'rows(3),rows(1)', 'rows(5)', 'rows(2)')`
/// where the first argument is a tag string, the second is the task count (integer),
/// and the remaining arguments are comma-separated [`WorkUnitOp`]s describing what
/// each partition's feed should do at runtime.
///
/// Available ops: `rows(N)` emits a work unit that generates N rows, `wait(MS)`
/// sleeps the producer for MS milliseconds, `err(MSG)` yields an error and ends
/// the stream. An empty string means an empty partition (no ops). The number of
/// partition arguments must be divisible by the task count — they are distributed
/// evenly across tasks.
///
/// String encoding is used for partitions because DataFusion 52.x has a bug where array
/// literal arguments are silently dropped by the table-function SQL planner.
#[derive(Debug)]
pub struct TestWorkUnitFeedFunction;

impl TableFunctionImpl for TestWorkUnitFeedFunction {
    fn call(&self, exprs: &[Expr]) -> Result<Arc<dyn TableProvider>> {
        if exprs.len() < 3 {
            return plan_err!(
                "test_work_unit(tag, task_count, partitions...) requires at least 3 arguments"
            );
        }
        let tag = match &exprs[0] {
            Expr::Literal(ScalarValue::Utf8(Some(s)), _) => s.clone(),
            v => return plan_err!("tag must be a string literal, got {v:?}"),
        };
        let task_count = match &exprs[1] {
            Expr::Literal(ScalarValue::Int64(Some(v)), _) => *v as usize,
            Expr::Literal(ScalarValue::Int32(Some(v)), _) => *v as usize,
            v => return plan_err!("task_count must be an integer literal, got {v:?}"),
        };
        let partition_ops = exprs[2..]
            .iter()
            .map(|expr| match expr {
                Expr::Literal(ScalarValue::Utf8(Some(s)), _) => parse_partition_ops(s),
                v => plan_err!("partition args must be string literals, got {v:?}"),
            })
            .collect::<Result<Vec<_>>>()?;
        if partition_ops.len() % task_count != 0 {
            return plan_err!(
                "number of partitions ({}) must be divisible by task_count ({task_count})",
                partition_ops.len()
            );
        }
        Ok(Arc::new(TestWorkUnitFeedTableProvider {
            tag,
            task_count,
            partition_ops,
        }))
    }
}

/// TableProvider that creates a [`RowGeneratorExec`] in `scan()`.
#[derive(Debug)]
struct TestWorkUnitFeedTableProvider {
    tag: String,
    task_count: usize,
    partition_ops: Vec<Vec<WorkUnitOp>>,
}

#[async_trait]
impl TableProvider for TestWorkUnitFeedTableProvider {
    fn schema(&self) -> SchemaRef {
        row_generator_schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let total_rows: usize = self
            .partition_ops
            .iter()
            .flat_map(|ops| ops.iter())
            .map(|op| match op {
                WorkUnitOp::Rows(n) => *n as usize,
                _ => 0,
            })
            .sum();
        Ok(Arc::new(RowGeneratorExec::new(
            WorkUnitFeed::new(
                RowGeneratorFeedProvider::new(self.task_count, self.partition_ops.clone())
                    .with_output(self.tag.clone(), projection.map(<[usize]>::to_vec)),
            ),
            self.tag.clone(),
            self.partition_ops.len(),
            projection.map(<[usize]>::to_vec),
            total_rows,
        )))
    }
}

pub fn row_generator_desired_task_count_handler(
    ev: DesiredTaskCountEvent,
) -> Option<Result<DesiredTaskCountEventResponse>> {
    let exec = ev.plan.downcast_ref::<RowGeneratorExec>()?;
    let provider = exec.feed.clone().try_into_inner().ok()?;
    Some(Ok(DesiredTaskCountEventResponse::soft(provider.task_count)))
}

pub fn row_generator_scale_up_leaf_node_handler(
    ev: ScaleUpLeafNodeEvent,
) -> Option<Result<ScaleUpLeafNodeEventResponse>> {
    let exec = ev.plan.downcast_ref::<RowGeneratorExec>()?;
    let provider = exec.feed.clone().try_into_inner().ok()?;
    let partitions_per_task = provider.per_partition_ops.len() / ev.task_count;

    let transformed = Arc::clone(ev.plan).transform_down(|plan| {
        if let Some(exec) = plan.downcast_ref::<RowGeneratorExec>() {
            return Ok(Transformed::yes(Arc::new(RowGeneratorExec::new(
                exec.feed.clone(),
                exec.tag.clone(),
                partitions_per_task,
                exec.projection.clone(),
                exec.total_rows,
            ))));
        };
        Ok(Transformed::no(plan))
    });

    Some(transformed.map(|transformed| ScaleUpLeafNodeEventResponse::new(transformed.data)))
}

impl DisplayAs for RowGeneratorExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "RowGeneratorExec: tag={}", self.tag)?;
        let Some(provider) = self.feed.inner() else {
            return Ok(());
        };
        write!(f, ", tasks={}, partition_ops=[", provider.task_count)?;
        for (i, ops) in provider.per_partition_ops.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "[")?;
            for (j, op) in ops.iter().enumerate() {
                if j > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{op}")?;
            }
            write!(f, "]")?;
        }
        write!(f, "]")
    }
}

impl ExecutionPlan for RowGeneratorExec {
    fn name(&self) -> &str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let Some(provider) = self.feed.inner() else {
            return Ok(TreeNodeRecursion::Continue);
        };
        apply_expression_roots(&provider.dynamic_filters, f)
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let Some(provider) = self.feed.inner() else {
            return Ok(FilterPushdownPropagation::if_all(child_pushdown_result));
        };
        if !provider.has_wait_dynamic_filter() {
            return Ok(FilterPushdownPropagation::if_all(child_pushdown_result));
        }
        let mut pushed_down = Vec::with_capacity(child_pushdown_result.parent_filters.len());
        let mut accepted = vec![];
        for parent_filter in child_pushdown_result.parent_filters {
            if parent_filter
                .filter
                .downcast_ref::<DynamicFilterPhysicalExpr>()
                .is_some()
            {
                accepted.push(parent_filter.filter);
                pushed_down.push(PushedDown::Yes);
            } else {
                pushed_down.push(PushedDown::No);
            }
        }
        let updated_node = if accepted.is_empty() {
            None
        } else {
            let mut new_self = self.clone();
            let existing = &mut new_self.feed.try_inner_mut()?.dynamic_filters;
            for filter in accepted {
                if !existing
                    .iter()
                    .any(|current| current.expression_id() == filter.expression_id())
                {
                    existing.push(filter);
                }
            }
            Some(Arc::new(new_self) as Arc<dyn ExecutionPlan>)
        };
        Ok(FilterPushdownPropagation {
            filters: pushed_down,
            updated_node,
        })
    }

    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(self.as_ref().clone()))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let work_unit_feed = self.feed.feed(partition, Arc::clone(&context))?;

        let distributed_ctx = DistributedTaskContext::from_ctx(&context);
        let task_index = distributed_ctx.task_index as i64;
        let partition_idx = partition as i64;
        let schema = self.schema();
        let tag = self.tag.clone();
        let projection = self.projection.clone();

        let stream = work_unit_feed.map(move |msg_result| {
            let msg = msg_result?;
            let letters: Vec<&str> = if msg.filtered {
                msg.letters.iter().map(String::as_str).collect()
            } else {
                (0..msg.n_rows as usize)
                    .map(|idx| ABC[idx % ABC.len()])
                    .collect()
            };
            build_row_generator_batch(
                &tag,
                task_index,
                partition_idx,
                &letters,
                projection.as_deref(),
                &schema,
            )
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }

    /// Compute statistics from the exact total row count known at planning time. This lets
    /// DataFusion's planner decide whether to use `CollectLeft` vs `Partitioned` mode for
    /// hash joins based on the real data size — small inputs (below DataFusion's threshold)
    /// become `CollectLeft` and can be broadcast.
    fn partition_statistics(&self, _partition: Option<usize>) -> Result<Arc<Statistics>> {
        // Rough byte estimate: assume ~32 bytes per row (tag + task + partition + letter).
        let total_byte_size = self.total_rows.saturating_mul(32);
        Ok(Arc::new(Statistics {
            num_rows: Precision::Exact(self.total_rows),
            total_byte_size: Precision::Exact(total_byte_size),
            column_statistics: Statistics::unknown_column(&self.schema()),
        }))
    }

    /// Exposes the metrics recorded by the local [`RowGeneratorFeedProvider`] (e.g. the
    /// `work_units_sent` counter incremented as work units are streamed out on the
    /// coordinator side). For remote feeds there are no local metrics to report.
    fn metrics(&self) -> Option<MetricsSet> {
        let provider = self.feed.inner()?;
        Some(provider.metrics.clone_inner())
    }
}

const ABC: [&str; 27] = [
    "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "ñ", "o", "p", "q", "r",
    "s", "t", "u", "v", "w", "x", "y", "z",
];

#[derive(Clone, PartialEq, ::prost::Message)]
struct RowGeneratorExecProto {
    #[prost(uint64, tag = "1")]
    partitions: u64,
    #[prost(uint64, repeated, tag = "2")]
    projection: Vec<u64>,
    #[prost(string, tag = "3")]
    tag: String,
    #[prost(uint64, tag = "4")]
    total_rows: u64,
    #[prost(message, optional, tag = "5")]
    feed: Option<WorkUnitFeedProto>,
}

#[derive(Debug)]
pub struct TestWorkUnitFeedExecCodec;

impl PhysicalExtensionCodec for TestWorkUnitFeedExecCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        _ctx: &TaskContext,
        _proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !inputs.is_empty() {
            return internal_err!(
                "RowGeneratorExec should have no children, got {}",
                inputs.len()
            );
        }
        let proto = RowGeneratorExecProto::decode(buf)
            .map_err(|e| proto_error(format!("Failed to decode RowGeneratorExecProto: {e}")))?;

        let projection = if proto.projection.is_empty() {
            None
        } else {
            Some(proto.projection.iter().map(|&i| i as usize).collect())
        };
        let feed_proto = proto
            .feed
            .ok_or_else(|| proto_error("RowGeneratorExecProto missing feed"))?;
        let feed = WorkUnitFeed::<RowGeneratorFeedProvider>::from_proto(feed_proto)?;
        Ok(Arc::new(RowGeneratorExec::new(
            feed,
            proto.tag,
            proto.partitions as usize,
            projection,
            proto.total_rows as usize,
        )))
    }

    fn try_encode(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        _proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        let Some(exec) = node.downcast_ref::<RowGeneratorExec>() else {
            return internal_err!("Expected RowGeneratorExec, but was {}", node.name());
        };

        let proto = RowGeneratorExecProto {
            partitions: exec.properties.partitioning.partition_count() as u64,
            projection: exec
                .projection
                .as_ref()
                .map(|p| p.iter().map(|&i| i as u64).collect())
                .unwrap_or_default(),
            tag: exec.tag.clone(),
            total_rows: exec.total_rows as u64,
            feed: Some(exec.feed.to_proto()),
        };

        proto
            .encode(buf)
            .map_err(|e| proto_error(format!("Failed to encode RowGeneratorExec: {e}")))
    }
}
