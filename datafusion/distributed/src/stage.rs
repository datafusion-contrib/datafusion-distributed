use crate::coordinator::DistributedExec;
use crate::distributed_planner::ProducerHead;
use crate::execution_plans::{DistributedLeafExec, NetworkCoalesceExec};
use crate::metrics::DISTRIBUTED_DATAFUSION_TASK_ID_LABEL;
use crate::{
    DistributedMetricsFormat, NetworkShuffleExec, RuntimeStatistics,
    rewrite_distributed_plan_with_metrics,
};
use crate::{NetworkBoundary, NetworkBoundaryExt};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::DataFusionError;
use datafusion::common::format::MetricCategory;
use datafusion::common::stats::Precision;
use datafusion::common::{HashMap, Statistics, config_err, human_readable_size};
use datafusion::common::{exec_err, plan_err};
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::Partitioning;
use datafusion::physical_expr_common::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::metrics::{Label, Metric, MetricValue, MetricsSet};
use datafusion::physical_plan::{
    ColumnStatistics, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, StatisticsArgs,
    StatisticsContext, displayable,
};
use itertools::Either;
use std::collections::VecDeque;
use std::sync::Arc;
use url::Url;
use uuid::Uuid;

/// A unit of isolation for a portion of a physical execution plan
/// that can be executed independently and across a network boundary.
/// It implements [`ExecutionPlan`] and can be executed to produce a
/// stream of record batches.
///
/// If a stage has input stages, then those input stages will be executed on remote resources
/// and will be provided the remainder of the stage tree.
///
/// For example, if our stage tree looks like this:
///
/// ```text
///                       ┌─────────┐
///                       │ stage 1 │
///                       └───┬─────┘
///                           │
///                    ┌──────┴────────┐
///               ┌────┴────┐     ┌────┴────┐
///               │ stage 2 │     │ stage 3 │
///               └────┬────┘     └─────────┘
///                    │
///             ┌──────┴────────┐
///        ┌────┴────┐     ┌────┴────┐
///        │ stage 4 │     │ Stage 5 │
///        └─────────┘     └─────────┘
///
/// ```
///
/// Then executing Stage 1 will run its plan locally. Stage 1 has two inputs, Stage 2 and Stage 3. We
/// know these will execute on remote resources. As such, the plan for Stage 1 must contain a
/// [`NetworkShuffleExec`] node that will read the results of Stage 2 and Stage 3 and coalesce the
/// results.
///
/// When Stage 1's [`NetworkShuffleExec`] node is executed, it makes an ArrowFlightRequest to the
/// host assigned in the Stage. It provides the following Stage tree serialized in the body of the
/// Arrow Flight Ticket:
///
/// ```text
///               ┌─────────┐
///               │ Stage 2 │
///               └────┬────┘
///                    │
///             ┌──────┴────────┐
///        ┌────┴────┐     ┌────┴────┐
///        │ Stage 4 │     │ Stage 5 │
///        └─────────┘     └─────────┘
///
/// ```
///
/// The receiving Worker will then execute Stage 2 and will repeat this process.
///
/// When Stage 4 is executed, it has no input tasks, so it is assumed that the plan included in that
/// Stage can complete on its own; it's likely holding a leaf node in the overall physical plan and
/// producing data from a [`DataSourceExec`].
#[derive(Debug, Clone)]
pub enum Stage {
    Local(LocalStage),
    Remote(RemoteStage),
}

#[derive(Debug, Clone)]
pub struct LocalStage {
    /// Our query_id
    pub query_id: Uuid,
    /// Our stage number
    pub num: usize,
    /// The physical execution plan that this stage will execute. It will only be present if
    /// accessing to it through the coordinating stage.
    pub plan: Arc<dyn ExecutionPlan>,
    /// The number of tasks the stage has.
    pub tasks: usize,
    /// Metrics collected by the coordinator
    pub metrics_set: MetricsSet,
}

impl LocalStage {
    pub fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if self.tasks > 1 {
            return exec_err!("Cannot execute a local stage with more than 1 task");
        }
        self.plan.execute(partition, context)
    }
}

#[derive(Debug, Clone)]
pub struct RemoteStage {
    /// Our query_id
    pub query_id: Uuid,
    /// Our stage number
    pub num: usize,
    /// The worker URLs to which queries should be issued.
    pub workers: Vec<Url>,
    /// Statistics collected at runtime, if any.
    pub runtime_stats: Arc<RuntimeStatistics>,
    /// Information available only in the coordinating machine.
    pub coordinator_info: Option<RemoteStageCoordinatorInfo>,
}

#[derive(Debug, Clone)]
pub struct RemoteStageCoordinatorInfo {
    /// The stage plan that was fanned out to workers right before sending it over the wire.
    pub stage_plan: Arc<dyn ExecutionPlan>,
    /// Metrics collected by the coordinator related to sending the plan
    pub metrics: ExecutionPlanMetricsSet,
}

impl RemoteStageCoordinatorInfo {
    pub fn from_plan(plan: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            stage_plan: plan,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl Stage {
    pub fn query_id(&self) -> Uuid {
        match &self {
            Self::Local(v) => v.query_id,
            Self::Remote(v) => v.query_id,
        }
    }

    pub fn num(&self) -> usize {
        match &self {
            Self::Local(v) => v.num,
            Self::Remote(v) => v.num,
        }
    }

    pub fn task_count(&self) -> usize {
        match &self {
            Self::Local(v) => v.tasks,
            Self::Remote(v) => v.workers.len(),
        }
    }

    pub fn local_plan(&self) -> Option<&Arc<dyn ExecutionPlan>> {
        match &self {
            Self::Local(v) => Some(&v.plan),
            Self::Remote(_) => None,
        }
    }

    pub fn metrics(&self) -> MetricsSet {
        match &self {
            Self::Local(v) => v.metrics_set.clone(),
            Self::Remote(_) => MetricsSet::new(),
        }
    }

    pub fn partition_statistics(
        &self,
        partition: Option<usize>,
        partition_count: usize,
        schema: SchemaRef,
    ) -> Result<Arc<Statistics>> {
        match self {
            Stage::Local(local) => StatisticsContext::new().compute(
                local.plan.as_ref(),
                &StatisticsArgs::new().with_partition(partition),
            ),
            Stage::Remote(remote) => {
                let stats = match (remote.runtime_stats.get(), &remote.coordinator_info) {
                    (Some(runtime_stats), _) => runtime_stats,
                    // Without runtime statistics, like in stages that are not sampled, the stage
                    // is estimated from its plan, below the producer head, where a sampler
                    // would have measured it.
                    (None, Some(coord_info)) => {
                        let input = ProducerHead::strip(&coord_info.stage_plan);
                        let stats =
                            StatisticsContext::new().compute(&**input, &StatisticsArgs::new())?;
                        Arc::new(Arc::unwrap_or_clone(stats).to_inexact())
                    }
                    (None, None) => return Ok(Arc::new(Statistics::new_unknown(&schema))),
                };
                match partition {
                    None => Ok(stats),
                    Some(_) => Ok(Arc::new(multiply_stats(
                        stats.as_ref(),
                        1.0 / partition_count as f32,
                    ))),
                }
            }
        }
    }
}

fn multiply_stats(stats: &Statistics, f: f32) -> Statistics {
    Statistics {
        num_rows: multiply_precision(stats.num_rows, f),
        total_byte_size: multiply_precision(stats.total_byte_size, f),
        column_statistics: stats
            .column_statistics
            .iter()
            .map(|col| ColumnStatistics {
                null_count: multiply_precision(col.null_count, f),
                max_value: Precision::Absent,
                min_value: Precision::Absent,
                sum_value: Precision::Absent,
                distinct_count: multiply_precision(col.distinct_count, f),
                byte_size: multiply_precision(col.byte_size, f),
            })
            .collect(),
    }
}

fn multiply_precision(p: Precision<usize>, f: f32) -> Precision<usize> {
    match p {
        // Every partition of an empty stage is empty, but any other even share of an exact total
        // only estimates what one partition holds.
        Precision::Exact(0) => Precision::Exact(0),
        Precision::Exact(v) | Precision::Inexact(v) => Precision::Inexact((v as f32 * f) as usize),
        Precision::Absent => Precision::Absent,
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DistributedTaskContext {
    pub task_index: usize,
    pub task_count: usize,
}

impl DistributedTaskContext {
    pub fn from_ctx(ctx: &Arc<TaskContext>) -> Arc<Self> {
        ctx.session_config()
            .get_extension::<Self>()
            .unwrap_or(Arc::new(DistributedTaskContext {
                task_index: 0,
                task_count: 1,
            }))
    }
}

/// Be able to display a nice tree for stages.
///
/// The challenge to doing this at the moment is that `TreeRenderVisitor`
/// in [`datafusion::physical_plan::display`] is not public, and that it also
/// is specific to an `ExecutionPlan` trait object, which we don't have.
///
/// TODO: try to upstream a change to make rendering of Trees (logical, physical, stages) against
/// a generic trait rather than a specific trait object. This would allow us to
/// use the same rendering code for all trees, including stages.
///
/// In the meantime, we can make a dummy ExecutionPlan that will let us render
/// the Stage tree.
use std::fmt::Write;

/// explain_analyze renders an [ExecutionPlan] with metrics.
pub async fn explain_analyze(
    executed: Arc<dyn ExecutionPlan>,
    format: DistributedMetricsFormat,
) -> Result<String, DataFusionError> {
    match executed.downcast_ref::<DistributedExec>() {
        None => Ok(DisplayableExecutionPlan::with_metrics(executed.as_ref())
            .indent(true)
            .to_string()),
        Some(_) => {
            let executed = rewrite_distributed_plan_with_metrics(executed.clone(), format).await?;
            Ok(display_plan_ascii(executed.as_ref(), true))
        }
    }
}

// Unicode box-drawing characters for creating borders and connections.
const LTCORNER: &str = "┌"; // Left top corner
const LDCORNER: &str = "└"; // Left bottom corner
const VERTICAL: &str = "│"; // Vertical line
const HORIZONTAL: &str = "─"; // Horizontal line
pub fn display_plan_ascii(plan: &dyn ExecutionPlan, show_metrics: bool) -> String {
    let node_format = match plan.is::<DistributedExec>() {
        true => DisplayFormatType::Default,
        // Plans that are not distributed have always been displayed indented, which is verbose.
        false => DisplayFormatType::Verbose,
    };
    display_plan_ascii_with_format(plan, show_metrics, node_format)
}

/// Like [display_plan_ascii], but displays every node in `node_format`
/// ([DisplayFormatType::Default] or [DisplayFormatType::Verbose]), which is passed to each node's
/// [DisplayAs::fmt_as](datafusion::physical_plan::DisplayAs::fmt_as). This lets a node show more
/// detail, e.g. only under `EXPLAIN ANALYZE`.
///
/// [display_plan_ascii] displays the nodes of a distributed plan in [DisplayFormatType::Default].
pub fn display_plan_ascii_with_format(
    plan: &dyn ExecutionPlan,
    show_metrics: bool,
    node_format: DisplayFormatType,
) -> String {
    if let Some(plan) = plan.downcast_ref::<DistributedExec>() {
        let mut f = String::new();
        display_ascii(Either::Left(plan), 0, show_metrics, node_format, &mut f).unwrap();
        f
    } else {
        let verbose = matches!(node_format, DisplayFormatType::Verbose);
        match show_metrics {
            true => DisplayableExecutionPlan::with_metrics(plan)
                .indent(verbose)
                .to_string(),
            false => displayable(plan).indent(verbose).to_string(),
        }
    }
}

/// Displays `plan` alone on one line in `format`, like [DisplayableExecutionPlan::one_line] does
/// in [DisplayFormatType::Default].
fn one_line(plan: &dyn ExecutionPlan, format: DisplayFormatType) -> String {
    struct OneLine<'a>(&'a dyn ExecutionPlan, DisplayFormatType);
    impl std::fmt::Display for OneLine<'_> {
        fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            self.0.fmt_as(self.1, f)?;
            writeln!(f)
        }
    }
    OneLine(plan, format).to_string()
}

fn display_ascii(
    stage: Either<&DistributedExec, &Stage>,
    depth: usize,
    show_metrics: bool,
    node_format: DisplayFormatType,
    f: &mut String,
) -> std::fmt::Result {
    let plan = match stage {
        Either::Left(distributed_exec) => distributed_exec.plan_for_viz_or_base_plan(),
        Either::Right(stage) => {
            let Some(plan) = stage.local_plan() else {
                return write!(f, "StageExec: encoded input plan");
            };
            Arc::clone(plan)
        }
    };
    match stage {
        Either::Left(dist_exec) => {
            // DistributedExec is the coordinator's single-task head, so its task/partition counts
            // are always 1; omit them and show only its (coordinator-side) metrics, if any.
            write!(
                f,
                "{}{}{} DistributedExec",
                "  ".repeat(depth),
                LTCORNER,
                HORIZONTAL.repeat(5),
            )?;
            if show_metrics && let Some(metrics) = dist_exec.metrics() {
                writeln!(
                    f,
                    " {} {}",
                    HORIZONTAL.repeat(2),
                    format_metrics_by_task(&metrics)
                )?;
            } else {
                writeln!(f)?;
            }
        }
        Either::Right(stage) => {
            write!(
                f,
                "{}{}{} Stage {} {} {}",
                "  ".repeat(depth),
                LTCORNER,
                HORIZONTAL.repeat(5),
                stage.num(),
                HORIZONTAL.repeat(2),
                format_tasks_for_stage(stage.task_count(), &plan)
            )?;
            let metrics = stage.metrics();
            if show_metrics && metrics.iter().next().is_some() {
                write!(f, " ")?;
                writeln!(f, "{}", format_metrics_by_task(&metrics))?;
            } else {
                writeln!(f)?;
            }
        }
    }

    let mut plan_str = String::new();
    display_inner_ascii(&plan, 0, show_metrics, node_format, &mut plan_str)?;
    let plan_str = plan_str
        .split('\n')
        .filter(|v| !v.is_empty())
        .collect::<Vec<_>>()
        .join(&format!("\n{}{}", "  ".repeat(depth), VERTICAL));
    writeln!(f, "{}{}{}", "  ".repeat(depth), VERTICAL, plan_str)?;
    writeln!(
        f,
        "{}{}{}",
        "  ".repeat(depth),
        LDCORNER,
        HORIZONTAL.repeat(50)
    )?;
    for input_stage in find_input_stages(plan.as_ref()) {
        display_ascii(
            Either::Right(input_stage),
            depth + 1,
            show_metrics,
            node_format,
            f,
        )?;
    }
    Ok(())
}

fn display_inner_ascii(
    plan: &Arc<dyn ExecutionPlan>,
    indent: usize,
    show_metrics: bool,
    node_format: DisplayFormatType,
    f: &mut String,
) -> std::fmt::Result {
    if plan.is::<DistributedLeafExec>() {
        return display_inner_distributed_leaf(plan, indent, show_metrics, node_format, f);
    }

    let node_str = one_line(plan.as_ref(), node_format);
    let metrics_str = match show_metrics {
        true => metrics_suffix(plan.metrics().map(|m| format_metrics_by_task(&m))),
        false => String::new(),
    };
    writeln!(
        f,
        "{} {}{metrics_str}",
        " ".repeat(indent),
        node_str.trim_end() // remove trailing newline
    )?;

    if plan.is_network_boundary() {
        return Ok(());
    }

    for child in plan.children() {
        display_inner_ascii(child, indent + 2, show_metrics, node_format, f)?;
    }
    Ok(())
}

fn display_inner_distributed_leaf(
    plan: &Arc<dyn ExecutionPlan>,
    indent: usize,
    show_metrics: bool,
    node_format: DisplayFormatType,
    f: &mut String,
) -> std::fmt::Result {
    let Some(leaf) = plan.downcast_ref::<DistributedLeafExec>() else {
        return Ok(());
    };
    let indent = " ".repeat(indent);

    // The leaf node is wrapped in a `MetricsWrapperExec` by the metrics rewriter, so the
    // per-task metrics live on `plan.metrics()` (the wrapper), not on `leaf.metrics()` (which
    // delegates to the un-rewritten original). Split them by task id to show each variant's
    // own metrics.
    if let Some(by_task) = show_metrics
        .then(|| plan.metrics())
        .flatten()
        .map(|m| metrics_by_task_id(&m))
        && !by_task.is_empty()
    {
        writeln!(f, "{indent} DistributedLeafExec:")?;
        for (task_i, variant) in leaf.variants.iter().enumerate() {
            let variant = one_line(variant.as_ref(), node_format);
            let metrics = match by_task.is_empty() {
                true => String::new(),
                false => metrics_suffix(by_task.get(&task_i).map(format_metrics_by_task)),
            };
            writeln!(f, "{indent}   t{task_i}: {}{metrics}", variant.trim_end())?;
        }
    } else {
        let header = match show_metrics {
            true => metrics_suffix(plan.metrics().map(|m| format_metrics_by_task(&m))),
            false => String::new(),
        };
        writeln!(f, "{indent} DistributedLeafExec:{header}")?;
        for (task_i, variant) in leaf.variants.iter().enumerate() {
            let variant = one_line(variant.as_ref(), node_format);
            writeln!(f, "{indent}   t{task_i}: {}", variant.trim_end())?;
        }
    }
    Ok(())
}

/// Aggregates metrics by (name, task_id), preserving the [DISTRIBUTED_DATAFUSION_TASK_ID_LABEL]
/// only. Metrics without a task_id label (ie. non distributed metrics) are aggregated together.
///
/// For a non-distributed plan, this is equivalent to [MetricsSet::aggregate_by_name] since there
/// will be no task ids. For a distributed plan, it's expected that the metrics rewriter populated
/// task id labels in all metrics.
fn aggregate_by_task_id(metrics: &MetricsSet) -> MetricsSet {
    // Key: (metric_name, Option<task_id>)
    let mut map: HashMap<(&str, Option<&str>), Metric> = HashMap::new();

    for metric in metrics.iter() {
        let task_id = find_task_id_label(metric);

        let key = (metric.value().name(), task_id.map(|l| l.value()));

        map.entry(key)
            .and_modify(|accum| {
                accum.value_mut().aggregate(metric.value());
            })
            .or_insert_with(|| {
                let labels = task_id.cloned().into_iter().collect();
                let mut accum = Metric::new_with_labels(
                    metric.value().new_empty(),
                    None, // no partition
                    labels,
                );
                if let Some(category) = metric.metric_category() {
                    accum = accum.with_category(category);
                }
                accum.value_mut().aggregate(metric.value());
                accum
            });
    }

    let mut result = MetricsSet::new();
    for (_, metric) in map {
        result.push(Arc::new(metric));
    }
    result
}

/// Sorts metrics by display priority, then name, then by task_id (numerically).
///
/// For a non-distributed plan, this is equivalent to [MetricsSet::sorted_for_display] since there
/// will be no task ids. For a distributed plan, it's expected that the metrics rewriter populated
/// task id labels in all metrics.
fn sorted_for_display_by_task_id(metrics: MetricsSet) -> MetricsSet {
    let mut keyed: Vec<_> = metrics
        .iter()
        .map(|m| {
            let task_id = find_task_id_label(m).and_then(|l| l.value().parse::<u64>().ok());
            let key = (m.value().display_sort_key(), m.value().name(), task_id);
            (key, m)
        })
        .collect();
    keyed.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    keyed.into_iter().map(|(_, m)| Arc::clone(m)).collect()
}

/// Formats metrics grouped by name, collapsing each metric's per-task values into a
/// `{task_id:value, ...}` map so a single line can carry every task without repeating the name.
/// e.g., "output_rows={0:100, 1:150}, elapsed_compute={0:50ns, 1:100ns}"
///
/// For a non-distributed plan the metrics carry no task id and keep the plain `name=value` form,
/// equivalent to using [ShowMetrics::Aggregated] / [DisplayableExecutionPlan::with_metrics] which
/// aggregates, sorts, removes timestamps, and finally formats the metrics.
///
/// See
/// https://github.com/apache/datafusion/blob/b463a9f9e3c9603eb2db7113125fea3a1b7f5455/datafusion/physical-plan/src/display.rs#L421.
fn format_metrics_by_task(metrics: &MetricsSet) -> String {
    format_each_metric_by_task(metrics).join(", ")
}

/// Like [format_metrics_by_task], but returning one `name=value` entry per metric name.
pub(crate) fn format_each_metric_by_task(metrics: &MetricsSet) -> Vec<String> {
    let aggregated = aggregate_by_task_id(metrics);
    let sorted = sorted_for_display_by_task_id(aggregated).timestamps_removed();

    // Metrics are sorted by (name, task_id), so entries sharing a name are contiguous. Fold each
    // name into a single group, then render task-labeled values as a `{task_id:value, ...}` map and
    // task-less values (non-distributed plans) as a bare `value`.
    let mut groups: Vec<(&str, bool, Vec<String>)> = Vec::new();
    for m in sorted.iter() {
        let name = m.value().name();
        let task_id = find_task_id_label(m).map(|l| l.value());
        let entry = match task_id {
            Some(id) => format!("{id}:{}", format_metric_value(m)),
            None => format_metric_value(m),
        };
        match groups.last_mut() {
            Some((n, _, entries)) if *n == name => entries.push(entry),
            _ => groups.push((name, task_id.is_some(), vec![entry])),
        }
    }

    groups
        .into_iter()
        .map(|(name, has_task_id, entries)| match has_task_id {
            true => format!("{name}={{{}}}", entries.join(", ")),
            false => format!("{name}={}", entries.join(", ")),
        })
        .collect()
}

/// Formats the value of `metric` without its name or labels, rendering byte metrics as sizes
/// (e.g., "3.0 KB") the same way the [Display](std::fmt::Display) of [Metric] does.
fn format_metric_value(metric: &Metric) -> String {
    match (metric.metric_category(), metric.value()) {
        (Some(MetricCategory::Bytes), MetricValue::Count { count, .. }) => {
            human_readable_size(count.value())
        }
        (Some(MetricCategory::Bytes), MetricValue::Gauge { gauge, .. }) => {
            human_readable_size(gauge.value())
        }
        (_, value) => value.to_string(),
    }
}

/// Wraps a formatted metrics string into the `, metrics=[...]` suffix used in plan displays.
/// A missing or empty value renders as `, metrics=[]`.
fn metrics_suffix(formatted: Option<String>) -> String {
    match formatted.unwrap_or_default() {
        s if s.is_empty() => ", metrics=[]".to_string(),
        s => format!(", metrics=[{s}]"),
    }
}

/// Returns the [DISTRIBUTED_DATAFUSION_TASK_ID_LABEL] label of `metric`, if any.
fn find_task_id_label(metric: &Metric) -> Option<&Label> {
    metric
        .labels()
        .iter()
        .find(|l| l.name() == DISTRIBUTED_DATAFUSION_TASK_ID_LABEL)
}

/// Splits a [MetricsSet] into a map from task index to the metrics belonging to that task.
/// Only metrics that carry a [DISTRIBUTED_DATAFUSION_TASK_ID_LABEL] are included; metrics without
/// that label are dropped. Returns an empty map when no task-labelled metrics are present.
pub(crate) fn metrics_by_task_id(metrics: &MetricsSet) -> HashMap<usize, MetricsSet> {
    let mut map: HashMap<usize, MetricsSet> = HashMap::new();
    for metric in metrics.iter() {
        let Some(task_id) =
            find_task_id_label(metric).and_then(|l| l.value().parse::<usize>().ok())
        else {
            continue;
        };
        map.entry(task_id).or_default().push(Arc::clone(metric));
    }
    map
}

fn format_tasks_for_stage(n_tasks: usize, head: &Arc<dyn ExecutionPlan>) -> String {
    let partitions = stage_partition_count(n_tasks, head);
    format!("tasks={n_tasks}, partitions={partitions}")
}

/// The number of partitions a stage with `head` at its top spans across its `n_tasks` tasks.
pub(crate) fn stage_partition_count(n_tasks: usize, head: &Arc<dyn ExecutionPlan>) -> usize {
    let partitioning = head.properties().output_partitioning();
    let input_partitions = partitioning.partition_count();
    let hash_shuffle = matches!(partitioning, Partitioning::Hash(_, _));
    // In a hash shuffle every task reads the same partition range, so the stage spans
    // `input_partitions` distinct partitions. Otherwise each task owns its own slice, for a total
    // of `n_tasks * input_partitions`.
    match hash_shuffle {
        true => input_partitions,
        false => n_tasks * input_partitions,
    }
}

// num_colors must agree with the colorscheme selected from
// https://graphviz.org/doc/info/colors.html
const NUM_COLORS: usize = 6;
const COLOR_SCHEME: &str = "spectral6";

/// This will render a regular or distributed datafusion plan as
/// Graphviz dot format.
/// You can view them on https://vis-js.com
///
/// Or it is often useful to experiment with plan output using
/// https://datafusion-fiddle.vercel.app/
pub fn display_plan_graphviz(plan: Arc<dyn ExecutionPlan>) -> Result<String> {
    let mut f = String::new();

    writeln!(
        f,
        "digraph G {{
  rankdir=BT
  edge[colorscheme={COLOR_SCHEME}, penwidth=2.0]
  splines=false
"
    )?;

    if plan.is::<DistributedExec>() {
        let mut max_num = 0;
        let mut all_stages = find_all_stages(&plan)
            .into_iter()
            .inspect(|v| max_num = max_num.max(v.num()))
            .collect::<Vec<_>>();
        let head_stage = Stage::Local(LocalStage {
            query_id: Default::default(),
            num: max_num + 1,
            plan: plan.clone(),
            tasks: 1,
            metrics_set: MetricsSet::new(),
        });
        all_stages.insert(0, &head_stage);

        // draw all tasks first
        for stage in &all_stages {
            for i in 0..stage.task_count() {
                let p = display_single_task(stage, i)?;
                writeln!(f, "{p}")?;
            }
        }
        // now draw edges between the tasks
        for stage in &all_stages {
            let Some(plan) = stage.local_plan() else {
                continue;
            };
            for input_stage in find_input_stages(plan.as_ref()) {
                for task_i in 0..stage.task_count() {
                    for input_task_i in 0..input_stage.task_count() {
                        let edges =
                            display_inter_task_edges(stage, task_i, input_stage, input_task_i)?;
                        writeln!(
                            f,
                            "// edges from child stage {} task {} to stage {} task {}\n {}",
                            input_stage.num(),
                            input_task_i,
                            stage.num(),
                            task_i,
                            edges
                        )?;
                    }
                }
            }
        }
    } else {
        // single plan, not a stage tree
        writeln!(f, "node[shape=none]")?;
        let p = display_plan(&plan, 0, 1, 0)?;
        writeln!(f, "{p}")?;
    }

    writeln!(f, "}}")?;

    Ok(f)
}

fn display_single_task(stage: &Stage, task_i: usize) -> Result<String> {
    let Some(plan) = stage.local_plan() else {
        return config_err!("plan not present");
    };
    let partition_group =
        build_partition_group(task_i, plan.output_partitioning().partition_count());

    let mut f = String::new();
    writeln!(
        f,
        "
  subgraph \"cluster_stage_{}_task_{}_margin\" {{
    style=invis
    margin=20.0
  subgraph \"cluster_stage_{}_task_{}\" {{
    color=blue
    style=dotted
    label = \"Stage {} Task {} Partitions {}\"
    labeljust=r
    labelloc=b

    node[shape=none]

",
        stage.num(),
        task_i,
        stage.num(),
        task_i,
        stage.num(),
        task_i,
        format_pg(&partition_group)
    )?;

    writeln!(
        f,
        "{}",
        display_plan(plan, task_i, stage.task_count(), stage.num())?
    )?;
    writeln!(f, "  }}")?;
    writeln!(f, "  }}")?;

    Ok(f)
}

fn display_plan(
    plan: &Arc<dyn ExecutionPlan>,
    task_i: usize,
    _n_tasks: usize,
    stage_num: usize,
) -> Result<String> {
    // draw all plans
    // we need to label the nodes including depth to uniquely identify them within this task
    // the tree node API provides depth first traversal, but we need breadth to align with
    // how we will draw edges below, so we'll do that.
    let mut queue = VecDeque::from([plan]);
    let mut node_index = 0;

    let mut f = String::new();
    while let Some(plan) = queue.pop_front() {
        node_index += 1;
        let p = display_single_plan(plan.as_ref(), stage_num, task_i, node_index)?;
        writeln!(f, "{p}")?;

        if plan.is_network_boundary() {
            continue;
        }
        for child in plan.children().iter() {
            queue.push_back(child);
        }
    }

    // draw edges between the plan nodes
    type PlanWithParent<'a> = (
        &'a Arc<dyn ExecutionPlan>,
        Option<&'a Arc<dyn ExecutionPlan>>,
        usize,
    );
    let mut queue: VecDeque<PlanWithParent> = VecDeque::from([(plan, None, 0usize)]);
    node_index = 0;
    while let Some((plan, maybe_parent, parent_idx)) = queue.pop_front() {
        node_index += 1;
        if let Some(parent) = maybe_parent {
            let output_partitions = plan.output_partitioning().partition_count();

            for i in 0..output_partitions {
                let style = "";

                writeln!(
                    f,
                    "  {}:t{}:n -> {}:b{}:s {}[color={}]",
                    node_id(plan.as_ref(), stage_num, task_i, node_index),
                    i,
                    node_id(parent.as_ref(), stage_num, task_i, parent_idx),
                    i,
                    style,
                    i % NUM_COLORS + 1
                )?;
            }
        }

        if plan.as_ref().is_network_boundary() {
            continue;
        }

        for child in plan.children() {
            queue.push_back((child, Some(plan), node_index));
        }
    }
    Ok(f)
}

/// We want to display a single plan as a three row table with the top and bottom being
/// graphviz ports.
///
/// We accept an index to make the node name unique in the graphviz output within
/// a plan at the same depth
///
/// An example of such a node would be:
///
/// ```text
///       NetworkShuffleExec [label=<
///     <TABLE BORDER="0" CELLBORDER="0" CELLSPACING="0" CELLPADDING="0">
///         <TR>
///             <TD>
///                 <TABLE BORDER="0" CELLBORDER="1" CELLSPACING="0">
///                     <TR>
///                         <TD PORT="t1"></TD>
///                         <TD PORT="t2"></TD>
///                     </TR>
///                 </TABLE>
///             </TD>
///         </TR>
///         <TR>
///             <TD BORDER="0" CELLPADDING="0" CELLSPACING="0">
///                 <TABLE BORDER="0" CELLBORDER="1" CELLSPACING="0">
///                     <TR>
///                         <TD>NetworkShuffleExec</TD>
///                     </TR>
///                 </TABLE>
///             </TD>
///         </TR>
///         <TR>
///             <TD>
///                 <TABLE BORDER="0" CELLBORDER="1" CELLSPACING="0">
///                     <TR>
///                         <TD PORT="b1"></TD>
///                         <TD PORT="b2"></TD>
///                     </TR>
///                 </TABLE>
///             </TD>
///         </TR>
///     </TABLE>
/// >];
/// ```
pub fn display_single_plan(
    plan: &(dyn ExecutionPlan + 'static),
    stage_num: usize,
    task_i: usize,
    node_index: usize,
) -> Result<String> {
    let mut f = String::new();
    let output_partitions = plan.output_partitioning().partition_count();
    let input_partitions = if plan.is_network_boundary() {
        output_partitions
    } else if let Some(child) = plan.children().first() {
        child.output_partitioning().partition_count()
    } else {
        1
    };

    writeln!(
        f,
        "
    {} [label=<
    <TABLE BORDER='0' CELLBORDER='0' CELLSPACING='0' CELLPADDING='0'>
        <TR>
            <TD>
                <TABLE BORDER='0' CELLBORDER='1' CELLSPACING='0'>
                    <TR>",
        node_id(plan, stage_num, task_i, node_index)
    )?;

    for i in 0..output_partitions {
        writeln!(f, "                        <TD PORT='t{i}'></TD>")?;
    }

    writeln!(
        f,
        "                   </TR>
                </TABLE>
            </TD>
        </TR>
        <TR>
            <TD BORDER='0' CELLPADDING='0' CELLSPACING='0'>
                <TABLE BORDER='0' CELLBORDER='1' CELLSPACING='0'>
                    <TR>
                        <TD>{}</TD>
                    </TR>
                </TABLE>
            </TD>
        </TR>
        <TR>
            <TD>
                <TABLE BORDER='0' CELLBORDER='1' CELLSPACING='0'>
                    <TR>",
        plan.name()
    )?;

    for i in 0..input_partitions {
        writeln!(f, "                        <TD PORT='b{i}'></TD>")?;
    }

    writeln!(
        f,
        "                   </TR>
                </TABLE>
            </TD>
        </TR>
    </TABLE>
  >];
"
    )?;
    Ok(f)
}

/// A node's graphviz ID. An unquoted ID may only hold letters, digits and
/// underscores.
fn node_id(plan: &dyn ExecutionPlan, stage_num: usize, task_i: usize, node_index: usize) -> String {
    let name: String = plan
        .name()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    let name = name.trim_end_matches('_');
    format!("{name}_{stage_num}_{task_i}_{node_index}")
}

fn display_inter_task_edges(
    stage: &Stage,
    task_i: usize,
    input_stage: &Stage,
    input_task_i: usize,
) -> Result<String> {
    let Some(plan) = stage.local_plan() else {
        return plan_err!("The inner plan of a stage was encoded.");
    };
    let Some(input_plan) = input_stage.local_plan() else {
        return plan_err!("The inner plan of a stage was encoded.");
    };
    let mut f = String::new();

    let mut queue = VecDeque::from([plan]);
    let mut index = 0;
    while let Some(plan) = queue.pop_front() {
        index += 1;
        if let Some(node) = plan.downcast_ref::<NetworkShuffleExec>() {
            if node.input_stage().num() != input_stage.num() {
                continue;
            }
            // draw the edges to this node pulling data up from its child
            let output_partitions = plan.output_partitioning().partition_count();
            for p in 0..output_partitions {
                writeln!(
                    f,
                    "  {}:t{}:n -> {}:b{}:s [color={}]",
                    // the repartition exec is always the first node in the plan
                    node_id(input_plan.as_ref(), input_stage.num(), input_task_i, 1),
                    p + (task_i * output_partitions),
                    node_id(plan.as_ref(), stage.num(), task_i, index),
                    p,
                    p % NUM_COLORS + 1
                )?;
            }
            continue;
        } else if let Some(node) = plan.downcast_ref::<NetworkCoalesceExec>() {
            if node.input_stage().num() != input_stage.num() {
                continue;
            }
            // draw the edges to this node pulling data up from its child
            let output_partitions = plan.output_partitioning().partition_count();
            let input_partitions_per_task = output_partitions / input_stage.task_count();
            for p in 0..input_partitions_per_task {
                writeln!(
                    f,
                    "  {}:t{}:n -> {}:b{}:s [color={}]",
                    // the repartition exec is always the first node in the plan
                    node_id(input_plan.as_ref(), input_stage.num(), input_task_i, 1),
                    p,
                    node_id(plan.as_ref(), stage.num(), task_i, index),
                    p + (input_task_i * input_partitions_per_task),
                    p % NUM_COLORS + 1
                )?;
            }
            continue;
        }

        for child in plan.children() {
            queue.push_back(child);
        }
    }

    Ok(f)
}

fn format_pg(partition_group: &[usize]) -> String {
    partition_group
        .iter()
        .map(|pg| format!("{pg}"))
        .collect::<Vec<_>>()
        .join("_")
}

fn build_partition_group(task_i: usize, partitions: usize) -> Vec<usize> {
    ((task_i * partitions)..((task_i + 1) * partitions)).collect::<Vec<_>>()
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

pub(crate) fn find_all_stages(plan: &Arc<dyn ExecutionPlan>) -> Vec<&Stage> {
    let mut result = vec![];
    if let Some(plan) = plan.as_network_boundary() {
        result.push(plan.input_stage());
    }
    for child in plan.children() {
        result.extend(find_all_stages(child));
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::BroadcastExec;
    use crate::assert_snapshot;
    use crate::test_utils::mock_exec::MockExec;
    use datafusion::arrow::array::{Int32Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_expr::{Partitioning, PhysicalExpr};
    use datafusion::physical_plan::metrics::{Count, MetricValue};
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::{DisplayAs, PlanProperties};

    /// Builds an `output_rows` metric holding `rows`, optionally tagged with a task id.
    fn output_rows(rows: usize, task_id: Option<u64>) -> Arc<Metric> {
        let count = Count::new();
        count.add(rows);
        let labels = task_id
            .map(|id| {
                vec![Label::new(
                    DISTRIBUTED_DATAFUSION_TASK_ID_LABEL,
                    id.to_string(),
                )]
            })
            .unwrap_or_default();
        Arc::new(Metric::new_with_labels(
            MetricValue::OutputRows(count),
            None,
            labels,
        ))
    }

    /// Builds a `bytes_scanned` count tagged as bytes, optionally tagged with a task id.
    fn bytes_scanned(bytes: usize, task_id: Option<u64>) -> Arc<Metric> {
        let count = Count::new();
        count.add(bytes);
        let labels = task_id
            .map(|id| {
                vec![Label::new(
                    DISTRIBUTED_DATAFUSION_TASK_ID_LABEL,
                    id.to_string(),
                )]
            })
            .unwrap_or_default();
        let value = MetricValue::Count {
            name: "bytes_scanned".into(),
            count,
        };
        Arc::new(Metric::new_with_labels(value, None, labels).with_category(MetricCategory::Bytes))
    }

    fn metrics_set(metrics: impl IntoIterator<Item = Arc<Metric>>) -> MetricsSet {
        let mut set = MetricsSet::new();
        for m in metrics {
            set.push(m);
        }
        set
    }

    #[test]
    fn format_metrics_by_task_collapses_per_task_values_into_a_map() {
        let set = metrics_set([
            output_rows(100, Some(0)),
            output_rows(150, Some(1)),
            output_rows(200, Some(2)),
        ]);
        assert_eq!(
            format_metrics_by_task(&set),
            "output_rows={0:100, 1:150, 2:200}"
        );
    }

    #[test]
    fn format_metrics_by_task_renders_per_task_bytes_as_sizes() {
        let set = metrics_set([bytes_scanned(2048, Some(0)), bytes_scanned(1034, Some(1))]);
        assert_eq!(
            format_metrics_by_task(&set),
            "bytes_scanned={0:2.0 KB, 1:1034.0 B}"
        );
    }

    #[test]
    fn format_metrics_by_task_renders_total_bytes_as_a_size() {
        let set = metrics_set([bytes_scanned(2048, None), bytes_scanned(1034, None)]);
        assert_eq!(format_metrics_by_task(&set), "bytes_scanned=3.0 KB");
    }

    #[test]
    fn format_metrics_by_task_keeps_task_ids_explicit_when_non_contiguous() {
        // A node that only ran on a subset of tasks (e.g. under a ChildrenIsolatorUnionExec)
        // reports a non-contiguous set of ids. The map keeps them explicit; a positional list
        // would misread task 2's value as task 1's.
        let set = metrics_set([output_rows(100, Some(0)), output_rows(200, Some(2))]);
        assert_eq!(format_metrics_by_task(&set), "output_rows={0:100, 2:200}");
    }

    #[test]
    fn format_metrics_by_task_without_task_ids_stays_scalar() {
        let set = metrics_set([output_rows(100, None)]);
        assert_eq!(format_metrics_by_task(&set), "output_rows=100");
    }

    fn single_column_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]))
    }

    #[test]
    fn format_tasks_for_stage_non_hash_counts_every_task_slice() {
        // Non-hash: each task owns a distinct slice of 3 partitions, so 2 tasks span 6 partitions.
        let plan: Arc<dyn ExecutionPlan> = Arc::new(MockExec::new_partitioned(
            vec![vec![], vec![], vec![]],
            single_column_schema(),
        ));
        assert_eq!(format_tasks_for_stage(2, &plan), "tasks=2, partitions=6");
    }

    #[test]
    fn format_tasks_for_stage_hash_shares_partitions_across_tasks() {
        // Hash shuffle: every task reads the same range, so the stage spans just those 8 partitions.
        let mock: Arc<dyn ExecutionPlan> = Arc::new(MockExec::new(vec![], single_column_schema()));
        let expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new("id", 0));
        let hashed: Arc<dyn ExecutionPlan> =
            Arc::new(RepartitionExec::try_new(mock, Partitioning::Hash(vec![expr], 8)).unwrap());
        assert_eq!(format_tasks_for_stage(3, &hashed), "tasks=3, partitions=8");
    }

    #[test]
    fn partition_share_of_an_exact_total_is_estimated_unless_the_stage_is_empty() {
        let total = |rows| Statistics::new_unknown(&single_column_schema()).with_num_rows(rows);
        // 4 partitions hold 60 rows between them, but not necessarily 15 each.
        let share = multiply_stats(&total(Precision::Exact(60)), 0.25);
        assert_eq!(share.num_rows, Precision::Inexact(15));
        // Every partition of an empty stage is empty.
        let share = multiply_stats(&total(Precision::Exact(0)), 0.25);
        assert_eq!(share.num_rows, Precision::Exact(0));
    }

    #[test]
    fn node_id_sanitizes_non_alphanumeric_characters() {
        let mock: Arc<dyn ExecutionPlan> = Arc::new(MockExec::new(vec![], single_column_schema()));
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::new(
            Column::new("id", 0),
        ))])
        .unwrap();
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(ordering, mock).with_fetch(Some(5)));
        assert_eq!(plan.name(), "SortExec(TopK)");
        assert_eq!(node_id(plan.as_ref(), 0, 1, 2), "SortExec_TopK_0_1_2")
    }

    #[test]
    fn display_plan_ascii_displays_distributed_nodes_in_default_format() {
        let plan = DistributedExec::new(format_reporting_exec());

        let display = display_plan_ascii(&plan, false);

        assert_snapshot!(display, @"
        ┌───── DistributedExec
        │ FormatReportingExec: format=Default
        └──────────────────────────────────────────────────
        ");
    }

    #[test]
    fn display_plan_ascii_with_format_displays_nodes_in_the_given_format() {
        let plan = DistributedExec::new(format_reporting_exec());

        let display = display_plan_ascii_with_format(&plan, false, DisplayFormatType::Verbose);

        assert_snapshot!(display, @"
        ┌───── DistributedExec
        │ FormatReportingExec: format=Verbose
        └──────────────────────────────────────────────────
        ");
    }

    #[test]
    fn display_plan_ascii_with_format_displays_each_leaf_variant_in_the_given_format() -> Result<()>
    {
        let leaf = DistributedLeafExec::try_new(
            format_reporting_exec(),
            [format_reporting_exec(), format_reporting_exec()],
        )?;
        let plan = DistributedExec::new(Arc::new(leaf));

        let display = display_plan_ascii_with_format(&plan, false, DisplayFormatType::Verbose);

        assert_snapshot!(display, @"
        ┌───── DistributedExec
        │ DistributedLeafExec:
        │   t0: FormatReportingExec: format=Verbose
        │   t1: FormatReportingExec: format=Verbose
        └──────────────────────────────────────────────────
        ");
        Ok(())
    }

    /// A leaf whose display is the [DisplayFormatType] it was displayed in.
    fn format_reporting_exec() -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        Arc::new(FormatReportingExec(MockExec::new(vec![], schema)))
    }

    #[derive(Debug)]
    struct FormatReportingExec(MockExec);

    impl DisplayAs for FormatReportingExec {
        fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "FormatReportingExec: format={t:?}")
        }
    }

    impl ExecutionPlan for FormatReportingExec {
        fn name(&self) -> &str {
            "FormatReportingExec"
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
    }

    fn memory_plan_with_rows(schema: SchemaRef, rows: usize) -> Result<Arc<dyn ExecutionPlan>> {
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1; rows]))],
        )?;
        Ok(MemorySourceConfig::try_new_exec(
            &[vec![batch]],
            schema,
            None,
        )?)
    }

    #[test]
    fn remote_stage_partition_statistics_falls_back_to_snapshot_below_producer_head() -> Result<()>
    {
        let schema = single_column_schema();
        let leaf = memory_plan_with_rows(Arc::clone(&schema), 100)?;
        let plan: Arc<dyn ExecutionPlan> = Arc::new(BroadcastExec::new(leaf, 4));
        let stage = Stage::Remote(RemoteStage {
            query_id: Uuid::nil(),
            num: 1,
            workers: vec![],
            runtime_stats: Arc::new(RuntimeStatistics::default()),
            coordinator_info: Some(RemoteStageCoordinatorInfo::from_plan(plan)),
        });

        let total = stage.partition_statistics(None, 4, Arc::clone(&schema))?;
        assert_eq!(total.num_rows, Precision::Inexact(100));

        let per_partition = stage.partition_statistics(Some(0), 4, schema)?;
        assert_eq!(per_partition.num_rows, Precision::Inexact(25));
        Ok(())
    }

    #[test]
    fn remote_stage_partition_statistics_strips_sampler_below_producer_head() -> Result<()> {
        let schema = single_column_schema();
        let leaf = memory_plan_with_rows(Arc::clone(&schema), 100)?;
        let plan = ProducerHead::insert_sampler(Arc::new(BroadcastExec::new(leaf, 4)))?;
        let stage = Stage::Remote(RemoteStage {
            query_id: Uuid::nil(),
            num: 1,
            workers: vec![],
            runtime_stats: Arc::new(RuntimeStatistics::default()),
            coordinator_info: Some(RemoteStageCoordinatorInfo::from_plan(plan)),
        });

        let total = stage.partition_statistics(None, 4, Arc::clone(&schema))?;
        assert_eq!(total.num_rows, Precision::Inexact(100));

        let per_partition = stage.partition_statistics(Some(0), 4, schema)?;
        assert_eq!(per_partition.num_rows, Precision::Inexact(25));
        Ok(())
    }
}
