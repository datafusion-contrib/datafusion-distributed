use datafusion::physical_plan::ExecutionPlan;
use std::sync::Arc;

/// The metric `name` of the Iceberg scan in `plan`, summed over its partitions and tasks.
/// The Iceberg scan is the only node that counts opened files, so we find it by that metric.
/// We sum the metric ourselves because `MetricsSet::sum_by_name` skips `output_rows`.
pub fn scan_metric(plan: &Arc<dyn ExecutionPlan>, name: &str) -> Option<usize> {
    match plan.metrics() {
        Some(metrics) if metrics.sum_by_name("files_opened").is_some() => Some(
            metrics
                .iter()
                .filter(|metric| metric.value().name() == name)
                .map(|metric| metric.value().as_usize())
                .sum(),
        ),
        _ => plan
            .children()
            .into_iter()
            .find_map(|child| scan_metric(child, name)),
    }
}
