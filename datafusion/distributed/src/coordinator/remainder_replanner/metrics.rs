use datafusion::common::format::MetricCategory;
use datafusion::physical_expr_common::metrics::{Count, MetricBuilder, MetricValue};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, Time};

const REMAINDER_REPLANNING_ELAPSED_COMPUTE: &str = "remainder_replanning_elapsed_compute";

const REMAINDER_REPLANNING_JOINS_SWAPPED: &str = "remainder_replanning_joins_swapped";

#[derive(Clone)]
pub(crate) struct RemainderReplannerMetrics {
    pub(super) elapsed_compute: Time,
    pub(super) joins_swapped: Count,
}

impl RemainderReplannerMetrics {
    pub(crate) fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            elapsed_compute: {
                let time = Time::new();
                MetricBuilder::new(metrics)
                    .with_category(MetricCategory::Timing)
                    .build(MetricValue::Time {
                        name: REMAINDER_REPLANNING_ELAPSED_COMPUTE.into(),
                        time: time.clone(),
                    });
                time
            },
            joins_swapped: MetricBuilder::new(metrics)
                .global_counter(REMAINDER_REPLANNING_JOINS_SWAPPED),
        }
    }
}
