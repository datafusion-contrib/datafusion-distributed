use std::num::NonZeroUsize;

use datafusion::common::{Result, config_datafusion_err};
use datafusion::datasource::source::DataSourceExec;
use datafusion_distributed::{
    DesiredTaskCountEvent, DesiredTaskCountEventResponse, DistributedConfig,
};

use iceberg_datafusion::read::IcebergDataSource;

use crate::assignment::eager_provider;

/// Estimates scan parallelism from selected file bytes, bounded by available file work.
pub fn iceberg_desired_task_count(
    ev: DesiredTaskCountEvent,
) -> Option<Result<DesiredTaskCountEventResponse>> {
    let node = ev.plan.downcast_ref::<DataSourceExec>()?.data_source();
    let provider = eager_provider(node.downcast_ref::<IcebergDataSource>()?)?;
    let total_bytes = {
        // Upstream Statistics describes output Arrow bytes. Scheduling uses input
        // file bytes instead, independent of projection and fetch.
        provider.tasks().fold(0usize, |bytes, task| {
            bytes.saturating_add(usize::try_from(task.length()).unwrap_or(usize::MAX))
        })
    };
    let config = DistributedConfig::from_session_config(ev.session_config).ok()?;

    Some(
        calculate_task_count(
            total_bytes,
            config.file_scan_config_bytes_per_partition,
            ev.session_config.target_partitions(),
        )
        .map(|count| {
            let count = count.min(provider.tasks().count() as f64);
            DesiredTaskCountEventResponse::soft(count)
        }),
    )
}

fn calculate_task_count(
    total_bytes: usize,
    bytes_per_partition: usize,
    target_partitions: usize,
) -> Result<f64> {
    let bytes_per_partition = non_zero_divisor(bytes_per_partition, "bytes per partition")?;
    let target_partitions = non_zero_divisor(target_partitions, "target partitions")?;

    Ok(total_bytes as f64 / bytes_per_partition.get() as f64 / target_partitions.get() as f64)
}

fn non_zero_divisor(value: usize, name: &str) -> Result<NonZeroUsize> {
    NonZeroUsize::new(value)
        .ok_or_else(|| config_datafusion_err!("Iceberg {name} must be greater than zero"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calculates_fractional_and_boundary_task_counts() {
        assert_eq!(task_count(24, 4, 3), 2.0);
        assert_eq!(task_count(30, 4, 3), 2.5);
        assert_eq!(task_count(usize::MAX, usize::MAX, 2), 0.5);
        assert_eq!(task_count(usize::MAX, 1, 1), usize::MAX as f64);
    }

    #[test]
    fn zero_bytes_require_zero_tasks() {
        assert_eq!(task_count(0, 1, 1), 0.0);
    }

    #[test]
    fn rejects_zero_divisors() {
        assert!(calculate_task_count(1, 0, 1).is_err());
        assert!(calculate_task_count(1, 1, 0).is_err());
    }

    fn task_count(total_bytes: usize, bytes_per_partition: usize, target_partitions: usize) -> f64 {
        calculate_task_count(total_bytes, bytes_per_partition, target_partitions)
            .expect("test task count should be valid")
    }
}
