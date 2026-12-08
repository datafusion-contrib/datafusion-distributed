use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::physical_expr::RangePartitioning;
use std::ops::Range;

/// Contiguous ownership of global partitions with an equally sized local view on every task.
///
/// Short tasks are padded with empty partitions. The last task may need left padding to
/// keep its local split points within the original layout: five partitions on three tasks
/// have ownership `0..2`, `2..4`, `4..5`, but local offsets `0`, `2`, `3`.
pub(crate) struct TaskPartitionAssignment {
    pub(crate) global_partition_range: Range<usize>,
    pub(crate) local_partition_offset: usize,
    pub(crate) local_partition_count: usize,
}

impl TaskPartitionAssignment {
    pub(crate) fn try_new(
        partition_count: usize,
        task_count: usize,
        task_index: usize,
    ) -> Result<Self> {
        if partition_count == 0 || task_count == 0 || task_index >= task_count {
            return plan_err!(
                "Cannot assign {partition_count} partitions to task {task_index} of {task_count}"
            );
        }
        let partitions_per_task = partition_count / task_count;
        let extra_partitions = partition_count % task_count;
        let start = task_index * partitions_per_task + task_index.min(extra_partitions);
        let end = start + partitions_per_task + usize::from(task_index < extra_partitions);
        let local_partition_count = partition_count.div_ceil(task_count);
        // Left-pad a short final task so its local boundaries remain actual split points.
        let local_partition_offset = start.min(partition_count - local_partition_count);
        Ok(Self {
            global_partition_range: start..end,
            local_partition_offset,
            local_partition_count,
        })
    }

    pub(crate) fn local_partitioning(
        &self,
        original: &RangePartitioning,
    ) -> Result<RangePartitioning> {
        let end = self.local_partition_offset + self.local_partition_count - 1;
        let split_points = original
            .split_points()
            .get(self.local_partition_offset..end)
            .ok_or_else(|| plan_datafusion_err!("Range partition assignment exceeds its layout"))?;
        RangePartitioning::try_new(original.ordering().clone(), split_points.to_vec())
    }

    /// Padding partitions have no corresponding producer partition.
    pub(crate) fn global_partition(&self, local_partition: usize) -> Option<usize> {
        if local_partition >= self.local_partition_count {
            return None;
        }
        let global_partition = self.local_partition_offset + local_partition;
        self.global_partition_range
            .contains(&global_partition)
            .then_some(global_partition)
    }
}
