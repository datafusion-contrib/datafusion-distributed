use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::physical_expr::RangePartitioning;
use std::ops::Range;

/// Divides `partition_count` global partitions contiguously across `task_count` tasks.
///
/// Earlier tasks receive one extra partition when `partition_count` is not divisible by
/// `task_count`. Tasks with `task_index >= partition_count` receive an empty range.
fn contiguous_partition_range(
    partition_count: usize,
    task_count: usize,
    task_index: usize,
) -> Result<Range<usize>> {
    if partition_count == 0 || task_count == 0 || task_index >= task_count {
        return plan_err!(
            "Cannot assign {partition_count} partitions to task {task_index} of {task_count}"
        );
    }
    let partitions_per_task = partition_count / task_count;
    let extra_partitions = partition_count % task_count;
    let start = task_index * partitions_per_task + task_index.min(extra_partitions);
    let end = start + partitions_per_task + usize::from(task_index < extra_partitions);
    Ok(start..end)
}

/// Distributes a global [RangePartitioning] contiguously across `task_count` tasks while giving
/// every task the same local partition count.
///
/// Short tasks are padded with empty partitions. Under DataFusion 56 (which requires strictly
/// increasing split points), a short final task is left-padded so its local split points remain
/// valid boundaries from `global`. Keeping padding placement internal here isolates the DataFusion
/// 57 equal-split-point simplification (#986) to this module.
///
/// NOTE: Exposed temporarily for custom `ScaleUpLeafNodeHandler` implementations on DataFusion 56.
/// This API is unstable and is likely to be deprecated or replaced after DataFusion 57 (#986).
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq)]
pub struct RangePartitionLayout {
    global: RangePartitioning,
    task_count: usize,
}

impl RangePartitionLayout {
    pub fn try_new(global: RangePartitioning, task_count: usize) -> Result<Self> {
        if global.partition_count() == 0 || task_count == 0 {
            return plan_err!(
                "Cannot distribute {} range partitions across {task_count} tasks",
                global.partition_count()
            );
        }
        Ok(Self { global, task_count })
    }

    /// Tasks beyond the global partition count own no real partitions.
    pub(crate) fn empty_tasks(&self) -> Range<usize> {
        self.global.partition_count().min(self.task_count)..self.task_count
    }

    pub fn task_slice(&self, task_index: usize) -> Result<TaskRangeSlice<'_>> {
        let partition_count = self.global.partition_count();
        let global_range =
            contiguous_partition_range(partition_count, self.task_count, task_index)?;
        let local_partition_count = partition_count.div_ceil(self.task_count);
        // Left-pad a short final task so its local boundaries remain actual split points.
        let local_partition_offset = global_range
            .start
            .min(partition_count - local_partition_count);
        Ok(TaskRangeSlice {
            global: &self.global,
            global_range,
            local_partition_offset,
            local_partition_count,
        })
    }

    /// Finds the owning task index and task-local slot for `global_partition`.
    pub(crate) fn owner_of(&self, global_partition: usize) -> Result<(usize, usize)> {
        let partition_count = self.global.partition_count();
        if global_partition >= partition_count {
            return plan_err!(
                "Cannot locate partition {global_partition} of {partition_count} across {} tasks",
                self.task_count
            );
        }
        let partitions_per_task = partition_count / self.task_count;
        let extra_tasks = partition_count % self.task_count;
        let extra_end = partition_count - partitions_per_task * (self.task_count - extra_tasks);
        let task_index = if global_partition < extra_end {
            global_partition / (partitions_per_task + 1)
        } else {
            // When there are more tasks than partitions, every valid partition is in the
            // first arm, so this division always has a nonzero denominator.
            extra_tasks + (global_partition - extra_end) / partitions_per_task
        };
        let slice = self.task_slice(task_index)?;
        let local_slot = slice.local_slot(global_partition).ok_or_else(|| {
            plan_datafusion_err!(
                "Partition {global_partition} missing from owning task {task_index}"
            )
        })?;
        Ok((task_index, local_slot))
    }
}

/// One task's contiguous slice of a [RangePartitionLayout], including its padded local view.
///
/// NOTE: Exposed temporarily for custom `ScaleUpLeafNodeHandler` implementations on DataFusion 56.
/// This API is unstable and is likely to be deprecated or replaced after DataFusion 57 (#986).
#[doc(hidden)]
pub struct TaskRangeSlice<'a> {
    global: &'a RangePartitioning,
    global_range: Range<usize>,
    local_partition_offset: usize,
    local_partition_count: usize,
}

impl TaskRangeSlice<'_> {
    pub fn global_range(&self) -> Range<usize> {
        self.global_range.clone()
    }

    pub fn local_partition_count(&self) -> usize {
        self.local_partition_count
    }

    pub fn local_partitioning(&self) -> Result<RangePartitioning> {
        let end = self.local_partition_offset + self.local_partition_count - 1;
        let split_points = self
            .global
            .split_points()
            .get(self.local_partition_offset..end)
            .ok_or_else(|| plan_datafusion_err!("Range partition assignment exceeds its layout"))?;
        RangePartitioning::try_new(self.global.ordering().clone(), split_points.to_vec())
    }

    /// Maps an owned `global_partition` to its slot in this task's local view.
    pub fn local_slot(&self, global_partition: usize) -> Option<usize> {
        self.global_range
            .contains(&global_partition)
            .then(|| global_partition - self.local_partition_offset)
    }

    /// Maps a local slot back to its global partition ID, or `None` for padding slots.
    pub fn global_partition(&self, local_slot: usize) -> Option<usize> {
        if local_slot >= self.local_partition_count {
            return None;
        }
        let global_partition = self.local_partition_offset + local_slot;
        self.global_range
            .contains(&global_partition)
            .then_some(global_partition)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::compute::SortOptions;
    use datafusion::common::{ScalarValue, SplitPoint};
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use std::sync::Arc;

    fn int_range(splits: &[i64]) -> RangePartitioning {
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            Arc::new(Column::new("key", 0)),
            SortOptions::default(),
        )])
        .unwrap();
        let split_points = splits
            .iter()
            .map(|value| SplitPoint::new(vec![ScalarValue::Int64(Some(*value))]))
            .collect();
        RangePartitioning::try_new(ordering, split_points).unwrap()
    }

    #[test]
    fn range_layout_pads_middle_tasks_right_and_final_task_left() -> Result<()> {
        let layout = RangePartitionLayout::try_new(int_range(&[10, 20, 30, 40, 50, 60]), 3)?;

        let task0 = layout.task_slice(0)?;
        assert_eq!(task0.local_partition_count(), 3);
        assert_eq!(task0.global_range(), 0..3);
        assert_eq!(task0.local_slot(0), Some(0));
        assert_eq!(task0.local_slot(2), Some(2));
        assert_eq!(
            task0.local_partitioning()?.split_points(),
            int_range(&[10, 20]).split_points()
        );

        let task1 = layout.task_slice(1)?;
        assert_eq!(task1.global_range(), 3..5);
        assert_eq!(task1.local_slot(3), Some(0));
        assert_eq!(task1.local_slot(4), Some(1));
        assert_eq!(task1.global_partition(0), Some(3));
        assert_eq!(task1.global_partition(1), Some(4));
        assert_eq!(task1.global_partition(2), None);
        assert_eq!(
            task1.local_partitioning()?.split_points(),
            int_range(&[40, 50]).split_points()
        );

        let task2 = layout.task_slice(2)?;
        assert_eq!(task2.global_range(), 5..7);
        assert_eq!(task2.local_slot(5), Some(1));
        assert_eq!(task2.local_slot(6), Some(2));
        assert_eq!(task2.global_partition(0), None);
        assert_eq!(task2.global_partition(1), Some(5));
        assert_eq!(task2.global_partition(2), Some(6));
        assert_eq!(
            task2.local_partitioning()?.split_points(),
            int_range(&[50, 60]).split_points()
        );

        assert_eq!(layout.empty_tasks(), 3..3);
        assert_eq!(layout.owner_of(0)?, (0, 0));
        assert_eq!(layout.owner_of(3)?, (1, 0));
        assert_eq!(layout.owner_of(5)?, (2, 1));
        assert_eq!(layout.owner_of(6)?, (2, 2));

        let sparse = RangePartitionLayout::try_new(int_range(&[10, 20]), 5)?;
        assert_eq!(sparse.empty_tasks(), 3..5);
        assert_eq!(sparse.owner_of(2)?, (2, 0));
        Ok(())
    }
}
