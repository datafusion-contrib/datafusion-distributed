use std::any::Any;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Arc;

use datafusion::common::{Result, exec_err, internal_datafusion_err};
use iceberg::scan::FileScanTask;
use iceberg_datafusion::read::{EagerFileScanTaskProvider, IcebergDataSource};

pub(crate) fn eager_provider(source: &IcebergDataSource) -> Option<&EagerFileScanTaskProvider> {
    (source.file_scan_task_provider() as &dyn Any).downcast_ref()
}

/// Replace an upstream source's provider with the selected, ordered file groups.
/// Positions refer to the provider's public task iterator.
pub(crate) fn with_file_groups(
    source: &IcebergDataSource,
    groups: Vec<Vec<usize>>,
) -> Result<IcebergDataSource> {
    let provider = eager_provider(source)
        .ok_or_else(|| internal_datafusion_err!("Expected an eager Iceberg task provider"))?;
    // Taking each selected entry also rejects accidental duplicate assignments.
    let mut tasks: Vec<_> = provider.tasks().map(Some).collect();
    let groups = groups
        .into_iter()
        .map(|group| {
            group
                .into_iter()
                .map(|index| {
                    tasks
                        .get_mut(index)
                        .and_then(Option::take)
                        .cloned()
                        .ok_or_else(|| {
                            internal_datafusion_err!(
                                "Invalid or repeated Iceberg file position {index}"
                            )
                        })
                })
                .collect::<Result<Vec<_>>>()
        })
        .collect::<Result<Vec<_>>>()?;
    source.with_file_scan_task_provider(Arc::new(EagerFileScanTaskProvider::try_new(groups)?))
}

/// Assign largest files to the least-loaded task, then cycle its local partitions.
/// File identity breaks size ties independently of manifest discovery order.
/// Returned positions refer to the supplied file iterator, not private source storage.
pub(crate) fn assign_files<'a>(
    files: impl Iterator<Item = &'a FileScanTask>,
    task_count: usize,
    partitions_per_task: usize,
) -> Result<Vec<Vec<Vec<usize>>>> {
    if task_count
        .checked_mul(partitions_per_task)
        .is_none_or(|count| count == 0)
    {
        return exec_err!("Invalid Iceberg assignment partition count");
    }
    let files: Vec<_> = files.collect();
    let mut indices: Vec<_> = (0..files.len()).collect();
    indices.sort_unstable_by_key(|&index| {
        let file = &files[index];
        (
            Reverse(file.length()),
            file.data_file_path(),
            file.start(),
            index,
        )
    });
    // Prefer fewer files, then task index, when byte loads tie.
    let mut loads: BinaryHeap<_> = (0..task_count)
        .map(|task| Reverse((0_u128, 0_usize, task)))
        .collect();
    let mut groups = vec![vec![Vec::new(); partitions_per_task]; task_count];
    for index in indices {
        let mut least_loaded = loads.peek_mut().expect("validated nonzero task count");
        let Reverse((bytes, count, task)) = &mut *least_loaded;
        groups[*task][*count % partitions_per_task].push(index);
        *bytes += u128::from(files[index].length());
        *count += 1;
    }
    Ok(groups)
}
