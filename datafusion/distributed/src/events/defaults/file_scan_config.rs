use crate::events::{
    DesiredTaskCountEvent, DesiredTaskCountEventResponse, ScaleUpLeafNodeEvent,
    ScaleUpLeafNodeEventResponse,
};
use crate::execution_plans::DistributedLeafExec;
use crate::{DistributedConfig, ok_or_some_err};
use datafusion::catalog::memory::DataSourceExec;
use datafusion::common::plan_err;
#[cfg(any(feature = "parquet", test))]
use datafusion::datasource::listing::PartitionedFile;
#[cfg(feature = "parquet")]
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::datasource::physical_plan::{
    FileGroup, FileGroupPartitioner, FileScanConfig, FileSource,
};
use datafusion::datasource::source::DataSource;
use datafusion::error::Result;
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::ExecutionPlanProperties;
#[cfg(any(feature = "parquet", test))]
use std::cmp::Reverse;
#[cfg(any(feature = "parquet", test))]
use std::collections::BinaryHeap;
use std::sync::Arc;

// Bound the extra O(N log N) planning pass and its reference vector.
#[cfg(any(feature = "parquet", test))]
const MAX_FILE_COUNT_REBALANCE_SOURCE_FILES: usize = 65_536;
// Avoid extra planning work for small absolute differences in open counts.
#[cfg(any(feature = "parquet", test))]
const MIN_FILE_COUNT_SKEW: usize = 32;

pub(crate) fn file_scan_config_desired_task_count(
    ev: DesiredTaskCountEvent,
) -> Option<Result<DesiredTaskCountEventResponse>> {
    let cfg = ev.session_config;
    let dse: &DataSourceExec = ev.plan.downcast_ref()?;
    let file_scan: &FileScanConfig = dse.data_source().downcast_ref()?;

    let d_cfg = DistributedConfig::from_session_config(cfg).ok()?;

    let mut total_bytes = 0;
    for file_group in &file_scan.file_groups {
        for file in file_group.files() {
            total_bytes += file.effective_size() as usize
        }
    }

    let bytes_per_partition = d_cfg.file_scan_config_bytes_per_partition.max(1) as f64;
    let target_partitions = cfg.target_partitions().max(1) as f64;
    let task_count = total_bytes as f64 / bytes_per_partition / target_partitions;

    Some(Ok(DesiredTaskCountEventResponse::soft(task_count)))
}

pub(crate) fn file_scan_config_scale_up_leaf_node(
    ev: ScaleUpLeafNodeEvent,
) -> Option<Result<ScaleUpLeafNodeEventResponse>> {
    let dse = ev.plan.downcast_ref::<DataSourceExec>()?;
    let file_scan = dse.data_source().downcast_ref::<FileScanConfig>()?;

    let partition_count = ev.plan.output_partitioning().partition_count();

    let is_sorted = file_scan.eq_properties().output_ordering().is_some();
    let is_pre_partitioned = !matches!(
        file_scan.output_partitioning(),
        Partitioning::UnknownPartitioning(_) | Partitioning::RoundRobinBatch(_)
    );
    let supports_byte_range_partitioning = !file_scan.file_compression_type.is_compressed()
        && file_scan.file_source.supports_repartitioning();
    let supports_repartitioning = supports_byte_range_partitioning && !is_pre_partitioned;

    let mut file_scan_template = file_scan.clone();
    file_scan_template.file_groups.clear();
    if !is_sorted {
        // The original scan may declare per-file ordering that cannot be guaranteed
        // across every file group, so its output exposes no ordering.
        //
        // After repartitioning, some scans may regain that ordering because
        // their new groups happen to be ordered, but we need all scans to maintain
        // the same ordering, so we clear it here.
        file_scan_template.output_ordering.clear();
    }
    let mut file_scans = vec![file_scan_template; ev.task_count];

    match (is_sorted, supports_repartitioning) {
        // does not support repartitioning
        (_, false) => {
            let all_partitioned_files = file_scan
                .file_groups
                .iter()
                .flat_map(|file_group| file_group.iter().cloned())
                .collect::<Vec<_>>();
            let rebalanced =
                rebalance_round_robin(all_partitioned_files, partition_count * ev.task_count)
                    .into_iter()
                    .map(FileGroup::new)
                    .collect::<Vec<_>>();
            for (i, file_group) in rebalanced.into_iter().enumerate() {
                file_scans[i % ev.task_count].file_groups.push(file_group);
            }
        }
        // sorted and supports repartitioning
        (true, true) => {
            // Preserve each input group's order while splitting its files and byte ranges
            // across every task. Each task receives one fragment of every original group.
            for file_group in &file_scan.file_groups {
                let mut group_config = file_scan.clone();
                group_config.file_groups = vec![file_group.clone()];
                // The source decides whether byte-range splitting is supported (e.g.
                // CSV with embedded newlines must remain intact). With one input group,
                // the default splitter keeps the sequence of files and ranges intact.
                let repartitioned = ok_or_some_err!(file_scan.file_source.repartitioned(
                    ev.task_count,
                    0,
                    None,
                    &group_config,
                ));
                let mut fragments = repartitioned
                    .map(|config| config.file_groups)
                    .unwrap_or_else(|| vec![file_group.clone()]);
                if fragments.len() > ev.task_count {
                    return Some(plan_err!(
                        "File source returned {} groups for {} requested partitions",
                        fragments.len(),
                        ev.task_count
                    ));
                }
                fragments.resize(ev.task_count, FileGroup::default());
                for (file_scan, fragment) in file_scans.iter_mut().zip(fragments) {
                    file_scan.file_groups.push(fragment);
                }
            }
        }
        // not sorted and supports repartitioning
        (false, true) => {
            // The source may refuse byte splitting, e.g. CSV with embedded newlines.
            let rebalanced = FileGroupPartitioner::new()
                .with_target_partitions(partition_count * ev.task_count)
                .with_repartition_file_min_size(0)
                .repartition_file_groups(&file_scan.file_groups)
                // Byte-balanced partitions can still leave one sequential scan with
                // hundreds more file opens than its peers.
                .map(|byte_balanced| {
                    rebalance_file_count_if_supported(
                        file_scan.file_source.as_ref(),
                        &file_scan.file_groups,
                        byte_balanced,
                    )
                })
                .unwrap_or_else(|| file_scan.file_groups.clone());

            for (i, file_group) in rebalanced.into_iter().enumerate() {
                file_scans[i % ev.task_count].file_groups.push(file_group);
            }
        }
    }

    let distributed_leaf_result = DistributedLeafExec::try_new(
        Arc::clone(ev.plan),
        file_scans
            .into_iter()
            .map(|file_scan| DataSourceExec::from_data_source(file_scan) as _),
    );
    let distributed_leaf = ok_or_some_err!(distributed_leaf_result);

    Some(Ok(ScaleUpLeafNodeEventResponse::new(Arc::new(
        distributed_leaf,
    ))))
}

fn rebalance_round_robin<T>(items: Vec<T>, target_groups: usize) -> Vec<Vec<T>> {
    let mut groups = (0..target_groups)
        .map(|_| Vec::new())
        .collect::<Vec<Vec<T>>>();
    for (idx, item) in items.into_iter().enumerate() {
        groups[idx % target_groups].push(item);
    }
    groups
}

fn rebalance_file_count_if_supported(
    file_source: &dyn FileSource,
    source_groups: &[FileGroup],
    byte_balanced: Vec<FileGroup>,
) -> Vec<FileGroup> {
    #[cfg(feature = "parquet")]
    if file_source.is::<ParquetSource>() {
        return rebalance_file_count(source_groups, byte_balanced);
    }
    #[cfg(not(feature = "parquet"))]
    let _ = (file_source, source_groups);
    byte_balanced
}

#[cfg(any(feature = "parquet", test))]
fn rebalance_file_count(
    source_groups: &[FileGroup],
    byte_balanced: Vec<FileGroup>,
) -> Vec<FileGroup> {
    let max_bytes = byte_balanced
        .iter()
        .map(file_group_bytes)
        .max()
        .unwrap_or(0);
    let current_total_files = byte_balanced.iter().map(FileGroup::len).sum::<usize>();
    let current_max_files = byte_balanced.iter().map(FileGroup::len).max().unwrap_or(0);
    let minimum_max_files = current_total_files.div_ceil(byte_balanced.len().max(1));
    if byte_balanced.len() < 2 || max_bytes == 0 {
        return byte_balanced;
    }

    let source_file_count = source_groups
        .iter()
        .flat_map(FileGroup::iter)
        .filter(|file| file.effective_size() > 0)
        .count();
    if source_file_count > MAX_FILE_COUNT_REBALANCE_SOURCE_FILES
        || current_max_files < minimum_max_files.saturating_mul(2)
        || current_max_files.saturating_sub(minimum_max_files) < MIN_FILE_COUNT_SKEW
    {
        return byte_balanced;
    }

    // Spread small-file work first, then use splittable large files to fill the
    // remaining capacity. This keeps the upstream maximum-byte bound intact.
    let mut source_files = source_groups
        .iter()
        .flat_map(FileGroup::iter)
        // Match FileGroupPartitioner, which emits no range for a zero-sized
        // entry when the rest of the scan has bytes to repartition.
        .filter(|file| file.effective_size() > 0)
        .enumerate()
        .collect::<Vec<_>>();
    source_files.sort_unstable_by(|(a_ordinal, a), (b_ordinal, b)| {
        a.effective_size()
            .cmp(&b.effective_size())
            .then_with(|| a.path().cmp(b.path()))
            .then_with(|| a.range().cmp(&b.range()))
            .then_with(|| a_ordinal.cmp(b_ordinal))
    });

    let mut candidate = (0..byte_balanced.len())
        .map(|_| (Vec::<PartitionedFile>::new(), 0_u64))
        .collect::<Vec<_>>();
    let mut destinations = (0..candidate.len())
        .map(|idx| Reverse((0_usize, 0_u64, idx)))
        .collect::<BinaryHeap<_>>();
    for (_, source_file) in source_files {
        let (mut range_start, range_end) = source_file.range();
        while range_start < range_end {
            let remaining = range_end - range_start;
            let Some(Reverse((_, _, destination))) = destinations.pop() else {
                return byte_balanced;
            };

            let (assigned_files, assigned_bytes) = &mut candidate[destination];
            let range_size = remaining.min(max_bytes - *assigned_bytes);
            let fragment_end = range_start + range_size;
            assigned_files.push(
                source_file
                    .clone()
                    .with_range(range_start as i64, fragment_end as i64),
            );
            *assigned_bytes += range_size;
            range_start = fragment_end;
            if *assigned_bytes < max_bytes {
                destinations.push(Reverse((
                    assigned_files.len(),
                    *assigned_bytes,
                    destination,
                )));
            }
        }
    }

    let candidate = candidate
        .into_iter()
        .map(|(files, _)| FileGroup::new(files))
        .collect::<Vec<_>>();
    // A split permanently fills one destination, so at most P - 1 extra
    // ranges can be introduced before all input bytes are assigned. Keep this
    // as a release-mode fallback in case that invariant changes.
    let candidate_total_files = candidate.iter().map(FileGroup::len).sum::<usize>();
    let max_candidate_files = source_file_count.saturating_add(candidate.len().saturating_sub(1));
    if candidate_total_files > max_candidate_files {
        return byte_balanced;
    }
    let candidate_max_files = candidate.iter().map(FileGroup::len).max().unwrap_or(0);
    let candidate_max_bytes = candidate.iter().map(file_group_bytes).max().unwrap_or(0);
    if candidate_max_files < current_max_files && candidate_max_bytes <= max_bytes {
        candidate
    } else {
        byte_balanced
    }
}

#[cfg(any(feature = "parquet", test))]
fn file_group_bytes(group: &FileGroup) -> u64 {
    group.iter().map(PartitionedFile::effective_size).sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DistributedExt;
    use crate::events::DesiredTaskCountHandlers;
    use crate::test_utils::parquet::register_parquet_tables;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::{ScalarValue, Statistics, TableReference};
    use datafusion::datasource::physical_plan::CsvSource;
    use datafusion::error::DataFusionError;
    use datafusion::physical_expr::{PhysicalExpr, expressions::Column};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::collections::BTreeMap;

    #[derive(Debug, PartialEq)]
    struct TestFileExtension(u64);

    #[tokio::test]
    async fn test_first_desired_task_count_handler_wins() -> Result<(), DataFusionError> {
        let cfg = SessionConfig::new()
            .with_distributed_desired_task_count_handler(desired_ten)
            .with_distributed_desired_task_count_handler(desired_twenty);

        let plan = make_data_source_exec().await?;
        let response = DesiredTaskCountHandlers::handle(DesiredTaskCountEvent {
            plan: &plan,
            session_config: &cfg,
        })
        .await
        .expect("a handler should respond")?;
        assert_eq!(response.task_count.as_usize(), 10);
        Ok(())
    }

    #[tokio::test]
    async fn test_desired_task_count_handlers_continue_until_some() -> Result<(), DataFusionError> {
        let cfg = SessionConfig::new()
            .with_distributed_desired_task_count_handler(no_desired_task_count)
            .with_distributed_desired_task_count_handler(desired_thirty);

        let plan = make_data_source_exec().await?;
        let response = DesiredTaskCountHandlers::handle(DesiredTaskCountEvent {
            plan: &plan,
            session_config: &cfg,
        })
        .await
        .expect("a handler should respond")?;
        assert_eq!(response.task_count.as_usize(), 30);
        Ok(())
    }

    #[tokio::test]
    async fn test_file_scan_config_desired_task_count_handler() -> Result<(), DataFusionError> {
        let plan = make_data_source_exec().await?;
        let bytes_per_partition = total_scan_bytes(&plan).div_ceil(3);
        let mut cfg = SessionConfig::new();
        cfg.options_mut().execution.target_partitions = 1;
        cfg.set_distributed_option_extension(DistributedConfig::default());
        cfg.set_distributed_file_scan_config_bytes_per_partition(bytes_per_partition)?;

        let response = file_scan_config_desired_task_count(DesiredTaskCountEvent {
            plan: &plan,
            session_config: &cfg,
        })
        .expect("a file scan should be recognized")?;
        assert_eq!(response.task_count.as_usize(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn test_prepartitioned_scan_keeps_whole_files() -> Result<(), DataFusionError> {
        let plan = make_data_source_exec().await?;
        let mut file_scan = as_file_scan(&plan).clone();
        let source_groups = file_scan.file_groups.clone();
        let expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new("MinTemp", 0));
        file_scan.output_partitioning =
            Some(Partitioning::Hash(vec![expr], file_scan.file_groups.len()));
        let plan = DataSourceExec::from_data_source(file_scan) as Arc<dyn ExecutionPlan>;
        let cfg = SessionConfig::new();

        let response = file_scan_config_scale_up_leaf_node(ScaleUpLeafNodeEvent {
            plan: &plan,
            task_count: 2,
            session_config: &cfg,
        })
        .unwrap()?;
        let leaf = response.plan.downcast_ref::<DistributedLeafExec>().unwrap();
        let groups = leaf
            .variants()
            .iter()
            .flat_map(|variant| as_file_scan(variant).file_groups.clone())
            .collect::<Vec<_>>();

        assert_exact_range_coverage(&source_groups, &groups);
        assert_eq!(
            groups.iter().map(FileGroup::len).sum::<usize>(),
            source_groups.iter().map(FileGroup::len).sum::<usize>()
        );
        Ok(())
    }

    #[test]
    fn test_rebalance_round_robin_fixes_group_boundary_skew() {
        let groups = rebalance_round_robin((0..8).collect(), 5);
        assert_eq!(
            groups.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![2, 2, 2, 1, 1]
        );
    }

    #[test]
    fn test_rebalance_round_robin_pads_with_empty_groups() {
        let groups = rebalance_round_robin(vec![10, 20, 30], 5);
        assert_eq!(
            groups.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![1, 1, 1, 0, 0]
        );
    }

    #[test]
    fn test_rebalance_file_count_bypasses_non_parquet_sources() {
        let schema = Arc::new(Schema::empty());
        let csv_source = CsvSource::new(Arc::clone(&schema));
        let source_groups = [60, 14, 13, 13]
            .into_iter()
            .enumerate()
            .map(|(idx, count)| equal_byte_group(&format!("csv-{idx}"), count, 100))
            .collect::<Vec<_>>();
        let byte_balanced = source_groups.clone();
        let expected = format!("{byte_balanced:?}");
        assert_ne!(
            format!(
                "{:?}",
                rebalance_file_count(&source_groups, byte_balanced.clone())
            ),
            expected
        );
        let unchanged =
            rebalance_file_count_if_supported(&csv_source, &source_groups, byte_balanced);
        assert_eq!(format!("{unchanged:?}"), expected);
    }

    #[test]
    fn test_rebalance_file_count_skips_below_material_skew() {
        // The first case fails the absolute threshold; the second fails 2x.
        assert_file_count_rebalance_unchanged(&[55, 15, 15, 15], 100);
        assert_file_count_rebalance_unchanged(&[150, 50], 200);
    }

    #[test]
    fn test_rebalance_file_count_skips_above_source_cap() {
        let files = vec![
            PartitionedFile::new("repeated.parquet", 1);
            MAX_FILE_COUNT_REBALANCE_SOURCE_FILES + 1
        ];
        let source_groups = vec![FileGroup::new(files.clone())];
        let byte_balanced = vec![
            FileGroup::new(files),
            FileGroup::default(),
            FileGroup::default(),
        ];

        let unchanged = rebalance_file_count(&source_groups, byte_balanced);
        assert_eq!(
            group_file_counts(&unchanged),
            vec![MAX_FILE_COUNT_REBALANCE_SOURCE_FILES + 1, 0, 0]
        );
    }

    #[test]
    fn test_rebalance_file_count_keeps_byte_balance() {
        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let mut large = PartitionedFile::new("large.parquet", 800)
            .with_partition_values(vec![ScalarValue::Utf8(Some("partition-a".to_string()))])
            .with_statistics(Arc::new(Statistics::new_unknown(arrow_schema.as_ref())))
            .with_extension(TestFileExtension(42))
            .with_metadata_size_hint(123)
            .with_table_reference(Some(TableReference::bare("weather")))
            .with_arrow_schema(Arc::clone(&arrow_schema));
        large.object_meta.e_tag = Some("large-etag".to_string());
        large.object_meta.version = Some("large-version".to_string());
        let expected = large.clone();

        let mut files = vec![large];
        files.extend((0..560).map(|idx| PartitionedFile::new(format!("small-{idx}.parquet"), 1)));
        let source_groups = vec![FileGroup::new(files)];
        let byte_balanced = byte_partition(&source_groups, 8);

        assert_eq!(
            group_file_counts(&byte_balanced),
            vec![1, 1, 1, 1, 51, 170, 170, 170]
        );
        assert_eq!(group_byte_counts(&byte_balanced), vec![170; 8]);

        let rebalanced = rebalance_file_count(&source_groups, byte_balanced);
        assert_eq!(group_file_counts(&rebalanced), vec![71; 8]);
        assert_eq!(group_byte_counts(&rebalanced), vec![170; 8]);
        assert_exact_range_coverage(&source_groups, &rebalanced);

        let large_fragments = rebalanced
            .iter()
            .flat_map(FileGroup::iter)
            .filter(|file| file.path().to_string() == "large.parquet")
            .collect::<Vec<_>>();
        assert!(large_fragments.len() > 1);
        for fragment in large_fragments {
            assert_eq!(fragment.object_meta, expected.object_meta);
            assert_eq!(fragment.partition_values, expected.partition_values);
            assert!(Arc::ptr_eq(
                fragment.statistics.as_ref().unwrap(),
                expected.statistics.as_ref().unwrap()
            ));
            assert!(Arc::ptr_eq(
                &fragment.extensions.get_arc::<TestFileExtension>().unwrap(),
                &expected.extensions.get_arc::<TestFileExtension>().unwrap()
            ));
            assert_eq!(fragment.metadata_size_hint, expected.metadata_size_hint);
            assert_eq!(fragment.table_reference, expected.table_reference);
            assert!(Arc::ptr_eq(
                fragment.arrow_schema.as_ref().unwrap(),
                expected.arrow_schema.as_ref().unwrap()
            ));
        }
    }

    #[test]
    fn test_rebalance_file_count_properties() {
        let balanced_source = vec![FileGroup::new(
            (0..4)
                .map(|idx| PartitionedFile::new(format!("balanced-{idx}.parquet"), 100))
                .collect(),
        )];
        let balanced = byte_partition(&balanced_source, 2);
        let unchanged = rebalance_file_count(&balanced_source, balanced.clone());
        assert_eq!(format!("{unchanged:?}"), format!("{balanced:?}"));

        // A range as large as the upstream byte cap can still be split after
        // small files are spread, without pushing either group over the cap.
        let mut cap_source = vec![PartitionedFile::new("cap.parquet", 100)];
        cap_source.extend(
            (0..100).map(|idx| PartitionedFile::new(format!("cap-small-{idx}.parquet"), 1)),
        );
        let cap_source = vec![FileGroup::new(cap_source)];
        let cap_baseline = byte_partition(&cap_source, 2);
        assert_eq!(group_byte_counts(&cap_baseline), vec![100; 2]);
        let cap_rebalanced = rebalance_file_count(&cap_source, cap_baseline);
        assert_eq!(group_byte_counts(&cap_rebalanced), vec![100; 2]);
        assert_exact_range_coverage(&cap_source, &cap_rebalanced);

        for seed in 1_u64..=64 {
            let target_groups = 2 + seed as usize % 8;
            let mut files = vec![
                PartitionedFile::new_with_range(
                    "large-a.parquet".to_string(),
                    1_200 + seed * 19,
                    11,
                    (1_011 + seed * 17) as i64,
                ),
                PartitionedFile::new_with_range(
                    "large-b.parquet".to_string(),
                    400 + seed * 11,
                    7,
                    (307 + seed * 9) as i64,
                ),
                PartitionedFile::new("zero.parquet", 0),
            ];
            files.extend((0..20 + seed as usize * 3).map(|idx| {
                PartitionedFile::new(format!("small-{idx:03}.parquet"), 1 + (idx % 5) as u64)
            }));
            let source_groups = vec![FileGroup::new(files)];
            let byte_balanced = byte_partition(&source_groups, target_groups);
            let byte_cap = group_byte_counts(&byte_balanced).into_iter().max().unwrap();
            let baseline_max_files = group_file_counts(&byte_balanced).into_iter().max().unwrap();

            let rebalanced = rebalance_file_count(&source_groups, byte_balanced.clone());
            let repeated = rebalance_file_count(&source_groups, byte_balanced.clone());
            assert_eq!(format!("{rebalanced:?}"), format!("{repeated:?}"));
            assert_exact_range_coverage(&source_groups, &rebalanced);
            assert!(
                group_byte_counts(&rebalanced)
                    .into_iter()
                    .all(|v| v <= byte_cap)
            );
            assert!(
                rebalanced.iter().map(FileGroup::len).sum::<usize>()
                    <= source_groups[0]
                        .iter()
                        .filter(|file| file.effective_size() > 0)
                        .count()
                        + rebalanced.len().saturating_sub(1)
            );
            if format!("{rebalanced:?}") != format!("{byte_balanced:?}") {
                assert!(
                    group_file_counts(&rebalanced).into_iter().max().unwrap() < baseline_max_files
                );
            }
        }
    }

    fn byte_partition(source_groups: &[FileGroup], target_groups: usize) -> Vec<FileGroup> {
        FileGroupPartitioner::new()
            .with_target_partitions(target_groups)
            .with_repartition_file_min_size(0)
            .repartition_file_groups(source_groups)
            .unwrap()
    }

    fn equal_byte_group(prefix: &str, file_count: usize, total_bytes: u64) -> FileGroup {
        let mut files = (0..file_count - 1)
            .map(|idx| PartitionedFile::new(format!("{prefix}-small-{idx}"), 1))
            .collect::<Vec<_>>();
        files.push(PartitionedFile::new(
            format!("{prefix}-large"),
            total_bytes - file_count as u64 + 1,
        ));
        FileGroup::new(files)
    }

    fn assert_file_count_rebalance_unchanged(file_counts: &[usize], bytes_per_group: u64) {
        let source_groups = file_counts
            .iter()
            .enumerate()
            .map(|(idx, count)| {
                equal_byte_group(&format!("parquet-{idx}"), *count, bytes_per_group)
            })
            .collect::<Vec<_>>();
        let byte_balanced = source_groups.clone();
        let expected = format!("{byte_balanced:?}");
        let unchanged = rebalance_file_count(&source_groups, byte_balanced);
        assert_eq!(format!("{unchanged:?}"), expected);
    }

    fn group_file_counts(groups: &[FileGroup]) -> Vec<usize> {
        groups.iter().map(FileGroup::len).collect()
    }

    fn group_byte_counts(groups: &[FileGroup]) -> Vec<u64> {
        groups.iter().map(file_group_bytes).collect()
    }

    fn assert_exact_range_coverage(source_groups: &[FileGroup], groups: &[FileGroup]) {
        fn coverage(groups: &[FileGroup]) -> BTreeMap<(String, u64), i64> {
            let mut coverage = BTreeMap::new();
            for file in groups
                .iter()
                .flat_map(FileGroup::iter)
                .filter(|file| file.effective_size() > 0)
            {
                let path = file.path().to_string();
                let (start, end) = file.range();
                *coverage.entry((path.clone(), start)).or_default() += 1;
                *coverage.entry((path, end)).or_default() -= 1;
            }
            coverage.retain(|_, count| *count != 0);
            coverage
        }

        assert_eq!(coverage(groups), coverage(source_groups));
    }

    fn total_scan_bytes(plan: &Arc<dyn ExecutionPlan>) -> usize {
        as_file_scan(plan)
            .file_groups
            .iter()
            .flat_map(|file_group| file_group.files())
            .map(|file| file.effective_size() as usize)
            .sum()
    }

    fn as_file_scan(plan: &Arc<dyn ExecutionPlan>) -> &FileScanConfig {
        plan.downcast_ref::<DataSourceExec>()
            .unwrap()
            .data_source()
            .downcast_ref()
            .unwrap()
    }

    async fn make_data_source_exec() -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        let ctx = SessionContext::new();
        register_parquet_tables(&ctx).await?;
        let mut plan = ctx
            .sql("SELECT * FROM weather")
            .await?
            .create_physical_plan()
            .await?;
        while !plan.children().is_empty() {
            plan = Arc::clone(plan.children()[0]);
        }
        Ok(plan)
    }

    fn desired_ten(_: DesiredTaskCountEvent) -> Option<Result<DesiredTaskCountEventResponse>> {
        Some(Ok(DesiredTaskCountEventResponse::soft(10)))
    }

    fn desired_twenty(_: DesiredTaskCountEvent) -> Option<Result<DesiredTaskCountEventResponse>> {
        Some(Ok(DesiredTaskCountEventResponse::soft(20)))
    }

    fn no_desired_task_count(
        _: DesiredTaskCountEvent,
    ) -> Option<Result<DesiredTaskCountEventResponse>> {
        None
    }

    fn desired_thirty(_: DesiredTaskCountEvent) -> Option<Result<DesiredTaskCountEventResponse>> {
        Some(Ok(DesiredTaskCountEventResponse::soft(30)))
    }
}
