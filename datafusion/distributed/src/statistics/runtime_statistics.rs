use crate::common::{element_wise_sum, vec_div, vec_mul};
use crate::{BytesCounterMetric, LoadInfo, MaxGaugeMetric};
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::stats::Precision;
use datafusion::common::{
    ColumnStatistics, Statistics, assert_or_internal_err, exec_err, internal_err,
};
use datafusion::error::{DataFusionError, Result, SharedResult};
use datafusion::physical_expr_common::metrics::ExecutionPlanMetricsSet;
use futures::future::BoxFuture;
use futures::{Stream, StreamExt};
use std::ops::Deref;
use std::sync::Arc;

/// Stage metric with the bytes a stage is estimated to return, from sampling its output.
pub(crate) const ESTIMATED_OUTPUT_BYTES_METRIC: &str = "estimated_output_bytes";

/// Dynamic representation of DataFusion [Statistics] that changes at runtime, as [LoadInfo]
/// samples arrive.
#[derive(Debug)]
pub struct RuntimeStatistics {
    watch_rx: tokio::sync::watch::Receiver<StatsResult>,
    state: State,
}

type StatsResult = Option<SharedResult<Arc<Statistics>>>;

#[derive(Debug)]
enum State {
    /// Placeholder left behind while moving the sender out of [State::NotStarted].
    Taken,
    NotStarted(tokio::sync::watch::Sender<StatsResult>),
    // We do not use SpawnedTask, but we need to retain it or it'll get dropped and canceled.
    #[allow(dead_code)]
    Started(SpawnedTask<()>),
}

impl Default for RuntimeStatistics {
    fn default() -> Self {
        let (tx, rx) = tokio::sync::watch::channel(None);
        Self {
            watch_rx: rx,
            state: State::NotStarted(tx),
        }
    }
}

impl RuntimeStatistics {
    pub(crate) fn resolved(&self) -> BoxFuture<'static, Result<()>> {
        if matches!(self.state, State::NotStarted(_)) {
            return Box::pin(futures::future::ready(Ok(())));
        }
        let mut watch_rx = self.watch_rx.clone();
        Box::pin(async move {
            match watch_rx.wait_for(|v| v.is_some()).await.as_deref() {
                Ok(Some(Ok(_))) => Ok(()),
                Ok(Some(Err(err))) => Err(DataFusionError::Shared(Arc::clone(err))),
                Ok(None) => internal_err!("Watch receiver returned None but .is_some() was called"),
                Err(err) => internal_err!("Watch receiver error waiting for statistics: {err}"),
            }
        })
    }

    /// Returns the [Statistics] gathered at runtime, if any.
    pub fn get(&self) -> Option<Arc<Statistics>> {
        match self.watch_rx.borrow().deref() {
            Some(Ok(stats)) => Some(Arc::clone(stats)),
            _ => None,
        }
    }

    pub(crate) fn start_sampling(
        &mut self,
        mut load_info_stream: impl Stream<Item = LoadInfo> + Send + Unpin + 'static,
        sampling_topology: SamplingTopology,
        estimated_driver_path_leaf_rows: Option<usize>,
        dynamic_bytes_ready_sample_percentage: f64,
        metrics: ExecutionPlanMetricsSet,
    ) -> Result<()> {
        let SamplingTopology {
            n_cols,
            partition_count,
            task_count,
        } = sampling_topology;

        let State::NotStarted(tx) = std::mem::replace(&mut self.state, State::Taken) else {
            return exec_err!("RuntimeStatistics has already started sampling");
        };
        /// If the leaf nodes in the provided `plan` do not provide any row count estimation, there's
        /// no way for us here to estimate the % of completion of the stage during sampling. This is
        /// the default % of completion for those cases.
        const FALLBACK_PCT_COMPLETION: f32 = 0.2;

        fn apply_pct(value: usize, pct: f64) -> usize {
            (value as f64 * pct).round() as usize
        }

        let total_partitions = partition_count * task_count;

        let mut partitions_with_bytes_ready_done = 0;
        let mut partitions_done = 0;
        let mut partitions_reached_eos = 0;
        let mut rows_ready = 0;
        let mut rows_pulled_from_leaves = 0;
        let mut per_col_bytes_ready = vec![0usize; n_cols];

        // Per-column NDV and null fractions of the sampled partitions, weighted by their rows, so
        // that empty partitions (one file spread over many partitions) do not dilute them.
        let mut ndv_pct = vec![0f64; n_cols];
        let mut null_pct = vec![0f64; n_cols];
        let mut sampled_rows = 0usize;

        let fut = async move {
            while let Some(load_info) = load_info_stream.next().await {
                rows_ready += load_info.rows_ready;
                rows_pulled_from_leaves += load_info.rows_pulled_from_leaf;
                per_col_bytes_ready =
                    element_wise_sum(per_col_bytes_ready, &load_info.per_column_bytes_ready)?;
                assert_or_internal_err!(load_info.per_column_ndv_percentage.len() == n_cols);
                assert_or_internal_err!(load_info.per_column_null_percentage.len() == n_cols);
                sampled_rows += load_info.rows_ready;
                let weight = load_info.rows_ready as f64;
                for i in 0..n_cols {
                    ndv_pct[i] += load_info.per_column_ndv_percentage[i] as f64 * weight;
                    null_pct[i] += load_info.per_column_null_percentage[i] as f64 * weight;
                }

                partitions_with_bytes_ready_done +=
                    load_info.per_column_bytes_ready.iter().any(|v| *v > 0) as usize;
                partitions_reached_eos += load_info.reached_eos as usize;
                partitions_done += 1;

                // Short circuit if we collected enough bytes_ready measurements.
                if partitions_with_bytes_ready_done
                    >= apply_pct(total_partitions, dynamic_bytes_ready_sample_percentage).max(1)
                {
                    break;
                }

                // Short circuit if there are no further partitions remaining to sample from.
                if partitions_done == total_partitions {
                    break;
                }
            }

            if partitions_done == 0 {
                return Ok(zero_stats(n_cols));
            }

            // When every partition reported after reaching the end of its input, the samplers hold
            // the stage's whole output, so its rows and bytes are counted rather than estimated.
            let is_exact =
                partitions_done == total_partitions && partitions_reached_eos == total_partitions;
            let counted_or_estimated = |value| match is_exact {
                true => Precision::Exact(value),
                false => Precision::Inexact(value),
            };

            let per_col_bytes_ready = vec_div(
                vec_mul(per_col_bytes_ready, total_partitions),
                partitions_done,
            );
            let rows_ready = rows_ready * total_partitions / partitions_done;
            let rows_pulled_from_leaves =
                rows_pulled_from_leaves * total_partitions / partitions_done;

            let estimated_pct_sampled = if partitions_reached_eos == partitions_done {
                // Every sampled partition's stream reached end-of-stream, so `rows_ready` /
                // `per_col_bytes_ready` are the partitions' final output rather than a partial snapshot —
                // the stage is fully sampled. This is the reliable "done" signal, and it correctly covers
                // legitimately-empty stages (which would otherwise report `rows_pulled_from_leaves == 0` and
                // make the completion fraction 0, blowing up the `ready / fraction` extrapolation below).
                1.0
            } else if let Some(estimated_driver_path_leaf_rows) = estimated_driver_path_leaf_rows
                && rows_pulled_from_leaves > 0
            {
                // The stage is still producing. Estimate how far along it is from the fraction of the
                // driver-path leaf rows consumed so far.
                (rows_pulled_from_leaves as f32 / estimated_driver_path_leaf_rows.max(1) as f32)
                    .min(1.0)
            } else {
                // We can't measure progress (no leaf-row estimate, or nothing pulled from the leaves
                // yet even though we're not at EOS): fall back rather than dividing by ~0.
                FALLBACK_PCT_COMPLETION
            };

            metrics.register(MaxGaugeMetric::new_metric(
                "estimated_pct_sampled",
                (estimated_pct_sampled * 100.) as usize,
            ));

            let total_num_rows = match is_exact {
                // Avoids the float division, which rounds counts above 2^24.
                true => rows_ready,
                false => (rows_ready as f32 / estimated_pct_sampled) as usize,
            };

            if total_num_rows == 0 {
                return Ok(zero_stats(n_cols));
            }

            let per_col_byte_size = vec_mul(per_col_bytes_ready, 1. / estimated_pct_sampled);
            let total_byte_size: usize = per_col_byte_size.iter().sum();

            metrics.register(BytesCounterMetric::new_metric(
                ESTIMATED_OUTPUT_BYTES_METRIC,
                total_byte_size,
            ));

            let sampled_rows = sampled_rows.max(1) as f64;
            let ndv_pct = ndv_pct.into_iter().map(|v| (v / sampled_rows) as f32);
            let null_pct = null_pct.into_iter().map(|v| (v / sampled_rows) as f32);

            let stats = Statistics {
                num_rows: counted_or_estimated(total_num_rows),
                total_byte_size: counted_or_estimated(total_byte_size),
                column_statistics: ndv_pct
                    .into_iter()
                    .zip(null_pct)
                    .zip(per_col_byte_size)
                    .map(|((ndv, null), col_bytes)| ColumnStatistics {
                        null_count: Precision::Inexact((null * total_num_rows as f32) as usize),
                        distinct_count: Precision::Inexact((ndv * total_num_rows as f32) as usize),
                        byte_size: counted_or_estimated(col_bytes),
                        max_value: Precision::Absent,
                        min_value: Precision::Absent,
                        sum_value: Precision::Absent,
                    })
                    .collect(),
            };

            Ok(stats)
        };

        self.state = State::Started(SpawnedTask::spawn(async move {
            let _ = match fut.await {
                Ok(v) => tx.send(Some(Ok(Arc::new(v)))),
                Err(err) => tx.send(Some(Err(Arc::new(err)))),
            };
        }));
        Ok(())
    }
}

pub(crate) struct SamplingTopology {
    /// Number of columns of the sampled [datafusion::physical_plan::ExecutionPlan].
    pub(crate) n_cols: usize,
    /// Number of partitions of the sampled [datafusion::physical_plan::ExecutionPlan]. This is the
    /// number of partitions per task, not the total partitions across all tasks.
    pub(crate) partition_count: usize,
    /// Number of tasks in which the [datafusion::physical_plan::ExecutionPlan] got distributed.
    pub(crate) task_count: usize,
}

fn zero_stats(n_cols: usize) -> Statistics {
    Statistics {
        num_rows: Precision::Exact(0),
        total_byte_size: Precision::Exact(0),
        column_statistics: (0..n_cols)
            .map(|_| ColumnStatistics {
                null_count: Precision::Exact(0),
                max_value: Precision::Absent,
                min_value: Precision::Absent,
                sum_value: Precision::Absent,
                distinct_count: Precision::Exact(0),
                byte_size: Precision::Exact(0),
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stage_read_to_its_end_by_every_partition_is_counted() -> Result<()> {
        // 2 tasks with 2 partitions each, every one of them at the end of its input.
        let reports = vec![
            load_info(0, 10, true),
            load_info(1, 0, true),
            load_info(0, 30, true),
            load_info(1, 20, true),
        ];
        let stats = sample(reports, 1.0).await?;
        assert_eq!(stats.num_rows, Precision::Exact(60));
        assert_eq!(stats.total_byte_size, Precision::Exact(480));
        Ok(())
    }

    #[tokio::test]
    async fn stage_with_a_partition_still_reading_is_estimated() -> Result<()> {
        // The last partition still had input to read when it reported.
        let reports = vec![
            load_info(0, 10, true),
            load_info(1, 0, true),
            load_info(0, 30, true),
            load_info(1, 20, false),
        ];
        let stats = sample(reports, 1.0).await?;
        assert!(matches!(stats.num_rows, Precision::Inexact(_)));
        assert!(matches!(stats.total_byte_size, Precision::Inexact(_)));
        Ok(())
    }

    #[tokio::test]
    async fn stage_reported_by_some_of_its_partitions_is_estimated() -> Result<()> {
        // Every partition is at the end of its input, but estimating only waits for half of them.
        let reports = vec![
            load_info(0, 10, true),
            load_info(1, 10, true),
            load_info(0, 30, true),
            load_info(1, 20, true),
        ];
        let stats = sample(reports, 0.5).await?;
        assert!(matches!(stats.num_rows, Precision::Inexact(_)));
        assert!(matches!(stats.total_byte_size, Precision::Inexact(_)));
        Ok(())
    }

    #[tokio::test]
    async fn ndv_and_null_fractions_are_weighted_by_partition_rows() -> Result<()> {
        // Two non-empty partitions of different sizes and two empty partitions reporting 0.0.
        // Empty partitions must not dilute the per-column NDV and null fractions.
        let reports = vec![
            LoadInfo {
                per_column_ndv_percentage: vec![0.5],
                per_column_null_percentage: vec![0.25],
                ..load_info(0, 80, true)
            },
            LoadInfo {
                per_column_ndv_percentage: vec![1.0],
                per_column_null_percentage: vec![0.0],
                ..load_info(1, 20, true)
            },
            LoadInfo {
                per_column_ndv_percentage: vec![0.0],
                per_column_null_percentage: vec![0.0],
                ..load_info(0, 0, true)
            },
            LoadInfo {
                per_column_ndv_percentage: vec![0.0],
                per_column_null_percentage: vec![0.0],
                ..load_info(1, 0, true)
            },
        ];
        let stats = sample(reports, 1.0).await?;
        assert_eq!(stats.num_rows, Precision::Exact(100));
        assert_eq!(
            stats.column_statistics[0].distinct_count,
            Precision::Inexact(60)
        );
        assert_eq!(
            stats.column_statistics[0].null_count,
            Precision::Inexact(20)
        );
        Ok(())
    }

    /// Estimates the statistics of a stage of 2 tasks with 2 partitions each, from the reports of
    /// its partitions, waiting for `sample_percentage` of them.
    async fn sample(reports: Vec<LoadInfo>, sample_percentage: f64) -> Result<Arc<Statistics>> {
        let mut stats = RuntimeStatistics::default();
        stats.start_sampling(
            futures::stream::iter(reports),
            SamplingTopology {
                n_cols: 1,
                partition_count: 2,
                task_count: 2,
            },
            None,
            sample_percentage,
            ExecutionPlanMetricsSet::new(),
        )?;
        stats.resolved().await?;
        Ok(stats.get().unwrap())
    }

    /// The report of a partition holding `rows` rows of a single 8-byte column.
    fn load_info(partition: usize, rows: usize, reached_eos: bool) -> LoadInfo {
        LoadInfo {
            partition,
            rows_ready: rows,
            per_column_bytes_ready: vec![rows * 8],
            per_column_ndv_percentage: vec![1.0],
            per_column_null_percentage: vec![0.0],
            rows_pulled_from_leaf: rows,
            reached_eos,
        }
    }
}
