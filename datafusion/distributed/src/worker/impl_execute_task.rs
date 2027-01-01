use crate::ExecuteTaskRequest;
#[cfg(feature = "grpc")]
use crate::ProducerHead;
use crate::common::catch_panic_stream;
use crate::worker::worker_service::Worker;
use datafusion::arrow::array::RecordBatch;
use datafusion::common::exec_datafusion_err;
use datafusion::common::{Result, exec_err};
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::{FutureExt, Stream, StreamExt};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::runtime::Handle;

const WAIT_PLAN_TIMEOUT_SECS: u64 = 10;

/// Builds several per-partition streams by retrieving the appropriate entry from [TaskDataEntries]
/// based on the task key extracted from [ExecuteTaskRequest].
///
/// This method is async mainly for the key retrieval operation from [TaskDataEntries], but it does
/// not start polling any stream, it just instantiates them.
impl Worker {
    pub async fn execute_task(
        &self,
        request: ExecuteTaskRequest,
    ) -> Result<(Vec<SendableRecordBatchStream>, Arc<TaskContext>)> {
        let entry = self
            .task_data_entries
            .get_with(request.task_key, async { Default::default() })
            .await;

        // Other request is responsible for writing the plan that belongs to this TaskKey, so
        // we'll resolve immediately if it was already there, or wait until it's ready.
        let task_data = entry
            .read(Duration::from_secs(WAIT_PLAN_TIMEOUT_SECS))
            .await
            .map_err(|e| exec_datafusion_err!("Worker::execute_task timed-out while waiting for the plan to be set by the coordinator. ({e})"))?
            .map_err(DataFusionError::Shared)?;
        task_data.task_data_metrics.mark_execution_started_once();

        let plan = task_data.plan(request.producer_head)?;
        let outcome_tracker = task_data.outcome_tracker;
        let task_ctx = task_data.task_ctx;
        let partition_count = plan.properties().partitioning.partition_count();
        let plan_name = plan.name();
        let is_repartition = plan.is::<RepartitionExec>();

        // Execute all the requested partitions at once, and collect all the streams so that they
        // can be merged into a single one at the end of this function.
        let n_streams = request.target_partition_end - request.target_partition_start;
        let mut streams = Vec::with_capacity(n_streams);
        for partition in request.target_partition_start..request.target_partition_end {
            if partition >= partition_count {
                return exec_err!(
                    "partition {partition} not available. The head plan {plan_name} of the stage just has {partition_count} partitions"
                );
            }

            // Catch panics inside the tracker so that they are recorded as the task's failure,
            // and so that a panic fails the query with an error whichever caller polls the stream.
            let stream = ReleaseIfUnpolled {
                inner: plan.execute(partition, Arc::clone(&task_ctx))?,
                release: is_repartition,
            };
            let stream = outcome_tracker.track(catch_panic_stream(stream));
            let stream_schema = plan.schema();

            streams.push(Box::pin(RecordBatchStreamAdapter::new(stream_schema, stream)) as _);
        }
        Ok((streams, task_ctx))
    }

    /// Frees what a task buffers for partitions nobody will read. Unlike [Self::execute_task],
    /// this never creates a task entry, so a call arriving after the task closed is a no-op.
    #[cfg(feature = "grpc")]
    pub(crate) async fn release_partitions(&self, request: ExecuteTaskRequest) -> Result<()> {
        if matches!(request.producer_head, ProducerHead::None) {
            return Ok(());
        }
        let Some(entry) = self.task_data_entries.get(&request.task_key).await else {
            return Ok(());
        };
        let Some(Ok(task_data)) = entry.read_now() else {
            return Ok(());
        };
        let plan = task_data.plan(request.producer_head)?;
        let is_repartition = plan.is::<RepartitionExec>();
        let end = request
            .target_partition_end
            .min(plan.properties().partitioning.partition_count());
        for partition in request.target_partition_start..end {
            drop(ReleaseIfUnpolled {
                inner: plan.execute(partition, Arc::clone(&task_data.task_ctx))?,
                release: is_repartition,
            });
        }
        Ok(())
    }
}

/// [RepartitionExec] claims a partition's channel on the first poll and buffers output for it
/// until then. If the stream is dropped unpolled, one poll claims the channel and closes it.
struct ReleaseIfUnpolled {
    inner: SendableRecordBatchStream,
    release: bool,
}

impl Stream for ReleaseIfUnpolled {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.release = false;
        self.inner.poll_next_unpin(cx)
    }
}

impl Drop for ReleaseIfUnpolled {
    fn drop(&mut self) {
        // The poll may spawn tasks, and panics if the partition was already claimed.
        if self.release && Handle::try_current().is_ok() {
            let _ = catch_unwind(AssertUnwindSafe(|| self.inner.next().now_or_never()));
        }
    }
}
