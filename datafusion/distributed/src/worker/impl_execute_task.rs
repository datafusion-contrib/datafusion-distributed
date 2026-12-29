use crate::ExecuteTaskRequest;
use crate::common::catch_panic_stream;
use crate::worker::worker_service::Worker;
use datafusion::common::{Result, exec_datafusion_err, exec_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use std::sync::Arc;

/// Builds several per-partition streams by retrieving the appropriate entry from [TaskDataEntries]
/// based on the task key extracted from [ExecuteTaskRequest].
///
/// This method does not start polling any stream; it just instantiates them.
impl Worker {
    pub async fn execute_task(
        &self,
        request: ExecuteTaskRequest,
    ) -> Result<(Vec<SendableRecordBatchStream>, Arc<TaskContext>)> {
        let task_data = self
            .task_data_entries
            .get(&request.task_key)
            .map(|entry| {
                entry.mark_read_started();
                entry.data.clone()
            })
            .ok_or_else(|| {
                exec_datafusion_err!(
                    "Worker::execute_task called for unknown or closed task {:?}",
                    request.task_key
                )
            })?;
        task_data.task_data_metrics.mark_execution_started_once();

        let plan = task_data.plan(request.producer_head)?;
        let outcome_tracker = task_data.outcome_tracker;
        let task_ctx = task_data.task_ctx;
        let partition_count = plan.properties().partitioning.partition_count();
        let plan_name = plan.name();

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
            let stream = outcome_tracker.track(catch_panic_stream(
                plan.execute(partition, Arc::clone(&task_ctx))?,
            ));
            let stream_schema = plan.schema();

            streams.push(Box::pin(RecordBatchStreamAdapter::new(stream_schema, stream)) as _);
        }
        Ok((streams, task_ctx))
    }
}
