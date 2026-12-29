use crate::protocol::LocalWorkerContext;
use crate::worker::WorkerSessionBuilder;
use crate::{DefaultSessionBuilder, TaskData, TaskKey};
use dashmap::DashMap;
use datafusion::execution::runtime_env::RuntimeEnv;
use std::borrow::Cow;
use std::sync::Arc;
#[cfg(feature = "integration")]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use url::Url;

pub(crate) struct TaskEntry {
    pub(crate) data: TaskData,
    read_started: AtomicBool,
}

impl TaskEntry {
    pub(crate) fn new(data: TaskData) -> Self {
        Self {
            data,
            read_started: AtomicBool::new(false),
        }
    }

    pub(crate) fn mark_read_started(&self) {
        self.read_started.store(true, Ordering::Release);
    }

    pub(crate) fn is_read_started(&self) -> bool {
        self.read_started.load(Ordering::Acquire)
    }
}

pub(crate) type TaskDataEntries = DashMap<TaskKey, TaskEntry>;

#[derive(Clone)]
pub struct Worker {
    pub(super) runtime: Arc<RuntimeEnv>,
    /// Active task state keyed by [TaskKey]. Entries are inserted once coordinator-channel setup
    /// succeeds and removed when that coordinator channel terminates.
    pub(crate) task_data_entries: Arc<TaskDataEntries>,
    pub(super) session_builder: Arc<dyn WorkerSessionBuilder + Send + Sync>,
    pub(crate) max_message_size: Option<usize>,
    pub(super) version: Cow<'static, str>,
    #[cfg(feature = "integration")]
    pub(super) coordinator_channels_running: Arc<AtomicUsize>,
}

impl Default for Worker {
    fn default() -> Self {
        Self {
            runtime: Arc::new(RuntimeEnv::default()),
            task_data_entries: Arc::new(DashMap::new()),
            session_builder: Arc::new(DefaultSessionBuilder),
            max_message_size: Some(usize::MAX),
            version: Cow::Borrowed(""),
            #[cfg(feature = "integration")]
            coordinator_channels_running: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl Worker {
    /// Builds a [Worker] with a custom [WorkerSessionBuilder]. Use this
    /// method whenever you need to add custom stuff to the `SessionContext` that executes the query.
    pub fn from_session_builder(
        session_builder: impl WorkerSessionBuilder + Send + Sync + 'static,
    ) -> Self {
        Self {
            session_builder: Arc::new(session_builder),
            ..Default::default()
        }
    }

    /// Sets a [RuntimeEnv] to be used in all the queries this [Worker] will handle during
    /// its lifetime.
    pub fn with_runtime_env(mut self, runtime_env: Arc<RuntimeEnv>) -> Self {
        self.runtime = runtime_env;
        self
    }

    /// Set the maximum message size for FlightData chunks.
    ///
    /// Defaults to `usize::MAX` to minimize chunking overhead for internal communication.
    /// See [`FlightDataEncoderBuilder::with_max_flight_data_size`] for details.
    ///
    /// If you change this to a lower value, ensure you configure the server's
    /// max_encoding_message_size and max_decoding_message_size to at least 2x this value
    /// to allow for overhead. For most use cases, the default of `usize::MAX` is appropriate.
    ///
    /// [`FlightDataEncoderBuilder::with_max_flight_data_size`]: https://arrow.apache.org/rust/arrow_flight/encode/struct.FlightDataEncoderBuilder.html#structfield.max_flight_data_size
    pub fn with_max_message_size(mut self, size: usize) -> Self {
        self.max_message_size = Some(size);
        self
    }

    /// Sets a version string reported by the `GetWorkerInfo` gRPC endpoint.
    pub fn with_version(mut self, version: impl Into<Cow<'static, str>>) -> Self {
        self.version = version.into();
        self
    }

    /// Returns the version set by [Self::with_version].
    pub fn version(&self) -> &str {
        &self.version
    }

    /// Builds a [LocalWorkerContext] suitable to be injecting into a coordinating [SessionContext].
    /// Having a [LocalWorkerContext] present in the coordinating [SessionContext] is not strictly
    /// necessary, but it allows the planner to better colocate small stages near it, avoiding
    /// unnecessary network hops.
    pub fn to_local_worker_context(&self, self_url: Url) -> LocalWorkerContext {
        LocalWorkerContext {
            local_worker: self.clone(),
            self_url,
        }
    }

    /// Returns the number of active task entries currently held by this worker.
    #[cfg(any(test, feature = "integration"))]
    pub async fn tasks_running(&self) -> usize {
        self.task_data_entries.len()
    }

    /// Returns the number of live worker-to-coordinator streams.
    #[cfg(feature = "integration")]
    pub fn coordinator_channels_running(&self) -> usize {
        self.coordinator_channels_running.load(Ordering::SeqCst)
    }
}
