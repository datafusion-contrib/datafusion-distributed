use datafusion::common::runtime::{JoinSetTracer, set_join_set_tracer};
use dial9::core::{Encodable, ThreadLocalEncoder, clock_monotonic_ns};
use dial9::format::{InternedString, TraceEvent};
use dial9::{AttachedRuntime, Dial9TokioHandle};
use futures::FutureExt;
use futures::future::BoxFuture;
use std::any::Any;
use std::io;

struct Dial9JoinSetTracer;

static DIAL9_JOIN_SET_TRACER: Dial9JoinSetTracer = Dial9JoinSetTracer;

impl JoinSetTracer for Dial9JoinSetTracer {
    fn trace_future(
        &self,
        fut: BoxFuture<'static, Box<dyn Any + Send>>,
    ) -> BoxFuture<'static, Box<dyn Any + Send>> {
        // DataFusion spawns the returned future after this returns, outside `spawn_with`'s
        // instrumented-spawn guard: wakes are traced, but the spawn is recorded as uninstrumented.
        // dial9 has no public wrap-only API to avoid this.
        Dial9TokioHandle::current().spawn_with(fut, |traced| traced.boxed())
    }

    fn trace_block(
        &self,
        f: Box<dyn FnOnce() -> Box<dyn Any + Send> + Send>,
    ) -> Box<dyn FnOnce() -> Box<dyn Any + Send> + Send> {
        f
    }
}

/// Builds the dial9 recorder and Tokio runtime from `DIAL9_*` environment variables,
/// installs the process-global handle so non-Tokio threads can also emit events, and
/// registers a DataFusion [`JoinSetTracer`] when telemetry is enabled so every
/// `SpawnedTask` and `JoinSet` task across DataFusion gets wake and task-dump tracking.
pub fn recorder_from_env() -> io::Result<AttachedRuntime> {
    let (recorder, runtime) = dial9::recorder_from_env()?;
    let _ = recorder.install_global_handle();
    if recorder.handle().is_enabled() {
        let _ = set_join_set_tracer(&DIAL9_JOIN_SET_TRACER);
    }
    Ok((recorder, runtime))
}

#[derive(TraceEvent)]
struct QueryIterationStart {
    #[traceevent(timestamp)]
    timestamp_ns: u64,
    query_id: InternedString,
    iteration: u32,
}

struct QueryIterationStartEvent<'a> {
    timestamp_ns: u64,
    query_id: &'a str,
    iteration: u32,
}

impl Encodable for QueryIterationStartEvent<'_> {
    fn encode(&self, enc: &mut ThreadLocalEncoder<'_>) {
        let query_id = enc.intern_string(self.query_id);
        enc.encode(&QueryIterationStart {
            timestamp_ns: self.timestamp_ns,
            query_id,
            iteration: self.iteration,
        });
    }
}

#[derive(TraceEvent)]
struct QueryPlanCompleted {
    #[traceevent(timestamp)]
    timestamp_ns: u64,
    query_id: InternedString,
    iteration: u32,
    #[traceevent(unit = "us", kind = "gauge")]
    plan_us: u64,
    n_tasks: u64,
}

struct QueryPlanCompletedEvent<'a> {
    timestamp_ns: u64,
    query_id: &'a str,
    iteration: u32,
    plan_us: u64,
    n_tasks: u64,
}

impl Encodable for QueryPlanCompletedEvent<'_> {
    fn encode(&self, enc: &mut ThreadLocalEncoder<'_>) {
        let query_id = enc.intern_string(self.query_id);
        enc.encode(&QueryPlanCompleted {
            timestamp_ns: self.timestamp_ns,
            query_id,
            iteration: self.iteration,
            plan_us: self.plan_us,
            n_tasks: self.n_tasks,
        });
    }
}

#[derive(TraceEvent)]
struct QueryIterationCompleted {
    #[traceevent(timestamp)]
    timestamp_ns: u64,
    query_id: InternedString,
    iteration: u32,
    #[traceevent(unit = "us", kind = "gauge")]
    elapsed_us: u64,
    row_count: u64,
    n_tasks: u64,
    error: Option<String>,
}

struct QueryIterationCompletedEvent<'a> {
    timestamp_ns: u64,
    query_id: &'a str,
    iteration: u32,
    elapsed_us: u64,
    row_count: u64,
    n_tasks: u64,
    error: Option<String>,
}

impl Encodable for QueryIterationCompletedEvent<'_> {
    fn encode(&self, enc: &mut ThreadLocalEncoder<'_>) {
        let query_id = enc.intern_string(self.query_id);
        enc.encode(&QueryIterationCompleted {
            timestamp_ns: self.timestamp_ns,
            query_id,
            iteration: self.iteration,
            elapsed_us: self.elapsed_us,
            row_count: self.row_count,
            n_tasks: self.n_tasks,
            error: self.error.clone(),
        });
    }
}

pub(crate) fn record_query_iteration_start(query_id: &str, iteration: usize) {
    dial9::record_event(QueryIterationStartEvent {
        timestamp_ns: clock_monotonic_ns(),
        query_id,
        iteration: iteration as u32,
    });
}

pub(crate) fn record_query_plan_completed(
    query_id: &str,
    iteration: usize,
    plan_us: u64,
    n_tasks: usize,
) {
    dial9::record_event(QueryPlanCompletedEvent {
        timestamp_ns: clock_monotonic_ns(),
        query_id,
        iteration: iteration as u32,
        plan_us,
        n_tasks: n_tasks as u64,
    });
}

pub(crate) fn record_query_iteration_completed(
    query_id: &str,
    iteration: usize,
    elapsed_us: u64,
    row_count: usize,
    n_tasks: usize,
    error: Option<String>,
) {
    dial9::record_event(QueryIterationCompletedEvent {
        timestamp_ns: clock_monotonic_ns(),
        query_id,
        iteration: iteration as u32,
        elapsed_us,
        row_count: row_count as u64,
        n_tasks: n_tasks as u64,
        error,
    });
}
