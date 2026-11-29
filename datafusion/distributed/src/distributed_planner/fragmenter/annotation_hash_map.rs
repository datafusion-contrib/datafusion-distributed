use datafusion::common::{HashMap, Result, plan_err};
use datafusion::physical_plan::ExecutionPlan;
use std::sync::{Arc, Weak};

/// Concurrent hashmap used for annotation [ExecutionPlan]s based on their pointer address.
///
/// It is intentionally not thread safe so that consumers are forced to not pass two mutable
/// references to different threads at the same time.
///
/// The proper way of concurrently annotating multiple branches of a plan is to pass a new
/// isolated [AnnotationHashMap] to each thread and merge them after annotation has finished in
/// all branches.
#[derive(Clone)]
// if the baking [Arc] is dropped, there's a chance the compiler decides to reuse it for some other
// new [Arc], leaving an invalid entry in the [ConcurrentHashMap]. By storing a [Weak] reference,
// we make sure the pointer address is not reused by the compiler for some other [Arc].
pub(crate) struct AnnotationHashMap<T>(HashMap<usize, (T, Weak<dyn ExecutionPlan>)>);

impl<T> Default for AnnotationHashMap<T> {
    fn default() -> Self {
        Self(HashMap::default())
    }
}

impl<T> AnnotationHashMap<T> {
    pub(crate) fn set(&mut self, plan: &Arc<dyn ExecutionPlan>, value: T) {
        let weak = Arc::downgrade(plan);
        self.0.insert(plan_ptr_key(plan), (value, weak));
    }

    pub(crate) fn with(
        &mut self,
        plan: Arc<dyn ExecutionPlan>,
        value: T,
    ) -> Arc<dyn ExecutionPlan> {
        self.set(&plan, value);
        plan
    }

    pub(crate) fn get(&self, plan: &Arc<dyn ExecutionPlan>) -> Option<&T> {
        self.0.get(&plan_ptr_key(plan)).map(|(v, _)| v)
    }

    pub(crate) fn contains_key(&self, plan: &Arc<dyn ExecutionPlan>) -> bool {
        self.0.contains_key(&plan_ptr_key(plan))
    }

    pub(crate) fn try_get(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<&T> {
        let Some(v) = self.0.get(&plan_ptr_key(plan)).map(|(v, _)| v) else {
            return plan_err!(
                "Missing annotation for node {}. This is a bug in Distributed DataFusion's planner, please report it.",
                plan.name()
            );
        };
        Ok(v)
    }

    pub(crate) fn extend(&mut self, other: Self) {
        self.0.extend(other.0);
    }
}

/// Identity key for a plan node. The pointer is only used as a hash-map key, never dereferenced,
/// so casting it to `usize` is safe and makes the key `Send + Sync`.
fn plan_ptr_key(plan: &Arc<dyn ExecutionPlan>) -> usize {
    Arc::as_ptr(plan) as *const () as usize
}
