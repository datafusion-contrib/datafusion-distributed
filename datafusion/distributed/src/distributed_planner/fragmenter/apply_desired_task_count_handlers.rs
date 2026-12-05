use crate::distributed_planner::fragmenter::annotation_hash_map::AnnotationHashMap;
use crate::events::DesiredTaskCountHandlers;
use crate::{DesiredTaskCountEvent, TaskCountAnnotation};
use datafusion::common::tree_node::TreeNode;
use datafusion::common::tree_node::TreeNodeRecursion::Continue;
use datafusion::common::{DataFusionError, Result};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionConfig;
use std::sync::Arc;

pub(super) async fn apply_desired_task_count_handlers(
    plan: &Arc<dyn ExecutionPlan>,
    session_config: &SessionConfig,
) -> Result<AnnotationHashMap<TaskCountAnnotation>> {
    let mut futures = vec![];
    plan.apply(|plan| {
        futures.push(async move {
            let ev = DesiredTaskCountEvent {
                plan,
                session_config,
            };
            let response = DesiredTaskCountHandlers::handle(ev).await.transpose()?;
            Ok::<_, DataFusionError>(response.map(|v| (plan, v.task_count)))
        });
        Ok(Continue)
    })?;
    let mut annotations = AnnotationHashMap::default();
    for (plan, task_count) in futures::future::try_join_all(futures)
        .await?
        .into_iter()
        .flatten()
    {
        annotations.set(plan, task_count);
    }
    Ok(annotations)
}
