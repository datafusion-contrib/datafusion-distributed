use crate::distributed_planner::fragmenter::InjectNetworkBoundaryContext;
use crate::events::{DesiredTaskCountEvent, DesiredTaskCountHandlers};
use datafusion::common::Result;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::error::DataFusionError;
use datafusion::physical_plan::ExecutionPlan;
use futures::future::try_join_all;
use std::sync::Arc;

pub(super) async fn assign_user_defined_task_counts(
    plan: &Arc<dyn ExecutionPlan>,
    nb_ctx: &InjectNetworkBoundaryContext<'_>,
) -> Result<()> {
    let mut futures = vec![];
    plan.apply(|plan| {
        futures.push(async {
            let ev = DesiredTaskCountEvent {
                plan,
                session_config: nb_ctx.cfg,
            };
            if let Some(tc) = DesiredTaskCountHandlers::handle(ev)
                .await
                .transpose()?
                .map(|v| v.task_count)
            {
                nb_ctx.set_task_count(ev.plan, tc);
            }
            Ok::<_, DataFusionError>(())
        });
        Ok(TreeNodeRecursion::Continue)
    })?;

    try_join_all(futures).await.map(|_| ())
}
