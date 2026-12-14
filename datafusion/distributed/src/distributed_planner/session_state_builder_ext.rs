use crate::distributed_planner::DistributedConfig;
use crate::distributed_planner::distributed_query_planner::DistributedQueryPlanner;
use crate::events::{
    DesiredTaskCountHandlers, RandomRouteTaskHandler, RouteTaskHandlers, ScaleUpLeafNodeHandlers,
    SingleTaskChildUrlRouteTaskHandler, SingleTaskCoordinatorRouteTaskHandler,
    file_scan_config_desired_task_count, file_scan_config_scale_up_leaf_node,
};
use datafusion::execution::SessionStateBuilder;
use std::sync::Arc;

/// Extension trait for [SessionStateBuilder].
pub trait SessionStateBuilderExt {
    /// Injects a [QueryPlanner] implementation that attempts to distribute the plan after the
    /// normal planning passes are performed.
    ///
    /// It will wrap the existing query planner if one, so while setting up DataFusion's
    /// [SessionStateBuilder], it's important to inject the custom user query planner implementation
    /// with [SessionStateBuilderExt::with_distributed_planner] strictly *before* calling
    /// [SessionStateBuilder::with_query_planner].
    fn with_distributed_planner(self) -> Self;
}

impl SessionStateBuilderExt for SessionStateBuilder {
    fn with_distributed_planner(mut self) -> Self {
        let cfg = self.config().get_or_insert_default();
        DistributedConfig::ensure_in_config(cfg);
        // DataFusion may otherwise replace a UnionExec with InterleaveExec before the distributed
        // planner can isolate and account for its children independently. Keep this enabled even
        // when isolation is currently disabled because distributed options can change per query.
        cfg.options_mut().optimizer.prefer_existing_union = true;
        cfg.options_mut()
            .optimizer
            .enable_physical_uncorrelated_scalar_subquery = false;

        // Add default event handlers for FileScanConfig nodes.
        DesiredTaskCountHandlers::push_builtin(cfg, Arc::new(file_scan_config_desired_task_count));
        ScaleUpLeafNodeHandlers::push_builtin(cfg, Arc::new(file_scan_config_scale_up_leaf_node));

        // Add default routing event handlers:
        RouteTaskHandlers::extend_builtin(
            cfg,
            vec![
                // 1. If there's a single task to route, place it in the coordinator if it can also act as
                //    a worker.
                Arc::new(SingleTaskCoordinatorRouteTaskHandler),
                // 2. If there's a single task to route, and it cannot be placed in the coordinator,
                //    co-locate it in one of the workers from the stage below to avoid network transfers.
                Arc::new(SingleTaskChildUrlRouteTaskHandler),
                // 3. If everything above fails, just place randomly.
                Arc::new(RandomRouteTaskHandler),
            ],
        );

        let prev = std::mem::take(self.query_planner());
        self.with_query_planner(Arc::new(DistributedQueryPlanner { prev }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionConfig;

    #[test]
    fn distributed_planner_keeps_union_execs() {
        let mut builder = SessionStateBuilder::new()
            .with_config(SessionConfig::new())
            .with_distributed_planner();

        assert!(
            builder
                .config()
                .as_ref()
                .expect("distributed planner config")
                .options()
                .optimizer
                .prefer_existing_union
        );
    }
}
