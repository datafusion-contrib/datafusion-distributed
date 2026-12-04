use crate::distributed_planner::fragmenter::{
    InjectNetworkBoundaryContext, NetworkBoundaryBuilder, NetworkBoundaryBuilderResult,
};
use crate::events::{StageBuiltHandlers, TaskCountAnnotation};
use crate::stage::LocalStage;
use crate::{
    Cost, DistributedConfig, NetworkBoundaryExt, NetworkCoalesceExec, Stage, StageBuiltEvent,
    StageBuiltEventResponse,
};
use async_trait::async_trait;
use datafusion::common::Result;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use std::any::TypeId;
use std::num::NonZeroUsize;
use std::sync::Arc;

/// Propagates the reconciled task count with [propagate_task_count_until_network_boundaries] and
/// returns a multiplicative factor describing how the data volume changes between the bottom of
/// `plan` (at a network boundary or a leaf) and `plan` itself. The walk descends into `plan`'s
/// children, stops at any node that is itself a network boundary (returning `1.0` there — that
/// subtree belongs to a different stage), and combines per-node cardinality effects on the way
/// back up: `LowerEqual` divides by `cardinality_task_count_factor`, `GreaterEqual` multiplies
/// by it. When a node has multiple children, their `sf`s are combined with `max` before the
/// current node's effect is applied.
///
/// Used at boundary-injection sites to scale the producer-side task count into a sensible
/// consumer-side task count for the next stage up.
///
/// ```text
///       ┌────────────────────┐
///       │  RepartitionExec   │   Equal       sf unchanged       →  0.44
///       │    (Hash, ...)     │
///       └────────▲───────────┘
///                │   combine on the way back up
///       ┌────────┴───────────┐
///       │   AggregateExec    │   LowerEqual  sf /= 1.5          →  0.44
///       │     (Partial)      │
///       └────────▲───────────┘
///                │
///       ┌────────┴───────────┐
///       │     FilterExec     │   LowerEqual  sf /= 1.5          →  0.67
///       └────────▲───────────┘
///                │
///       ┌────────┴───────────┐
///       │   DataSourceExec   │   leaf                           →  1.0 (start)
///       └────────────────────┘
/// ```
///
/// With `cardinality_task_count_factor = 1.5`, the example above yields `sf ≈ 0.44`. The
/// boundary records `L_producer × sf` as a fractional hint, where `L_producer` is the producer's
/// soft load capped by its task count, and rounds it only when resolving a concrete stage task
/// count.
pub(crate) struct CardinalityBasedNetworkBoundaryBuilder;

#[async_trait]
impl NetworkBoundaryBuilder for CardinalityBasedNetworkBoundaryBuilder {
    async fn build<'a>(
        &'a self,
        mut input_stage: LocalStage,
        nb_type: TypeId,
        nb_ctx: &'a InjectNetworkBoundaryContext<'a>,
    ) -> Result<NetworkBoundaryBuilderResult> {
        let propagated_task_count = nb_ctx.task_count(&input_stage.plan)?;

        let ev = StageBuiltEvent {
            session_config: nb_ctx.cfg,
            // Cost::default() returns absent cost estimations.
            cost: Cost::default(),
            plan: input_stage.plan,
        };
        let StageBuiltEventResponse {
            task_count,
            plan,
            metrics,
        } = StageBuiltHandlers::handle(ev)?;
        let task_count = nb_ctx.cap_task_count(task_count.merge(propagated_task_count)?)?;

        input_stage.plan =
            nb_ctx.propagate_task_count_until_network_boundaries(&plan, task_count)?;
        input_stage.tasks = task_count.as_usize();
        input_stage.metrics_set.extend(metrics);
        let input_properties = Arc::clone(input_stage.plan.properties());

        if nb_type == TypeId::of::<NetworkCoalesceExec>() {
            return Ok(NetworkBoundaryBuilderResult {
                consumer_task_count: TaskCountAnnotation::exact(NonZeroUsize::MIN, task_count.soft),
                input_stage: Stage::Local(input_stage),
                input_properties,
            });
        }

        fn calculate_scale_factor(plan: &Arc<dyn ExecutionPlan>, d_cfg: &DistributedConfig) -> f64 {
            if plan.is_network_boundary() {
                return 1.0;
            };

            let mut sf = None;
            for plan in plan.children() {
                sf = match sf {
                    None => Some(calculate_scale_factor(plan, d_cfg)),
                    Some(sf) => Some(sf.max(calculate_scale_factor(plan, d_cfg))),
                }
            }

            let sf = sf.unwrap_or(1.0);
            match plan.cardinality_effect() {
                CardinalityEffect::LowerEqual => sf / d_cfg.cardinality_task_count_factor,
                CardinalityEffect::GreaterEqual => sf * d_cfg.cardinality_task_count_factor,
                _ => sf,
            }
        }

        let f = calculate_scale_factor(&input_stage.plan, nb_ctx.d_cfg);
        // Scaling the rounded-up task count would turn a fractional producer load into a full
        // task per boundary, so unions of tiny shuffled children would add up to several tasks.
        let producer_soft_count = task_count.soft.min(input_stage.tasks as f64);

        Ok(NetworkBoundaryBuilderResult {
            consumer_task_count: TaskCountAnnotation::soft(producer_soft_count * f),
            input_stage: Stage::Local(input_stage),
            input_properties,
        })
    }
}
