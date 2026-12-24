use crate::distributed_planner::PendingNetworkBoundaryContext;
use crate::distributed_planner::fragmenter::{
    AnnotationHashMap, NetworkBoundaryBuilder, NetworkBoundaryBuilderResult, seal_task_counts,
};
use crate::stage::LocalStage;
use crate::{
    DistributedConfig, NetworkBoundaryExt, NetworkCoalesceExec, Stage, TaskCountAnnotation,
};
use async_trait::async_trait;
use datafusion::common::Result;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use std::any::TypeId;
use std::num::NonZeroUsize;
use std::sync::Arc;

/// Propagates the reconciled task count with [seal_task_counts] and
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
    async fn build(
        &self,
        ctx: PendingNetworkBoundaryContext,
    ) -> Result<NetworkBoundaryBuilderResult> {
        // Propagate the final task_count that was agreed while walking the plan up.
        // Here is where leaf nodes are scaled up by ScaleUpLeafNodeHandler, and the
        // plan is finally left ready for distribution.
        let mut annotations = AnnotationHashMap::default();
        let transformed = seal_task_counts(
            ctx.plan,
            ctx.propagated_task_count,
            &mut annotations,
            &ctx.session_config,
        )?;
        let plan = transformed.data;

        let input_properties = Arc::clone(plan.properties());

        if ctx.nb_type == TypeId::of::<NetworkCoalesceExec>() {
            return Ok(NetworkBoundaryBuilderResult {
                consumer_task_count: TaskCountAnnotation::exact(
                    NonZeroUsize::MIN,
                    ctx.propagated_task_count.soft,
                ),
                annotations,
                input_stage: Stage::Local(LocalStage {
                    query_id: ctx.query_id,
                    num: ctx.stage_id,
                    plan,
                    tasks: ctx.propagated_task_count.as_usize(),
                    metrics_set: Default::default(),
                }),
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
        let d_cfg = DistributedConfig::from_session_config(&ctx.session_config)?;

        let f = calculate_scale_factor(&plan, d_cfg);
        // Scaling the rounded-up task count would turn a fractional producer load into a full
        // task per boundary, so unions of tiny shuffled children would add up to several tasks.
        let producer_soft_count = ctx
            .propagated_task_count
            .soft
            .min(ctx.propagated_task_count.as_usize() as f64);

        Ok(NetworkBoundaryBuilderResult {
            consumer_task_count: TaskCountAnnotation::soft(producer_soft_count * f),
            annotations,
            input_stage: Stage::Local(LocalStage {
                query_id: ctx.query_id,
                num: ctx.stage_id,
                plan,
                tasks: ctx.propagated_task_count.as_usize(),
                metrics_set: Default::default(),
            }),
            input_properties,
        })
    }
}
