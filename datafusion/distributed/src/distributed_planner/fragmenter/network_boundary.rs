use crate::execution_plans::SamplerExec;
use crate::{
    BroadcastExec, MaybeEncoded, NetworkBroadcastExec, NetworkCoalesceExec, NetworkShuffleExec,
    Stage,
};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{Result, internal_err};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, ExecutionPlanProperties, ReplaceChildrenOptions,
};
use std::sync::Arc;

/// This trait represents a node that introduces the necessity of a network boundary in the plan.
/// The distributed planner, upon stepping into one of these, will break the plan and build a stage
/// out of it.
pub trait NetworkBoundary: ExecutionPlan {
    /// Called when a [Stage] is correctly formed. The [NetworkBoundary] can use this
    /// information to perform any internal transformations necessary for distributed execution.
    ///
    /// Typically, [NetworkBoundary]s will use this call for transitioning from "Pending" to "ready".
    fn with_input_stage(&self, input_stage: Stage) -> Result<Arc<dyn NetworkBoundary>>;

    /// Returns the assigned input [Stage], if any.
    fn input_stage(&self) -> &Stage;

    /// Defines what head node should the producer stage feeding this [NetworkBoundary]
    /// implementation have. This information is used during planning and execution to ensure
    /// the head of a stage has the appropriate shape for consumption. Returns an error when that
    /// shape cannot be constructed from the boundary's partitioning.
    fn producer_head(&self, consumer_tasks: usize) -> Result<ProducerHead>;
}

/// Defines what shape should the head node of a stage have upon getting executed. Depending
/// on the [NetworkBoundary] implementation, the stage below should have different head nodes.
#[derive(Clone)]
pub enum ProducerHead {
    /// No specific head node is necessary.
    None,
    /// The head node should be a [BroadcastExec].
    BroadcastExec { output_partitions: usize },
    /// The head node should be a [RepartitionExec].
    RepartitionExec {
        partitioning: MaybeEncoded<Partitioning>,
        /// Whether the consumer relies on the ordering of the producer's output. Inserting this
        /// head fails when the stage reports neither an output ordering nor a constant column,
        /// as it then cannot satisfy any ordering.
        preserve_order: bool,
    },
}

/// Extension trait for downcasting dynamic types to [NetworkBoundary].
pub trait NetworkBoundaryExt {
    /// Downcasts self to a [NetworkBoundary] if possible.
    fn as_network_boundary(&self) -> Option<&dyn NetworkBoundary>;
    /// Returns whether self is a [NetworkBoundary] or not.
    fn is_network_boundary(&self) -> bool {
        self.as_network_boundary().is_some()
    }
}

impl NetworkBoundaryExt for dyn ExecutionPlan {
    fn as_network_boundary(&self) -> Option<&dyn NetworkBoundary> {
        if let Some(node) = self.downcast_ref::<NetworkShuffleExec>() {
            Some(node)
        } else if let Some(node) = self.downcast_ref::<NetworkCoalesceExec>() {
            Some(node)
        } else if let Some(node) = self.downcast_ref::<NetworkBroadcastExec>() {
            Some(node)
        } else {
            None
        }
    }
}

impl ProducerHead {
    pub(crate) fn ensure_decoded(self, schema: SchemaRef, ctx: &TaskContext) -> Result<Self> {
        Ok(match self {
            Self::RepartitionExec {
                partitioning,
                preserve_order,
            } => Self::RepartitionExec {
                partitioning: MaybeEncoded::Decoded(partitioning.decode(schema, ctx)?),
                preserve_order,
            },
            v => v,
        })
    }

    /// Ensures the head of the provided plan complies with the passed [ProducerHead] definition. This
    /// can be called both during planning and lazily at runtime. Returns an error if the head must
    /// preserve an ordering and `input` cannot satisfy one.
    pub(crate) fn insert(self, input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let input = Arc::clone(Self::strip(&input));
        let plan = match self {
            ProducerHead::None => input,
            ProducerHead::BroadcastExec { output_partitions } => {
                let partitions = input.output_partitioning().partition_count();
                Arc::new(BroadcastExec::new(input, output_partitions / partitions))
            }
            ProducerHead::RepartitionExec {
                partitioning,
                preserve_order,
            } => {
                // The consumer merges the streams of all producer tasks by this ordering, and
                // the planner may have dropped a sort because of it. `with_preserve_order` is a
                // no-op on an unordered input, so fail here instead of returning wrong results.
                //
                // The head does not know the consumer's sort keys, and DataFusion reports no
                // ordering for a task where they are all constant, although any order of its
                // rows is then valid. Only an input without constants is certain to be wrong.
                if preserve_order
                    && input.output_ordering().is_none()
                    && input.equivalence_properties().constants().is_empty()
                {
                    return internal_err!(
                        "The consumer of this stage expects ordered partitions, but the stage head {} has no output ordering",
                        input.name()
                    );
                }
                let repartition = RepartitionExec::try_new(input, partitioning.try_decoded()?)?;
                Arc::new(if preserve_order {
                    repartition.with_preserve_order()
                } else {
                    repartition
                })
            }
        };
        Ok(plan)
    }

    /// Strips the producer head out of the plan, if any.
    pub(crate) fn strip(input: &Arc<dyn ExecutionPlan>) -> &Arc<dyn ExecutionPlan> {
        if let Some(r_exec) = input.downcast_ref::<RepartitionExec>() {
            r_exec.input()
        } else if let Some(b_exec) = input.downcast_ref::<BroadcastExec>() {
            b_exec.input()
        } else {
            input
        }
    }

    /// Injects a [SamplerExec] right below a [RepartitionExec] or [BroadcastExec].
    pub(crate) fn insert_sampler(input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        if let Some(r_exec) = input.downcast_ref::<RepartitionExec>() {
            let child = Arc::clone(r_exec.input());
            input.replace_children(
                vec![Arc::new(SamplerExec::new(child))],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
        } else if let Some(b_exec) = input.downcast_ref::<BroadcastExec>() {
            let child = Arc::clone(b_exec.input());
            input.replace_children(
                vec![Arc::new(SamplerExec::new(child))],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
        } else {
            Ok(input)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::assert_contains;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::filter::FilterExec;

    #[test]
    fn preserve_order_rejects_an_unordered_input() {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let unordered = Arc::new(EmptyExec::new(schema).with_partitions(2));
        let head = ProducerHead::RepartitionExec {
            partitioning: MaybeEncoded::Decoded(Partitioning::RoundRobinBatch(2)),
            preserve_order: true,
        };

        let err = head.insert(unordered).unwrap_err();

        assert_contains!(
            err.to_string(),
            "expects ordered partitions, but the stage head EmptyExec has no output ordering"
        );
    }

    #[test]
    fn preserve_order_accepts_a_constant_sort_key() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let unordered = Arc::new(EmptyExec::new(schema).with_partitions(2));
        // Every row has `k = 2`, so the task is sorted by `k` whatever the order of its rows.
        let k_is_2 = BinaryExpr::new(Arc::new(Column::new("k", 0)), Operator::Eq, lit(2_i64));
        let constant_k: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(Arc::new(k_is_2), unordered)?);
        assert!(constant_k.output_ordering().is_none());
        let head = ProducerHead::RepartitionExec {
            partitioning: MaybeEncoded::Decoded(Partitioning::RoundRobinBatch(2)),
            preserve_order: true,
        };

        let plan = head.insert(constant_k)?;

        assert!(plan.is::<RepartitionExec>());
        Ok(())
    }
}
