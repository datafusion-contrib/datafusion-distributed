use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::tree_node::PlanContext;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use std::sync::Arc;

/// Whether hash-key colocation has been established across distributed tasks, rather than only
/// across the partitions of one process.
#[derive(Clone, Copy, Default, PartialEq)]
enum GlobalHashColocation {
    #[default]
    Unknown,
    Proven,
}

/// Removes hash repartitions whose distributed key-colocation work is already satisfied after
/// DFD-specific plan rewrites.
///
/// This pass runs after [`super::normalize_collect_joins::normalize_collect_joins`] and before
/// network-boundary injection.
///
/// `ExecutionPlan::output_partitioning` only describes partitions within one process. DFD also
/// needs to know whether key colocation has been established globally across tasks. The context
/// tracks that stronger fact: a retained hash repartition will become a network shuffle; unary
/// operators propagate the proof only when they preserve the declared partitioning; and
/// partitioned hash joins propagate it only when both globally partitioned inputs are co-located
/// and the join advertises one of those partitionings as its output.
///
/// Removal deliberately requires identical declared partitioning, including expression order and
/// partition count. The fragmenter may later retarget a repartition to the sealed stage task count,
/// but this exact pre-fragment check avoids removing an operator that requests different keys or
/// different single-node parallelism.
pub(super) fn remove_redundant_hash_repartitions(
    plan: Arc<dyn ExecutionPlan>,
) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
    PlanContext::<GlobalHashColocation>::new_default(plan)
        .transform_up(|mut ctx| {
            if let Some(repartition) = ctx.plan.downcast_ref::<RepartitionExec>()
                && matches!(repartition.partitioning(), Partitioning::Hash(_, _))
            {
                let child_has_global_hash_colocation =
                    ctx.children[0].data == GlobalHashColocation::Proven;
                let repartition_is_redundant =
                    repartition.input().output_partitioning() == repartition.partitioning();
                if child_has_global_hash_colocation && repartition_is_redundant {
                    return Ok(Transformed::yes(ctx.children.swap_remove(0)));
                }

                // A retained hash repartition is turned into a NetworkShuffleExec by boundary
                // injection, so its key colocation is global rather than merely process-local.
                ctx.data = GlobalHashColocation::Proven;
                return Ok(Transformed::no(ctx));
            }

            let output_partitioning = ctx.plan.output_partitioning();
            ctx.data = if ctx.children.len() == 1
                && ctx.children[0].data == GlobalHashColocation::Proven
                && matches!(output_partitioning, Partitioning::Hash(_, _))
                && output_partitioning == ctx.children[0].plan.output_partitioning()
            {
                GlobalHashColocation::Proven
            } else if let Some(join) = ctx.plan.downcast_ref::<HashJoinExec>() {
                let children = ctx
                    .children
                    .iter()
                    .map(|child| child.plan.as_ref())
                    .collect::<Vec<_>>();
                if join.mode == PartitionMode::Partitioned
                    && ctx
                        .children
                        .iter()
                        .all(|child| child.data == GlobalHashColocation::Proven)
                    && matches!(output_partitioning, Partitioning::Hash(_, _))
                    && join
                        .input_distribution_requirements()
                        .unsatisfied_co_partitioned_children(join.name(), &children)?
                        .is_empty()
                    && ctx
                        .children
                        .iter()
                        .any(|child| output_partitioning == child.plan.output_partitioning())
                {
                    GlobalHashColocation::Proven
                } else {
                    GlobalHashColocation::Unknown
                }
            } else {
                GlobalHashColocation::Unknown
            };

            Ok(Transformed::no(ctx))
        })
        .map(|transformed| transformed.data.plan)
}

#[cfg(test)]
mod tests {
    use super::remove_redundant_hash_repartitions;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::{JoinType, NullEquality, Result, ScalarValue};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::Partitioning;
    use datafusion::physical_expr::expressions::{Column, Literal};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
    use std::sync::Arc;

    #[test]
    fn process_local_hash_does_not_remove_exchange() -> Result<()> {
        let schema = test_hash_schema();
        let batch = RecordBatch::new_empty(Arc::clone(&schema));
        let local_hash =
            MemorySourceConfig::try_new_exec(&[vec![batch.clone()], vec![batch]], schema, None)?;
        let partitioning = test_hash_partitioning(2);
        let local_hash = Arc::new(
            local_hash
                .as_ref()
                .clone()
                .with_partitioning(partitioning.clone()),
        );

        let exchange = Arc::new(RepartitionExec::try_new(local_hash, partitioning)?);
        let optimized = remove_redundant_hash_repartitions(exchange)?;

        assert!(optimized.is::<RepartitionExec>());
        Ok(())
    }

    #[test]
    fn second_identical_global_exchange_is_removed() -> Result<()> {
        let leaf = Arc::new(EmptyExec::new(test_hash_schema()));
        let partitioning = test_hash_partitioning(2);
        let first_exchange = Arc::new(RepartitionExec::try_new(leaf, partitioning.clone())?);
        let second_exchange = Arc::new(RepartitionExec::try_new(first_exchange, partitioning)?);

        let optimized = remove_redundant_hash_repartitions(second_exchange)?;
        let remaining = optimized.downcast_ref::<RepartitionExec>().unwrap();
        assert!(remaining.input().is::<EmptyExec>());
        Ok(())
    }

    #[test]
    fn different_global_bucket_count_keeps_exchange() -> Result<()> {
        let leaf = Arc::new(EmptyExec::new(test_hash_schema()));
        let first_exchange = Arc::new(RepartitionExec::try_new(leaf, test_hash_partitioning(2))?);
        let second_exchange = Arc::new(RepartitionExec::try_new(
            first_exchange,
            test_hash_partitioning(3),
        )?);

        let optimized = remove_redundant_hash_repartitions(second_exchange)?;
        let outer = optimized.downcast_ref::<RepartitionExec>().unwrap();
        assert!(outer.input().is::<RepartitionExec>());
        Ok(())
    }

    #[test]
    fn co_partitioned_global_hash_join_propagates_proof() -> Result<()> {
        let schema = test_hash_schema();
        let partitioning = test_hash_partitioning(2);
        let left = global_hash_input(Arc::clone(&schema), partitioning.clone())?;
        let right = global_hash_input(schema, partitioning.clone())?;
        let join = partitioned_left_join(left, right, ("k", 0), ("k", 0))?;
        assert_eq!(join.output_partitioning(), &partitioning);

        let outer_exchange = Arc::new(RepartitionExec::try_new(join, partitioning)?);
        let optimized = remove_redundant_hash_repartitions(outer_exchange)?;

        assert!(optimized.is::<HashJoinExec>());
        Ok(())
    }

    #[test]
    fn unproven_join_input_keeps_exchange() -> Result<()> {
        let schema = test_hash_schema();
        let partitioning = test_hash_partitioning(2);
        let left = global_hash_input(Arc::clone(&schema), partitioning.clone())?;
        let right = process_local_hash_input(schema, partitioning.clone())?;
        let join = partitioned_left_join(left, right, ("k", 0), ("k", 0))?;
        assert_eq!(join.output_partitioning(), &partitioning);

        let outer_exchange = Arc::new(RepartitionExec::try_new(join, partitioning)?);
        let optimized = remove_redundant_hash_repartitions(outer_exchange)?;

        let outer = optimized.downcast_ref::<RepartitionExec>().unwrap();
        assert!(outer.input().is::<HashJoinExec>());
        Ok(())
    }

    #[test]
    fn mismatched_join_distribution_keeps_exchange() -> Result<()> {
        let schema = test_two_key_schema();
        let hash_on_k = test_partitioning("k", 0, 2);
        let left = global_hash_input(Arc::clone(&schema), hash_on_k.clone())?;
        let right = global_hash_input(Arc::clone(&schema), hash_on_k.clone())?;
        let join = partitioned_left_join(left, right, ("j", 1), ("j", 1))?;
        assert_eq!(join.output_partitioning(), &hash_on_k);

        let outer_exchange = Arc::new(RepartitionExec::try_new(join, hash_on_k.clone())?);
        let optimized = remove_redundant_hash_repartitions(outer_exchange)?;
        assert!(
            optimized
                .downcast_ref::<RepartitionExec>()
                .unwrap()
                .input()
                .is::<HashJoinExec>()
        );

        let left = global_hash_input(Arc::clone(&schema), hash_on_k.clone())?;
        let right = global_hash_input(schema, test_partitioning("k", 0, 3))?;
        let join = partitioned_left_join(left, right, ("k", 0), ("k", 0))?;
        assert_eq!(join.output_partitioning(), &hash_on_k);

        let outer_exchange = Arc::new(RepartitionExec::try_new(join, hash_on_k)?);
        let optimized = remove_redundant_hash_repartitions(outer_exchange)?;
        assert!(
            optimized
                .downcast_ref::<RepartitionExec>()
                .unwrap()
                .input()
                .is::<HashJoinExec>()
        );
        Ok(())
    }

    #[test]
    fn exact_partition_preserving_unary_node_propagates_proof() -> Result<()> {
        let partitioning = test_hash_partitioning(2);
        let input = global_hash_input(test_hash_schema(), partitioning.clone())?;
        let predicate = Arc::new(Literal::new(ScalarValue::Boolean(Some(true))));
        let filter: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(predicate, input)?);
        assert_eq!(filter.output_partitioning(), &partitioning);

        let outer_exchange = Arc::new(RepartitionExec::try_new(filter, partitioning)?);
        let optimized = remove_redundant_hash_repartitions(outer_exchange)?;

        assert!(optimized.is::<FilterExec>());
        Ok(())
    }

    #[test]
    fn partition_changing_node_breaks_global_hash_proof() -> Result<()> {
        let leaf = Arc::new(EmptyExec::new(test_hash_schema()));
        let hash_partitioning = test_hash_partitioning(2);
        let first_exchange = Arc::new(RepartitionExec::try_new(leaf, hash_partitioning.clone())?);
        let round_robin = Arc::new(RepartitionExec::try_new(
            first_exchange,
            Partitioning::RoundRobinBatch(2),
        )?);
        let second_exchange = Arc::new(RepartitionExec::try_new(round_robin, hash_partitioning)?);

        let optimized = remove_redundant_hash_repartitions(second_exchange)?;
        let outer = optimized.downcast_ref::<RepartitionExec>().unwrap();
        assert!(matches!(
            outer.input().output_partitioning(),
            Partitioning::RoundRobinBatch(2)
        ));
        Ok(())
    }

    fn test_hash_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]))
    }

    fn test_two_key_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("j", DataType::Int64, false),
        ]))
    }

    fn test_hash_partitioning(partition_count: usize) -> Partitioning {
        test_partitioning("k", 0, partition_count)
    }

    fn test_partitioning(name: &str, index: usize, partition_count: usize) -> Partitioning {
        Partitioning::Hash(vec![Arc::new(Column::new(name, index))], partition_count)
    }

    fn global_hash_input(
        schema: SchemaRef,
        partitioning: Partitioning,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(RepartitionExec::try_new(
            Arc::new(EmptyExec::new(schema)),
            partitioning,
        )?))
    }

    fn process_local_hash_input(
        schema: SchemaRef,
        partitioning: Partitioning,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let batch = RecordBatch::new_empty(Arc::clone(&schema));
        let input =
            MemorySourceConfig::try_new_exec(&[vec![batch.clone()], vec![batch]], schema, None)?;
        Ok(Arc::new(
            input.as_ref().clone().with_partitioning(partitioning),
        ))
    }

    fn partitioned_left_join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        left_key: (&str, usize),
        right_key: (&str, usize),
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let on = vec![(
            Arc::new(Column::new(left_key.0, left_key.1)) as _,
            Arc::new(Column::new(right_key.0, right_key.1)) as _,
        )];
        Ok(Arc::new(HashJoinExec::try_new(
            left,
            right,
            on,
            None,
            &JoinType::Left,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?))
    }
}
