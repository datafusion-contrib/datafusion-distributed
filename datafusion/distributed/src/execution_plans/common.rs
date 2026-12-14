use datafusion::common::{Result, ScalarValue, not_impl_err};
use datafusion::physical_expr::{Partitioning, PhysicalExpr};
use datafusion::physical_plan::PlanProperties;
use datafusion::physical_plan::expressions::Literal;
use std::sync::Arc;

pub(super) fn scale_partitioning_props(
    props: &Arc<PlanProperties>,
    f: impl FnOnce(usize) -> usize,
) -> Result<Arc<PlanProperties>> {
    Ok(Arc::new(props.as_ref().clone().with_partitioning(
        scale_partitioning(&props.partitioning, f)?,
    )))
}

/// Returns a new Hash partitioning with `salt` appended to the expressions and the partition
/// count set to `consumer_task_count`. The salt breaks hash correlation that would skew
/// distribution when `consumer_task_count` and the producer's partition count share a common factor.
pub(super) fn salted_partitioning(
    partitioning: &Partitioning,
    salt: u64,
    consumer_task_count: usize,
) -> Result<Partitioning> {
    match partitioning {
        Partitioning::Hash(exprs, _) => {
            let salt_lit: Arc<dyn PhysicalExpr> =
                Arc::new(Literal::new(ScalarValue::UInt64(Some(salt))));
            let mut salted_exprs = exprs.clone();
            salted_exprs.push(salt_lit);
            Ok(Partitioning::Hash(salted_exprs, consumer_task_count))
        }
        _ => not_impl_err!("salted_partitioning only supports Hash partitioning"),
    }
}

pub(super) fn scale_partitioning(
    partitioning: &Partitioning,
    f: impl FnOnce(usize) -> usize,
) -> Result<Partitioning> {
    match &partitioning {
        Partitioning::RoundRobinBatch(p) => Ok(Partitioning::RoundRobinBatch(f(*p))),
        Partitioning::Hash(hash, p) => Ok(Partitioning::Hash(hash.clone(), f(*p))),
        Partitioning::UnknownPartitioning(p) => Ok(Partitioning::UnknownPartitioning(f(*p))),
        Partitioning::Range(_) => not_impl_err!(
            "scaling up range partitioned data is not supported. See https://github.com/datafusion-contrib/datafusion-distributed/issues/628"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_expr::EquivalenceProperties;
    use datafusion::physical_plan::execution_plan::{
        Boundedness, EmissionType, EvaluationType, SchedulingType,
    };

    #[test]
    fn scaling_partitioning_preserves_execution_properties() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let properties = Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::RoundRobinBatch(2),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )
            .with_evaluation_type(EvaluationType::Eager)
            .with_scheduling_type(SchedulingType::Cooperative),
        );

        let scaled = scale_partitioning_props(&properties, |count| count * 2)?;

        assert_eq!(scaled.partitioning.partition_count(), 4);
        assert_eq!(scaled.evaluation_type, EvaluationType::Eager);
        assert_eq!(scaled.scheduling_type, SchedulingType::Cooperative);
        Ok(())
    }
}
