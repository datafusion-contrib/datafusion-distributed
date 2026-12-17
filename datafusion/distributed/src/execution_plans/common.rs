use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{Result, ScalarValue, internal_err, not_impl_err};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_expr::{Partitioning, PhysicalExpr};
use datafusion::physical_plan::PlanProperties;
use datafusion::physical_plan::expressions::Literal;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::StreamExt;
use futures::stream::{BoxStream, select_all};
use std::sync::Arc;

pub(super) fn scale_partitioning_props(
    props: &Arc<PlanProperties>,
    f: impl FnOnce(usize) -> usize,
) -> Result<Arc<PlanProperties>> {
    Ok(Arc::new(PlanProperties::new(
        props.eq_properties.clone(),
        scale_partitioning(&props.partitioning, f)?,
        props.emission_type,
        props.boundedness,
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

/// Drains `empty_streams` alongside `primary`, returning an internal error if any drained stream
/// produces rows. Used to drive hidden padding partitions and empty upstream tasks to EOF without
/// affecting `primary`'s output rows or ordering.
pub(super) fn drain_empty_streams(
    schema: SchemaRef,
    primary: SendableRecordBatchStream,
    empty_streams: Vec<(String, BoxStream<'static, Result<RecordBatch>>)>,
) -> SendableRecordBatchStream {
    if empty_streams.is_empty() {
        return primary;
    }
    let mut streams: Vec<BoxStream<'static, Result<RecordBatch>>> =
        Vec::with_capacity(empty_streams.len() + 1);
    streams.push(primary.boxed());
    for (label, stream) in empty_streams {
        streams.push(
            stream
                .map(move |batch| {
                    let batch = batch?;
                    if batch.num_rows() != 0 {
                        return internal_err!(
                            "Unexpected non-empty batch ({} rows) from {label}",
                            batch.num_rows()
                        );
                    }
                    Ok(batch)
                })
                .boxed(),
        );
    }
    Box::pin(RecordBatchStreamAdapter::new(schema, select_all(streams)))
}
