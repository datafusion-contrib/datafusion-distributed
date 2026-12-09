use super::get_distributed_user_codecs;
use crate::common::{deserialize_uuid, require_one_child, serialize_uuid};
use crate::events::TaskCountRestriction;
use crate::execution_plans::{
    BroadcastExec, ChildrenIsolatorUnionExec, NetworkBroadcastExec, NetworkCoalesceExec,
    SamplerExec,
};
use crate::execution_plans::{NetworkShuffleExec, ShuffleMode};
use crate::stage::{LocalStage, RemoteStage, Stage};
use crate::worker::WorkerConnectionPool;
use crate::{DistributedTaskContext, NetworkBoundary, RuntimeStatistics, TaskCountAnnotation};
use bytes::Bytes;
use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{Result, internal_datafusion_err};
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_expr::equivalence::{
    AcrossPartitions, ConstExpr, EquivalenceClass, EquivalenceGroup,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning, PlanProperties};
use datafusion::prelude::SessionConfig;
use datafusion_proto::physical_plan::from_proto::{
    parse_physical_sort_exprs, parse_protobuf_partitioning,
};
use datafusion_proto::physical_plan::to_proto::{
    serialize_partitioning, serialize_physical_sort_exprs,
};
use datafusion_proto::physical_plan::{
    ComposedPhysicalExtensionCodec, PhysicalExtensionCodec, PhysicalPlanDecodeContext,
    PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf;
use datafusion_proto::protobuf::proto_error;
use itertools::Itertools;
use prost::Message;
use std::num::NonZeroUsize;
use std::sync::Arc;
use url::Url;

/// DataFusion [PhysicalExtensionCodec] implementation that allows serializing and
/// deserializing the custom ExecutionPlans in this project
#[derive(Debug)]
pub struct DistributedCodec;

impl DistributedCodec {
    pub fn new_combined_with_user(cfg: &SessionConfig) -> ComposedPhysicalExtensionCodec {
        let mut codecs: Vec<Arc<dyn PhysicalExtensionCodec>> = vec![Arc::new(DistributedCodec {})];
        codecs.extend(get_distributed_user_codecs(cfg));
        ComposedPhysicalExtensionCodec::new(codecs)
    }
}

impl PhysicalExtensionCodec for DistributedCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let DistributedExecProto {
            node: Some(distributed_exec_node),
        } = DistributedExecProto::decode(buf).map_err(|err| proto_error(format!("{err}")))?
        else {
            return Err(proto_error(
                "Expected DistributedExecNode in DistributedExecProto",
            ));
        };

        fn parse_stage_proto(
            proto: Option<StageProto>,
            inputs: &[Arc<dyn ExecutionPlan>],
        ) -> Result<Stage, DataFusionError> {
            let Some(proto) = proto else {
                return Err(proto_error("Empty StageProto"));
            };
            if let Some(input) = inputs.first().cloned() {
                Ok(Stage::Local(LocalStage {
                    query_id: deserialize_uuid(proto.query_id.as_ref())?,
                    num: proto.num as usize,
                    plan: input,
                    tasks: proto.tasks.len(),
                    metrics_set: Default::default(),
                }))
            } else {
                let mut worker_urls = Vec::with_capacity(proto.tasks.len());
                for task in proto.tasks {
                    let Some(url_str) = task.url_str else {
                        return Err(proto_error("Missing URL in task"));
                    };
                    let Ok(url) = Url::parse(&url_str) else {
                        return Err(proto_error("Invalid URL in task"));
                    };
                    worker_urls.push(url);
                }
                Ok(Stage::Remote(RemoteStage {
                    query_id: deserialize_uuid(proto.query_id.as_ref())?,
                    num: proto.num as usize,
                    workers: worker_urls,
                    runtime_stats: Arc::new(RuntimeStatistics::default()),
                    coordinator_info: None,
                }))
            }
        }

        match distributed_exec_node {
            DistributedExecNode::NetworkHashShuffle(NetworkShuffleExecProto {
                schema,
                partitioning,
                input_stage,
                equivalence_classes,
                two_phase,
                salt,
                ordering,
                output_partitioning,
                producer_input_partitioning,
            })
            | DistributedExecNode::NetworkRangeShuffle(NetworkShuffleExecProto {
                schema,
                partitioning,
                input_stage,
                equivalence_classes,
                two_phase,
                salt,
                ordering,
                output_partitioning,
                producer_input_partitioning,
            }) => {
                let schema: Schema = schema
                    .as_ref()
                    .map(|s| s.try_into())
                    .ok_or(proto_error("NetworkShuffleExec is missing schema"))??;

                let decode_ctx = PhysicalPlanDecodeContext::new(ctx, self);
                let partitioning = parse_protobuf_partitioning(
                    partitioning.as_ref(),
                    &decode_ctx,
                    &schema,
                    proto_converter,
                )?
                .ok_or(proto_error("NetworkShuffleExec is missing partitioning"))?;
                let output_partitioning = parse_protobuf_partitioning(
                    output_partitioning.as_ref(),
                    &decode_ctx,
                    &schema,
                    proto_converter,
                )?;
                let producer_input_range = match parse_protobuf_partitioning(
                    producer_input_partitioning.as_ref(),
                    &decode_ctx,
                    &schema,
                    proto_converter,
                )? {
                    Some(Partitioning::Range(range)) => Some(range),
                    Some(other) => {
                        return Err(proto_error(format!(
                            "NetworkShuffleExec producer_input_partitioning must be Range, got {other}"
                        )));
                    }
                    None => None,
                };

                let sort_exprs =
                    parse_physical_sort_exprs(&ordering, &decode_ctx, &schema, proto_converter)?;

                let schema = Arc::new(schema);
                let mut equivalence_properties = parse_equivalence_properties(
                    equivalence_classes,
                    schema,
                    &decode_ctx,
                    proto_converter,
                )?;
                // Restore ordering properties so NetworkShuffleExec::execute can sort-merge incoming streams.
                if !sort_exprs.is_empty() {
                    equivalence_properties.add_orderings([sort_exprs]);
                }

                let mode = if two_phase {
                    ShuffleMode::TwoPhase { salt }
                } else {
                    ShuffleMode::Direct
                };
                let mut shuffle = new_network_shuffle_exec(
                    partitioning,
                    equivalence_properties,
                    parse_stage_proto(input_stage, inputs)?,
                    mode,
                );
                shuffle.producer_input_range = producer_input_range;
                if let Some(output_partitioning) = output_partitioning {
                    shuffle.properties = Arc::new(
                        shuffle
                            .properties
                            .as_ref()
                            .clone()
                            .with_partitioning(output_partitioning),
                    );
                }
                Ok(Arc::new(shuffle))
            }
            DistributedExecNode::NetworkCoalesceTasks(NetworkCoalesceExecProto {
                schema,
                partitioning,
                input_stage,
                equivalence_classes,
                ordering,
            })
            | DistributedExecNode::NetworkRangeCoalesce(NetworkCoalesceExecProto {
                schema,
                partitioning,
                input_stage,
                equivalence_classes,
                ordering,
            }) => {
                let schema: Schema = schema
                    .as_ref()
                    .map(|s| s.try_into())
                    .ok_or(proto_error("NetworkCoalesceExec is missing schema"))??;

                let decode_ctx = PhysicalPlanDecodeContext::new(ctx, self);
                let partitioning = parse_protobuf_partitioning(
                    partitioning.as_ref(),
                    &decode_ctx,
                    &schema,
                    proto_converter,
                )?
                .ok_or(proto_error("NetworkCoalesceExec is missing partitioning"))?;
                let sort_exprs =
                    parse_physical_sort_exprs(&ordering, &decode_ctx, &schema, proto_converter)?;
                let schema = Arc::new(schema);
                let mut equivalence_properties = parse_equivalence_properties(
                    equivalence_classes,
                    schema,
                    &decode_ctx,
                    proto_converter,
                )?;
                if !sort_exprs.is_empty() {
                    equivalence_properties.add_orderings([sort_exprs]);
                }

                Ok(Arc::new(new_network_coalesce_tasks_exec(
                    partitioning,
                    equivalence_properties,
                    parse_stage_proto(input_stage, inputs)?,
                )))
            }
            DistributedExecNode::NetworkBroadcast(NetworkBroadcastExecProto {
                schema,
                partitioning,
                input_stage,
                equivalence_classes,
            }) => {
                let schema: Schema = schema
                    .as_ref()
                    .map(|s| s.try_into())
                    .ok_or(proto_error("NetworkBroadcastExec is missing schema"))??;

                let decode_ctx = PhysicalPlanDecodeContext::new(ctx, self);
                let partitioning = parse_protobuf_partitioning(
                    partitioning.as_ref(),
                    &decode_ctx,
                    &schema,
                    proto_converter,
                )?
                .ok_or(proto_error("NetworkBroadcastExec is missing partitioning"))?;
                let schema = Arc::new(schema);
                let equivalence_properties = parse_equivalence_properties(
                    equivalence_classes,
                    schema,
                    &decode_ctx,
                    proto_converter,
                )?;

                Ok(Arc::new(new_network_broadcast_exec(
                    partitioning,
                    equivalence_properties,
                    parse_stage_proto(input_stage, inputs)?,
                )))
            }
            DistributedExecNode::Broadcast(BroadcastExecProto {
                consumer_task_count,
            }) => {
                if inputs.len() != 1 {
                    return Err(proto_error(format!(
                        "BroadcastExec expects exactly one child, got {}",
                        inputs.len()
                    )));
                }

                let child = inputs.first().unwrap();
                Ok(Arc::new(BroadcastExec::new(
                    child.clone(),
                    consumer_task_count as usize,
                )))
            }
            DistributedExecNode::ChildrenIsolatorUnion(ChildrenIsolatorUnionExecProto {
                partition_count,
                task_idx_map,
                child_annotations,
            }) => {
                // Building a UnionExec just to get the properties out of it is not the most
                // efficient thing to do. However, it's the easiest way of getting the properties
                // for the ChildrenIsolatorUnionExec without copy-pasting in this project
                // all the machinery that builds them for UnionExec.
                let mut properties = UnionExec::try_new(inputs.to_vec())?
                    .properties()
                    .as_ref()
                    .clone();
                properties.partitioning =
                    Partitioning::UnknownPartitioning(partition_count as usize);

                Ok(Arc::new(ChildrenIsolatorUnionExec {
                    properties: Arc::new(properties),
                    metrics: Default::default(),
                    children: inputs.to_vec(),
                    child_annotations: child_annotations
                        .iter()
                        .cloned()
                        .map(parse_task_count_annotation)
                        .collect::<Result<Vec<_>>>()?,
                    task_idx_map: task_idx_map
                        .iter()
                        .map(|entry| {
                            entry
                                .child_ctx
                                .iter()
                                .map(|child_ctx| {
                                    (
                                        child_ctx.child_idx as usize,
                                        DistributedTaskContext {
                                            task_index: child_ctx.task_idx as usize,
                                            task_count: child_ctx.task_count as usize,
                                        },
                                    )
                                })
                                .collect_vec()
                        })
                        .collect(),
                }))
            }
            DistributedExecNode::Sampler(SamplerExecProto {}) => {
                Ok(Arc::new(SamplerExec::new(require_one_child(inputs)?)))
            }
        }
    }

    fn try_encode(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        fn encode_stage_proto(stage: &Stage) -> StageProto {
            match stage {
                Stage::Local(local) => StageProto {
                    query_id: serialize_uuid(&local.query_id).into(),
                    num: local.num as u64,
                    tasks: vec![ExecutionTaskProto::default(); local.tasks],
                },
                Stage::Remote(remote) => {
                    let mut tasks = Vec::with_capacity(remote.workers.len());
                    for worker in &remote.workers {
                        tasks.push(ExecutionTaskProto {
                            url_str: Some(worker.to_string()),
                        })
                    }
                    StageProto {
                        query_id: serialize_uuid(&remote.query_id).into(),
                        num: remote.num as u64,
                        tasks,
                    }
                }
            }
        }

        if let Some(node) = node.downcast_ref::<NetworkShuffleExec>() {
            let (two_phase, salt) = match &node.mode {
                ShuffleMode::Direct => (false, 0u64),
                ShuffleMode::TwoPhase { salt } => (true, *salt),
            };
            let ordering = node
                .properties()
                .output_ordering()
                .map(|ordering| {
                    serialize_physical_sort_exprs(ordering.iter().cloned(), self, proto_converter)
                })
                .transpose()?
                .unwrap_or_default();
            let is_range = matches!(node.producer_partitioning, Partitioning::Range(_));
            let inner = NetworkShuffleExecProto {
                schema: Some(node.schema().try_into()?),
                partitioning: Some(serialize_partitioning(
                    &node.producer_partitioning,
                    self,
                    proto_converter,
                )?),
                input_stage: Some(encode_stage_proto(node.input_stage())),
                equivalence_classes: serialize_equivalence_group(
                    node.properties().equivalence_properties(),
                    self,
                    proto_converter,
                )?,
                two_phase,
                salt,
                ordering,
                output_partitioning: if is_range {
                    Some(serialize_partitioning(
                        node.properties().output_partitioning(),
                        self,
                        proto_converter,
                    )?)
                } else {
                    None
                },
                producer_input_partitioning: node
                    .producer_input_range
                    .as_ref()
                    .map(|range| {
                        serialize_partitioning(
                            &Partitioning::Range(range.clone()),
                            self,
                            proto_converter,
                        )
                    })
                    .transpose()?,
            };

            let node = if is_range {
                DistributedExecNode::NetworkRangeShuffle(inner)
            } else {
                DistributedExecNode::NetworkHashShuffle(inner)
            };
            let wrapper = DistributedExecProto { node: Some(node) };

            wrapper.encode(buf).map_err(|e| proto_error(format!("{e}")))
        } else if let Some(node) = node.downcast_ref::<NetworkCoalesceExec>() {
            let is_range = matches!(node.properties().partitioning, Partitioning::Range(_));
            let ordering = match (is_range, node.properties().output_ordering()) {
                (true, Some(ordering)) => {
                    serialize_physical_sort_exprs(ordering.iter().cloned(), self, proto_converter)?
                }
                _ => vec![],
            };
            let inner = NetworkCoalesceExecProto {
                schema: Some(node.schema().try_into()?),
                partitioning: Some(serialize_partitioning(
                    node.properties().output_partitioning(),
                    self,
                    proto_converter,
                )?),
                input_stage: Some(encode_stage_proto(node.input_stage())),
                equivalence_classes: serialize_equivalence_group(
                    node.properties().equivalence_properties(),
                    self,
                    proto_converter,
                )?,
                ordering,
            };

            let node = if is_range {
                DistributedExecNode::NetworkRangeCoalesce(inner)
            } else {
                DistributedExecNode::NetworkCoalesceTasks(inner)
            };
            let wrapper = DistributedExecProto { node: Some(node) };

            wrapper.encode(buf).map_err(|e| proto_error(format!("{e}")))
        } else if let Some(node) = node.downcast_ref::<NetworkBroadcastExec>() {
            let inner = NetworkBroadcastExecProto {
                schema: Some(node.schema().try_into()?),
                partitioning: Some(serialize_partitioning(
                    node.properties().output_partitioning(),
                    self,
                    proto_converter,
                )?),
                input_stage: Some(encode_stage_proto(node.input_stage())),
                equivalence_classes: serialize_equivalence_group(
                    node.properties().equivalence_properties(),
                    self,
                    proto_converter,
                )?,
            };

            let wrapper = DistributedExecProto {
                node: Some(DistributedExecNode::NetworkBroadcast(inner)),
            };

            wrapper.encode(buf).map_err(|e| proto_error(format!("{e}")))
        } else if let Some(node) = node.downcast_ref::<BroadcastExec>() {
            let inner = BroadcastExecProto {
                consumer_task_count: node.consumer_task_count() as u64,
            };

            let wrapper = DistributedExecProto {
                node: Some(DistributedExecNode::Broadcast(inner)),
            };

            wrapper.encode(buf).map_err(|e| proto_error(format!("{e}")))
        } else if let Some(node) = node.downcast_ref::<ChildrenIsolatorUnionExec>() {
            let inner = ChildrenIsolatorUnionExecProto {
                partition_count: node.properties().output_partitioning().partition_count() as u64,
                task_idx_map: node
                    .task_idx_map
                    .iter()
                    .map(|v| TaskIdxMapEntryProto {
                        child_ctx: v
                            .iter()
                            .map(|(child_idx, task_ctx)| ChildIdxWithTaskContextProto {
                                child_idx: *child_idx as u64,
                                task_idx: task_ctx.task_index as u64,
                                task_count: task_ctx.task_count as u64,
                            })
                            .collect_vec(),
                    })
                    .collect_vec(),
                child_annotations: node
                    .child_annotations
                    .iter()
                    .copied()
                    .map(serialize_task_count_annotation)
                    .collect_vec(),
            };

            let wrapper = DistributedExecProto {
                node: Some(DistributedExecNode::ChildrenIsolatorUnion(inner)),
            };

            wrapper.encode(buf).map_err(|e| proto_error(format!("{e}")))
        } else if let Some(_node) = node.downcast_ref::<SamplerExec>() {
            let inner = SamplerExecProto {};

            let wrapper = DistributedExecProto {
                node: Some(DistributedExecNode::Sampler(inner)),
            };

            wrapper.encode(buf).map_err(|e| proto_error(format!("{e}")))
        } else {
            Err(proto_error(format!("Unexpected plan {}", node.name())))
        }
    }
}

fn serialize_equivalence_group(
    properties: &EquivalenceProperties,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<Vec<EquivalenceClassProto>> {
    properties
        .eq_group()
        .iter()
        .map(|class| {
            let expressions = class
                .iter()
                .map(|expr| proto_converter.physical_expr_to_proto(expr, codec))
                .collect::<Result<Vec<_>>>()?;
            let constant = match class
                .canonical_expr()
                .and_then(|expr| properties.eq_group().is_expr_constant(expr))
            {
                None => None,
                Some(AcrossPartitions::Heterogeneous) => {
                    Some(AcrossPartitionsProto::Heterogeneous(()))
                }
                Some(AcrossPartitions::Uniform(None)) => {
                    Some(AcrossPartitionsProto::UniformUnknown(()))
                }
                Some(AcrossPartitions::Uniform(Some(value))) => {
                    Some(AcrossPartitionsProto::UniformValue((&value).try_into()?))
                }
            };
            Ok(EquivalenceClassProto {
                expressions,
                constant,
            })
        })
        .collect()
}

fn parse_equivalence_properties(
    equivalence_classes: Vec<EquivalenceClassProto>,
    schema: SchemaRef,
    decode_ctx: &PhysicalPlanDecodeContext<'_>,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<EquivalenceProperties> {
    let mut classes = Vec::with_capacity(equivalence_classes.len());
    let mut constants = Vec::new();
    for class in equivalence_classes {
        let expressions = class
            .expressions
            .iter()
            .map(|expr| proto_converter.proto_to_physical_expr(expr, schema.as_ref(), decode_ctx))
            .collect::<Result<Vec<_>>>()?;
        if let Some(constant) = class.constant {
            let expr = expressions.first().ok_or_else(|| {
                internal_datafusion_err!("Constant equivalence class has no expressions")
            })?;
            let across = match constant {
                AcrossPartitionsProto::Heterogeneous(()) => AcrossPartitions::Heterogeneous,
                AcrossPartitionsProto::UniformUnknown(()) => AcrossPartitions::Uniform(None),
                AcrossPartitionsProto::UniformValue(value) => {
                    AcrossPartitions::Uniform(Some((&value).try_into()?))
                }
            };
            constants.push(ConstExpr::new(Arc::clone(expr), across));
        }
        classes.push(EquivalenceClass::new(expressions));
    }

    let mut properties = EquivalenceProperties::new(schema);
    properties.add_equivalence_group(EquivalenceGroup::new(classes))?;
    // Singleton column classes are otherwise discarded as trivial during reconstruction.
    properties.add_constants(constants)?;
    Ok(properties)
}

fn parse_task_count_annotation(value: TaskCountAnnotationProto) -> Result<TaskCountAnnotation> {
    // Keep decoding the existing protobuf fields, including older annotations containing both
    // a minimum and an exact count. `merge` validates that the exact count satisfies the minimum.
    let mut annotation = TaskCountAnnotation::soft(value.soft);
    if let Some(min) = value.min {
        let min = NonZeroUsize::new(min as usize)
            .ok_or_else(|| internal_datafusion_err!("Task-count minimum must be nonzero"))?;
        annotation = TaskCountAnnotation::min(min, value.soft);
    }
    if let Some(max) = value.max {
        let max = NonZeroUsize::new(max as usize)
            .ok_or_else(|| internal_datafusion_err!("Task-count maximum must be nonzero"))?;
        annotation = annotation.merge(TaskCountAnnotation::max(max, value.soft))?;
    }
    if let Some(exact) = value.hard {
        let exact = NonZeroUsize::new(exact as usize)
            .ok_or_else(|| internal_datafusion_err!("Exact task count must be nonzero"))?;
        annotation = annotation.merge(TaskCountAnnotation::exact(exact, value.soft))?;
    }
    Ok(annotation)
}

fn serialize_task_count_annotation(value: TaskCountAnnotation) -> TaskCountAnnotationProto {
    let (hard, min, max) = match value.restriction {
        TaskCountRestriction::None => (None, None, None),
        TaskCountRestriction::Exact(exact) => (Some(exact.get() as u64), None, None),
        TaskCountRestriction::Min(min) => (None, Some(min.get() as u64), None),
        TaskCountRestriction::Max(max) => (None, None, Some(max.get() as u64)),
        TaskCountRestriction::Range(min, max) => {
            (None, Some(min.get() as u64), Some(max.get() as u64))
        }
    };
    TaskCountAnnotationProto {
        soft: value.soft,
        hard,
        min,
        max,
    }
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct StageProto {
    /// Our query id
    #[prost(bytes, tag = "1")]
    pub query_id: Bytes,
    /// Our stage number
    #[prost(uint64, tag = "2")]
    pub num: u64,
    /// Our tasks which tell us how finely grained to execute the partitions in
    /// the plan
    #[prost(message, repeated, tag = "3")]
    pub tasks: Vec<ExecutionTaskProto>,
    // Tag 4 was dynamic_filter_anchors. Do not reuse it.
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ExecutionTaskProto {
    /// The url of the worker that will execute this task.  A None value is interpreted as
    /// unassigned.
    #[prost(string, optional, tag = "1")]
    pub url_str: Option<String>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct DistributedExecProto {
    #[prost(oneof = "DistributedExecNode", tags = "1, 2, 3, 4, 5, 6, 7, 8, 9")]
    pub node: Option<DistributedExecNode>,
}

#[derive(Clone, PartialEq, prost::Oneof)]
pub enum DistributedExecNode {
    #[prost(message, tag = "1")]
    NetworkHashShuffle(NetworkShuffleExecProto),
    #[prost(message, tag = "2")]
    NetworkCoalesceTasks(NetworkCoalesceExecProto),
    // reserved 3
    #[prost(message, tag = "4")]
    ChildrenIsolatorUnion(ChildrenIsolatorUnionExecProto),
    #[prost(message, tag = "5")]
    NetworkBroadcast(NetworkBroadcastExecProto),
    #[prost(message, tag = "6")]
    Broadcast(BroadcastExecProto),
    #[prost(message, tag = "7")]
    Sampler(SamplerExecProto),
    /// Range shuffles use task-local slices of global split points instead of hash scaling.
    /// A distinct variant makes older workers reject unsupported range shuffles at decode time.
    #[prost(message, tag = "8")]
    NetworkRangeShuffle(NetworkShuffleExecProto),
    /// Global range IDs require different routing from tag 2's flat task-local indices.
    /// A distinct variant makes older workers reject unsupported range gathers.
    #[prost(message, tag = "9")]
    NetworkRangeCoalesce(NetworkCoalesceExecProto),
}

/// Protobuf representation of the [NetworkShuffleExec] physical node. It serves as
/// an intermediate format for serializing/deserializing [NetworkShuffleExec] nodes
/// to send them over the wire.
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct NetworkShuffleExecProto {
    #[prost(message, optional, tag = "1")]
    schema: Option<protobuf::Schema>,
    #[prost(message, optional, tag = "2")]
    partitioning: Option<protobuf::Partitioning>,
    #[prost(message, optional, tag = "3")]
    input_stage: Option<StageProto>,
    #[prost(message, repeated, tag = "4")]
    equivalence_classes: Vec<EquivalenceClassProto>,
    #[prost(bool, tag = "5")]
    two_phase: bool,
    /// Salt value used in TwoPhase mode; ignored when `two_phase` is false.
    #[prost(uint64, tag = "6")]
    salt: u64,
    /// Sort expressions preserved across tasks and used by workers to sort-merge streams.
    #[prost(message, repeated, tag = "7")]
    ordering: Vec<protobuf::PhysicalSortExprNode>,
    /// Task-local range partitioning. `partitioning` retains the complete global layout.
    /// Present only on [DistributedExecNode::NetworkRangeShuffle].
    #[prost(message, optional, tag = "8")]
    output_partitioning: Option<protobuf::Partitioning>,
    /// Complete global input range partitioning of the producer stage before task specialization.
    /// Present only for multi-task same-key range-to-range shuffles.
    #[prost(message, optional, tag = "9")]
    producer_input_partitioning: Option<protobuf::Partitioning>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct EquivalenceClassProto {
    /// Expressions known to produce equal values.
    #[prost(message, repeated, tag = "1")]
    expressions: Vec<protobuf::PhysicalExprNode>,
    /// Constant metadata can exist without a literal in the expression list.
    #[prost(oneof = "AcrossPartitionsProto", tags = "2, 3, 4")]
    constant: Option<AcrossPartitionsProto>,
}

#[derive(Clone, PartialEq, ::prost::Oneof)]
pub enum AcrossPartitionsProto {
    #[prost(message, tag = "2")]
    Heterogeneous(()),
    #[prost(message, tag = "3")]
    UniformUnknown(()),
    #[prost(message, tag = "4")]
    UniformValue(protobuf::ScalarValue),
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ChildrenIsolatorUnionExecProto {
    #[prost(uint64, tag = "1")]
    partition_count: u64,
    #[prost(message, repeated, tag = "2")]
    task_idx_map: Vec<TaskIdxMapEntryProto>,
    #[prost(message, repeated, tag = "3")]
    child_annotations: Vec<TaskCountAnnotationProto>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct TaskCountAnnotationProto {
    #[prost(double, tag = "1")]
    soft: f64,
    #[prost(uint64, optional, tag = "2")]
    hard: Option<u64>,
    #[prost(uint64, optional, tag = "3")]
    min: Option<u64>,
    #[prost(uint64, optional, tag = "4")]
    max: Option<u64>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct TaskIdxMapEntryProto {
    #[prost(message, repeated, tag = "1")]
    child_ctx: Vec<ChildIdxWithTaskContextProto>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ChildIdxWithTaskContextProto {
    #[prost(uint64, tag = "1")]
    child_idx: u64,
    #[prost(uint64, tag = "2")]
    task_idx: u64,
    #[prost(uint64, tag = "3")]
    task_count: u64,
}

fn new_network_shuffle_exec(
    partitioning: Partitioning,
    equivalence_properties: EquivalenceProperties,
    input_stage: Stage,
    mode: ShuffleMode,
) -> NetworkShuffleExec {
    let producer_tasks = input_stage.task_count();
    let advertised_partitioning = match &mode {
        ShuffleMode::Direct => partitioning.clone(),
        ShuffleMode::TwoPhase { .. } => Partitioning::UnknownPartitioning(producer_tasks),
    };
    let properties = Arc::new(PlanProperties::new(
        equivalence_properties,
        advertised_partitioning,
        EmissionType::Incremental,
        Boundedness::Bounded,
    ));
    NetworkShuffleExec {
        properties,
        producer_partitioning: partitioning,
        producer_input_range: None,
        worker_connections: WorkerConnectionPool::new(input_stage.task_count()),
        input_stage,
        mode,
    }
}

/// Protobuf representation of [NetworkCoalesceExec], shared by flat and global-range gathers.
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct NetworkCoalesceExecProto {
    #[prost(message, optional, tag = "1")]
    schema: Option<protobuf::Schema>,
    #[prost(message, optional, tag = "2")]
    partitioning: Option<protobuf::Partitioning>,
    #[prost(message, optional, tag = "3")]
    input_stage: Option<StageProto>,
    #[prost(message, repeated, tag = "4")]
    equivalence_classes: Vec<EquivalenceClassProto>,
    /// Row ordering within each partition, independent of the range-key ordering.
    #[prost(message, repeated, tag = "5")]
    ordering: Vec<protobuf::PhysicalSortExprNode>,
}

fn new_network_coalesce_tasks_exec(
    partitioning: Partitioning,
    equivalence_properties: EquivalenceProperties,
    input_stage: Stage,
) -> NetworkCoalesceExec {
    NetworkCoalesceExec {
        properties: Arc::new(PlanProperties::new(
            equivalence_properties,
            partitioning,
            EmissionType::Incremental,
            Boundedness::Bounded,
        )),
        worker_connections: WorkerConnectionPool::new(input_stage.task_count()),
        input_stage,
    }
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct NetworkBroadcastExecProto {
    #[prost(message, optional, tag = "1")]
    schema: Option<protobuf::Schema>,
    #[prost(message, optional, tag = "2")]
    partitioning: Option<protobuf::Partitioning>,
    #[prost(message, optional, tag = "3")]
    input_stage: Option<StageProto>,
    #[prost(message, repeated, tag = "4")]
    equivalence_classes: Vec<EquivalenceClassProto>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct BroadcastExecProto {
    #[prost(uint64, tag = "1")]
    pub consumer_task_count: u64,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct SamplerExecProto {}

fn new_network_broadcast_exec(
    partitioning: Partitioning,
    equivalence_properties: EquivalenceProperties,
    input_stage: Stage,
) -> NetworkBroadcastExec {
    NetworkBroadcastExec {
        properties: Arc::new(PlanProperties::new(
            equivalence_properties,
            partitioning,
            EmissionType::Incremental,
            Boundedness::Bounded,
        )),
        worker_connections: WorkerConnectionPool::new(input_stage.task_count()),
        input_stage,
    }
}

#[cfg(test)]
mod tests {
    use super::super::physical_plan::new_proto_converter as default_proto_converter;
    use super::*;

    use crate::execution_plans::PRODUCER_SALT_DEFAULT;

    const DEFAULT_MODE: ShuffleMode = ShuffleMode::Direct;
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::ScalarValue;
    use datafusion::physical_expr::{LexOrdering, PhysicalExpr};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::prelude::SessionContext;
    use datafusion::{
        physical_expr::{
            Partitioning, PhysicalSortExpr,
            expressions::{Column, col},
        },
        physical_plan::{
            ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions, displayable,
            sorts::sort::SortExec, union::UnionExec,
        },
    };

    fn empty_exec() -> Arc<dyn ExecutionPlan> {
        Arc::new(EmptyExec::new(SchemaRef::new(Schema::empty())))
    }

    fn dummy_stage() -> Stage {
        Stage::Remote(RemoteStage {
            query_id: Default::default(),
            num: 0,
            workers: vec![],
            runtime_stats: Arc::new(RuntimeStatistics::default()),
            coordinator_info: None,
        })
    }

    fn dummy_stage_with_plan() -> Stage {
        Stage::Local(LocalStage {
            query_id: Default::default(),
            num: 0,
            plan: empty_exec(),
            tasks: 1,
            metrics_set: Default::default(),
        })
    }

    fn schema_i32(name: &str) -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new(name, DataType::Int32, false)]))
    }

    fn repr(plan: &Arc<dyn ExecutionPlan>) -> String {
        displayable(plan.as_ref()).indent(true).to_string()
    }

    fn create_context() -> Arc<TaskContext> {
        SessionContext::new().task_ctx()
    }

    #[test]
    fn test_roundtrip_single_flight() -> datafusion::common::Result<()> {
        let codec = DistributedCodec;
        let ctx = create_context();

        let schema = schema_i32("a");
        let part = Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 4);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(new_network_shuffle_exec(
            part,
            EquivalenceProperties::new(schema),
            dummy_stage(),
            DEFAULT_MODE,
        ));

        let mut buf = Vec::new();
        codec.try_encode(plan.clone(), &mut buf, &default_proto_converter())?;

        let decoded = codec.try_decode(&buf, &[], &ctx, &default_proto_converter())?;
        assert_eq!(repr(&plan), repr(&decoded));

        Ok(())
    }

    #[test]
    fn test_roundtrip_union() -> datafusion::common::Result<()> {
        let codec = DistributedCodec;
        let ctx = create_context();

        let schema = schema_i32("c");
        let left = Arc::new(new_network_shuffle_exec(
            Partitioning::RoundRobinBatch(2),
            EquivalenceProperties::new(schema.clone()),
            dummy_stage(),
            DEFAULT_MODE,
        ));
        let right = Arc::new(new_network_shuffle_exec(
            Partitioning::RoundRobinBatch(2),
            EquivalenceProperties::new(schema.clone()),
            dummy_stage(),
            DEFAULT_MODE,
        ));

        let union = UnionExec::try_new(vec![left.clone(), right.clone()])?;
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(NetworkCoalesceExec::try_new(union.clone(), 1, 1)?);

        let mut buf = Vec::new();
        codec.try_encode(plan.clone(), &mut buf, &default_proto_converter())?;

        let decoded = codec.try_decode(&buf, &[union], &ctx, &default_proto_converter())?;
        assert_eq!(repr(&plan), repr(&decoded));

        Ok(())
    }

    #[test]
    fn test_roundtrip_sort_flight() -> datafusion::common::Result<()> {
        let codec = DistributedCodec;
        let ctx = create_context();

        let schema = schema_i32("d");
        let flight = Arc::new(new_network_shuffle_exec(
            Partitioning::UnknownPartitioning(1),
            EquivalenceProperties::new(schema.clone()),
            dummy_stage(),
            DEFAULT_MODE,
        ));

        let sort_expr = PhysicalSortExpr {
            expr: col("d", &schema)?,
            options: Default::default(),
        };
        let sort = Arc::new(SortExec::new(
            LexOrdering::new(vec![sort_expr]).unwrap(),
            flight.clone(),
        ));

        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(NetworkCoalesceExec::try_new(sort.clone(), 1, 1)?);

        let mut buf = Vec::new();
        codec.try_encode(plan.clone(), &mut buf, &default_proto_converter())?;

        let decoded = codec.try_decode(&buf, &[sort], &ctx, &default_proto_converter())?;
        assert_eq!(repr(&plan), repr(&decoded));

        Ok(())
    }

    #[test]
    fn test_roundtrip_single_flight_coalesce() -> datafusion::common::Result<()> {
        let codec = DistributedCodec;
        let ctx = create_context();

        let schema = schema_i32("e");
        let plan: Arc<dyn ExecutionPlan> = Arc::new(new_network_coalesce_tasks_exec(
            Partitioning::RoundRobinBatch(3),
            EquivalenceProperties::new(schema),
            dummy_stage(),
        ));

        let mut buf = Vec::new();
        codec.try_encode(plan.clone(), &mut buf, &default_proto_converter())?;

        let decoded = codec.try_decode(&buf, &[], &ctx, &default_proto_converter())?;
        assert_eq!(repr(&plan), repr(&decoded));

        Ok(())
    }

    #[test]
    fn test_roundtrip_single_flight_with_plan() -> datafusion::common::Result<()> {
        let codec = DistributedCodec;
        let ctx = create_context();

        let schema = schema_i32("a");
        let part = Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 4);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(new_network_shuffle_exec(
            part,
            EquivalenceProperties::new(schema),
            dummy_stage_with_plan(),
            DEFAULT_MODE,
        ));

        let mut buf = Vec::new();
        codec.try_encode(plan.clone(), &mut buf, &default_proto_converter())?;

        let decoded = codec.try_decode(&buf, &[empty_exec()], &ctx, &default_proto_converter())?;
        assert_eq!(repr(&plan), repr(&decoded));

        Ok(())
    }

    #[test]
    fn test_roundtrip_single_flight_coalesce_with_plan() -> datafusion::common::Result<()> {
        let codec = DistributedCodec;
        let ctx = create_context();

        let schema = schema_i32("e");
        let plan: Arc<dyn ExecutionPlan> = Arc::new(new_network_coalesce_tasks_exec(
            Partitioning::RoundRobinBatch(3),
            EquivalenceProperties::new(schema),
            dummy_stage_with_plan(),
        ));

        let mut buf = Vec::new();
        codec.try_encode(plan.clone(), &mut buf, &default_proto_converter())?;

        let decoded = codec.try_decode(&buf, &[empty_exec()], &ctx, &default_proto_converter())?;
        assert_eq!(repr(&plan), repr(&decoded));

        Ok(())
    }

    #[test]
    fn test_roundtrip_flight_coalesce() -> datafusion::common::Result<()> {
        let codec = DistributedCodec;
        let ctx = create_context();

        let schema = schema_i32("f");
        let flight = Arc::new(new_network_coalesce_tasks_exec(
            Partitioning::UnknownPartitioning(1),
            EquivalenceProperties::new(schema),
            dummy_stage(),
        ));

        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(NetworkCoalesceExec::try_new(flight.clone(), 1, 1)?);

        let mut buf = Vec::new();
        codec.try_encode(plan.clone(), &mut buf, &default_proto_converter())?;

        let decoded = codec.try_decode(&buf, &[flight], &ctx, &default_proto_converter())?;
        assert_eq!(repr(&plan), repr(&decoded));

        Ok(())
    }

    #[test]
    fn test_roundtrip_union_coalesce() -> datafusion::common::Result<()> {
        let codec = DistributedCodec;
        let ctx = create_context();

        let schema = schema_i32("g");
        let left = Arc::new(new_network_coalesce_tasks_exec(
            Partitioning::RoundRobinBatch(2),
            EquivalenceProperties::new(schema.clone()),
            dummy_stage(),
        ));
        let right = Arc::new(new_network_coalesce_tasks_exec(
            Partitioning::RoundRobinBatch(2),
            EquivalenceProperties::new(schema.clone()),
            dummy_stage(),
        ));

        let union = UnionExec::try_new(vec![left.clone(), right.clone()])?;
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(NetworkCoalesceExec::try_new(union.clone(), 1, 1)?);

        let mut buf = Vec::new();
        codec.try_encode(plan.clone(), &mut buf, &default_proto_converter())?;

        let decoded = codec.try_decode(&buf, &[union], &ctx, &default_proto_converter())?;
        assert_eq!(repr(&plan), repr(&decoded));

        Ok(())
    }

    #[test]
    fn test_roundtrip_children_isolator_union() -> datafusion::common::Result<()> {
        let codec = DistributedCodec;
        let ctx = create_context();

        let schema = schema_i32("h");
        let annotations = vec![
            TaskCountAnnotation::min(NonZeroUsize::new(4).unwrap(), 3.0),
            TaskCountAnnotation::exact(NonZeroUsize::MIN, 1.0),
            // A heavy soft estimate capped well below its share, so losing the max on decode
            // would change the rebuilt task map.
            TaskCountAnnotation::max(NonZeroUsize::MIN, 9.0),
            TaskCountAnnotation::try_range(
                NonZeroUsize::new(2).unwrap(),
                NonZeroUsize::new(3).unwrap(),
                2.0,
            )?,
        ];
        let children = annotations
            .iter()
            .map(|_| {
                Arc::new(new_network_shuffle_exec(
                    Partitioning::RoundRobinBatch(2),
                    EquivalenceProperties::new(schema.clone()),
                    dummy_stage(),
                    DEFAULT_MODE,
                )) as Arc<dyn ExecutionPlan>
            })
            .collect::<Vec<_>>();

        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(ChildrenIsolatorUnionExec::from_children_and_annotations(
                children.clone(),
                annotations.clone(),
                4,
            )?);

        let mut buf = Vec::new();
        codec.try_encode(plan.clone(), &mut buf, &default_proto_converter())?;

        let decoded = codec.try_decode(&buf, &children, &ctx, &default_proto_converter())?;
        assert_eq!(repr(&plan), repr(&decoded));
        let decoded_union = decoded
            .downcast_ref::<ChildrenIsolatorUnionExec>()
            .expect("decoded union");
        for (decoded, original) in decoded_union.child_annotations.iter().zip(&annotations) {
            assert_eq!(decoded.soft, original.soft);
            assert_eq!(decoded.restriction, original.restriction);
        }
        let rebuilt = Arc::clone(&decoded).replace_children(
            decoded.children().into_iter().map(Arc::clone).collect(),
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        assert_eq!(repr(&decoded), repr(&rebuilt));

        Ok(())
    }

    #[test]
    fn test_roundtrip_network_boundaries_preserves_equivalence_group()
    -> datafusion::common::Result<()> {
        let codec = DistributedCodec;
        let ctx = create_context();
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c0", DataType::Int32, true),
            Field::new("c1", DataType::Int32, true),
            Field::new("c2", DataType::Int32, true),
            Field::new("c3", DataType::Int32, true),
        ]));
        let a: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
        let b: Arc<dyn PhysicalExpr> = Arc::new(Column::new("b", 1));

        let mut equivalence_properties = EquivalenceProperties::new(schema.clone());
        equivalence_properties.add_equal_conditions(a.clone(), b.clone())?;
        equivalence_properties.add_ordering([PhysicalSortExpr::new_default(a.clone())]);

        let constants = [
            AcrossPartitions::Uniform(Some(ScalarValue::Int32(Some(7)))),
            AcrossPartitions::Uniform(Some(ScalarValue::Int32(None))),
            AcrossPartitions::Uniform(None),
            AcrossPartitions::Heterogeneous,
        ];
        let constants = constants
            .into_iter()
            .enumerate()
            .map(|(i, across)| {
                ConstExpr::new(Arc::new(Column::new(&format!("c{i}"), i + 2)), across)
            })
            .collect::<Vec<_>>();
        equivalence_properties.add_constants(constants.clone())?;

        let plans: Vec<(&str, Arc<dyn ExecutionPlan>)> = vec![
            (
                "shuffle",
                Arc::new(new_network_shuffle_exec(
                    Partitioning::UnknownPartitioning(1),
                    equivalence_properties.clone(),
                    dummy_stage(),
                    DEFAULT_MODE,
                )),
            ),
            (
                "coalesce",
                Arc::new(new_network_coalesce_tasks_exec(
                    Partitioning::UnknownPartitioning(1),
                    equivalence_properties.clone(),
                    dummy_stage(),
                )),
            ),
            (
                "broadcast",
                Arc::new(new_network_broadcast_exec(
                    Partitioning::UnknownPartitioning(1),
                    equivalence_properties,
                    dummy_stage(),
                )),
            ),
        ];

        for (name, plan) in plans {
            if name == "shuffle" {
                assert!(plan.properties().output_ordering().is_some());
            }

            let mut buf = Vec::new();
            codec.try_encode(plan.clone(), &mut buf, &default_proto_converter())?;
            let decoded = codec.try_decode(&buf, &[], &ctx, &default_proto_converter())?;

            assert!(
                decoded
                    .properties()
                    .equivalence_properties()
                    .eq_group()
                    .exprs_equal(&a, &b),
                "{name} lost the equivalence relationship"
            );
            assert_eq!(
                decoded.properties().equivalence_properties().constants(),
                constants,
                "{name} lost constant metadata"
            );
            if name == "shuffle" {
                assert_eq!(
                    decoded.properties().output_ordering(),
                    plan.properties().output_ordering(),
                    "shuffle should preserve its input ordering"
                );
            }
        }

        Ok(())
    }

    #[test]
    fn test_roundtrip_salted_shuffle() -> datafusion::common::Result<()> {
        let codec = DistributedCodec;
        let ctx = create_context();

        let schema = schema_i32("a");
        // Use a non-default salt to confirm the exact value survives serialization.
        let salt = PRODUCER_SALT_DEFAULT.wrapping_add(1);
        let part = Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 4);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(new_network_shuffle_exec(
            part,
            EquivalenceProperties::new(schema),
            dummy_stage(),
            ShuffleMode::TwoPhase { salt },
        ));

        let mut buf = Vec::new();
        codec.try_encode(plan.clone(), &mut buf, &default_proto_converter())?;
        let decoded = codec.try_decode(&buf, &[], &ctx, &default_proto_converter())?;

        assert_eq!(repr(&plan), repr(&decoded));

        let decoded_exec = decoded.downcast_ref::<NetworkShuffleExec>().unwrap();
        assert!(
            matches!(decoded_exec.mode, ShuffleMode::TwoPhase { salt: s } if s == salt),
            "salt value was not preserved through encode/decode"
        );
        // producer_partitioning (Hash(_, 4)) must survive even though the advertised
        // partitioning is UnknownPartitioning
        assert_eq!(
            decoded_exec.producer_partitioning.partition_count(),
            4,
            "producer_partitioning partition count was not preserved through encode/decode"
        );

        Ok(())
    }

    #[test]
    fn test_roundtrip_salted_shuffle_with_plan() -> datafusion::common::Result<()> {
        let codec = DistributedCodec;
        let ctx = create_context();

        let schema = schema_i32("a");
        let salt = PRODUCER_SALT_DEFAULT;
        let part = Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 3);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(new_network_shuffle_exec(
            part,
            EquivalenceProperties::new(schema),
            dummy_stage_with_plan(),
            ShuffleMode::TwoPhase { salt },
        ));

        let mut buf = Vec::new();
        codec.try_encode(plan.clone(), &mut buf, &default_proto_converter())?;
        let decoded = codec.try_decode(&buf, &[empty_exec()], &ctx, &default_proto_converter())?;

        assert_eq!(repr(&plan), repr(&decoded));

        let decoded_exec = decoded.downcast_ref::<NetworkShuffleExec>().unwrap();
        assert!(
            matches!(decoded_exec.mode, ShuffleMode::TwoPhase { salt: s } if s == salt),
            "salt value was not preserved through encode/decode"
        );
        assert_eq!(
            decoded_exec.producer_partitioning.partition_count(),
            3,
            "producer_partitioning partition count was not preserved through encode/decode"
        );

        Ok(())
    }

    #[test]
    fn test_roundtrip_range_shuffle_uses_dedicated_variant() -> datafusion::common::Result<()> {
        use datafusion::arrow::compute::SortOptions;
        use datafusion::common::{ScalarValue, SplitPoint};
        use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr, RangePartitioning};

        let codec = DistributedCodec;
        let ctx = create_context();

        let schema = schema_i32("a");
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            Arc::new(Column::new("a", 0)),
            SortOptions::default(),
        )])
        .unwrap();
        let global = RangePartitioning::try_new(
            ordering.clone(),
            vec![
                SplitPoint::new(vec![ScalarValue::Int32(Some(10))]),
                SplitPoint::new(vec![ScalarValue::Int32(Some(20))]),
                SplitPoint::new(vec![ScalarValue::Int32(Some(30))]),
            ],
        )?;
        let local = RangePartitioning::try_new(
            ordering,
            vec![SplitPoint::new(vec![ScalarValue::Int32(Some(10))])],
        )?;
        let mut shuffle = new_network_shuffle_exec(
            Partitioning::Range(global.clone()),
            EquivalenceProperties::new(schema),
            dummy_stage(),
            ShuffleMode::Direct,
        );
        shuffle.properties = Arc::new(
            shuffle
                .properties
                .as_ref()
                .clone()
                .with_partitioning(Partitioning::Range(local.clone())),
        );
        let plan: Arc<dyn ExecutionPlan> = Arc::new(shuffle);

        let mut buf = Vec::new();
        codec.try_encode(plan, &mut buf, &default_proto_converter())?;
        let proto = DistributedExecProto::decode(buf.as_slice()).unwrap();
        assert!(matches!(
            proto.node,
            Some(DistributedExecNode::NetworkRangeShuffle(_))
        ));

        let decoded = codec.try_decode(&buf, &[], &ctx, &default_proto_converter())?;
        let decoded_exec = decoded.downcast_ref::<NetworkShuffleExec>().unwrap();
        assert_eq!(
            decoded_exec.producer_partitioning,
            Partitioning::Range(global)
        );
        assert_eq!(
            decoded_exec.properties.output_partitioning(),
            &Partitioning::Range(local)
        );
        Ok(())
    }

    #[test]
    fn test_roundtrip_range_shuffle_with_producer_input_range() -> datafusion::common::Result<()> {
        use datafusion::arrow::compute::SortOptions;
        use datafusion::common::{ScalarValue, SplitPoint};
        use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr, RangePartitioning};

        let codec = DistributedCodec;
        let ctx = create_context();

        let schema = schema_i32("a");
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            Arc::new(Column::new("a", 0)),
            SortOptions::default(),
        )])
        .unwrap();
        let input_range = RangePartitioning::try_new(
            ordering.clone(),
            vec![
                SplitPoint::new(vec![ScalarValue::Int32(Some(15))]),
                SplitPoint::new(vec![ScalarValue::Int32(Some(45))]),
            ],
        )?;
        let output_range = RangePartitioning::try_new(
            ordering.clone(),
            vec![
                SplitPoint::new(vec![ScalarValue::Int32(Some(10))]),
                SplitPoint::new(vec![ScalarValue::Int32(Some(30))]),
                SplitPoint::new(vec![ScalarValue::Int32(Some(50))]),
            ],
        )?;
        let local_range = RangePartitioning::try_new(
            ordering,
            vec![SplitPoint::new(vec![ScalarValue::Int32(Some(10))])],
        )?;

        let mut shuffle = new_network_shuffle_exec(
            Partitioning::Range(output_range.clone()),
            EquivalenceProperties::new(schema),
            dummy_stage(),
            ShuffleMode::Direct,
        );
        shuffle.producer_input_range = Some(input_range.clone());
        shuffle.properties = Arc::new(
            shuffle
                .properties
                .as_ref()
                .clone()
                .with_partitioning(Partitioning::Range(local_range.clone())),
        );
        let plan: Arc<dyn ExecutionPlan> = Arc::new(shuffle);

        let mut buf = Vec::new();
        codec.try_encode(plan, &mut buf, &default_proto_converter())?;
        let decoded = codec.try_decode(&buf, &[], &ctx, &default_proto_converter())?;

        let decoded_exec = decoded.downcast_ref::<NetworkShuffleExec>().unwrap();
        assert_eq!(
            decoded_exec.producer_partitioning,
            Partitioning::Range(output_range)
        );
        assert_eq!(
            decoded_exec.properties.output_partitioning(),
            &Partitioning::Range(local_range)
        );
        assert_eq!(decoded_exec.producer_input_range, Some(input_range));
        Ok(())
    }
}
