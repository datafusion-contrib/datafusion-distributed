use crate::common::{
    RangePartitionLayout, range_partitionings_compatible, require_one_child,
    slice_range_partitioning,
};
use crate::distributed_planner::ProducerHead;
use crate::execution_plans::common::{
    drain_empty_streams, salted_partitioning, scale_partitioning,
};
use crate::stage::{LocalStage, Stage};
use crate::worker::{PartitionMapping, WorkerConnectionPool};
use crate::{DistributedTaskContext, MaybeEncoded, NetworkBoundary};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, not_impl_err, plan_err};
use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{Partitioning, PhysicalExpr, RangePartitioning};
use datafusion::physical_plan::execution_plan::{Boundedness, CardinalityEffect, EmissionType};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::streaming_merge::StreamingMergeBuilder;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, EmptyRecordBatchStream, ExecutionPlan, PlanProperties,
    Statistics, StatisticsArgs,
};
use std::fmt::Formatter;
use std::sync::Arc;
use uuid::Uuid;

pub const PRODUCER_SALT_DEFAULT: u64 = 0x517cc1b727220a95;

/// Routing strategy between producer and consumer stages.
#[derive(Debug, Clone)]
pub enum ShuffleMode {
    /// Consumers read disjoint global partitions. Hash shuffles multiply the partition count
    /// by the consumer task count; range shuffles divide the original ranges between tasks.
    Direct,
    /// Two-phase: producer hashes (key+salt) into consumer_task_count buckets; each consumer then
    /// re-partitions locally into consumer_partition_count partitions via a RepartitionExec.
    TwoPhase { salt: u64 },
}

/// [ExecutionPlan] implementation that shuffles data across the network in a distributed context.
///
/// The easiest way of thinking about this node is as a plan [RepartitionExec] node that is
/// capable of fanning out the different produced partitions to different tasks.
/// This allows redistributing data across different tasks in different stages, so that different
/// physical machines can make progress on different non-overlapping sets of data.
///
/// This node allows fanning out of data from N tasks to M tasks, with N and M being arbitrary non-zero
/// positive numbers. Here are some examples of how data can be shuffled in different scenarios:
///
/// # 1 to many
///
/// ```text
/// ┌───────────────────────────┐  ┌───────────────────────────┐ ┌───────────────────────────┐     ■
/// │    NetworkShuffleExec     │  │    NetworkShuffleExec     │ │    NetworkShuffleExec     │     │
/// │         (task 1)          │  │         (task 2)          │ │         (task 3)          │     │
/// └┬─┬┬─┬┬─┬──────────────────┘  └─────────┬─┬┬─┬┬─┬─────────┘ └──────────────────┬─┬┬─┬┬─┬┘  Stage N+1
///  │1││2││3│                               │4││5││6│                              │7││8││9│      │
///  └─┘└─┘└─┘                               └─┘└─┘└─┘                              └─┘└─┘└─┘      │
///   ▲  ▲  ▲                                 ▲  ▲  ▲                                ▲  ▲  ▲       ■
///   └──┴──┴────────────────────────┬──┬──┐  │  │  │  ┌──┬──┬───────────────────────┴──┴──┘
///                                  │  │  │  │  │  │  │  │  │                                     ■
///                                 ┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐                                    │
///                                 │1││2││3││4││5││6││7││8││9│                                    │
///                                ┌┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┐                                Stage N
///                                │      RepartitionExec      │                                   │
///                                │         (task 1)          │                                   │
///                                └───────────────────────────┘                                   ■
/// ```
///
/// # many to 1
///
/// ```text
///                                ┌───────────────────────────┐                                   ■
///                                │    NetworkShuffleExec     │                                   │
///                                │         (task 1)          │                                   │
///                                └┬─┬┬─┬┬─┬┬─┬┬─┬┬─┬┬─┬┬─┬┬─┬┘                                Stage N+1
///                                 │1││2││3││4││5││6││7││8││9│                                    │
///                                 └─┘└─┘└─┘└─┘└─┘└─┘└─┘└─┘└─┘                                    │
///                                 ▲▲▲▲▲▲▲▲▲▲▲▲▲▲▲▲▲▲▲▲▲▲▲▲▲▲▲                                    ■
///   ┌──┬──┬──┬──┬──┬──┬──┬──┬─────┴┼┴┴┼┴┴┼┴┴┼┴┴┼┴┴┼┴┴┼┴┴┼┴┴┼┴────┬──┬──┬──┬──┬──┬──┬──┬──┐
///   │  │  │  │  │  │  │  │  │      │  │  │  │  │  │  │  │  │     │  │  │  │  │  │  │  │  │       ■
///  ┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐    ┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐   ┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐      │
///  │1││2││3││4││5││6││7││8││9│    │1││2││3││4││5││6││7││8││9│   │1││2││3││4││5││6││7││8││9│      │
/// ┌┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┐  ┌┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┐ ┌┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┐  Stage N
/// │      RepartitionExec      │  │      RepartitionExec      │ │      RepartitionExec      │     │
/// │         (task 1)          │  │         (task 2)          │ │         (task 3)          │     │
/// └───────────────────────────┘  └───────────────────────────┘ └───────────────────────────┘     ■
/// ```
///
/// # many to many
///
/// ```text
///                    ┌───────────────────────────┐  ┌───────────────────────────┐                ■
///                    │    NetworkShuffleExec     │  │    NetworkShuffleExec     │                │
///                    │         (task 1)          │  │         (task 2)          │                │
///                    └┬─┬┬─┬┬─┬┬─┬───────────────┘  └───────────────┬─┬┬─┬┬─┬┬─┬┘             Stage N+1
///                     │1││2││3││4│                                  │5││6││7││8│                 │
///                     └─┘└─┘└─┘└─┘                                  └─┘└─┘└─┘└─┘                 │
///                     ▲▲▲▲▲▲▲▲▲▲▲▲                                  ▲▲▲▲▲▲▲▲▲▲▲▲                 ■
///     ┌──┬──┬──┬──┬──┬┴┴┼┴┴┼┴┴┴┴┴┴───┬──┬──┬──┬──┬──┬──┬──┬────────┬┴┴┼┴┴┼┴┴┼┴┴┼──┬──┬──┐
///     │  │  │  │  │  │  │  │         │  │  │  │  │  │  │  │        │  │  │  │  │  │  │  │        ■
///    ┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐       ┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐      ┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐┌─┐       │
///    │1││2││3││4││5││6││7││8│       │1││2││3││4││5││6││7││8│      │1││2││3││4││5││6││7││8│       │
/// ┌──┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴─┐  ┌──┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴─┐ ┌──┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴┴─┴─┐  Stage N
/// │      RepartitionExec      │  │      RepartitionExec      │ │      RepartitionExec      │     │
/// │         (task 1)          │  │         (task 2)          │ │         (task 3)          │     │
/// └───────────────────────────┘  └───────────────────────────┘ └───────────────────────────┘     ■
/// ```
///
/// The communication between two stages across a [NetworkShuffleExec] has two implications:
///
/// - Each task in Stage N+1 gathers data from all tasks in Stage N
/// - The total number of partitions across all tasks in Stage N+1 is equal to the
///   number of partitions in a single task in Stage N. (e.g. (1,2,3,4)+(5,6,7,8) = (1,2,3,4,5,6,7,8) )
///   Range shuffles may additionally advertise empty padding partitions to give every
///   consumer the same local partition count.
/// - When input streams carry an output ordering, each partition sort-merges incoming
///   streams from upstream tasks to preserve that ordering across tasks.
///
/// This node has two variants.
/// 1. Pending: acts as a placeholder for the distributed optimization step to mark it as ready.
/// 2. Ready: runs within a distributed stage and queries the next input stage over the network
///    using Arrow Flight.
#[derive(Debug, Clone)]
pub struct NetworkShuffleExec {
    /// the properties we advertise for this execution plan
    pub(crate) properties: Arc<PlanProperties>,
    /// Original partitioning used to construct the producer head. For range shuffles this keeps
    /// all global split points, including boundaries between tasks omitted by `properties`.
    /// In TwoPhase mode `properties` advertises UnknownPartitioning since salt breaks hash
    /// guarantees, so the original hash expressions are retained here too.
    pub(crate) producer_partitioning: Partitioning,
    /// Complete global input range partitioning of the producer stage before task specialization.
    /// Present only for multi-task same-key range-to-range shuffles whose producer stage preserves
    /// [RangePartitionLayout], letting consumers skip disjoint producer tasks and narrow each
    /// producer's [RepartitionExec] to its reachable output range.
    pub(crate) producer_input_range: Option<RangePartitioning>,
    pub(crate) input_stage: Stage,
    pub(crate) worker_connections: WorkerConnectionPool,
    pub(crate) mode: ShuffleMode,
}

struct ShuffleFetches {
    real: Vec<ProducerFetch>,
    empty_drains: Vec<(String, ProducerFetch)>,
}

struct ProducerFetch {
    producer_task: usize,
    mapping: PartitionMapping,
    producer_head: ProducerHead,
}

impl NetworkShuffleExec {
    /// Computes the properties advertised by this [NetworkShuffleExec].
    ///
    /// When `input_task_count > 1`, partition-local equivalence constants from individual
    /// upstream tasks cannot be assumed to hold across tasks and are cleared.
    /// Output ordering is preserved across tasks because [Self::execute] sort-merges incoming
    /// worker streams when sort expressions are present.
    ///
    /// When `input_task_count <= 1`, all batches are received from a single upstream task stream,
    /// so the upstream equivalence properties and constants are preserved as-is.
    pub(crate) fn compute_properties(
        input_properties: &Arc<PlanProperties>,
        input_task_count: usize,
    ) -> Arc<PlanProperties> {
        if input_task_count > 1 {
            let mut eq_properties = input_properties.eq_properties.clone();
            eq_properties.clear_per_partition_constants();
            Arc::new(PlanProperties::new(
                eq_properties,
                input_properties.partitioning.clone(),
                input_properties.emission_type,
                input_properties.boundedness,
            ))
        } else {
            Arc::clone(input_properties)
        }
    }

    pub(crate) fn from_stage(
        input_stage: Stage,
        input_properties: Arc<PlanProperties>,
        global_range_properties: Option<Arc<PlanProperties>>,
    ) -> Self {
        let producer_partitioning = input_properties.partitioning.clone();
        let producer_input_range = match (&producer_partitioning, global_range_properties) {
            (Partitioning::Range(output_range), Some(global_props))
                if input_stage.task_count() > 1 =>
            {
                match &global_props.partitioning {
                    Partitioning::Range(input_range)
                        if range_partitionings_compatible(input_range, output_range) =>
                    {
                        Some(input_range.clone())
                    }
                    _ => None,
                }
            }
            _ => None,
        };
        let base_properties = Arc::new(PlanProperties::new(
            input_properties.equivalence_properties().clone(),
            producer_partitioning.clone(),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let properties = Self::compute_properties(&base_properties, input_stage.task_count());
        Self {
            properties,
            producer_partitioning,
            producer_input_range,
            worker_connections: WorkerConnectionPool::new(input_stage.task_count()),
            input_stage,
            mode: ShuffleMode::Direct,
        }
    }

    /// Returns a copy of this node switched to [ShuffleMode::TwoPhase]. The advertised
    /// partitioning becomes `UnknownPartitioning` since the salt breaks hash guarantees;
    /// a downstream `RepartitionExec` is expected to restore the final partitioning.
    pub(crate) fn to_two_phase_salted(&self) -> Self {
        let output_partitions = self.input_stage.task_count();
        let properties = Arc::new(PlanProperties::new(
            self.properties.equivalence_properties().clone(),
            Partitioning::UnknownPartitioning(output_partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            properties,
            producer_partitioning: self.producer_partitioning.clone(),
            producer_input_range: None,
            worker_connections: self.worker_connections.clone(),
            input_stage: self.input_stage.clone(),
            mode: ShuffleMode::TwoPhase {
                salt: PRODUCER_SALT_DEFAULT,
            },
        }
    }

    /// Advertises this task's slice of a range shuffle while retaining the complete producer
    /// partitioning for routing. Uses [RangePartitionLayout] so a shuffled input stays aligned
    /// slot-for-slot with a colocated range scan.
    pub(crate) fn to_task_specialized(&self, context: DistributedTaskContext) -> Result<Self> {
        let mut specialized = self.clone();
        if let Partitioning::Range(range) = &self.producer_partitioning {
            let layout = RangePartitionLayout::try_new(range.clone(), context.task_count)?;
            let slice = layout.task_slice(context.task_index)?;
            specialized.properties = Arc::new(
                self.properties
                    .as_ref()
                    .clone()
                    .with_partitioning(Partitioning::Range(slice.local_partitioning()?)),
            );
        }
        Ok(specialized)
    }

    /// Creates a new [NetworkShuffleExec] fed by the provided [RepartitionExec]. The input plan
    /// must use hash or range partitioning and will execute in `producer_tasks` remote tasks.
    /// Range split points describe the complete global layout, which is divided contiguously
    /// between consumer tasks without changing the producer's ranges.
    pub fn try_new(input: Arc<dyn ExecutionPlan>, producer_tasks: usize) -> Result<Self> {
        let Some(r_exec) = input.downcast_ref::<RepartitionExec>() else {
            return plan_err!("The input of a NetworkShuffleExec can only be a RepartitionExec");
        };
        if !matches!(
            r_exec.partitioning(),
            Partitioning::Hash(_, _) | Partitioning::Range(_)
        ) {
            return plan_err!(
                "The input of a NetworkShuffleExec must be hash or range partitioned"
            );
        }

        let input_properties = Arc::clone(input.properties());
        Ok(Self::from_stage(
            Stage::Local(LocalStage {
                // At this point, query_id and num are just placeholders that will be filled by
                // prepare_network_boundaries.rs. Users are not expected to provide valid values for
                // these two parameters.
                query_id: Uuid::nil(),
                num: 0,
                plan: input,
                tasks: producer_tasks,
                metrics_set: Default::default(),
            }),
            input_properties,
            None,
        ))
    }
    fn producer_fetches(
        &self,
        task_context: DistributedTaskContext,
        consumer_partition: usize,
        producer_task_count: usize,
    ) -> Result<ShuffleFetches> {
        let task_index = task_context.task_index;
        if !matches!(self.mode, ShuffleMode::Direct) {
            // TwoPhase: each consumer task reads from exactly one producer task.
            return Ok(ShuffleFetches {
                real: vec![ProducerFetch {
                    producer_task: consumer_partition,
                    mapping: PartitionMapping {
                        target_partition_range: task_index..task_index + 1,
                        target_partition: task_index,
                        consumer_partition,
                    },
                    producer_head: self.producer_head(task_context.task_count)?,
                }],
                empty_drains: vec![],
            });
        }

        if let Partitioning::Range(output_range) = &self.producer_partitioning
            && let Some(input_range) = &self.producer_input_range
            && producer_task_count > 1
        {
            let consumer_layout =
                RangePartitionLayout::try_new(output_range.clone(), task_context.task_count)?;
            let consumer_slice = consumer_layout.task_slice(task_index)?;
            let Some(global_partition) = consumer_slice.global_partition(consumer_partition) else {
                // Padding must not fetch a neighboring task's partition.
                return Ok(ShuffleFetches {
                    real: vec![],
                    empty_drains: vec![],
                });
            };
            let consumer_range = consumer_slice.global_range();
            let producer_layout =
                RangePartitionLayout::try_new(input_range.clone(), producer_task_count)?;
            let preserve_order = self.properties.output_ordering().is_some();

            let mut real = Vec::with_capacity(producer_task_count);
            let mut empty_drains = Vec::new();
            for producer_task in 0..producer_task_count {
                let reachable = producer_layout.reachable_outputs(producer_task, output_range)?;
                if reachable.is_empty() {
                    // Empty producer tasks still participate in dynamic-filter and
                    // task-completion reporting; drain them once from global partition 0.
                    if global_partition == 0 {
                        let empty_head = ProducerHead::RepartitionExec {
                            partitioning: MaybeEncoded::Decoded(Partitioning::Range(
                                RangePartitioning::try_new(
                                    output_range.ordering().clone(),
                                    vec![],
                                )?,
                            )),
                            preserve_order,
                        };
                        empty_drains.push((
                            format!("empty producer task {producer_task}"),
                            ProducerFetch {
                                producer_task,
                                mapping: PartitionMapping {
                                    target_partition_range: 0..1,
                                    target_partition: 0,
                                    consumer_partition,
                                },
                                producer_head: empty_head,
                            },
                        ));
                    }
                    continue;
                }

                let overlap_start = consumer_range.start.max(reachable.start);
                let overlap_end = consumer_range.end.min(reachable.end);
                if global_partition < overlap_start || global_partition >= overlap_end {
                    continue;
                }
                let narrowed_range = slice_range_partitioning(output_range, reachable.clone())?;
                real.push(ProducerFetch {
                    producer_task,
                    mapping: PartitionMapping {
                        target_partition_range: (overlap_start - reachable.start)
                            ..(overlap_end - reachable.start),
                        target_partition: global_partition - reachable.start,
                        consumer_partition,
                    },
                    producer_head: ProducerHead::RepartitionExec {
                        partitioning: MaybeEncoded::Decoded(Partitioning::Range(narrowed_range)),
                        preserve_order,
                    },
                });
            }
            return Ok(ShuffleFetches { real, empty_drains });
        }

        let (global_partition, partition_range) =
            if let Partitioning::Range(range) = &self.producer_partitioning {
                let layout = RangePartitionLayout::try_new(range.clone(), task_context.task_count)?;
                let slice = layout.task_slice(task_index)?;
                let Some(global_partition) = slice.global_partition(consumer_partition) else {
                    // Padding must not fetch a neighboring task's partition.
                    return Ok(ShuffleFetches {
                        real: vec![],
                        empty_drains: vec![],
                    });
                };
                (global_partition, slice.global_range())
            } else {
                let partition_count = self.properties.partitioning.partition_count();
                let off = task_index * partition_count;
                (off + consumer_partition, off..off + partition_count)
            };

        let producer_head = self.producer_head(task_context.task_count)?;
        // All owned partitions share one range key so the connection pool returns the
        // same cached stream group for every partition call.
        Ok(ShuffleFetches {
            real: (0..producer_task_count)
                .map(|producer_task| ProducerFetch {
                    producer_task,
                    mapping: PartitionMapping {
                        target_partition_range: partition_range.clone(),
                        target_partition: global_partition,
                        consumer_partition,
                    },
                    producer_head: producer_head.clone(),
                })
                .collect(),
            empty_drains: vec![],
        })
    }
}

impl NetworkBoundary for NetworkShuffleExec {
    fn input_stage(&self) -> &Stage {
        &self.input_stage
    }

    fn with_input_stage(&self, input_stage: Stage) -> Result<Arc<dyn NetworkBoundary>> {
        let mut self_clone = self.clone();
        if input_stage.task_count() != self.input_stage.task_count() {
            self_clone.producer_input_range = None;
        }
        self_clone.worker_connections = WorkerConnectionPool::new(input_stage.task_count());
        self_clone.properties =
            Self::compute_properties(&self.properties, input_stage.task_count());
        self_clone.input_stage = input_stage;
        Ok(Arc::new(self_clone))
    }

    fn producer_head(&self, consumer_task_count: usize) -> Result<ProducerHead> {
        let partitioning = match &self.mode {
            ShuffleMode::Direct if matches!(self.producer_partitioning, Partitioning::Range(_)) => {
                self.producer_partitioning.clone()
            }
            ShuffleMode::Direct => {
                scale_partitioning(&self.producer_partitioning, |n| n * consumer_task_count)?
            }
            ShuffleMode::TwoPhase { salt } => {
                salted_partitioning(&self.producer_partitioning, *salt, consumer_task_count)?
            }
        };
        Ok(ProducerHead::RepartitionExec {
            partitioning: MaybeEncoded::Decoded(partitioning),
            preserve_order: self.properties.output_ordering().is_some(),
        })
    }
}

impl DisplayAs for NetworkShuffleExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        let input_tasks = self.input_stage.task_count();
        let partitions = self.properties.partitioning.partition_count();
        let stage = self.input_stage.num();
        write!(
            f,
            "[Stage {stage}] => NetworkShuffleExec: output_partitions={partitions}, input_tasks={input_tasks}",
        )?;
        // Only display sort expressions when multiple input tasks require sort-merging.
        if let Some(ordering) = self.properties.output_ordering()
            && !ordering.is_empty()
            && input_tasks > 1
        {
            write!(f, ", sort_exprs=[{ordering}]")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for NetworkShuffleExec {
    fn name(&self) -> &str {
        "NetworkShuffleExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        match &self.input_stage.local_plan() {
            Some(v) => vec![v],
            None => vec![],
        }
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        let mut self_clone = self.as_ref().clone();
        match &mut self_clone.input_stage {
            Stage::Local(local) => {
                local.plan = require_one_child(children)?;
            }
            Stage::Remote(_) => {
                if !children.is_empty() {
                    not_impl_err!("NetworkBoundary cannot accept children")?
                }
            }
        }
        Ok(Arc::new(self_clone))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        let remote_stage = match &self.input_stage {
            Stage::Local(local) => return local.execute(partition, context),
            Stage::Remote(remote_stage) => remote_stage,
        };

        let task_context = DistributedTaskContext::from_ctx(&context);
        let producer_task_count = remote_stage.workers.len();

        let schema = self.schema();
        let fetches = self.producer_fetches(*task_context, partition, producer_task_count)?;
        let mut streams = Vec::with_capacity(fetches.real.len());
        for fetch in fetches.real {
            let stream = self.worker_connections.execute(
                remote_stage,
                fetch.producer_task,
                fetch.mapping,
                fetch.producer_head,
                &context,
            )?;
            streams.push(
                Box::pin(RecordBatchStreamAdapter::new(schema.clone(), stream))
                    as SendableRecordBatchStream,
            );
        }
        let mut empty_streams = Vec::with_capacity(fetches.empty_drains.len());
        for (label, fetch) in fetches.empty_drains {
            let stream = self.worker_connections.execute(
                remote_stage,
                fetch.producer_task,
                fetch.mapping,
                fetch.producer_head,
                &context,
            )?;
            empty_streams.push((label, stream));
        }

        let primary: SendableRecordBatchStream = if streams.is_empty() {
            Box::pin(EmptyRecordBatchStream::new(self.schema()))
        } else if streams.len() == 1 {
            // When there is only one real input task stream, no merging or interleaving is needed.
            streams.pop().unwrap()
        } else if let Some(ordering) = self.properties.output_ordering()
            && !ordering.is_empty()
        {
            let reservation = MemoryConsumer::new(format!("NetworkShuffleExec[{partition}]"))
                .register(&context.runtime_env().memory_pool);
            let batch_size = context.session_config().batch_size();
            // StreamingMergeBuilder requires BaselineMetrics (panics if not provided).
            // Pass an isolated metrics set to avoid double-counting into worker_connections.metrics.
            let metrics = BaselineMetrics::new(&ExecutionPlanMetricsSet::new(), partition);
            StreamingMergeBuilder::new()
                .with_streams(streams)
                .with_schema(self.schema())
                .with_expressions(ordering)
                .with_metrics(metrics)
                .with_batch_size(batch_size)
                .with_reservation(reservation)
                .build()?
        } else {
            Box::pin(RecordBatchStreamAdapter::new(
                self.schema(),
                futures::stream::select_all(streams),
            ))
        };

        Ok(drain_empty_streams(self.schema(), primary, empty_streams))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.worker_connections.metrics.clone_inner())
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        self.input_stage.partition_statistics(
            args.partition(),
            self.properties.partitioning.partition_count(),
            self.schema(),
        )
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }
}
