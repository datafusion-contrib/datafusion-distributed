use crate::execution_plans::ChildrenIsolatorUnionExec;
use crate::{DistributedTaskContext, NetworkBoundaryExt};
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeIterator, TreeNodeRecursion};
use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, NestedLoopJoinExec};
use datafusion::physical_plan::{
    ChildStats, ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions,
};
use futures::future::{BoxFuture, try_join_all};
use std::cell::RefCell;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

pub(crate) trait TreeNodeExt {
    /// Recursively rewrite the node using `f` in a bottom-up (post-order)
    /// fashion, awaiting `f` for each node.
    ///
    /// `f` is applied to the node's children first, and then to the node itself.
    /// Sibling subtrees are transformed concurrently.
    ///
    /// The returned [`TreeNodeRecursion`] steers the traversal as in
    /// [`TreeNode::transform_up`]. [`TreeNodeRecursion::Stop`] propagates through every ancestor,
    /// so none of their callbacks run. [`TreeNodeRecursion::Jump`] stops recursing to the immediate
    /// parent, but an adjacent sibling branch that returns [`TreeNodeRecursion::Continue`] can
    /// still allow the callback to run on their shared ancestors.
    ///
    /// Because sibling subtrees run concurrently, [`TreeNodeRecursion::Stop`] cannot prune
    /// them: unlike [`TreeNode::transform_up`], `f` has already been applied to the sibling
    /// subtrees by the time the stop is observed, and their rewrites are then discarded. The
    /// resulting plan is identical to [`TreeNode::transform_up`]'s, but `f` must not rely on
    /// `Stop` to suppress its own side effects.
    ///
    /// Note that every child subtree is polled concurrently with no fan-out limit, so an `f`
    /// that performs I/O will issue up to one request per node of the widest tree level at a
    /// time.
    async fn transform_up_async<F, Fut>(self, f: F) -> Result<Transformed<Self>>
    where
        Self: Sized,
        F: Fn(Self) -> Fut + Send + Sync,
        Fut: Future<Output = Result<Transformed<Self>>> + Send;

    /// Applies `f` to the node then each of its children, recursively (a
    /// top-down, pre-order traversal), propagating the [DistributedTaskContext] correctly
    /// across nodes that mutate this context, and ignoring nodes that do not belong to
    /// the passed [DistributedTaskContext].
    ///
    /// For example, the presence of [ChildrenIsolatorUnionExec] will make this function
    /// not recurse into nodes that would be ignored because of the contextual
    /// [DistributedTaskContext], and while recursing into its children, a different
    /// [DistributedTaskContext] will be passed.
    ///
    /// The return [`TreeNodeRecursion`] controls the recursion and can cause an early return.
    ///
    /// This function does not recurse into the input of network boundaries.
    fn apply_with_dt_ctx<F: FnMut(&Self, DistributedTaskContext) -> Result<TreeNodeRecursion>>(
        &self,
        ctx: DistributedTaskContext,
        f: F,
    ) -> Result<TreeNodeRecursion>;

    /// Applies `f` top-down (pre-order) to the nodes on the plan's *driver path*: the operators
    /// whose ongoing data production feeds, batch for batch, into the root's output. The
    /// [`TreeNodeRecursion`] returned by `f` steers it as in [`TreeNode::apply`].
    ///
    /// It differs from a full traversal only at the pipeline-breaking joins ([`HashJoinExec`],
    /// [`NestedLoopJoinExec`], [`CrossJoinExec`]): it follows the probe side (`right`) and skips the
    /// build side (`left`), since a join fully materializes its build side before emitting any
    /// output row, so build-side rows are setup work rather than output progress. Every other
    /// operator is transparent.
    ///
    /// Used to estimate a running stage's completion: the total rows to pull come from the leaves
    /// on the driver path (see `estimated_driver_path_leaf_rows`).
    ///
    /// When `partition` is provided, the traversal also tracks which partition of each visited
    /// node feeds that partition of the root, and reports it in [DriverPathContext::partition].
    /// The mapping comes from [ExecutionPlan::child_stats_requests]: a projection or a filter
    /// keeps the partition index, a union remaps it to the input that owns it (skipping the
    /// others), and a repartition or a coalesce loses it.
    ///
    /// ```text
    ///        ┌────────────┐
    ///        │ HashJoin   │  visited
    ///        └─────┬──────┘
    ///        build │ probe
    ///      (left)  │  │ (right)
    ///     ┌────────┘  └────────┐
    ///     ▼                    ▼
    /// ┌────────┐          ┌────────┐
    /// │ Scan B │ SKIPPED  │ Scan P │  visited
    /// └────────┘          └────────┘
    /// ```
    fn apply_driver_path<F: FnMut(&Self, DriverPathContext) -> Result<TreeNodeRecursion>>(
        &self,
        partition: Option<usize>,
        f: F,
    ) -> Result<TreeNodeRecursion>;

    /// Recursively rewrite the tree using `f` in a top-down (pre-order) fashion, propagating
    /// the appropriate [DistributedTaskContext] based on the presence of nodes that can isolate
    /// tasks, like [ChildrenIsolatorUnionExec].
    ///
    /// `f` is applied to the node first, and then its children.
    fn transform_down_with_dt_ctx<
        F: FnMut(Self, DistributedTaskContext) -> Result<Transformed<Self>>,
    >(
        self,
        dt_ctx: DistributedTaskContext,
        f: F,
    ) -> Result<Transformed<Self>>
    where
        Self: Sized;

    /// Recursively rewrite the tree using `f` in a bottom-up (post-order) fashion, propagating
    /// the appropriate task count based on the presence of nodes that can isolate tasks (e.g.,
    /// [ChildrenIsolatorUnionExec]) and the presence of network boundaries that change the task
    /// count.
    ///
    /// `f` is applied to the node's children first, and then to the node itself.
    fn transform_up_with_task_count<F: FnMut(Self, usize) -> Result<Transformed<Self>>>(
        self,
        task_count: usize,
        f: F,
    ) -> Result<Transformed<Self>>
    where
        Self: Sized;

    /// Recursively rewrite the tree using `f` in a top-down (pre-order) fashion, propagating
    /// the appropriate task count based on the presence of nodes that can isolate tasks (e.g.,
    /// [ChildrenIsolatorUnionExec]) and the presence of network boundaries that change the task
    /// count.
    ///
    /// `f` is applied to the node first, and then its children.
    fn transform_down_with_task_count<F: FnMut(Self, usize) -> Result<Transformed<Self>>>(
        self,
        task_count: usize,
        f: F,
    ) -> Result<Transformed<Self>>
    where
        Self: Sized;

    /// Searches for an [ExecutionPlan] of type [T] recursively:
    /// - If [T] is found, the return tuple will be:
    ///   ("the head plan up to [T] (included)", "the rest of the plan after [T]")
    /// - If [T] is not found, it returns:
    ///   ("an empty head plan container", "the full original plan")
    ///
    /// This function only searches for [T] across nodes with exactly 1 child, it will not search
    /// through Joins, Unions or nodes with more than one child.
    fn split_head<T: ExecutionPlan>(self) -> (SplitHead<T>, Arc<dyn ExecutionPlan>);
}

pub struct SplitHead<T> {
    head: Option<Arc<dyn ExecutionPlan>>,
    _phantom_data: PhantomData<T>,
}

impl<T: ExecutionPlan> SplitHead<T> {
    pub fn reattach(self, tail: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(head) = self.head else {
            return Ok(tail);
        };
        let mut tail = Some(tail);
        let plan = head.transform_down(|plan| {
            if plan.is::<T>() {
                let plan = plan.replace_children(
                    vec![tail.take().expect("tail taken twice")],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )?;
                return Ok(Transformed::new(plan, true, TreeNodeRecursion::Stop));
            }
            Ok(Transformed::no(plan))
        })?;
        Ok(plan.data)
    }
}

/// Context propagated through the [TreeNodeExt::apply_driver_path] recursion jumps.
#[derive(Default, Copy, Clone)]
pub struct DriverPathContext {
    /// The only partition of the currently evaluated node that feeds the partition the traversal
    /// started at. `None` if the traversal did not start at a specific partition, or if a node in
    /// between mixes several partitions of its input into one of its outputs.
    pub partition: Option<usize>,
}

impl TreeNodeExt for Arc<dyn ExecutionPlan> {
    async fn transform_up_async<F, Fut>(self, f: F) -> Result<Transformed<Self>>
    where
        F: Fn(Self) -> Fut + Send + Sync,
        Fut: Future<Output = Result<Transformed<Self>>> + Send,
    {
        fn transform_up_async_impl<'a, F, Fut>(
            node: Arc<dyn ExecutionPlan>,
            f: &'a F,
        ) -> BoxFuture<'a, Result<Transformed<Arc<dyn ExecutionPlan>>>>
        where
            F: Fn(Arc<dyn ExecutionPlan>) -> Fut + Send + Sync + 'a,
            Fut: Future<Output = Result<Transformed<Arc<dyn ExecutionPlan>>>> + Send + 'a,
        {
            Box::pin(async move {
                let children = try_join_all(
                    node.children()
                        .into_iter()
                        .map(|child| transform_up_async_impl(Arc::clone(child), f)),
                )
                .await?;
                let mut children = children.into_iter();
                let transformed = node.map_children(|_| {
                    Ok(children
                        .next()
                        .expect("each child has a transformation result"))
                })?;

                match transformed.tnr {
                    TreeNodeRecursion::Continue => {
                        let children_transformed = transformed.transformed;
                        let mut transformed = f(transformed.data).await?;
                        transformed.transformed |= children_transformed;
                        Ok(transformed)
                    }
                    TreeNodeRecursion::Jump | TreeNodeRecursion::Stop => Ok(transformed),
                }
            })
        }

        transform_up_async_impl(self, &f).await
    }

    fn apply_with_dt_ctx<F: FnMut(&Self, DistributedTaskContext) -> Result<TreeNodeRecursion>>(
        &self,
        ctx: DistributedTaskContext,
        mut f: F,
    ) -> Result<TreeNodeRecursion> {
        fn recurse<
            F: FnMut(&Arc<dyn ExecutionPlan>, DistributedTaskContext) -> Result<TreeNodeRecursion>,
        >(
            plan: &Arc<dyn ExecutionPlan>,
            ctx: DistributedTaskContext,
            f: &mut F,
        ) -> Result<TreeNodeRecursion> {
            f(plan, ctx)?.visit_children(|| {
                if let Some(ciu) = plan.downcast_ref::<ChildrenIsolatorUnionExec>() {
                    // Just recurse to children that will actually get executed by this
                    // ChildrenIsolatorUnionExec.
                    ciu.task_idx_map[ctx.task_index].iter().apply_until_stop(
                        |(child_i, child_ctx)| recurse(&ciu.children[*child_i], *child_ctx, f),
                    )
                } else if plan.is_network_boundary() {
                    Ok(TreeNodeRecursion::Continue)
                } else {
                    plan.children()
                        .into_iter()
                        .apply_until_stop(|child| recurse(child, ctx, f))
                }
            })
        }
        recurse(self, ctx, &mut f)
    }

    fn apply_driver_path<F>(&self, partition: Option<usize>, mut f: F) -> Result<TreeNodeRecursion>
    where
        F: FnMut(&Arc<dyn ExecutionPlan>, DriverPathContext) -> Result<TreeNodeRecursion>,
    {
        /// Returns the context for each child of `plan` that feeds `ctx.partition`, leaving out
        /// the children that do not feed it at all.
        fn child_contexts(
            plan: &Arc<dyn ExecutionPlan>,
            ctx: DriverPathContext,
        ) -> Vec<Option<DriverPathContext>> {
            let unknown = Some(DriverPathContext { partition: None });
            let n_children = plan.children().len();
            let Some(partition) = ctx.partition else {
                return vec![unknown; n_children];
            };
            let requests = plan.child_stats_requests(Some(partition));
            // Nodes that do not declare their child statistics skip every child by default, which
            // says nothing about how their partitions map to their children's partitions.
            if requests.len() != n_children || requests.iter().all(|r| *r == ChildStats::Skip) {
                return vec![unknown; n_children];
            }
            (requests.into_iter())
                .map(|request| match request {
                    ChildStats::At(partition) => Some(DriverPathContext { partition }),
                    ChildStats::Skip => None,
                })
                .collect()
        }

        fn recurse<F>(
            plan: &Arc<dyn ExecutionPlan>,
            ctx: DriverPathContext,
            f: &mut F,
        ) -> Result<TreeNodeRecursion>
        where
            F: FnMut(&Arc<dyn ExecutionPlan>, DriverPathContext) -> Result<TreeNodeRecursion>,
        {
            f(plan, ctx)?.visit_children(|| {
                let child_contexts = child_contexts(plan, ctx);
                let children = plan.children();
                if plan.is::<HashJoinExec>()
                    || plan.is::<NestedLoopJoinExec>()
                    || plan.is::<CrossJoinExec>()
                {
                    // Only the probe side (`right`) is on the driver path.
                    return match child_contexts[1] {
                        Some(child_ctx) => recurse(children[1], child_ctx, f),
                        None => Ok(TreeNodeRecursion::Continue),
                    };
                }
                (children.into_iter().zip(child_contexts))
                    .filter_map(|(child, child_ctx)| Some((child, child_ctx?)))
                    .apply_until_stop(|(child, child_ctx)| recurse(child, child_ctx, f))
            })
        }

        recurse(self, DriverPathContext { partition }, &mut f)
    }

    fn transform_down_with_dt_ctx<
        F: FnMut(Self, DistributedTaskContext) -> Result<Transformed<Self>>,
    >(
        self,
        dt_ctx: DistributedTaskContext,
        mut f: F,
    ) -> Result<Transformed<Self>>
    where
        Self: Sized,
    {
        // None = skip this subtree (irrelevant CIU child for our task index).
        let mut stack = vec![Some(dt_ctx)];
        self.transform_down(|node| {
            let Some(dt_ctx) = stack.pop().unwrap() else {
                return Ok(Transformed {
                    data: node,
                    transformed: false,
                    tnr: TreeNodeRecursion::Jump,
                });
            };
            let transformed = f(node, dt_ctx)?;
            if transformed.tnr == TreeNodeRecursion::Stop {
                return Ok(transformed);
            }
            if transformed.tnr != TreeNodeRecursion::Continue
                || transformed.data.is_network_boundary()
            {
                return Ok(Transformed {
                    tnr: TreeNodeRecursion::Jump,
                    ..transformed
                });
            }
            let node = &transformed.data;
            if let Some(ciu) = node.downcast_ref::<ChildrenIsolatorUnionExec>() {
                let mut child_ctxs = vec![None; ciu.children.len()];
                for (child_idx, child_ctx) in &ciu.task_idx_map[dt_ctx.task_index] {
                    child_ctxs[*child_idx] = Some(*child_ctx);
                }
                stack.extend(child_ctxs.into_iter().rev());
            } else {
                stack.extend(node.children().iter().map(|_| Some(dt_ctx)).rev());
            }
            Ok(transformed)
        })
    }

    fn transform_up_with_task_count<F: FnMut(Self, usize) -> Result<Transformed<Self>>>(
        self,
        task_count: usize,
        mut f: F,
    ) -> Result<Transformed<Self>> {
        let stack = RefCell::new(vec![task_count]);
        self.transform_down_up(
            |node| {
                let cur = *stack.borrow().last().unwrap();
                let child_tcs = if let Some(ciu) = node.downcast_ref::<ChildrenIsolatorUnionExec>()
                {
                    ciu.child_task_counts()
                } else if let Some(nb) = node.as_network_boundary() {
                    vec![nb.input_stage().task_count(); node.children().len()]
                } else {
                    vec![cur; node.children().len()]
                };
                stack.borrow_mut().extend(child_tcs.into_iter().rev());
                Ok(Transformed::no(node))
            },
            |node| {
                let tc = stack.borrow_mut().pop().unwrap();
                f(node, tc)
            },
        )
    }

    fn transform_down_with_task_count<F: FnMut(Self, usize) -> Result<Transformed<Self>>>(
        self,
        task_count: usize,
        mut f: F,
    ) -> Result<Transformed<Self>> {
        let stack = RefCell::new(vec![task_count]);
        self.transform_down_up(
            |node| {
                let tc = stack.borrow_mut().pop().unwrap();
                let transformed = f(node, tc)?;
                if transformed.tnr != TreeNodeRecursion::Continue {
                    return Ok(transformed);
                }
                let child_tcs = if let Some(ciu) =
                    transformed.data.downcast_ref::<ChildrenIsolatorUnionExec>()
                {
                    ciu.child_task_counts()
                } else if let Some(nb) = transformed.data.as_network_boundary() {
                    vec![nb.input_stage().task_count(); transformed.data.children().len()]
                } else {
                    vec![tc; transformed.data.children().len()]
                };
                stack.borrow_mut().extend(child_tcs.into_iter().rev());
                Ok(transformed)
            },
            |node| Ok(Transformed::no(node)),
        )
    }

    fn split_head<T: ExecutionPlan>(self) -> (SplitHead<T>, Arc<dyn ExecutionPlan>) {
        let mut rest = None;
        let _ = self.apply(|plan| {
            let mut children = plan.children();
            if children.len() != 1 {
                return Ok(TreeNodeRecursion::Stop);
            } else if plan.is::<T>() {
                rest = Some(children.swap_remove(0));
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });

        match rest.cloned() {
            Some(rest) => (
                SplitHead {
                    head: Some(self),
                    _phantom_data: PhantomData,
                },
                rest,
            ),
            None => (
                SplitHead {
                    head: None,
                    _phantom_data: PhantomData,
                },
                self,
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stage::RemoteStage;
    use crate::{NetworkCoalesceExec, RuntimeStatistics, Stage, TaskCountAnnotation};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::{JoinType, NullEquality, exec_err};
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::Partitioning;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::joins::PartitionMode;
    use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::union::UnionExec;
    use insta::assert_snapshot;
    use std::sync::Mutex;
    use std::time::Duration;
    use tokio::sync::Barrier;
    use tokio::time::timeout;

    // ── transform_up_async ───────────────────────────────────────────────────

    #[tokio::test]
    async fn transform_up_async_continue() {
        assert_snapshot!(
            trace_transform_up_async_with(
                single(union(vec![leaf(), single(leaf())])),
                |plan| async move {
                    if plan.is::<EmptyExec>() {
                        Ok(Transformed::yes(single(plan)))
                    } else {
                        Ok(Transformed::no(plan))
                    }
                },
            )
            .await,
            @r"
        Leaf transformed=true
        Leaf transformed=true
        Single transformed=false
        Union transformed=false
        Single transformed=false
        === Result ===
        transformed=true tnr=Continue
        Single
          Union
            Single
              Leaf
            Single
              Single
                Leaf
        ",
        );
    }

    #[tokio::test]
    async fn transform_up_async_jump() {
        let jumper = leaf();
        assert_snapshot!(
            trace_transform_up_async_with(
                union(vec![single(Arc::clone(&jumper)), single(leaf())]),
                move |plan| {
                    let jumper = Arc::clone(&jumper);
                    async move {
                        let tnr = if Arc::ptr_eq(&plan, &jumper) {
                            TreeNodeRecursion::Jump
                        } else {
                            TreeNodeRecursion::Continue
                        };
                        Ok(Transformed::new(single(plan), true, tnr))
                    }
                },
            )
            .await,
            // If the jump, did not kick-in, we would be seeing two "Single" tags here.
            @r"
        Leaf [->jump] transformed=true
        Leaf transformed=true
        Single transformed=true
        Union transformed=true
        === Result ===
        transformed=true tnr=Continue
        Single
          Union
            Single
              Single
                Leaf
            Single
              Single
                Single
                  Leaf
        ",
        );
    }

    #[tokio::test]
    async fn transform_up_async_stop() {
        let stopper = leaf();
        assert_snapshot!(
            trace_transform_up_async_with(
                union(vec![single(Arc::clone(&stopper)), single(leaf())]),
                move |plan| {
                    let stopper = Arc::clone(&stopper);
                    async move {
                        let tnr = if Arc::ptr_eq(&plan, &stopper) {
                            TreeNodeRecursion::Stop
                        } else {
                            TreeNodeRecursion::Continue
                        };
                        Ok(Transformed::new(single(plan), true, tnr))
                    }
                },
            )
            .await,
            // The "Single" we see here belongs to the right branch of the UNION, that
            // executes concurrently with the left branch and does not get to see the Stop
            // signal.
            @r"
        Leaf [->stop] transformed=true
        Leaf transformed=true
        Single transformed=true
        === Result ===
        transformed=true tnr=Stop
        Union
          Single
            Single
              Leaf
          Single
            Leaf
        ",
        );
    }

    #[tokio::test]
    async fn transform_up_async_propagates_error() {
        assert_snapshot!(
            trace_transform_up_async_with(single(leaf()), |plan| async move {
                if plan.is::<EmptyExec>() {
                    exec_err!("boom")
                } else {
                    Ok(Transformed::no(plan))
                }
            })
            .await,
            @r"
        Leaf err=Execution error: boom
        === Result ===
        err=Execution error: boom
        ",
        );
    }

    #[tokio::test]
    async fn transform_up_async_processes_siblings_concurrently() {
        let barrier = Arc::new(Barrier::new(2));
        assert_snapshot!(
            timeout(
                Duration::from_secs(1),
                trace_transform_up_async_with(union(vec![leaf(), leaf()]), move |plan| {
                    let barrier = Arc::clone(&barrier);
                    async move {
                        if plan.is::<EmptyExec>() {
                            barrier.wait().await;
                        }
                        Ok(Transformed::no(plan))
                    }
                }),
            )
            .await
            .expect("sibling callbacks should reach the barrier concurrently"),
            @r"
        Leaf transformed=false
        Leaf transformed=false
        Union transformed=false
        === Result ===
        transformed=false tnr=Continue
        Union
          Leaf
          Leaf
        ",
        );
    }

    // ── apply_with_dt_ctx ────────────────────────────────────────────────────────

    #[test]
    fn apply_leaf() {
        let plan = leaf();
        assert_snapshot!(trace_apply(&plan, ctx(0, 1)), @"Leaf [ctx=0/1]");
    }

    #[test]
    fn apply_top_down_order() {
        let plan = union(vec![leaf(), leaf()]);
        assert_snapshot!(trace_apply(&plan, ctx(0, 1)), @r"
        Union [ctx=0/1]
        Leaf [ctx=0/1]
        Leaf [ctx=0/1]
        ");
    }

    #[test]
    fn apply_deep_tree() {
        let plan = single(single(leaf()));
        assert_snapshot!(trace_apply(&plan, ctx(0, 1)), @r"
        Single [ctx=0/1]
        Single [ctx=0/1]
        Leaf [ctx=0/1]
        ");
    }

    #[test]
    fn apply_stop() {
        let plan = single(leaf());
        assert_snapshot!(
            trace_apply_with(&plan, ctx(0, 1), |_| TreeNodeRecursion::Stop),
            @"Single [ctx=0/1] [->stop]",
        );
    }

    #[test]
    fn apply_jump_skips_subtree() {
        let child = single(leaf());
        let plan = single(Arc::clone(&child));
        assert_snapshot!(
            trace_apply_with(&plan, ctx(0, 1), |p| {
                if Arc::ptr_eq(p, &child) { TreeNodeRecursion::Jump } else { TreeNodeRecursion::Continue }
            }),
            @r"
        Single [ctx=0/1]
        Single [ctx=0/1] [->jump]
        ");
    }

    #[test]
    fn apply_network_boundary() {
        let plan = network_boundary(leaf(), 2);
        assert_snapshot!(trace_apply(&plan, ctx(0, 1)), @"Network [ctx=0/1]");
    }

    #[test]
    fn apply_ciu_routing() {
        let plan = ciu(vec![leaf(), leaf()], vec![1, 1], 2).unwrap();
        assert_snapshot!(trace_apply(&plan, ctx(0, 2)), @r"
        CIU [ctx=0/2]
        Leaf [ctx=0/1]
        ");
        assert_snapshot!(trace_apply(&plan, ctx(1, 2)), @r"
        CIU [ctx=1/2]
        Leaf [ctx=0/1]
        ");
    }

    #[test]
    fn apply_ciu_context_remapping() {
        let plan = ciu(vec![leaf(), leaf(), leaf()], vec![1, 1, 1], 3).unwrap();
        assert_snapshot!(trace_apply(&plan, ctx(0, 3)), @r"
        CIU [ctx=0/3]
        Leaf [ctx=0/1]
        ");
        assert_snapshot!(trace_apply(&plan, ctx(1, 3)), @r"
        CIU [ctx=1/3]
        Leaf [ctx=0/1]
        ");
        assert_snapshot!(trace_apply(&plan, ctx(2, 3)), @r"
        CIU [ctx=2/3]
        Leaf [ctx=0/1]
        ");
    }

    #[test]
    fn apply_nested_ciu() {
        let inner0 = ciu(vec![leaf(), leaf()], vec![1, 1], 2).unwrap();
        let inner1 = ciu(vec![leaf(), leaf()], vec![1, 1], 2).unwrap();
        let plan = ciu(vec![inner0, inner1], vec![2, 2], 4).unwrap();
        assert_snapshot!(trace_apply(&plan, ctx(0, 4)), @r"
        CIU [ctx=0/4]
        CIU [ctx=0/2]
        Leaf [ctx=0/1]
        ");
        assert_snapshot!(trace_apply(&plan, ctx(1, 4)), @r"
        CIU [ctx=1/4]
        CIU [ctx=1/2]
        Leaf [ctx=0/1]
        ");
        assert_snapshot!(trace_apply(&plan, ctx(2, 4)), @r"
        CIU [ctx=2/4]
        CIU [ctx=0/2]
        Leaf [ctx=0/1]
        ");
        assert_snapshot!(trace_apply(&plan, ctx(3, 4)), @r"
        CIU [ctx=3/4]
        CIU [ctx=1/2]
        Leaf [ctx=0/1]
        ");
    }

    #[test]
    fn apply_ciu_multi_children_per_task() {
        // 4 children split across 2 tasks → each task sees 2 children
        let plan = ciu(vec![leaf(), leaf(), leaf(), leaf()], vec![1, 1, 1, 1], 2).unwrap();
        assert_snapshot!(trace_apply(&plan, ctx(0, 2)), @r"
        CIU [ctx=0/2]
        Leaf [ctx=0/1]
        Leaf [ctx=0/1]
        ");
        assert_snapshot!(trace_apply(&plan, ctx(1, 2)), @r"
        CIU [ctx=1/2]
        Leaf [ctx=0/1]
        Leaf [ctx=0/1]
        ");
    }

    // ── apply_driver_path ────────────────────────────────────────────────────

    #[test]
    fn driver_path_leaf() {
        let plan = leaf();
        assert_snapshot!(trace_driver_path(&plan), @"Leaf");
    }

    #[test]
    fn driver_path_top_down_order() {
        let plan = union(vec![single(leaf()), leaf()]);
        assert_snapshot!(trace_driver_path(&plan), @r"
        Union
        Single
        Leaf
        Leaf
        ");
    }

    #[test]
    fn driver_path_jump_skips_subtree() {
        let child = single(leaf());
        let plan = single(Arc::clone(&child));
        assert_snapshot!(
            trace_driver_path_with(&plan, |p| {
                if Arc::ptr_eq(p, &child) { TreeNodeRecursion::Jump } else { TreeNodeRecursion::Continue }
            }),
            @r"
        Single
        Single [->jump]
        ");
    }

    #[test]
    fn driver_path_hash_join_uses_probe_side() {
        let plan = hash_join(
            single(leaf_i32("l")),
            union(vec![leaf_i32("r"), leaf_i32("r")]),
        );
        assert_snapshot!(trace_driver_path(&plan), @r"
        HashJoin
        Union
        Leaf
        Leaf
        ");
    }

    #[test]
    fn driver_path_nested_loop_join_uses_probe_side() {
        let plan = nested_loop_join(
            single(leaf_i32("l")),
            union(vec![leaf_i32("r"), leaf_i32("r")]),
        );
        assert_snapshot!(trace_driver_path(&plan), @r"
        NestedLoopJoin
        Union
        Leaf
        Leaf
        ");
    }

    #[test]
    fn driver_path_cross_join_uses_probe_side() {
        let plan = cross_join(
            single(leaf_i32("l")),
            union(vec![leaf_i32("r"), leaf_i32("r")]),
        );
        assert_snapshot!(trace_driver_path(&plan), @r"
        CrossJoin
        Union
        Leaf
        Leaf
        ");
    }

    #[test]
    fn driver_path_keeps_partition_through_partition_preserving_nodes() {
        // A projection keeps partition i of its output fed by partition i of its input, so the
        // leaf partitions still line up with the root partitions.
        let plan = projection(leaf_with_partitions(4));
        assert_snapshot!(trace_driver_path_partitions(&plan, 2), @r"
        Projection [partition=2]
        Leaf [partition=2]
        ");
    }

    #[test]
    fn driver_path_loses_partition_below_a_repartition() {
        // Partition i of the round-robin Repartition is not fed by partition i of its input, so
        // everything below it has no known partition, even though the partition count did not
        // change.
        let plan = projection(round_robin(projection(leaf_with_partitions(4)), 4));
        assert_snapshot!(trace_driver_path_partitions(&plan, 2), @r"
        Projection [partition=2]
        Repartition [partition=2]
        Projection [partition=?]
        Leaf [partition=?]
        ");
    }

    #[test]
    fn driver_path_follows_only_the_union_input_owning_the_partition() {
        // Union partitions 0..2 come from the first input and 2..5 from the second one, so union
        // partition 3 is partition 1 of the second input, and the first input is not visited.
        let plan = union(vec![
            leaf_with_partitions(2),
            projection(leaf_with_partitions(3)),
        ]);
        assert_snapshot!(trace_driver_path_partitions(&plan, 3), @r"
        Union [partition=3]
        Projection [partition=1]
        Leaf [partition=1]
        ");
    }

    // ── transform_down_with_dt_ctx ────────────────────────────────────────────

    #[test]
    fn dt_ctx_down_leaf() {
        let plan = leaf();
        assert_snapshot!(trace_dt_ctx_down(plan, ctx(2, 4)), @"Leaf [ctx=2/4]");
    }

    #[test]
    fn dt_ctx_down_top_down_order() {
        let plan = single(leaf());
        assert_snapshot!(trace_dt_ctx_down(plan, ctx(0, 1)), @r"
        Single [ctx=0/1]
        Leaf [ctx=0/1]
        ");
    }

    #[test]
    fn dt_ctx_down_ctx_propagation() {
        let plan = union(vec![leaf(), leaf()]);
        assert_snapshot!(trace_dt_ctx_down(plan, ctx(1, 3)), @r"
        Union [ctx=1/3]
        Leaf [ctx=1/3]
        Leaf [ctx=1/3]
        ");
    }

    #[test]
    fn dt_ctx_down_network_boundary() {
        let plan = network_boundary(leaf(), 2);
        assert_snapshot!(trace_dt_ctx_down(plan, ctx(0, 1)), @"Network [ctx=0/1]");
    }

    #[test]
    fn dt_ctx_down_ciu_routing() {
        let plan = ciu(vec![leaf(), leaf()], vec![1, 1], 2).unwrap();
        assert_snapshot!(trace_dt_ctx_down(Arc::clone(&plan), ctx(0, 2)), @r"
        CIU [ctx=0/2]
        Leaf [ctx=0/1]
        ");
        assert_snapshot!(trace_dt_ctx_down(plan, ctx(1, 2)), @r"
        CIU [ctx=1/2]
        Leaf [ctx=0/1]
        ");
    }

    #[test]
    fn dt_ctx_down_nested_ciu() {
        let inner0 = ciu(vec![leaf(), leaf()], vec![1, 1], 2).unwrap();
        let inner1 = ciu(vec![leaf(), leaf()], vec![1, 1], 2).unwrap();
        let plan = ciu(vec![inner0, inner1], vec![2, 2], 4).unwrap();
        assert_snapshot!(trace_dt_ctx_down(Arc::clone(&plan), ctx(0, 4)), @r"
        CIU [ctx=0/4]
        CIU [ctx=0/2]
        Leaf [ctx=0/1]
        ");
        assert_snapshot!(trace_dt_ctx_down(Arc::clone(&plan), ctx(1, 4)), @r"
        CIU [ctx=1/4]
        CIU [ctx=1/2]
        Leaf [ctx=0/1]
        ");
        assert_snapshot!(trace_dt_ctx_down(Arc::clone(&plan), ctx(2, 4)), @r"
        CIU [ctx=2/4]
        CIU [ctx=0/2]
        Leaf [ctx=0/1]
        ");
        assert_snapshot!(trace_dt_ctx_down(Arc::clone(&plan), ctx(3, 4)), @r"
        CIU [ctx=3/4]
        CIU [ctx=1/2]
        Leaf [ctx=0/1]
        ");
    }

    #[test]
    fn dt_ctx_down_jump_skips_subtree() {
        let child = single(leaf());
        let root = single(Arc::clone(&child));
        assert_snapshot!(trace_dt_ctx_down_with(root, ctx(0, 1), |p| {
            if Arc::ptr_eq(p, &child) { TreeNodeRecursion::Jump } else { TreeNodeRecursion::Continue }
        }), @r"
        Single [ctx=0/1]
        Single [ctx=0/1] [->jump]
        ");
    }

    // ── transform_up_with_task_count ──────────────────────────────────────────

    #[test]
    fn tc_up_leaf() {
        let plan = leaf();
        assert_snapshot!(trace_tc_up(plan, 7), @"Leaf [tc=7]");
    }

    #[test]
    fn tc_up_bottom_up_order() {
        let plan = single(leaf());
        assert_snapshot!(trace_tc_up(plan, 1), @r"
        Leaf [tc=1]
        Single [tc=1]
        ");
    }

    #[test]
    fn tc_up_uniform_task_count() {
        let plan = union(vec![leaf(), leaf()]);
        assert_snapshot!(trace_tc_up(plan, 5), @r"
        Leaf [tc=5]
        Leaf [tc=5]
        Union [tc=5]
        ");
    }

    #[test]
    fn tc_up_ciu_per_child_task_counts() {
        let plan = ciu(vec![leaf(), leaf()], vec![2, 3], 5).unwrap();
        assert_snapshot!(trace_tc_up(plan, 5), @r"
        Leaf [tc=2]
        Leaf [tc=3]
        CIU [tc=5]
        ");
    }

    #[test]
    fn tc_up_network_boundary_changes_tc() {
        // Nodes inside the NB run at the producer task count (2), not the outer count (5)
        let plan = single(network_boundary(leaf(), 2));
        assert_snapshot!(trace_tc_up(plan, 5), @r"
        Leaf [tc=2]
        Network [tc=5]
        Single [tc=5]
        ");
    }

    #[test]
    fn tc_up_remote_nb_has_no_subtree() {
        let plan = union(vec![
            single(network_boundary(leaf(), 2)),
            single(remote_network_boundary()),
        ]);
        assert_snapshot!(trace_tc_up(plan, 5), @r"
        Leaf [tc=2]
        Network [tc=5]
        Single [tc=5]
        Network [tc=5]
        Single [tc=5]
        Union [tc=5]
        ");
    }

    // ── transform_down_with_task_count ────────────────────────────────────────

    #[test]
    fn tc_down_leaf() {
        let plan = leaf();
        assert_snapshot!(trace_tc_down(plan, 7), @"Leaf [tc=7]");
    }

    #[test]
    fn tc_down_top_down_order() {
        let plan = single(leaf());
        assert_snapshot!(trace_tc_down(plan, 1), @r"
        Single [tc=1]
        Leaf [tc=1]
        ");
    }

    #[test]
    fn tc_down_uniform_task_count() {
        let plan = union(vec![leaf(), leaf()]);
        assert_snapshot!(trace_tc_down(plan, 5), @r"
        Union [tc=5]
        Leaf [tc=5]
        Leaf [tc=5]
        ");
    }

    #[test]
    fn tc_down_ciu_per_child_task_counts() {
        let plan = ciu(vec![leaf(), leaf()], vec![2, 3], 5).unwrap();
        assert_snapshot!(trace_tc_down(plan, 5), @r"
        CIU [tc=5]
        Leaf [tc=2]
        Leaf [tc=3]
        ");
    }

    #[test]
    fn tc_down_network_boundary_changes_tc() {
        let plan = single(network_boundary(leaf(), 2));
        assert_snapshot!(trace_tc_down(plan, 5), @r"
        Single [tc=5]
        Network [tc=5]
        Leaf [tc=2]
        ");
    }

    #[test]
    fn tc_down_remote_nb_has_no_subtree() {
        let plan = union(vec![
            single(network_boundary(leaf(), 2)),
            single(remote_network_boundary()),
        ]);
        assert_snapshot!(trace_tc_down(plan, 5), @r"
        Union [tc=5]
        Single [tc=5]
        Network [tc=5]
        Leaf [tc=2]
        Single [tc=5]
        Network [tc=5]
        ");
    }

    // ── helpers: plan builders ────────────────────────────────────────────────

    fn leaf() -> Arc<dyn ExecutionPlan> {
        Arc::new(EmptyExec::new(Arc::new(Schema::empty())))
    }

    fn leaf_i32(name: &str) -> Arc<dyn ExecutionPlan> {
        Arc::new(EmptyExec::new(Arc::new(Schema::new(vec![Field::new(
            name,
            DataType::Int32,
            true,
        )]))))
    }

    fn leaf_with_partitions(partitions: usize) -> Arc<dyn ExecutionPlan> {
        Arc::new(EmptyExec::new(Arc::new(Schema::empty())).with_partitions(partitions))
    }

    fn round_robin(child: Arc<dyn ExecutionPlan>, partitions: usize) -> Arc<dyn ExecutionPlan> {
        Arc::new(
            RepartitionExec::try_new(child, Partitioning::RoundRobinBatch(partitions)).unwrap(),
        )
    }

    fn projection(child: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        Arc::new(ProjectionExec::try_new(Vec::<ProjectionExpr>::new(), child).unwrap())
    }

    fn single(child: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        Arc::new(CoalescePartitionsExec::new(child))
    }

    fn union(children: Vec<Arc<dyn ExecutionPlan>>) -> Arc<dyn ExecutionPlan> {
        UnionExec::try_new(children).unwrap()
    }

    fn network_boundary(
        input: Arc<dyn ExecutionPlan>,
        producer_tasks: usize,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(NetworkCoalesceExec::try_new(input, producer_tasks, 1).unwrap())
    }

    fn hash_join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                join_on(),
                None,
                &JoinType::Inner,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        )
    }

    fn nested_loop_join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(NestedLoopJoinExec::try_new(left, right, None, &JoinType::Inner, None).unwrap())
    }

    fn cross_join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(CrossJoinExec::new(left, right))
    }

    fn join_on() -> Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)> {
        vec![(
            Arc::new(Column::new("l", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("r", 0)) as Arc<dyn PhysicalExpr>,
        )]
    }

    fn remote_network_boundary() -> Arc<dyn ExecutionPlan> {
        network_boundary(leaf(), 1)
            .as_network_boundary()
            .unwrap()
            .with_input_stage(Stage::Remote(RemoteStage {
                query_id: uuid::Uuid::nil(),
                num: 0,
                workers: vec![],
                runtime_stats: Arc::new(RuntimeStatistics::default()),
                coordinator_info: None,
            }))
            .unwrap()
    }

    fn ciu(
        children: Vec<Arc<dyn ExecutionPlan>>,
        child_task_counts: Vec<usize>,
        task_count: usize,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(
            ChildrenIsolatorUnionExec::from_children_and_annotations(
                children,
                child_task_counts
                    .iter()
                    .map(|v| TaskCountAnnotation::soft(*v)),
                task_count,
            )?,
        ))
    }

    fn ctx(task_index: usize, task_count: usize) -> DistributedTaskContext {
        DistributedTaskContext {
            task_index,
            task_count,
        }
    }

    // ── helpers: trace renderers ──────────────────────────────────────────────

    fn plan_label(p: &Arc<dyn ExecutionPlan>) -> &'static str {
        if p.is::<EmptyExec>() {
            "Leaf"
        } else if p.is::<CoalescePartitionsExec>() {
            "Single"
        } else if p.is::<UnionExec>() {
            "Union"
        } else if p.is::<ChildrenIsolatorUnionExec>() {
            "CIU"
        } else if p.is::<NetworkCoalesceExec>() {
            "Network"
        } else if p.is::<HashJoinExec>() {
            "HashJoin"
        } else if p.is::<NestedLoopJoinExec>() {
            "NestedLoopJoin"
        } else if p.is::<CrossJoinExec>() {
            "CrossJoin"
        } else if p.is::<RepartitionExec>() {
            "Repartition"
        } else if p.is::<ProjectionExec>() {
            "Projection"
        } else {
            "?"
        }
    }

    async fn trace_transform_up_async_with<F, Fut>(root: Arc<dyn ExecutionPlan>, f: F) -> String
    where
        F: Fn(Arc<dyn ExecutionPlan>) -> Fut + Send + Sync,
        Fut: Future<Output = Result<Transformed<Arc<dyn ExecutionPlan>>>> + Send,
    {
        let lines = Mutex::new(vec![]);
        let result = root
            .transform_up_async(|p| {
                let lines = &lines;
                let label = plan_label(&p);
                let future = f(p);
                async move {
                    let result = future.await;
                    let mut line = label.to_string();
                    line += match result.as_ref().map(|v| v.tnr) {
                        Ok(TreeNodeRecursion::Continue) => "",
                        Ok(TreeNodeRecursion::Jump) => " [->jump]",
                        Ok(TreeNodeRecursion::Stop) => " [->stop]",
                        _ => "",
                    };

                    line += match result.as_ref().map(|v| v.transformed) {
                        Ok(true) => " transformed=true",
                        Ok(false) => " transformed=false",
                        _ => "",
                    };

                    line += &match result.as_ref().map(|v| v.transformed) {
                        Err(err) => format!(" err={err}"),
                        _ => "".to_string(),
                    };
                    lines.lock().unwrap().push(line);
                    result
                }
            })
            .await;
        let mut lines = lines.into_inner().unwrap();
        lines.push("=== Result ===".to_string());
        match result {
            Err(err) => lines.push(format!("err={err}")),
            Ok(result) => {
                lines.push(format!(
                    "transformed={} tnr={:?}",
                    result.transformed, result.tnr
                ));
                let mut stack = vec![(&result.data, 0)];
                while let Some((plan, depth)) = stack.pop() {
                    lines.push(format!("{}{}", "  ".repeat(depth), plan_label(plan)));
                    stack.extend(
                        plan.children()
                            .into_iter()
                            .rev()
                            .map(|child| (child, depth + 1)),
                    );
                }
            }
        }
        lines.join("\n")
    }

    fn trace_apply(root: &Arc<dyn ExecutionPlan>, dt_ctx: DistributedTaskContext) -> String {
        trace_apply_with(root, dt_ctx, |_| TreeNodeRecursion::Continue)
    }

    fn trace_apply_with<F: FnMut(&Arc<dyn ExecutionPlan>) -> TreeNodeRecursion>(
        root: &Arc<dyn ExecutionPlan>,
        dt_ctx: DistributedTaskContext,
        mut decide: F,
    ) -> String {
        let mut lines = vec![];
        root.apply_with_dt_ctx(dt_ctx, |p, c| {
            let rec = decide(p);
            let suffix = match rec {
                TreeNodeRecursion::Continue => "",
                TreeNodeRecursion::Jump => " [->jump]",
                TreeNodeRecursion::Stop => " [->stop]",
            };
            lines.push(format!(
                "{} [ctx={}/{}]{suffix}",
                plan_label(p),
                c.task_index,
                c.task_count,
            ));
            Ok(rec)
        })
        .unwrap();
        lines.join("\n")
    }

    fn trace_driver_path(root: &Arc<dyn ExecutionPlan>) -> String {
        trace_driver_path_with(root, |_| TreeNodeRecursion::Continue)
    }

    fn trace_driver_path_with<F: FnMut(&Arc<dyn ExecutionPlan>) -> TreeNodeRecursion>(
        root: &Arc<dyn ExecutionPlan>,
        mut decide: F,
    ) -> String {
        let mut lines = vec![];
        root.apply_driver_path(None, |p, _ctx| {
            let rec = decide(p);
            let suffix = match rec {
                TreeNodeRecursion::Continue => "",
                TreeNodeRecursion::Jump => " [->jump]",
                TreeNodeRecursion::Stop => " [->stop]",
            };
            lines.push(format!("{}{suffix}", plan_label(p)));
            Ok(rec)
        })
        .unwrap();
        lines.join("\n")
    }

    fn trace_driver_path_partitions(root: &Arc<dyn ExecutionPlan>, partition: usize) -> String {
        let mut lines = vec![];
        root.apply_driver_path(Some(partition), |p, ctx| {
            let partition = ctx.partition.map_or("?".to_string(), |p| p.to_string());
            lines.push(format!("{} [partition={partition}]", plan_label(p)));
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        lines.join("\n")
    }

    fn trace_dt_ctx_down(root: Arc<dyn ExecutionPlan>, dt_ctx: DistributedTaskContext) -> String {
        trace_dt_ctx_down_with(root, dt_ctx, |_| TreeNodeRecursion::Continue)
    }

    fn trace_dt_ctx_down_with<F: FnMut(&Arc<dyn ExecutionPlan>) -> TreeNodeRecursion>(
        root: Arc<dyn ExecutionPlan>,
        dt_ctx: DistributedTaskContext,
        mut decide: F,
    ) -> String {
        let mut lines = vec![];
        root.transform_down_with_dt_ctx(dt_ctx, |p, c| {
            let rec = decide(&p);
            let suffix = match rec {
                TreeNodeRecursion::Continue => "",
                TreeNodeRecursion::Jump => " [->jump]",
                TreeNodeRecursion::Stop => " [->stop]",
            };
            lines.push(format!(
                "{} [ctx={}/{}]{suffix}",
                plan_label(&p),
                c.task_index,
                c.task_count,
            ));
            Ok(Transformed {
                data: p,
                transformed: false,
                tnr: rec,
            })
        })
        .unwrap();
        lines.join("\n")
    }

    fn trace_tc_up(root: Arc<dyn ExecutionPlan>, tc: usize) -> String {
        let mut lines = vec![];
        root.transform_up_with_task_count(tc, |p, tc| {
            lines.push(format!("{} [tc={tc}]", plan_label(&p)));
            Ok(Transformed::no(p))
        })
        .unwrap();
        lines.join("\n")
    }

    fn trace_tc_down(root: Arc<dyn ExecutionPlan>, tc: usize) -> String {
        let mut lines = vec![];
        root.transform_down_with_task_count(tc, |p, tc| {
            lines.push(format!("{} [tc={tc}]", plan_label(&p)));
            Ok(Transformed::no(p))
        })
        .unwrap();
        lines.join("\n")
    }
}
