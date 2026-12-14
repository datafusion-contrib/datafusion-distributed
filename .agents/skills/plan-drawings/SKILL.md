---
name: plan-drawings
description: How to draw execution plans in code blocks, anywhere in this project - Sphinx docs, markdown, doc comments, PR descriptions, GitHub issues. Use whenever a text shows a plan, its stages or network boundaries, or how the planner transforms it step by step.
---

# Drawing plans in code blocks

- **One small example plan,** reused in every drawing of the same text. For a process, one
  drawing per step, each introduced by one sentence saying what happens.
- **Always the full plan.** Never cut the top or the bottom of a tree, even when only part of it
  changed since the previous drawing. A network boundary shows its stage's nodes below it, not
  just `[Stage N]`. Keep drawings small by picking a small plan, not by truncating it.
- **Short node lines:** the operator and the one detail that matters
  (`RepartitionExec: Hash([a.k])`), never full expressions or file lists.
- **Explanations go after `//`,** to the right of the node they refer to:
  `// <- stops, its input is pending`. When a walk tracks a value per node (such as cardinality
  scale factors), align the columns after `//`.
- **Stages and the plan remainder are marked with brackets** on the right, aligned in one column:
  `┐`, `│`, `┘`, with the label on a middle line. The remainder is the part of the plan not in any
  stage yet.
- **Cross-tree connections** (shared state or producer-to-consumer flow between specific,
  non-contiguous nodes) use horizontal arms reaching out from *only* the participating lines:
  `───┐` / `───┤` / `───┘` for shared state, or with arrowheads (`◀──┤` / `◀──┘`) for directed
  flow. Unlike stage brackets (`┐ │ ┘`), the horizontal arms show which exact nodes participate
  and which are skipped. Indent node-attached metadata under its node without `└─` so it doesn't
  look like a child plan.
- **Work still in progress goes in a side plan,** drawn below the main tree and headed by the
  placeholder node with what it's busy doing, while the main tree only shows the placeholder.
- **Comparing two plans:** stack them, each under its own `// label` line, never side by side.
- **Fences:** `rust` in markdown, Sphinx docs, PR descriptions and issues, for the coloring. In
  doc comments use `text`, because rustdoc compiles `rust` blocks as doctests.
- **Not for runtime dataflow:** partition-wiring and streaming-layout diagrams (shuffle fanout,
  broadcast cache indices, work-unit feeds) show tasks and streams rather than operator trees;
  keep those as box/stream diagrams.

One step of a walkthrough of how stages get formed:

```rust
SortPreservingMergeExec                 ┐
└─ SortExec                             │
   └─ AggregateExec: FinalPartitioned   │ // remainder: the part of the
      └─ RepartitionExec: Hash([k])     │ // plan not in any stage yet
         └─ AggregateExec: Partial      │
            └─ HashJoinExec             ┘ // <- stops, its inputs are pending
               ├─ Pending(Stage 1)
               └─ Pending(Stage 2)

Pending(Stage 1) ── // sending plan to remote workers... collecting samples...
└─ RepartitionExec: Hash([a.k])
   └─ DataSourceExec: a

Pending(Stage 2) ── // sending plan to remote workers... collecting samples...
└─ RepartitionExec: Hash([b.k])
   └─ DataSourceExec: b
```

The same plan once every stage is formed:

```rust
SortPreservingMergeExec                                  ── // head stage
└─ [Stage 4] NetworkCoalesceExec                         ┐
   └─ SortExec                                           │ // Stage 4
      └─ AggregateExec: FinalPartitioned                 ┘
         └─ [Stage 3] NetworkShuffleExec                 ┐
            └─ RepartitionExec: Hash([k])                │
               └─ AggregateExec: Partial                 │ // Stage 3
                  └─ HashJoinExec                        ┘
                     ├─ [Stage 1] NetworkShuffleExec     ┐
                     │  └─ RepartitionExec: Hash([a.k])  │ // Stage 1
                     │     └─ DataSourceExec: a          ┘
                     └─ [Stage 2] NetworkShuffleExec     ┐
                        └─ RepartitionExec: Hash([b.k])  │ // Stage 2
                           └─ DataSourceExec: b          ┘
```

Shared state across non-contiguous nodes:

```rust
HashJoinExec: on=[build.key = probe.key]
│  producer: original=[key], children=[key]                 ────┐
├─ DataSourceExec: build                                        │
└─ UnionExec                                                    │ // shared inner
   ├─ DataSourceExec: phone_number AS key                       │
   │  consumer 1: original=[key], children=[phone_number]    ───┤
   └─ DataSourceExec: telephone AS key                          │
      consumer 2: original=[key], children=[telephone]       ───┘
```

Directed flow downward (such as dynamic filters) combined with stage brackets:

```rust
HashJoinExec: producers=[1]                         ┐───┐ // filter 1
├─ DataSourceExec: dim_a                            ┘   │
└─ [Stage 2] NetworkShuffleExec                     ┐   │
   └─ RepartitionExec: Hash([k1])                   │   │
      └─ HashJoinExec: producers=[2]                │───┼──┐ // filter 2
         ├─ DataSourceExec: dim_b                   ┘   │  │
         └─ [Stage 1] NetworkShuffleExec            ┐   │  │
            └─ RepartitionExec: Hash([k2])          │   │  │
               └─ DataSourceExec: consumers=[1, 2]  ┘◀──┴──┘
```

Directed flow upward (such as `TaskMetrics` or `LoadInfo` reporting back to the coordinator):

```rust
DistributedExec                                    ◀──┬──┐ // collects TaskMetrics
└─ SortPreservingMergeExec                            │  │
   └─ [Stage 2] NetworkCoalesceExec                ┐  │  │
      └─ SortExec                                  ├──┘  │ // Stage 2
         └─ AggregateExec: FinalPartitioned        ┘     │
            └─ [Stage 1] NetworkShuffleExec        ┐     │
               └─ RepartitionExec: Hash([k])       │     │
                  └─ AggregateExec: Partial        ├─────┘ // Stage 1
                     └─ DataSourceExec: weather    ┘
```
