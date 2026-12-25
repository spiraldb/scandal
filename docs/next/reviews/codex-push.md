**Build one recursive splitter for filters and output. Start with dictionary filters on ordinary columns.** The main gain is sharing evaluation across evidence, batches and consumers. Vortex already knows how to evaluate many functions on encoded arrays.

One existing conflict with the owner comes first. `batch.rs:93–102` speculates on output columns before the filter settles. Remove that permission. D57 makes each leaf’s output eligible independently when every parent row is decided and at least one passes (`docs/next/BOARD.md:967–970`).

Engine references below are relative to `crates/scandal-next/src`. Vortex references use the pinned `f76caba` checkout. Findings are from reading. The design and estimates are unmeasured.

## One rule

Bind once against the logical schema. At each physical shape, move the largest safe subexpressions onto independently addressable children. Replace each moved expression with a reference to its result. Recurse when the child becomes known. Evaluate the remaining expression over results aligned to the same selected rows.

| Shape | Push down | Keep above |
|---|---|---|
| Dict | Evaluate independent scalar functions, comparisons, safe casts and constant-pattern LIKE on values. Translate boolean results into matching codes. | Gather by codes. For output return `Dict(codes, transformed_values)`, including boolean results. |
| List | Null tests to validity, length to offsets and validity, indexing to selected element positions, predicates and transforms to elements. | Gather, reduce or rebuild using the mapping. |
| Struct | Partition by field, including required ancestor validity. | Combine fields and restore nulls where required. |
| Concat | Repeat the expression on intersecting children with translated selections. | Concatenate in original order. Children may have different encodings. |
| Constant | Evaluate once if safe, including the null case. | Broadcast. |
| Leaf | Decode demanded rows and apply the bound Vortex expression. | Anything requiring other inputs. |

For `a LIKE '%x%' OR b > c`, compute the left side wherever `a` lives. Compare `b,c` at their first common row domain. Combine there with three-valued OR. Never independently reject rows on either branch. Keep existing conjunct splitting and common-factor extraction (`scandal/src/compile/program/intervals.rs:52–80,367–399`).

A list of dictionary strings evaluates the predicate on dictionary entries, gathers element truth by code, then reduces by parent. A dictionary of lists computes lengths or reductions once per dictionary entry. A struct of lists descends only the referenced fields. `transform(items,x→x.price)` follows just `price` and its validity.

## Reuse Vortex

Use public `Pack.partition` for struct partitions and their combiner (`vortex-scan/src/plan/partition.rs:80–101,196–221`, `builtins/pack/mod.rs:337–376`). Reuse `label_bound_tree`, `partition_bound_annotations`, Scandal’s dictionary safety checks and `ScanMasks` lambda narrowing (`scandal/src/compile/mask.rs:639–684,719–734`).

Vortex already pushes dictionary scalar functions, casts and LIKE (`vortex-array/src/arrays/dict/compute/rules.rs:139–247`, `vortex-functions/src/like/dict.rs:18–46`). Its layout readers split dictionary and list expressions, but their helpers are private and execution uses futures (`vortex-layout/src/layouts/dict/reader.rs:168–258`, `list/expr.rs:13–62`). Extract reusable pure helpers upstream. Leave array execution to Vortex.

## Lists have two domains

Keep D39. Only parent rows participate in scan order, deletes, cancellation and limits. Each list occurrence owns an independent element domain. No guessed element counts.

| Format | Lowering |
|---|---|
| Vortex | Structural layout gives exact element count, offsets and optional validity children (`vortex-layout/.../list/mod.rs:138–190`). Flat serialized lists remain leaves. Next currently lacks structural list lowering (`scandal-next-vortex/src/column.rs:41–75`). |
| Arrow IPC | Use child field-node length, separate validity and offsets buffers. Replace the assumption that every node has batch length (`scandal-next-arrow/src/layout.rs:25–47,61–65`). |
| DuckDB | Prepend zero to cumulative ends. Obtain element count from child segments. Extend the catalog parser beyond validity (`scandal-duckdb-format/src/catalog/storage.rs:193–222`, `docs/next/reviews/codex-lists.md:224`). |
| Parquet | Refine parent windows only at common page boundaries. Repetition **and definition** levels reveal the mapping and element count. Retain whole-list decoding initially (`scandal-next-parquet/src/nested/mod.rs:88–111`, `pages.rs:42–47`). |
| Lance | Group chunks through continuations, unravel levels, then expose the local mapping. Variable nested pages are currently rejected (`scandal-next-lance/src/page.rs:62–65`, `rounds/lance.md:92`). |

For coupled storage, a later optimization can refine the **parent window** into a List backed by shared decoded levels and independently decodable payloads. Every resulting child has exact cardinality. Length still pays for pages containing levels.

For surviving `[a,b)`, request boundaries `[a,b]`. Combine ancestor and list validity. Reuse `Mapping::resolve`, `rows()` and `lists()` for checked ranges, deduplication and reconstruction (`scandal-next-list/src/lib.rs:75–199,200–244`). Indexing requests one checked position per valid parent using host index conventions. Stream huge lists in element windows. Share crossing pages using D39’s two handles per unresolved field for monotone offsets. Arbitrary views require layout-scoped sharing.

Intersect element facts locally. Lift possible `{T,F,NULL}` outcomes through OR for ANY and AND for ALL. A true witness settles ANY. Excluding true requires coverage of every element. ALL is dual. Empty lists give false/true respectively. Null lists give null. Unexamined elements remain unknown.

For exact SQL semantics use `InList(true, ListTransform(...))` and `NOT InList(false, ListTransform(...))`. Ordinary `ListContains` ignores null elements and treats an empty list differently for a null needle (`vortex-functions/src/list_contains/mod.rs:125–145,652–743`). Preserve that distinction.

## Legality, cost and sharing

**Rules.** Require deterministic, row-local functions and matching host semantics. Fallible operations run only on demanded rows after deletes and written guards. Never cast unused dictionary entries. Nullable codes require null propagation or separate evaluation of the null input. Preserve null results until the final filter. Reject volatile functions and unsupported collations. Preserve DataFusion `ZerosEqual` and DuckDB `Canonical` float ordering (`adapter/src/convert/compare.rs:4–25`). Code ordering implies nothing about value ordering.

**Cost.** Dictionary cardinality exceeding survivors is a pricing input. Compare full evaluation, gathering referenced entries and ordinary row evaluation. Charge shared work once, including bytes, exposed latency and CPU. Rank alongside other evidence and exact predicates. Rejudge retained facts on tightening.

**Keys.** Intern structurally equal bound expressions after rebinding to the child, including dtype, function options, literals and comparison mode. Verify equality after hashing. `ExactBoundExpr` alone compares identity (`vortex-array/src/expr/bound_expression.rs:39–76`).

```rust
type Child = Arc<ColumnPlan>;
enum Offsets { Bounds(Child), Views(Child, Child), Fixed(u64) }
// Additional Shape variants
Dict { codes: Child, values: Child },
List { offsets: Offsets, validity: Option<Child>, elements: Child },
Constant { value: Scalar },

// Query
projection: Vec<(FieldName, BoundExpression)>,

struct WorkKey {
    scope: ScopeId, input: InputId, expr: ExprId,
    domain: DomainId, coverage: SelectionId, generation: u64,
}
struct Split { inputs: Vec<WorkId>, residual: BoundExpression }

fn split(&mut self, at: VisitId, expr: &BoundExpression,
         rows: SelectionId) -> VortexResult<Split>;
```

Formats declare scoped physical identities. The engine derives expression keys. Whole-value results belong to the shared values node, independent of batch or conjunct. Selected results reuse covered rows by rank and compute missing rows. Dynamic snapshots get distinct generations. Release by scope. Explicit waiting states feed interest, dispatch and work queues under D54–55.

## Hosts, payoff and sequence

1. Replace `Evidence::Values`, `Input::trial` and `prove_values` with reusable dictionary results. Remove Parquet’s hidden caches and cardinality choice, Vortex’s dictionary threading, Lance’s `coded` choice, Arrow’s `Keys` assembly and DuckDB’s `SegmentDictCache` assembly. Keep physical decoding. Mixed Parquet pages become Concat.
2. Add named expression output. DataFusion currently supplies ordinals (`table.rs:95–102`). Implement `try_swapping_with_projection` using the existing converter and safeguards (`scandal-datafusion/src/exec/project.rs:108–165`). DuckDB Next disables its callback. Enable supported `strlen`, list lengths and integer casts (`adapter/src/table_scan/mod.rs:150`, `convert/expr/functions.rs:326–360`). Leave unsupported expressions with hosts.
3. Add structural list length, then selective elements and reductions, then coupled-storage refinement.

**Estimated savings.** ClickBench Q21 LIKE and TPC-H Q2/Q16 dictionary predicates over eight batches can reduce eight repeated dictionary evaluations to one. Q28 byte length can replace 16-byte URL views with 4–8-byte lengths, saving 8–12 MB per million exported rows if offered as projection. Q12 can reuse shipmode codes for filtering and grouping. No automatic I/O saving or aggregate pushdown (`benchmarks/sql/clickbench_queries.sql:21–28`, `examples/queries/tpch.sql:19,144,183`).

**Strongest objection.** Vortex already does much of this. Sharing can increase CPU, as D53 records (+6.8%). First compare resident mixed-match LIKE across eight batches with and without one shared truth table. Count evaluations, CPU, wall time and peak bytes against identical results, including sparse selections and unused invalid casts. If repeated work disappears without a CPU gain, reject that caching strategy before expanding it.

**build it with changes**