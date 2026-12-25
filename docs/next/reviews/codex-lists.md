**Add `Shape::List`. Keep element rows local to the batch that needs them. Keep ordinary leaves in parent rows for formats that store the list and its values together. I would drop `Plan::selected` as the list API.**

The original constraint protected something worth keeping. The scan should have one address space for scheduling, ordered delivery, limits, deletes and cancellation. But a column being decoded inside a batch can have its own row coordinates. The engine already needs those coordinates to implement element filtering and UNNEST correctly.

The distinction I would make is physical. **Can the format describe an independently readable sequence of elements before reading their values?** If so, give that sequence to the engine as a plan. Otherwise, give the engine a leaf that produces lists.

## What the prototype establishes

I read commit `6f095b3e`, its measurements, the current core and readers, the old list and UNNEST implementations, and the pinned format dependencies. I made no edits, builds or test runs. The measurements below are from the existing round. The proposed design and line counts are estimates.

Below, `N/` means `crates/scandal-next/src/`, `S/` means `crates/scandal/src/`, and `D/` means `docs/next/`.

`Plan::selected` is remarkably small. The commit adds **70 net production lines to the core and 144 to the Vortex reader**. It gives a leaf a shared index and a function of a mask. Once the index arrives, the batch makes a private leaf with the selected inputs and goes around the admission loop again. The other batches retain the original leaf (`N/plan.rs:234–247`, `N/batch.rs:124–154,200–217`, `N/resolve.rs:206–224`).

The physical results are worth distinguishing.

| Parents kept | Useful element bytes | Issued element bytes | Element reads | Element waves at concurrency 8 |
|---:|---:|---:|---:|---:|
| 0% | 0 | 0 | 0 | 0 |
| 1% | 5,056 | 5,144 | 82 | 11 |
| 50% | 278,584 | 521,472 | 387 | 49 |
| 100% | 557,856 | 637,232 | 1 | 1 |

The toy format can address individual elements by byte position. Its index was fetched even at 0%. The real Vortex experiment instead reads whole intersecting chunks. It read 132,548 bytes for two scattered parents against 808,524 for all parents, including keys and metadata (`D/rounds/lists.md:59–89,117–145`).

Three conclusions follow.

- **Selection works.** The one-leaf-per-parent baseline got exactly the same physical work. The new primitive saves thousands of leaf openings and gives the engine another opportunity to check memory.
- **The experiment does not establish that a list shape saves bytes.** With the same physical leaf boundaries, both designs should fetch the same pages. The toy format can even beat a naive paged element plan at sparse selections.
- **The expensive part is what happens after selection.** Vortex builds every element page cell, scans the page descriptions to select them, repeats the selection in `open`, filters them again in `decode`, and holds them at the list layout (`crates/scandal-next-vortex/src/list.rs:31–44,70–103,105–138`). Its normal reader already knows how to lower chunks, dictionaries, zones and structs, and can leave flat arrays encoded (`column.rs:42–61,83–109`, `flat.rs:87–116` in that crate).

D38 should fix the prototype's quadratic span delivery problem for either design. It won't make those hidden element pages visible to the planner.

## The two designs

| Concern | `Plan::selected` | `Shape::List` |
|---|---|---|
| Format describes | Index, mask-to-needs function, assembly codec | Mapping columns, validity, element plan |
| Core understands | Parent rows and requested bytes | Parent rows and a local selection of element rows |
| Sparse raw byte ranges | Excellent | Depends on the granularity of element leaves |
| Compressed pages | Format identifies and shares them | Ordinary leaves, cuts and runs |
| List of structs | Format coordinates the physical columns | One element selection, ordinary struct descent |
| List of lists | Another mapping inside the codec, generally `More` | Another instance of the same operation |
| Element zones and dictionaries | Invisible inside the leaf | Ordinary evidence in element coordinates |
| Page release | Format has to arrange an appropriate scope | Ordinary release subject to crossing users and aliases |
| Small, opaque lists | Cheap | Unnecessary. Use an ordinary leaf |

The strongest case for `selected` is a format with an index of independently addressable payloads, little structure below them and no evidence there. It also avoids teaching the core how to assemble lists. A better Vortex implementation could binary-search page boundaries and avoid some of its repeated work. Those improvements would still leave the reader implementing a second version of column descent.

If the goal stopped at projecting primitive lists, I would keep the prototype. With nested projection, element predicates and UNNEST in scope, I would pay for the element plan.

## Types I would use

The old engine already has the essential representation in `S/plan/mod.rs:204–211` and `S/plan/list.rs:18–26`. I would take the idea, without importing its execution machinery.

```rust
pub enum Shape {
    // Existing Concat, Struct and Leaf.
    List {
        mapping: ListMapping<Arc<Plan>>,
        validity: Option<Arc<Plan>>,
        elements: Arc<Plan>,
    },
}

pub enum ListMapping<T> {
    Offsets(T),
    Views { offsets: T, sizes: T },
}
```

For `N` parents, `Offsets` has `N + 1` non-null integer boundaries. `Views` has `N` starts and `N` sizes. Validity has `N` non-null booleans. The element plan has an exact row count and the element dtype. All refinements preserve those coordinates. A fixed-size list can initially use an arithmetic offsets leaf.

I would use plans for offsets and validity too. A single `Cell<Vec<u64>>` would make a point lookup on a billion-parent column read the whole index. Ordinary plans allow paging, compression, lending and cuts through the metadata itself.

The batch needs one recursive extension to D38's `Body` (`D/reviews/codex-runs-design.md:25–67`).

```rust
enum Body {
    Private(Leaf, Local, Option<Arc<Holds>>),
    Cut(Arc<Slot>),
    Deferred(Box<Walk>),
    List(Box<ListWork>),
}

enum ListWork {
    Mapping {
        parents: RowSet,
        mapping: ListMapping<Column>,
        validity: Option<Column>,
        elements: Walk,
    },
    Elements {
        layout: ResolvedList,
        child: Frame,
    },
}

struct ResolvedList {
    parents: RowSet,
    spans: Vec<Option<Range<u64>>>,
    elements: RowSet,
}

struct Frame {
    known: Known,
    columns: Vec<Column>,
    evaluated: Vec<ConditionId>,
    // Local bindings, rechecks and progress as needed.
}
```

This is abbreviated proposed Rust. `Frame` is extracted from the existing batch, which also uses one at its root. The batch retains its task position, admissions, subscriptions and delivery state. Only the batch's worker mutates its frames. There is no child `Scan`, task queue, independent lookahead controller or global domain identifier.

`ResolvedList` contains **two distinct things**.

- `elements` is the physical union to read.
- `spans` is the reconstruction recipe in surviving parent order. `None` is null. An empty range is a valid empty list.

For example, views `[4..7, 1..3, 5..7]` ask for physical rows `[1..3, 4..7]` once. Their result contains seven element occurrences in a different order from the five physical elements. A `RowSet` alone loses that information.

The existing implementation demonstrates how to rebase views with ranks and avoid a gather for monotone lists (`S/scan/compute/lists/resolve.rs:72–148`). The rank implementation is currently crate-private (`S/kernel/row_set/rank.rs:123–165`). I would expose the necessary kernel operation and put the pure mapping and reconstruction algorithms alongside it.

## What the batch does

### 1. Filter parents

Explore and cut as D38 proposes. An output-only list remains a deferred walk, with its holds and its physical parent interval. Resolve deletes and required parent conditions first.

If no parent survives, request no list metadata or elements. This is stronger than the prototype's speculative index behavior. D23 and D38 step 6 are the right place to establish it (`D/BOARD.md:45–49`, `D/runs.md:16–23`, `N/tests/pruning.rs:200–232`).

A list used by a condition must instead be opened when that condition needs it. A direct null test needs only the relevant validities. A length test needs the mapping and validity. Neither inherently needs the element values.

### 2. Read the mapping

For each surviving parent run `[a,b)`, request offsets `[a,b+1)`. For views request starts and sizes `[a,b)`. Request applicable ancestor and list validities together. Gather the needs of **all sibling columns** before parking.

Validate counts, integer conversions, checked endpoint arithmetic, ordering for conventional offsets, and element bounds. Suppress ranges hidden by null ancestors or null lists, even if their physical lengths are positive. Preserve the distinction between a null and an empty list.

The old mapping code already handles sparse endpoint selection (`S/plan/list.rs:87–113,151–185`).

### 3. Descend in element rows

Initialize the child frame with the physical union as its candidates. Its walk starts at the element plan. Use the same D38 descent, refinement choice, evidence admission, column requests, runs, gap policy, lending and grants as for a root column.

A struct element brings its demanded fields and validity into this frame. Another list brings another `ListWork`.

This requires a real extraction from the present code. `Shared` contains bindings for just the root query, `Cursor::new` assumes a struct root, and condition paths stop at the first list (`N/scan.rs:141–156`, `N/explore.rs:379–394`, `N/condition.rs:382–400`). Merely adding a match arm to `Shape` will not suffice.

For element predicates I would internally bind a one-field struct `{item: T}`, including for primitive or nullable `T`. That fits the existing condition compiler's struct-root requirement (`N/condition.rs:87–109`). Keep condition identities distinct across bindings so the ledger cannot confuse two condition zeroes.

### 4. Assemble and release

Decode the physical selection in order. Rebase the mapping, construct the list array and drop consumed inputs and opened values as each column finishes. For views, preserve offsets and sizes against the compacted elements where the output representation permits it.

Keep decoded coverage explicit. The first condition might need only rows lacking a proof, while projection later needs other surviving parents. Do not let the first mask permanently specialize the column. Initially force survivor evaluation for list-dependent conditions. Allow D18's whole-column evaluation only over coverage actually available without additional reads. The prototype currently takes the whole batch mask for every predicate column (`N/batch.rs:200–217,287–323`).

### The cost in waves

For a cold, output-only list behind one parent filter, with no other dependencies, the sequence is

```text
parent filter → offsets + validity → elements
```

For a list of lists it becomes

```text
parent filter → outer mapping → inner mapping → elements
```

Each independently stored mapping adds one dependency wave. Struct fields at the same level travel together. Each selective element filter can add a further filter-to-projection dependency. Refinement and other missing metadata can add more.

`selected` has the same unavoidable dependencies. Its current advantage of combining the filter and offsets comes from speculation. D23 deliberately gives that up for deferred output. Unlimited concurrency removes request serialization within a wave and cannot remove the dependency between levels.

## Cuts are the hard part

D38's ordinary rule is to promote a crossing leaf to a shared slot before either side is published. With lists the parent cut is known before the corresponding element cut. A parent cut at `c` translates to `offsets[c]`, which may lie inside a page of each element field.

Suppose one list spans element rows `90..130` and the next `130..170`, with an element page covering `100..160`. Both batches need that page, even if their parent metadata came from different leaves. They must share its open and decode different masks.

For monotone offsets I would extend D38 step 7's deferred crossing mechanism (`D/reviews/codex-runs-design.md:142–145`).

1. Share the deferred list occurrence across the parent cut, including its pending walks. Share the offsets leaf containing the common endpoint too.
2. Once a side knows its surviving spans, it knows an interval containing its entire element selection. Earlier parent batches can only use elements before that interval, and later batches only elements after it.
3. Preserve the crossing visits and slots at those edges for unresolved neighboring walks. Intern by list occurrence, field or validity edge, and child ordinal. Do this before the first side can open and release the page. A page wholly inside an exclusive interval stays private.
4. Carry the boundary handles across empty or cancelled batches until no unresolved walk can use them. A page can cross many parent cuts. Release it when the last possible user goes away. A handle alone never requests a read.

This avoids fetching an extra endpoint solely to attempt a split. It also avoids waiting for another batch's filter before doing useful work. The proposed bound is proportional to live boundaries, path depth and demanded columns. It needs testing.

**Arbitrary ListViews invalidate that bound.** A later parent can point back to any earlier element page. Without seeing future mappings, an engine cannot guarantee all three of bounded retention, no rereads and arbitrary out-of-order execution.

I would support their mapping and reconstruction in the kernel from the beginning. For structural views I would initially share touched pages for a bounded enclosing layout, falling back to an opaque leaf where necessary. I would measure retained bytes before generalizing that path. I would not claim D31's once-only opening and D38's bounded crossing table for arbitrary views simultaneously.

## One huge list

The parent count is a poor memory estimate. A batch of one parent can expand to a hundred million elements.

After resolving offsets, cut the **element work** into windows using the ordinary row and byte goals. Reserve each window's runs when it is requested. Charge the mapping, reconstruction buffers, decoded arrays and aliased read backing. Release completed pages as their inputs die. Keep the head-of-line admission exception (`N/scan.rs:647–655`, `D/runs.md:20–28`).

There are two different output contracts.

- **List projection** must return one complete list value for that parent. Chunked children can avoid a large concatenation, but the complete result may still exceed the budget. A hard bound requires a different output contract, spilling, or a resource error. Smaller reads alone cannot provide it.
- **UNNEST** can return several batches for one parent. Retain a cursor containing the parent ordinal and next element position. Release each completed window before advancing. The old engine already does this, including splitting a single span (`S/scan/unnest.rs:75–100,139–211`).

For ordered UNNEST, keep the original task position live until its continuation is exhausted. Assign a new output sequence number to each emitted window. Count LIMIT against emitted rows after filtering. Today's `Batch::certain` counts parents, and `finish` removes the task on delivery. Both assumptions must change for expansion (`N/batch.rs:75–79`, `N/scan.rs:717–732,816–868`).

## Which formats use which representation?

These are conclusions from the readers and format sources, rather than capabilities already implemented in `scandal-next`.

| Format | Lowering I would use | Reason |
|---|---|---|
| Vortex structural `list` | `Shape::List` | Independent element, offsets and validity layouts. Recursively lower each through the normal reader. |
| Vortex structural `listview` | `Shape::List` with `Views`, subject to the retention qualification above | Independent starts and sizes, possibly overlapping and out of order. |
| Vortex flat serialized list | Ordinary parent leaf | The segment already contains the whole array. |
| DuckDB `LIST` | `Shape::List` | Parent end offsets, validity and a separate physical child column. |
| Arrow List / LargeList / ListView | Same mapping semantics, usually resident | Array buffers already supply the structure. No new I/O primitive is needed. |
| Parquet repeated columns | Parent leaf, optionally refined by parent page boundaries | Definition and repetition levels determine the element mapping inside data pages. |
| Lance 2.1/2.2 repeated columns | Parent leaf with repetition-index refinement where legal | The repetition index ordinarily locates parent rows in encoded data. It does not supply an independent logical element column. |

**Vortex.** The pinned writer converts ListView inputs into lists and rebases offsets globally (`vortex-layout/src/layouts/list/writer.rs:57–65,289–301` at `f76caba`). The old reader also supports a four-child `vortex.listview` convention, with a test layout exercising overlap (`crates/scandal-vortex/src/list_pack/mod.rs:28–40,64–127`, `tests.rs:35–50,132–164`). I would distinguish that support from what the pinned standard writer emits. The new reader's existing rejection of a flat struct remains a separate limitation (`crates/scandal-next-vortex/src/column.rs:118–121`).

**DuckDB.** Its physical list column stores cumulative ends. Parent `i` starts at the previous entry, or zero for the first parent. Validity and elements are separate persisted children. A zero constant followed by the ends is an ordinary `N+1` offsets plan. See [DuckDB v1.5.2 `list_column_data.cpp`, lines 278–317](https://github.com/duckdb/duckdb/blob/v1.5.2/src/storage/table/list_column_data.cpp#L278-L317) and [lines 421–433](https://github.com/duckdb/duckdb/blob/v1.5.2/src/storage/table/list_column_data.cpp#L421-L433). This still requires real reader work. The local type enum lacks lists and the persistent-column parser currently extracts validity only (`crates/scandal-duckdb-format/src/types/mod.rs:60–87`, `catalog/storage.rs:194–224`).

**Arrow.** Accept signed 32- and 64-bit offsets with checked conversion. A sliced array can have a nonzero first offset and unused child values. Views permit independent ordering. These are explicit in `arrow-array-60.2.0/src/array/list_array.rs:55–60,118–124` and `list_view_array.rs:26–33`. Avoid requiring either a zero first offset or exhaustive coverage of the child.

**Parquet.** The [nested encoding](https://parquet.apache.org/docs/file-format/nestedencoding/) supplies levels, and the [page index](https://parquet.apache.org/docs/file-format/pageindex/) locates pages in row coordinates. An indexed page starts at a parent boundary, but its `first_row_index` is not an element ordinal. Empty lists, null lists, null items and deeper repetition make counting encoded values insufficient (`parquet-60.2.0/src/file/page_index/offset_index.rs:20–31`, `arrow/array_reader/list_array.rs:85–140`).

Start with a parent-row pack leaf over the necessary physical columns. Refine at validated common parent boundaries, sharing pages that cross cuts between differently paged columns. Without trustworthy boundaries, retain the coarse leaf. Avoid reading the values twice to manufacture a list shape. The old `ShreddedPack` demonstrates this approach and subfield projection (`crates/scandal-parquet/src/shredded_pack/mod.rs:1–10,188–224,726–733`). The new reader explicitly rejects nesting today (`crates/scandal-next-parquet/src/file.rs:61–70`).

**Lance.** Mini-block indexes record rows finishing in a chunk and partial rows continuing across chunks. Full-zip indexes locate encoded byte positions. Neither generally provides the mapping needed for an ordinary plan of logical elements. Group mini-blocks until a row ends cleanly, then unravel levels in the codec. See `lance-encoding-14.0.3/src/encodings/logical/primitive/chunk_index.rs:186–210,387–425`, `fullzip_decode.rs:312–377` and `D/rounds/lance.md:90–93`.

Lance **blobs** are the strongest independent argument for keeping `selected`. They have positions and lengths pointing elsewhere. DuckDB overflow strings are another candidate, although the current reader already expresses them with refinement and `More` (`crates/scandal-next-duckdb/src/overflow.rs:36–55,86–108`). I would keep the prototype as a comparison until the blob experiment. I would retain the public primitive only if that experiment earns it.

## Predicates, evidence and UNNEST

There are three operations with different meanings.

### A predicate deciding whether a parent survives

For `WHERE list_contains(items, 7)`, an element zone that excludes 7 removes possible witnesses. It cannot discard the parent until every possible witness in that parent's valid span has been ruled out. A proven matching element can establish the existential condition.

If the query also projects `items`, it must return **all** elements of a surviving list. The witness selection is temporary. Two existential predicates may have different witnesses. Intersecting their element masks would be wrong.

The old demand implementation makes this distinction explicitly and recognizes `ListContains` and some `ListTransform` expressions (`S/plan/demand.rs:101–118,469–516,848–891`).

Initially evaluate general list predicates on reconstructed lists. Add explicit existential lifting for recognized, safe expressions afterward. Leave universal and negated conditions to exact evaluation until their empty-list and three-valued null semantics have their own proofs.

### A predicate producing a filtered list

Here the passing element selection determines the new offsets. A valid list with no matches becomes empty, and a null list stays null. The parent remains present. The same mapping kernel serves this operation.

### UNNEST with an element filter

I would add one optional query operation, independently of the physical shape.

```rust
pub struct Unnest {
    pub path: Path,
    pub nulls: UnnestNullHandling,
    pub element_filter: Option<BoundExpression>,
    pub post_filter: Option<BoundExpression>,
}

pub enum UnnestNullHandling {
    Drop,
    PreserveNulls,
    PreserveNullsAndEmpty,
}
```

Parent conditions bind against the original schema. Element conditions bind against the element. Post-filters and projection bind against the virtual schema with the target list replaced by its element. This matches the existing distinction in `crates/scandal-datafusion/src/exec/unnest.rs:68–110`.

Execution is

1. Filter parents and resolve mapping and ancestor validity.
2. Classify original spans and create any synthetic null occurrences.
3. Apply element evidence and exact element-only predicates to physical element rows. Evaluate eligible predicates on synthetic nulls separately.
4. Map surviving ranks back to parent occurrences. Read remaining projected element fields and necessary parent fields. Reuse decoded filter columns. Repeat parent values with run ends where possible.
5. Apply mixed parent-element predicates on the virtual rows, then project and emit.

| Original list | Drop | PreserveNulls | PreserveNullsAndEmpty |
|---|---|---|---|
| Null, including null ancestor | 0 | 1 null | 1 null |
| `[]` | 0 | 0 | 1 null |
| `[NULL]` | 1 null | 1 null | 1 null |
| `[4, 7]` | 2 | 2 | 2 |

These are counts **before** the element filter. A nonempty list whose elements all fail the filter never acquires a synthetic null. `item IS NULL` can retain synthetic rows even when every real element zone is rejected. Preserve which enclosing struct was null when reconstructing virtual rows.

The old code has the classification, synthetic-null evaluation and rank-based reconstruction in `S/scan/unnest.rs:51–73,544–565,674–745`. The DataFusion rule is more conservative than the engine API. It currently pushes an element expression into the element stage only under effective `Drop` and when infallible (`crates/scandal-datafusion/src/rules/unnest/context.rs:142–177`). I would preserve that restriction initially.

For an opaque parent leaf, run the same expansion kernel over its decoded arrays. The old engine has this fallback too (`S/scan/unnest.rs:1721–1807`). It gets correct semantics, with less opportunity to save physical work.

### Evidence stays local

Each frame owns its `Known`. Apply a zone or dictionary finding only to the frame whose plan supplied it. Clip and shift it within that frame using the existing machinery (`N/known.rs:13–39`, `N/evidence.rs:264–320`).

A physical element exclusion cannot be passed to the enclosing frame's `Known::exclude`. The only operation allowed to produce a parent finding is an explicit reduction over the original mapping and a parent condition. This implements the rule already in `D/DESIGN.md:62–70`.

I would keep the frame's findings private for precisely this reason. No general facility for converting arbitrary masks between domains is needed.

## Estimated cost

Production lines, excluding tests. The first two observed numbers come from the commit. All other numbers are estimates against completed D38, assuming reuse of existing decoders and kernels. The rows have different capability scopes where indicated.

| Component | `selected` approach | List shape approach |
|---|---:|---:|
| Core, selective list projection | **70 observed**, roughly 60–120 after D38 | 650–950 |
| Core, decoded UNNEST, policies, virtual rows, continuation | 550–900 | 550–900 |
| Core, element evidence, selective element filtering and existential lift | Requires exposing child work or duplicating it in readers | 350–600 |
| Vortex, primitive structural list | **144 observed** | 25–45 |
| Vortex, including views and recursively lowered children | 350–650, without a general element planner | 45–90 total |
| DuckDB, list-specific lowering once nested metadata is available | 150–300 | 30–70 |
| DuckDB, common nested type, storage and decoder support | 300–600 | 300–600 |
| Arrow, resident array mapping | 50–120 if separately implemented | 20–50 using the shared kernel |
| Parquet, initial nested pack and page lowering | 500–1,000 | 500–1,000 |
| Lance, initial structural lists and structs | 400–600 | 400–600 |
| DataFusion, binding and fusion integration with the new engine | 250–450 | 250–450 |

The Lance estimate agrees with `D/rounds/lance.md:34–46`. Parquet is particularly uncertain. The old `shredded_pack` implementation alone has around 1,870 lines across its three main modules and supports considerably more than initial list decoding.

I would budget **1,550–2,450 production lines in the core** for the structural design through filtered UNNEST and a first explicit lift. That is materially more than keeping a selected leaf and expanding decoded arrays. The old engine's `scan/unnest.rs` alone is 1,898 lines, before worker transitions and mapping. Avoiding a second execution loop is important to meeting this estimate.

In concepts, `selected` adds one public specialization operation and one private transition, but leaves index interpretation, page discovery, sharing, reconstruction and nested progression to each reader. The structural design adds a list shape with two mappings, a resolved mapping, and a recursive batch frame. UNNEST adds an output mode and a resumable cursor under either design. Evidence lifting is an explicit operation for a recognized predicate. I would add no other frontier, cache or codec calling convention.

## Landing order after D38

Each row is a separate patch, with a proposed ceiling including focused tests. Where a reader needs several patches, I have divided the work explicitly.

| Step | Lines | Change and gate |
|---|---:|---|
| 1 | 150 | Exercise deferred crossings with translated boundaries in a synthetic model. Stop on duplicate opens or growing retention. |
| 2 | 300 | Pure sparse-offset mapping, validation, null handling and differential tests against vectors. |
| 3 | 250 | Add view mapping and rank reconstruction. Test overlap, reordered ranges, slices and overflow. |
| 4 | 300 | Extract frame-local bindings and column progression from D38. Preserve flat scan traces and performance. |
| 5 | 350 | Add `Shape::List`, metadata walks and ordinary element projection, initially within one uncut occurrence. |
| 6 | 350 | Translate deferred cuts and share endpoint and element pages. Test reversed completions, cancellations and empty intervening batches. |
| 7 | 250 | Replace Vortex's selected list codec with recursive lowering. Compare the same writer fixtures and traces. |
| 8 | 300 | Recursive structs and lists, validity-only and length-only demand, partial decoded coverage. |
| 9 | 300 | Window element work, charge reconstruction and exercise one huge list under a small budget. |
| 10 | 300 | UNNEST classification, three policies and decoded-array fallback. |
| 11 | 350 | Resumable emission, ordered delivery and LIMIT against expanded rows. |
| 12 | 350 | Bind element conditions and use local `Known` and incremental evidence. Verify rejected pages require no payload. |
| 13 | 350 | Late element and parent projection, parent run ends and virtual-row post-filters. |
| 14 | 250 | First existential lift. Differential tests with multiple witnesses, nulls and projection of the original list. |
| 15 | 350 each | DataFusion binding, then optimizer integration as separate patches. |
| 16 | 350 each | DuckDB type and storage parsing, then segment lowering and differential tests. |
| 17 | 350 each | Parquet parent pack, validated indexed page selection, then multi-leaf assembly and differential tests. |
| 18 | 350 each | Lance repetition-index refinement, level unraveling, then nested assembly and differential tests. |
| 19 | 250 | Compare `selected` on actual Lance blobs. Remove the prototype if no independent reader use justifies it. |

I would require paired physical-work and performance measurements at the Vortex switch, before enabling structural views across cuts, and at each reader's adoption. Count page constructions, reads, useful and bridged bytes, opens, peak live backing, dependency waves, CPU and wall time. The list round already provides the useful selectivity sweep.

## The assumption most likely to be wrong

**That monotone offsets let us preserve D31's single visit and D38's private leaves with only a bounded amount of shared boundary state, even when parent batches resolve in arbitrary order.**

The cheapest test is a model of that mechanism before implementing list decoding. Generate a million parents with long runs of repeated offsets, occasional huge lists, two differently paged element fields and many parent cuts. Resolve the parent masks in reverse and random order. Cancel alternating batches. Include one element page spanning dozens of cuts, and another case where no two batches share a page.

Use counting children and fake opened values. Check against a brute-force page intersection oracle. Require one construction and open per needed page, no request from an empty selection, progress by the head without waiting for a later filter, and live crossing entries bounded by outstanding boundaries rather than pages already consumed.

That is about 100–150 lines to test the central assumption. The existing 140,000-parent test establishes that the index is read once across a parent cut, but its element payloads are disjoint byte spans. It does not exercise this problem (`N/tests/lists.rs:224–235,265–270`).

If the model fails, I would serialize mapping and element descent within one list occurrence while retaining parallel work across occurrences, then measure the loss. I would still keep the structural list representation. Its value is that the planner can see the work, even if the first implementation cannot parallelize all of it.