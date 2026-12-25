1. **Keep five concepts. `Plan`, `Region`, `Program`, `Evidence`, `Charge`.** Four replace or strengthen things already present.
2. `Plan` owns the distinction between rows and fields, the schema of each edge and the identity of a visit.
3. `Region` owns everything that can be split at a row, including knowledge, visibility, walks and decoded coverage.
4. `Program` binds the query once and gives projection, filtering and proofs one interpretation of a field.
5. `Evidence` describes possible values. The engine derives facts, including conditional facts about non-null rows.
6. **Store the implication a dictionary proves.** This removes the need to rerun it when another column excludes possible nulls.
7. `Charge` moves from reservation to allocation. Put it inside the backing, where every slice keeps it alive.
8. Keep Base3's typed `Inputs`, allocation-identified `Cell` and owned `Read`. Strengthen their existing operations.
9. Build all five on Base3. Leave publication, shared admission, failure obligations and dispatch authority to the new owner.
10. **The irreducible risks are dishonest metadata, expression semantics, opaque allocations and progress.** Give each an independent oracle.

## Scope and standard of proof

I read the requested documents and Base3 sources. No edits, builds, tests or subagents. Below, Rust paths are relative to `/mnt/nvme/sn/base3/crates/scandal-next/src`, document paths to `docs/next` in the current worktree.

The observations about existing code are verified by reading. The interfaces, costs and classifications below are proposals. The catalogue includes historical fixes and experimental defects (`reviews/defects.md:7–14,344–364`).

**I** means an ordinary caller cannot express the offending operation through the proposed API. **C** means one implementation must get a check or algorithm right. **O** means an oracle or external contract remains necessary. **W** means enforcement needs the new owner.

The distinction matters. Making `candidates` private and adding `set_candidates` would achieve nothing.

## 1. `Plan` owns the edges

Today `Plan` has six public, independently mutable fields. `#[non_exhaustive]` prevents a struct literal outside the crate but permits changing those fields. The Parquet reader assigns `plan.evidence` directly (`plan.rs:159–182`, `scandal-next-parquet/src/file.rs:68–81`).

Use one plan representation with a compile-time distinction solely at construction.

```rust
pub struct Plan<const ROWS: bool = false> { /* private */ }
pub type Table = Plan<true>;

impl Table {
    pub fn group(n: u64, schema: StructFields, fields: Children,
                 deletes: Option<Cell<RowSet>>) -> Result<Self>;
}
impl Plan {
    pub fn structure(n: u64, schema: StructFields, fields: Children,
                     validity: Option<Arc<Plan>>) -> Result<Self>;
    pub fn leaf(n: u64, leaf: Leaf) -> Result<Self>;
    pub fn array<R: Requests>(n: u64, ty: DType, r: R,
                             read: impl Fn(Bound<'_, R>) -> Result<ArrayRef>) -> Self;
}
impl<const R: bool> Plan<R> {
    pub fn concat(ty: DType, ends: Arc<[u64]>, children: Children<R>) -> Result<Self>;
    pub fn unopened(n: u64, ty: DType, open: Cell<Arc<Self>>) -> Self;
    pub fn holding<T>(self, cell: &Cell<T>) -> Self;
    pub fn dtype(&self) -> &DType;
    pub fn extent(&self) -> u64;
}
```

Signatures are abbreviated throughout. `Children<R>` is today's callback with the corresponding result type. `Scan::open` takes `Arc<Table>`. The type parameter can disappear inside the interpreter.

Private state is an extent, dtype, declarations, evidence sources and **one** shape. Put mandatory refinement in `Unopened`, optional refinement in `Leaf`. A coarse leaf's constructor can take an optional finer plan through the existing builder syntax.

Only a group accepts deletes. Its fields and their descendants are ordinary plans. A concat and refinement preserve their role. A nullable struct requires an explicit validity description, including an explicit all-valid constant. Derive struct nullability from that description. Derive leaf dtype from the codec.

**One interpreter operation** replaces constructing visits through several routes.

```rust
impl Visit {
    fn root(plan: Arc<Table>) -> Result<Self>;
    fn enter(&mut self, edge: Edge) -> Result<&mut Visit>;
    fn refine(&mut self, value: &ResolvedPlan) -> Result<()>;
}
enum Edge { Child(usize), Field(usize), Validity, Refinement }
```

`Edge` is an internal enum, not another format concept. The parent supplies the expected dtype, extent, base, role and field path. Every descent checks the result before publishing it.

- Validate monotone ends once, with checked arithmetic when constructing them. Use checked indexing for resident children. Preserve lazy directory construction.
- Only an unopened row-level node can shrink. Its parent's next address remains the original end. A column always has exactly its parent's rows.
- Install a declaration before consulting evidence. Retain the resolved refinement owner with the visit.
- A visit is an occurrence in the parent's edge table. Share that entry between field walks, estimation and splits. Retain only live paths and crossing entries. Plan allocation identity remains appropriate for ancestor-cycle detection at unchanged coordinates.
- An optional split may inspect geometry and reuse an existing entry. It cannot invoke a child callback to test whether a split is attractive.

There are three identities with different meanings. A `Cell` allocation identifies a recipe, a parent occurrence and edge identify a visit, and an immutable object revision and range identify bytes. Combining any two recreates old defects.

**I** 75–76 for correctly declared scopes, 106 when a private leaf takes its description and scope pins, 111 for misplaced deletes, 120–122, 134, 164–166 for shared live occurrences.

**C** 112–113, 117–119, 124–126, 107 for lazy construction. Validate a projected empty struct by traversing its structural edge even when it contributes zero payload columns. An empty *projection* still demands no field edges.

**O** 77 if a format omits a declaration, 128 for fresh infinite recursion, wrong physical field selection inside a reader. **W** sharing a previously unresolved crossing occurrence between independently executing walks.

**Deletes** the public shape mutation, independent leaf type claim, malformed-leaf fallback closure, `may_shrink` argument, `Place`, sibling-path search and separate validity checks. Compare `plan.rs:353–425`, `evidence.rs:98–115,157–221`, `explore.rs:663–707,728–737,830–865`.

**Cost** one check per visited edge, one check per decoded run, no new per-row work. Keep child lookup inline on a private path. Allocate a shared entry only for an actual shared occurrence. Never build a directory-wide visit table.

## 2. `Region` owns the rows and everything cut with them

The largest deletion is the distinction between the geometry of an explorer and that of a batch.

`Explore.rows`, `Ahead.start/edge/end`, `Known.candidates`, `Later`, `Batch.rows`, `Decoded.rows` and leaf ranges presently change through separate operations (`known.rs:17–105,130–196`, `explore.rs:26–40,256–272,312–344`, `batch.rs:24–81`).

```rust
struct Region {
    program: Arc<Program>,
    span: Range<u64>,
    live: RowSet,
    holds: SmallVec<[(ConditionId, RowSet); 2]>,
    valid: SmallVec<[(Path, RowSet); 2]>,
    deletes: Vec<Deletes>,
    evidence: Evidence,
    columns: Vec<Column>,
}

impl Region {
    fn root(plan: Arc<Table>, program: Arc<Program>) -> Self;
    fn split_off(&mut self, at: u64) -> Result<Self>;
    fn append(&mut self, right: Self) -> Result<()>;
    fn advance(&mut self, inputs: &Inputs, ctx: &mut ExecutionCtx) -> Result<Step>;
    fn certain(&self) -> u64;
    fn finish(self, ctx: &mut ExecutionCtx) -> Result<Option<ArrayRef>>;
}
```

Private `Column` holds its unfinished walk, discovered leaves and optionally `(coverage, array)`. Keep `Ahead`'s shared suffix and small mutable prefix as an internal representation of the sets above. Do not copy the remaining file at every cut.

**Invariant.** `live` is a subset of the original addresses of this region. Every unconditional fact applies only inside its established coverage. Every decoded value has exactly one element per row of its ordered coverage. A packed region's enclosing span need not be dense.

### Four operations inside the module

```rust
fn restrict(&mut self, keep: &RowSet);
fn decide(&mut self, id: ConditionId, tested: &RowSet, passing: &Mask) -> Result<()>;
fn pieces(&self, column: usize, selected: &RowSet) -> Result<Vec<Piece>>;
fn park(&mut self, ctx: &mut ExecutionCtx) -> Result<()>;
```

`restrict` intersects. There is no assignment of candidate rows by another module. It advances abandoned walks and releases excluded leaves, including validity, even if no batch is produced.

`decide` obtains the open rows internally. Map the passing mask by rank in `tested`, remove exactly `open − passing`, and establish the condition on the surviving open rows. A whole-column evaluation can cover more rows than are open. It cannot resurrect any.

`pieces` intersects selected rows, batch span and each original leaf extent before computing leaf-relative masks. Validate ordered, disjoint coverage of the requested rows. Check each run's returned count and dtype before caching it. `Plan::array` still checks the full leaf before slicing.

`park` is the sole exit to a wait **or credit refusal**. Compact retained columns by their coverage ranks and release unused walks. Today `Outcome::Starved` bypasses `Batch::wait` (`batch.rs:119–129,312–316`). That is a risk inferred from reading.

### Splitting and visibility

`split_off(at)` first establishes that crossing work can be shared. Then it partitions **all** sets, pending visibility, walks, leaves, rechecks and decoded coverage at `at`, in one consuming operation. Failure to split leaves the original usable.

The candidate after `at` is a search result. It is never a second boundary. A crossing leaf retains its original coordinates and one opening identity.

`append` accepts disjoint ordered regions of the same program with compatible column layouts. Union the sets without filling the gap. Keep pending deletes scoped to their own groups.

A group installs its visibility obligation on entry. Apply resident deletes immediately. Cold deletes can follow an infallible filter. Unresolved visibility prevents fallible evaluation, certainty and output. Empty survivors discharge the need for further visibility work.

Before density is established, a region can be explored and excluded, but `certain()` returns zero. `finish` is available only through the completed branch of `advance`; nobody else constructs output.

**I** 110, 111 for omitted visibility, 114 for inconsistent split boundaries, 115 for speculative child failure, 146–147 for withdrawal using anything except the current joint selection.

**C** 83, 104–105, 130, 154–155, 157–158. Use clipped local deletes before shifting, range-local open rows and distance-before-add arithmetic. Verify split conservation and rank arithmetic independently.

**O** 109. The historical record gives no isolated cause. Keep its simulator cases and generalize them. **W** 159–161 for independent scheduling and sharing deferred crossings.

**Deletes** `Finding` as a transport object, public `Known::apply/exclude/extend`, independent `Later::clip/advance`, `Batch.evaluated` for required predicates, and the caller-side choreography of `divide`, `take`, `skip`, `narrowed` and `recheck`. Preserve the efficient algorithms underneath them (`explore.rs:433–449,505–518,573–609`, `batch.rs:251–349`).

**Cost** proportional to touched ranges, crossing columns and decoded fragments. Preserve sparse address operations at `2^40` strides. A split must take no time proportional to its untouched suffix. Represent all-open and all-proven conditions without allocating masks.

## 3. `Program` owns observable field semantics

Fold `Conditions`, projection construction, physical column numbering and the proof bindings into one immutable scan program.

```rust
impl Program {
    fn bind(root: &DType, query: Query, session: &VortexSession) -> Result<Self>;
    fn snapshot(&self) -> Result<Arc<Self>>;
    fn next(&self, region: &Region, rank: impl Fn(ConditionId) -> f64)
        -> Option<ConditionId>;
    fn filter(&self, id: ConditionId, input: &ArrayRef, ctx: &mut ExecutionCtx)
        -> Result<Mask>;
    fn project(&self, region: &Region, ctx: &mut ExecutionCtx) -> Result<ArrayRef>;
    fn peek(&self, decoded: &[Decoded], ctx: &mut ExecutionCtx) -> Option<RowSet>;
}
```

Private state is the root schema, one interned field tree, required predicates in written order, output paths, and the immutable advice snapshot. Share static parts of snapshots.

A field tree node knows its dtype, parent, logical ordinal, validity dependency, payload dependencies and output reconstruction. A projection, a filter input and a dictionary trial all use that tree.

- Projecting `s.x` applies every ancestor validity mask.
- Filtering `select(["x"], s)` reconstructs `s` with its own validity intact.
- Direct `s IS NULL` demands validity alone. A non-nullable empty struct still has a structural dependency.
- Dictionary trials can supply a value or a first-null depth to the same builder. There is no second reconstruction algorithm.

`Program::next` supplies only eligible predicates to policy. A fallible condition sees precisely its open survivors after visibility and every earlier written condition. Policy cannot request whole-array evaluation for it.

### Advice

Keep `Wanted::{All, First, Candidates}`. Preserve separate optional evidence purchases for usable advice. `peek` sees successful decoded inputs only and cannot ask for anything. Invoke it as required columns become available, including during projection.

For the host's common dynamic comparisons, expose a fixed operator, comparison mode and input with a checked update.

```rust
impl Advice {
    pub fn comparison(input: BoundExpression, op: CompareOperator,
                      mode: CompareMode) -> Result<Self>;
    pub fn tighten(&mut self, bound: Scalar) -> Result<()>;
}
```

Start absent. Accept an update only if it narrows the previous acceptance set under that comparison's semantics. Reject unsupported ordering, incomparable bounds and loosening. An absent comparison contributes no proof or optional reads.

An arbitrary replacement expression does not admit a general implication check. Preserve such host predicates as host-only unless the adapter can lower them to supported monotone operations. An alternative is an explicit append-only conjunction contract. I would start with comparisons and static advice.

This narrows the existing dynamic pushdown API. DataFusion currently supplies general converted expressions (`scandal-next-datafusion/src/exec.rs:104–120`). Measure the lost pruning before accepting the restriction.

**I** 132 for separate field interpretations, 134–135, 138, 141, 142 for advice initiating required work. Advice has no operation that establishes a required predicate.

**C** 116, 131–133 for the actual validity algorithm, 136–137 for supported updates, 142 for infallibility classification.

**O** 143–144 and the semantic correctness of compiler rewrites. The existing subtree-skip and failed-prefix-successor rules are important fixes (`crates/scandal/src/compile/program/dynamic.rs:62–76`, `crates/scandal/src/compile/evidence.rs:224–242`). A type cannot prove them correct.

**Deletes** repeated `resolve` walks, `dictionary_input`, separate projection and condition dependency construction, scattered guard checks, per-condition proof mutexes and the sum of generations. Compare `fields.rs:32–157`, `condition.rs:69–94,192–205,337–396`, `scan.rs:321–341,544–550`.

**Cost** bind once, index thereafter. One immutable snapshot per change. Share the existing vectorized exact evaluator. No per-row field traversal or generation lock.

## 4. `Evidence` owns the assumptions behind facts

This is the most important change to pruning. Today's `Proof` is two public row sets. `prove_values` takes a caller-supplied boolean and row count. `Visit::found` applies its result over the visit's full extent (`condition.rs:96–102,277–310`, `evidence.rs:307–366`).

Remove all three freedoms.

### What a format can say

Keep two forms of evidence. A zone table describes a field over explicit local intervals. A dictionary describes the possible logical values of a particular encoding over its covered intervals.

```rust
impl Evidence {
    fn attach(&mut self, visit: &Visit, source: Source) -> Result<()>;
    fn arrive(&mut self, input: &Resolved, ctx: &mut ExecutionCtx);
    fn close(&mut self, region: &mut Region, program: &Program,
             ctx: &mut ExecutionCtx) -> bool;
}
```

These are interpreter operations. In implementation `close` borrows the region's disjoint knowledge fields, avoiding a second mutable borrow of its evidence.

Private state is the occurrence, bound logical field, exact source coverage, validated tables, summaries of possible outcomes and references to relevant conditions. Keep one charged source per identity, indexed by field and compatible cuts.

**Delete the public escape hatches** `Evidence::Values(Cell<ArrayRef>)`, unrestricted path-to-table callbacks and `InclusiveUpper(pub T)`. That last wrapper is useful documentation, but any caller can wrap `"z"` and exclude `"zebra"`.

I would have native metadata importers produce the evidence *with* the physical description they lower.

```rust
impl Chunk {
    fn plan(self: &Arc<Self>) -> Result<Plan>;
}
impl Column {
    fn plan(&self, layout: &LayoutRef) -> Result<Plan>;
}
```

Those are already the shape of reader code. Inside the importer, the same physical descriptor provides the decoder, logical field, cuts, encoding coverage and available statistics. There is no second operation to attach unrelated evidence.

For enforceable privacy across reader crates, put the raw evidence constructors and small native metadata importers together behind feature-gated modules in a shared library. Keep format-specific dependencies out of the execution interpreter. Ordinary reader code receives opaque evidence-bearing descriptions. New readers can always supply a plain plan.

This is a real restriction on extension, and the part I would review hardest. A public trait whose implementor can return arbitrary bounds simply moves the promise.

| Reader input | Derived rule |
|---|---|
| Parquet | Derive page ends from the same offset index as refinement. Admit dictionary coverage only where the encoding description establishes it. Missing counts remain missing. |
| Vortex | Crossing a dictionary starts a code domain. Statistics below it cannot describe logical values. Lift through the dictionary description explicitly. |
| Arrow | Key null counts cannot establish logical non-nullness when dictionary entries can be null. |
| Truncated strings | Import a guaranteed outward bound, compute a sound successor where the native contract permits it, or omit the upper side. |
| Counts | Require integer count columns, matching lengths and valid counts within each actual zone. Zero is a fact. Missing is unknown. |

These distinctions already exist in disparate reader code (`scandal-next-parquet/src/stats.rs:40–66,153–179`, `chunk.rs:111–120`, `scandal-next-vortex/src/column.rs:41–62`, `scandal-next-arrow/src/layout.rs:122–138`).

Do not expose an `exact` flag for pruning. Directional bounds suffice. Exact aggregates would need separate evidence of occurrence and complete coverage.

Reject unusable tables atomically before deriving **any** fact. Validate logical dtype, ordering, lengths, counts and coverage. Preserve NaN removal and signed-zero widening. Reject unknown extension orderings. A failed optional evaluation yields no result from that evaluation.

Never infer a count from directory padding. For a strict subinterval retain universal facts and safe outer bounds, discarding mixed counts. The shared compiler already has the relevant projection rule (`crates/scandal/src/compile/stats_expr.rs:272–300`).

### Store conditional conclusions

For a dictionary, evaluate the non-null entries once. Separately evaluate each possible first-null position on the field path. Only infallible, single-field predicates qualify.

The result of each trial is two bits, **can pass** and **can fail**, with SQL null counted as failure. An unused dictionary entry can weaken the answer safely.

For coverage `S`, let `Cᵢ` be the rows on which case `i` remains possible. Compute

```text
may_pass = union of Cᵢ for cases that can pass
may_fail = union of Cᵢ for cases that can fail

exclude = S − may_pass
satisfy = S − may_fail
```

Apply only where the cases cover the input. Contradictory or incomplete metadata produces unknown. Advice retains only exclusions. Use the same first-null logic to limit zone conclusions, conservatively withholding a conclusion when the necessary null case cannot be evaluated.

For **152**, let A be `[7,NULL]`, its dictionary `[7]`, and the predicate `a >= 0`. The dictionary establishes that every non-null row passes. A zero-null statistic establishes that row zero is such a row. B later excludes row one. There is now no open A row. No dictionary call, source arrival or special trigger is needed.

For **153**, that implication remains attached to its coverage while refinement is pending. It does not require retaining the evaluated dictionary just to repeat the predicate.

This generalizes Base3's all-remaining-candidates test (`evidence.rs:247–278`, `reviews/codex-evidence.md:43–55`). It also prevents promoting a proof obtained on a narrowed suffix to the whole visit.

### One closure operation

Apply every newly available table, combine compatible tables for multi-field predicates, intersect the conditional summaries with new validity facts, and restrict the region. Repeat only when a fact or candidate set actually changed.

Derive outstanding needs **after** closure. A pending source is useful only if some current open rows intersect its coverage. No list of waits survives a knowledge change.

On tightening, evaluate relevant retained sources against surviving coverage using the new snapshot. Keep one current summary, not every historical prefix. A sealed proof result never leaves this module as a portable, unscoped row set.

**I** 102–103, 139–140 for independent failure/null paths, 145 for unqualified raw maxima, 146–147, 150, 152–153 for the missing-trigger mechanisms.

**C** 110, 131–133, 145 for native import, 148 for joint proofs, 149 and 151 for closure before deriving dependencies, 156–158. **W** waking and withholding dispatch on newly actionable evidence.

**O** dishonest statistics, equal-typed codes accidentally treated as values inside a native importer, incomplete dictionaries misreported by a writer, compiler semantics and the economics of reading evidence.

**Deletes** public `Proof`, `Finding`, `Ask.lacking`, `Seen::lacking`, historical `Later::append` subset comparisons, `Recheck.memo`, `minds_nulls_of`, the `not_null` parameter and the dictionary rerun loop. See `evidence.rs:28–96,117–155,246–278,333–378`.

**Cost** dictionary work once per predicate and snapshot, plus one trial per nullable depth. Conditional conclusions are small masks over ranges, not per-row objects. Preserve vectorized zone evaluation and use a dirty-condition list. Reject this design if fragmented mask intersections cost more than the saved work.

## 5. `Charge` owns physical storage

Base3 infers retention from `Arc::strong_count` and reconstructs charges from slot inputs, flying bytes and returned weights (`resolve.rs:228–243,275–276,397–420,485–553`). These observations cannot identify a backing allocation.

Use the owner's proposed `Charge` and `Paid<T>` directly (`reviews/codex-owner.md:144–163,416–422`).

```rust
struct Charge { pool: PoolId, bytes: usize, refund: Refund }
struct Paid<T> { value: T, charge: Charge }

impl Charge {
    fn take(&mut self, n: usize) -> Option<Self>;
    fn merge(&mut self, other: Self) -> Result<()>;
    fn attach(self, bytes: ByteBuffer) -> Result<ByteBuffer>;
    fn own<T>(self, value: T) -> Arc<Paid<T>>;
}
impl Resources {
    fn acquire(&mut self, n: usize) -> Result<Charge, usize>;
}
```

`Charge` is move-only. Splitting and merging conserve credit. Only the resource account can mint it. A last-owner refund must work after scan destruction.

`attach` installs credit **inside** the backing using the precedent at `crates/scandal/src/budget/segment_budget/backing.rs:45–68,115–169`. Adopt a known unique allocation, share a canonical paid owner or copy into funded storage.

A wrapper around an arbitrary cloneable array cannot enforce this invariant. Decoded allocations need a charged allocator. Opaque metadata needs shared ownership of its paid value, including refined plans, or an explicit unmetered/debt classification. A codec returning `Ready(value, weight)` after allocating cannot enforce a hard limit.

### Conservation rules

- Registration acquires credit for unique missing inputs. Shared dependencies acquire it once. A declaration pins a successful or arrived value without demanding its inputs.
- Issue transfers queued credit to the flight's physical extent. Return overlap and acquire gaps before issue. Two 100-byte runs separated by 20 bytes cost 220 until the last backing alias dies.
- A loan consumes storage credit without link runway. An issued flight consumes device capacity through cancellation. Arrived unwanted metadata consumes storage only.
- A genuinely new output allocation costs credit while the old input is still live. Reusing its backing costs no second charge.
- Parked arrays, rechecks, refined plans, ordered output and exported aliases remain paid. Peak and admission come from the same account.
- On withdrawal return only unused coverage. A replacement, speculation and every `More` use the same admission operation. Refusal relinquishes the opener and preserves its recipe.

The retention cache is an evictable collection of paid successes under this budget. Keep an entry only while its recipe can be found again. Declared scope pins are independent of that collection. Membership is the owner's table entry, with no `listed` bit.

**I** 72, 78–82, 84–86, 88–92, 99, 103 for mediated allocations and transfers. **C** 73, 83, 87 and actual capacity/import checks. **O** 79–81, 84 and 86 for storage hidden by unmediated readers. Report that limitation explicitly.

**W** 74, 93–95, 98, 100–101 require the owner's single admission and replacement operation. 96–97 require an independent count of admitted row work, including parked, out and finished zero-column frames. Credit alone cannot bound them.

**W** 108 requires shared host resources and actionable `NeedMemory`. The 3,072-byte merge needing 5,264 bytes cannot be repaired with a local grant (`reviews/codex-grant.md:7–11,42–54`).

**Deletes** `is_aliased`, charge reconstruction in `clear`, separate live/finished accounting, slot reservation flags and retrospective recursive size accounting. Retain transport estimates separately. **Cost** one acquired grant per packet or run, one owner per actual backing, ordinary slice reference counts. No per-private-page accounting lock.

## Keep typed inputs and fix physical coverage there

I would spend no sixth concept on `RetainedRange`. Every byte input already has a position and an original `Span`. Make that declaration immutable.

```rust
impl Span {
    fn checked(object: Object, offset: u64, len: u32) -> Result<Self>;
}
impl Inputs {
    fn missing(&self, port: usize) -> impl Iterator<Item = Span> + '_;
    fn supply(&mut self, port: usize, span: Span, bytes: ByteBuffer) -> Result<()>;
    fn withdraw(&mut self, port: usize);
}
```

`Object` is the host's revision-bound handle. Both completion and lending check revision and length. A range lookup returns paid views and uncovered intervals. Keep the original logical request through withdrawal and retry. Assemble a contiguous copy only when the consumer needs one and it is funded.

Replace `holding_bytes(object, offset, bytes)` with retention of an actual bound input or a derived contiguous slice of it. A transformed buffer cannot acquire file provenance merely by having the right length.

Retain Base3's `Requests::More`, fixed positions and checked trailing option. Centralize rejection of empty additions in typed erasure (`plan/inputs.rs:106–155,217–222`). Bind cell inputs only from successful opened results.

**I** 121–122, 168 with direct ports, 178, 181. **C** 123–125, 129, 175–177. **W** 127 and 167 require iterative, distinct-identity graph traversal with active-path cycle rejection, including newly appended dependencies. **O** 128 and 171.

This deletes `Dep::request` reconstruction, special suffix restoration, linear member search and the pointer-equality test for returned buffers (`resolve.rs:247–264,417–440,515–524,684–708`).

For **159–163**, a Region can carry unfinished columns and resume the same walk after filtering. Selection-dependent payloads may eventually require typed `More` from decode. Keep ordinary `Codec::decode` unchanged until a reader needs it. **W** the shared crossing decision and admission.

Leave **170–174, 179–180, 182** primarily to physical-work measurement. Some rereads are legitimate after eviction. Some gaps are worth buying. No type decides the optimal answer. Preserve one dictionary declaration for 172 and measure overlap across the complete trace for 179.

## Build order and falsification

Each step below can land independently on Base3. Use the current shell as the interpreter until the new one exists. Keep the pure operations free of `Shared`, locks, clocks and scheduling callbacks.

| Step | Change now | Independent brute-force model and adversarial inputs |
|---|---|---|
| 1 | Seal `Plan`, distinguish row and column construction, unify edge validation. | Generate a materialized tree, then lazy equivalent descriptions. Swap equal-typed fields, alter nullability, shorten empty structs, vary refinement lengths, reuse plans at different depths, introduce cycles and maximum addresses. Compare demanded edges, errors and rows. |
| 2 | Extract `Region` geometry and rank operations. Route splits, packing, narrowing and parking through it. | A vector of row identities with per-row visibility, facts and values. Random splits inside holes, repeated recuts, mismatched page boundaries, reversed completion, sparse directory strides, deferred deletes, zero columns and one-byte limits. Compare each half and its union after every operation. |
| 3 | Bind `Program` and share field reconstruction. | A scalar interpreter over nested records. Generate every first-null depth, empty structs, invalid hidden payloads, overlapping projections, selected structs, guarded division, duplicate names and dynamic updates. Compare values, errors and which fields were accessed. |
| 4 | Couple native evidence to descriptions. Replace dictionary reruns with conditional conclusions. | Enumerate actual rows and all possible null cases. Generate missing and mixed counts, dictionary extras, uncovered plain pages, equal-typed codes, asymmetric truncation, extension ordering, NaNs, signed zeros and Unicode prefixes ending in U+10FFFF. Every exclusion and satisfaction must hold for every covered row. |
| 5 | Extract closure and derive needs from the resulting Region. | Enumerate arrival permutations, failures and sources withheld forever. Compare against repeatedly evaluating all available implications on individual rows until stable. Require progress when no remaining dependency is necessary. Include packed groups and tightening between deliveries. |
| 6 | Make logical byte inputs immutable and implement physical coverage. | Model each revision as a byte vector. Random overlapping loans, retained tails, missing interiors, restarts, failed attempts, withdrawal, reattachment and transformed buffers. Compare every bound argument with its original requested bytes. |
| 7 | Implement backing-attached credit, then use it for loans, flights, parked arrays and output. | An independent allocation ledger using allocation IDs and destruction probes. Generate slices, aliases inside arrays, unrelated temporary borrowers, coalescing, cancellation, failed siblings, copies, output retention and scan destruction. Compare actual live backing bytes after every event. |

Use selectivities of 0%, 0.1%, 50%, 99.9% and 100%, plus clustered survivors. Preserve minimized failing event sequences as regression fixtures.

Base3 already has useful foundations in `tests/nested.rs:73–176`, `tests/pruning.rs:237–280,401–456`, and `../tests/sim/evidence.rs:57–145`. The existing simulator's peak check uses engine-reported accounting (`../tests/sim/oracle.rs:390–411`). Step 7 needs an independent measurement.

**Wait for the core** to integrate atomic publication of split and replacement frames, approval of every queued extent, recomputed demand, shared crossing recipes, outstanding-work bounds and cross-scan credit. Do not build a temporary second admission or waiter protocol.

Run the resulting owner against the same models, including a stalled head, 512 empty outputs, shared dependency diamonds, a failed `More` behind another stalled input and a worker returning under obsolete advice. Recompute demand and funded coverage from scratch after each event.

Finally pair correctness with measurements of private-leaf allocations, construction counts, physical bytes, requests, peak backing bytes, dependent waits and throughput at 1, 16, 32 and 64 workers. The one-lock study makes per-page crossings particularly suspect (`one-owner-brief.md:30–48`).

**I would start with `Region` and the dictionary implication experiment immediately after sealing the necessary plan edges.** They attack the two most revealing sequential counterexamples, 114 and 152, and their success can be judged without choosing a concurrency architecture.