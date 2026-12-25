**Build D38 around a private batch, a shared read result per run, and a slot only for work with multiple consumers.** Make the task’s current request the authority for dispatch. A reference that keeps a value available must never, by itself, keep a read wanted.

I would also make a small change to Vortex a condition of claiming complete memory accounting. The engine can fix the largest measured leak independently.

## Verified by reading

References use `I` for identity at `b156f4e1`, `H` for hostapi at `5317ae23`, `G` for groups at `97ed8b63`. Rust paths are relative to `crates/scandal-next/src` unless qualified. `D` means `/mnt/nvme/scandal-next/docs/next`.

- D22–D38 already settle scope, stage admission, ownership, failure, worker hints and the single queue. D23 explicitly rejects a separate frontier of noted reads (`D/BOARD.md:45–61`).
- Groups moves leaves directly into compatible batches. Its quiet-machine results attribute the two-worker collapse to allocator arenas. Immediate reads took 311 ms with glibc and 182 ms with mimalloc (`G/batch.rs:52–68`, `G/explore.rs:581–593`, `G/docs/next/rounds/groups.md:130–136`).
- Today's registry still visits every member on registration, issue and delivery. The host now takes several flights together and can settle without acquiring the scan lock under contention (`H/reads.rs:169–184,206–233,249–309`, `H/scan.rs:562–595`).
- Identity charges aliases by inspecting wrapper reference counts. At eight workers, `long` had 86 MB of uncharged read storage. In `hits_full`, decoded columns accounted for 39 of 56 MB (`I/resolve.rs:164,325–328`, `I/docs/next/rounds/identity.md:117–137`).
- Evidence waits for all sources. Descent requests shapeless output immediately (`I/evidence.rs:196–223`, `I/explore.rs:703–744`). The ignored test requires zero bytes from object 2 (`I/tests/pruning.rs:200–232`).

## Proposed design

Everything below is my recommendation or inference. No measurements were run.

### Ownership

Keep `Plan`, `Leaf`, `Need`, `Step`, `Inputs`, `Codec`, `Known`, `Ahead`, `Visit` and the host’s `Worker`, `Read` and `Progress::Reads(Vec<Read>)`.

The following is abbreviated Rust. Unchanged fields are omitted.

```rust
struct Batch {
    rows: Range<u64>,
    known: Known,
    evaluated: Vec<ConditionId>,
    columns: Vec<Column>,
    later: Later,
    epoch: u64,
}
struct Column {
    field: usize,
    parts: Vec<Part>,
    runs: Vec<Option<Arc<Run>>>,
    cells: Vec<Arc<Slot>>,
    decoded: Option<Decoded>,
}
struct Part { rows: Range<u64>, body: Body }
enum Body {
    Private(Leaf, Local, Option<Arc<Holds>>),
    Cut(Arc<Slot>),
    Deferred(Box<Walk>),
}
enum Local {
    Inputs { needs: Deps, likely: Deps },
    Open(Opened),
}
type Deps = SmallVec<[Dep; 2]>;
enum Dep {
    Bytes { run: usize, offset: u32, len: u32 },
    Lent(ByteBuffer),
    Value(usize),
}
struct Run {
    span: Span,
    result: OnceLock<VortexResult<ByteBuffer>>,
}
struct Flight {
    at: u64, span: Span,
    runs: Vec<Arc<Run>>,
    shared: Vec<Arc<Slot>>,
    // Existing timing and coverage fields.
}
```

The claiming worker exclusively owns the batch. No `Clone` on `Part`, `Local` or `Batch`. Move the leaf description out of a unique plan, otherwise clone that description and release the plan locally. Keeping an `Arc<Plan>` per page would preserve a source of cross-worker frees (`G/../tests/scaling.rs:58–72`).

Keep the shared `Slot` monitor, source and outcome. Replace its byte dependencies with the same indexed inputs and run storage as a column. Its `Waiting` state owns those inputs, `Running` has one claimant, and `Done` has one immutable outcome. Keep cycle detection and close-time abandonment.

```rust
impl Column {
    fn request(&mut self, rows: &RowSet, u: Urgency,
               wave: &mut Wave) -> VortexResult<()>;
    fn open(&mut self, rows: &RowSet, wave: &mut Wave)
        -> VortexResult<Drive>;
    fn retain(&mut self, rows: &RowSet, wave: &mut Wave);
}
impl Reads {
    fn register(&self, wave: Wave);
    fn take(&self, max: usize, gap: u64, now: u64)
        -> Vec<Flight>;
    fn complete(&self, flight: Flight,
                result: VortexResult<ByteBuffer>, now: u64)
        -> Waiters;
}
```

### From exploration to release

**Ordinary reads.** Explore estimates costs and moves descriptions into the batch. At stage admission, gather surviving inputs in input order. Sort missing spans separately, joining contiguous spans of one revision, column, batch and urgency within `MAX_READ`. Record positions back in the inputs. Register the region’s wave together. Dispatch can coalesce across batches. Compute physical coverage once at issue.

Completion validates length, attaches credit once, sets one slice or error per run and signals subscribers. Only the worker constructs `Inputs`, using run offsets. `More` preserves prior inputs and promotes matching likely needs. `Ready` replaces inputs. Decode consecutive equal codecs together. Release a run after its last input disappears, independently of aliases to its backing.

**Lending.** Probe each span independently. Hits become `Lent`, including mixed hits and misses. No queue, waiter or link credit. Count retained memory. Keep G’s resident admission and parked-grant return (`G/scan.rs:677–704,776–782`).

**Cut.** One consuming `Part::split(self, at: u64) -> (Part, Part)` promotes a crossing private leaf before publishing either side. Both parts and any remainder share its slot and independently owned runs. One opener, separate masks. A cancelled side cannot withdraw another’s demand.

**Dictionary.** Resolve its allocation identity once through the declaring visit, pass the slot down, index it once per column. Evidence, `More` and decoding use that same slot. `Holds` keeps the value available without requesting bytes. Retain opportunistic eviction for undeclared sharing. `wide` reused 87.6 MB this way (`I/docs/next/rounds/identity.md:100–115`).

**Two filters.** Resolve deletes before evaluating either. Request the first eligible condition’s `known.open(id)`, evaluate, narrow, release unused parts, then repeat for the second. Preserve guard order and partial decoded coverage. Compact before parking. Reserve each stage separately, including additional `More` requests. Keep `Starved`, earliest-stage admission and the head exception (`I/scan.rs:620–651`).

### Dispatch, withdrawal and failure

```rust
struct Waiter { at: u64, epoch: u64, fired: AtomicBool }
struct Queued {
    run: Weak<Run>,
    users: SmallVec<[(Weak<Waiter>, Urgency); 1]>,
    owner: Option<Weak<Slot>>,
}
```

Index by run allocation identity, keeping its weak reference through settlement. The registry owns subscriptions for queued and flying runs. The task owns its current waiter. Slot waiters use the same protocol.

Observe completion or subscribe under the corresponding lock. First signal wins by atomic swap. Parking checks `fired` under the scan lock. Unparking checks waiter identity. Retire old subscriptions on reconsideration. This removes the lost-event dependency described in `D/reviews/codex-visit.md:16–30`.

Before issue, discard expired, fired or stale-epoch interests and recompute urgency. Requeue affected tasks for reconsideration. Rebuild partially pruned **queued** runs from surviving positions under one registry transaction. Issued coverage stays charged through settlement. Preserve continuous outstanding visibility.

I prefer first-event wakeups everywhere, accepting extra reconsideration over two waiting protocols. Measure this explicitly.

A failed attempt remains immutable. A consumer already requiring it receives that failure. A subsequent required request encountering a failed optional attempt replaces the run or cell slot, reprobes lending and reconstructs dependencies. Store requiredness on the consumer’s dependency, independently of queue priority. Never increment a missing counter before probing. Preserve H’s terminal failure and LIMIT semantics (`H/scan.rs:820–845`).

### Deferred output and incremental evidence

```rust
struct Walk {
    field: usize,
    path: Vec<(Visit, Option<Refine>)>,
    rows: Range<u64>,
}
struct Offer {
    kind: Kind,
    conditions: Vec<ConditionId>,
    pending: Vec<Source>,
    ready: Vec<Source>,
}
```

Stop output-only descent at the first shapeless node while a required filter remains. Store its walk, including holds. It has no byte inputs and cannot speculate. Continue normal descent along prefixes needed by filters. Preserve speculation for already described leaves (`I/tests/pruning.rs:101–112`).

Resume the same descent routine on surviving rows after filtering. Validate refinement coordinates and dtype as today. For a deferred node crossing cuts, share its refinement cell and a small boundary table attached to that occurrence. Under its mutex, intern only crossing child descriptions and cut slots by parent occurrence and child ordinal, including field/validity edges. Give pending overlapping walks strong handles before releasing the discovering walk. Remove entries as those walks advance or die. Never build an unseen child just to attempt an optional split. This is the hardest part of D31.

`Visit::look` drains completed sources on every wake. Apply newly informed conditions using all compatible ready tables together. Reconsider values when new `NotNull` facts strengthen them. Clip through `Known::apply`, count newly tested/decided rows once, retain dynamic rechecks. Failed evidence contributes nothing. Recalculate pending usefulness immediately, dropping irrelevant requests before dispatch resumes. A satisfied condition withdraws its filter-only column even when candidate count is unchanged.

### Memory

Use an engine-owned `Charge { bytes: usize, pool: Arc<Pool> }` with atomic release on drop. Transfer stage reservations to physical flight coverage, including gaps, then to storage. Keep runway separate.

Attach the charge inside `Bytes::from_owner` before constructing aligned `ByteBuffer`s. The old engine demonstrates this technique (`crates/scandal/src/budget/segment_budget/backing.rs:115–128`). Adopt unique native allocations or copy opaque responses. For zero-copy lending, require the host to provide a canonical allocation and view range, sharing one charge per root per scan.

Install a counting `BufferAllocatorRef` through `ExecutionCtx::with_allocator`. Its allocations retain credit through array clones, compaction and export. Evict by actual released capacity, never by summed slice weights. Wake memory waiters outside locks.

**Current limitation.** Pinned Vortex `f76caba` hides backing identity, permits unknown capacity, and `ArrayRef::nbytes()` sums visible payloads (`vortex-buffer/src/buffer.rs:55–64,382–392`, `vortex-array/src/array/erased.rs:504–516`). Static allocations, arbitrary `Any`, adopted vectors and lazy dictionary storage can bypass the allocator (`I/../scandal-next-parquet/src/dictionary.rs:21–38`).

Keep `Step` weights as separate estimates of untracked storage. Require Vortex allocation-level accounting across constructors and imported owners before claiming exactness. Today the bound is admission against tracked storage plus estimates, with head progress and outstanding expansion. **There is no finite general heap bound**, particularly with retained exports.

### Locks and deletion

Per ordinary batch, scan lock twice for exploration and twice per claimed work interval, plus successful completion/unpark acquisitions. Dispatch lock once per nonempty wave, once per returned vector and once per flight completion. Four flights in one vector cost six dispatch acquisitions. Lending costs zero. Shared monitors cost one claim/subscription and one publication per attempt. Cell-table lookup is per distinct declaration, boundary locking only on crossings. Ledger locking remains per flush and policy observation. No format calls under locks.

Delete `Member`, `RAISE_LOOKS`, `Slot::deliver`, `Dep::is_aliased`, `State::missing`, private slot phases and atomics, `Waiter::count`, both member sorts and the all-source barrier.

### Landing order

Estimated changed lines per patch, including focused tests. Require oracle, reader differential and Loom checks throughout. Pair reads, bytes, stalls, CPU and wall time.

| Patch | Stop if |
|---|---|
| 100 — reconcile host Loom calls and counters | Baseline fails (`H/tests/models.rs:82,202,221`) |
| 200 — first-event waiting | Lost wake or excessive repeat claims |
| 250 — incremental offers | Stalled sibling delays rejection or joint proofs regress |
| 350 — run receipts and dispatch | Registry work still scales with leaf count |
| 350 — private leaves and cut promotion | Reopens or remote frees persist |
| 300 — backing credit and allocator | Alias loses credit or doubles it |
| 200 — deferred walks | Existing coarse refinement or speculation regresses |
| 350 — deferred crossings, enable D23 | Duplicate child, wrong rows or any rejected output bytes |

**Two riskiest assumptions.** First, inline state removes enough remote frees. Compare G’s 128K/1K two-worker allocator matrix after moving descriptions alone. Second, lazy crossings remain bounded. Use one unopened million-row chunk, staggered cuts, reverse completions and alternating empty batches. Count child constructions, opens and live boundary entries.

I made no edits, builds or test runs. The lock counts and patch sizes are design estimates, not verified results.