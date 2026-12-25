1. **Build one owner for the dependency graph.** Keep every mutable page, row set and decoder outside it.
2. A scan is a plain `Core`. Its only operation consumes an event and returns work.
3. A `Frame` represents a batch, an unfinished walk, or a shared computation.
4. Moving a frame's body to a worker leaves its published dependencies behind.
5. Those dependencies determine who must hear a failure, including while the body is out.
6. Only a parked, funded, up-to-date body authorizes issuing its queued reads.
7. A run holds one result. A shared computation holds one result. Neither has waiters.
8. A worker gets an owned `Job` and returns a replacement. Publication and withdrawal are one operation.
9. A `Charge` travels with storage. The last alias releases it independently of scan lifetime.
10. **Measure the lock before porting the engine.** I expect the design to win on small pages and still risk saturation at 64 workers.

## 1. What the owner owns

I read the requested documents, reviews and fixed `base3` sources. I made no changes and ran no builds or tests. Rust references below are relative to `/mnt/nvme/sn/base3/crates/scandal-next/src`. Document references are relative to `docs/next`. The design, costs and failure arguments are my proposals or inferences.

The important correction to the hypothesis is line 4. Moving *everything* out with the worker recreates the missed-failure bug. Keeping everything visible recreates the premature-dispatch bug. Keep the published relationships and move the executable body.

This applies to the fixed code too. `scan.rs:887–905` registers reads before inserting their batches. `resolve.rs:47–64` keeps failure listeners separately from the inputs. `scan.rs:632–664` settles, unparks, checks and issues in different critical sections. The counterexample in `rounds/waitmodel.md:3–18` survives any arrangement of preliminary checks on different owners.

### Types

Four concepts suffice. `Core`, `Frame`, `Job`, `Charge`. Keep the existing batch, walk, run, cell, flight, policy and typed format vocabulary. The following is a Rust interface sketch. IDs are private, generational arena keys. Row positions are ordering keys only.

```rust
struct Core {
    rows: BTreeMap<u64, Id>,       // live row intervals, including continuations
    frames: Arena<Frame>,
    cells: Map<CellId, Id>,
    cuts: Map<(Occurrence, Edge), Id>,
    runs: Arena<Run>,
    flights: Arena<Flight>,
    index: Index,
    policy: Policy,                // window, ledger, local observations
    advice: SnapshotId,
    remaining: Option<u64>,
    sequence: u64,
    end: Option<Result<(), ErrorId>>,
}

struct Frame {
    body: Body,
    inputs: Vec<Input>,            // published, including while Out
    keep: Vec<Id>,                 // scope and occurrence pins, no demand
    cost: usize,                   // additional credit needed for the next action
    certain: u64,
}

enum Body {
    Here(BodyId),
    Out(Turn),
    Finished(Result<ValueId, ErrorId>),
}

struct Input {
    port: Port,                    // stable position within this recipe
    source: Source,
    usage: Use,
}
enum Source { Run(RunId), Value(Id) }
enum Use { Need, Evidence, Likely }

struct Run {
    span: Span,
    state: RunState,
}
enum RunState {
    Queued(ChargeId),
    Flying(FlightId),
    Arrived(Result<BufferId, ErrorId>),
}
struct Flight {
    span: Span,
    runs: Vec<RunId>,
    issued_ns: u64,
}

struct Index {
    by_user: Map<Source, Set<(Id, Port)>>,
    missing: Map<Id, Set<Port>>,
    ready: OrderedSet<(Priority, Id)>,
    queue: OrderedSet<(Urgency, RunId)>,
    place: OrderedSet<(Revision, u64, RunId)>,
}
```

`by_user` is the reverse of `Frame.inputs`. `missing` is a cache of positions without a result. The priority indexes are also caches. There is no authoritative `ready`, `required`, `insisted`, `published`, `pending` or `awake` bit.

`CellId` retains the allocation identity of `Cell<T>`. `Occurrence` identifies a particular traversal edge from a particular parent occurrence, including field, validity and concat ordinal. Two occurrences of the same plan at the same base need not be the same field. See `reviews/codex-visit.md:7–15`.

```rust
enum Event {
    Drive { now: u64, max: usize, head: bool, hint: Option<u64> },
    Return(Turn, Report, Observation),
    Arrive(FlightId, u64, Result<BufferId, ErrorId>),
    Advice(SnapshotId),
    Cancel(ErrorId),
}

enum Action {
    Run(Vec<(Turn, BodyId, Vec<InputValue>)>),
    Issue(Vec<FlightId>),
    Output(ValueId, u64, u64),     // value, start, sequence
    Continue,
    Idle,
    NeedMemory(usize),
    End(Result<(), ErrorId>),
}

struct Effects {
    action: Action,
    retire: Vec<OwnedId>,
    changed: bool,
}

impl Core {
    fn apply(&mut self, event: Event, resources: &mut Resources) -> Effects;
}
```

The owner operates on IDs, integers, bounded descriptors and sets. A private shell arena holds the actual bodies, immutable inputs, errors, reservations and results those IDs denote. It moves bodies and clones immutable input handles when materializing an action. Taking a body removes it from the arena. No user-defined `Drop`, codec method or array method is reachable from `Core::apply`.

```rust
enum Task {
    Explore(Explore),
    Batch(batch::Batch),
    Open(Recipe),                  // cell, crossing leaf or crossing child
    Load,
    Slice(Batch, usize),
}

struct Job {
    turn: Turn,
    task: Task,
    inputs: Vec<BoundValue>,
    snapshot: Snapshot,
    grant: Charge,
}

enum Report {
    Replace(Vec<Prepared>),        // includes splits, remainders and More
    Value(Paid<Value>),
    Output(Option<Paid<ArrayRef>>),
    Failed(Error),
}

struct Prepared {
    task: Task,
    inputs: Vec<Binding>,          // entire replacement, pre-grouped into runs
    keep: Vec<Declaration>,
    rows: Option<Range<u64>>,
    certain: u64,
    additional: usize,
}

impl Job {
    fn run(self, ctx: &mut ExecutionCtx) -> Report;
}

struct Charge { pool: PoolId, bytes: usize, refund: Refund }
struct Paid<T> { value: T, charge: Charge }
```

`Binding` names an existing input by ID or introduces a recipe, a run or a resident result. It preserves the codec's argument positions. The worker groups private inputs by run and distinct shared identity before returning. `Prepared` has private constructors. Neither a page nor an individual reference to a dictionary crosses the edge.

A `Recipe` contains its original declaration and accumulated `More` positions. Its result can be shared. A private leaf has the same interpretation inside its batch without an arena entry.

### Shell and host

I would try the literal one-lock design first, with one shell **per resource-sharing domain**. A private scan gets its own domain. Independent scans sharing resources have independent cores under the domain lock.

```rust
struct Shell {
    state: Mutex<State>,
    changed: Condvar,
}
struct State {
    scans: Arena<(Core, Payloads)>,
    budgets: Arena<BudgetState>,
    devices: Arena<DeviceState>,
    version: u64,
}

pub struct Scan { shell: Arc<Shell>, id: ScanId }
pub struct Worker { shell: Arc<Shell>, id: ScanId, hint: Option<u64> }

#[must_use]
pub struct Read {
    shell: Arc<Shell>,
    flight: Option<(ScanId, FlightId, Permit, Charge)>,
    span: Span,
}

pub enum Progress {
    Output(Batch),
    Reads(Vec<Read>),
    Continue,
    Idle(Version),
    NeedMemory { additional: usize },
    Done,
}

impl Scan {
    pub fn open(plan: Arc<Plan>, query: Query, config: Config) -> Result<Self>;
    pub fn load<T>(cell: &Cell<T>, config: Config) -> Self;
    pub fn worker(&self) -> Worker;
    pub fn cancel(&self, error: Error);
}
impl Worker {
    pub fn step(&mut self, clock: impl Fn() -> u64, max_reads: usize)
        -> Result<Progress>;
    pub fn step_head(&mut self, clock: impl Fn() -> u64, max_reads: usize)
        -> Result<Progress>;
    pub fn wait(&self, version: Version);
}
impl Read {
    pub fn span(&self) -> Span;
    pub fn complete(self, now_ns: u64, result: Result<ByteBuffer>);
}
```

`Config` selects budget and device independently within the domain. Keep `Wanted::{All,First,Candidates}`, a synchronous lender, and host clock. Keep `Scan::value` for load. `Worker` holds no job between calls.

`step` takes the lock, obtains an action, unlocks, runs it and returns its report under the lock. The return may immediately issue reads, deliver output, or claim another ready action within the call's work allowance. Never retain a CPU claim across a host return.

`Read::complete` consumes the token. `Drop` submits abandonment if still armed. The shell holds the CPU turn guard independently of the job and closes the scan on unwinding. Clock reads, callbacks, formatting errors and destructors occur outside the guard. Keep the principle of `handle.rs:20–40`.

`Idle(v)` is produced while holding the lock. `wait(v)` takes that lock and waits in a loop while the version equals `v`. A change that can enable progress advances the version and broadcasts. An async host can use a shell-level broadcast primitive with atomic compare-and-register under the same guard, invoking wakers outside it. Nobody counts sleeping workers. A caller supplying zero transport capacity must also arrange to retry when its capacity changes.

### What goes away

| Fixed source | Delete |
|---|---|
| `reads.rs:26–108` | `Waiter`, `Event`, `RUNNING`, `READY`, subscription/drop countdowns, `Member`, weak membership, parallel `Flight::_slots`. |
| `reads.rs:110–187,215–315,443–483` | `Reads`, `Inner`, `Cells`, `Tally`, `Closed` as synchronized registries, their locks, pending/required/live/peak/reserved/gone/wasted/rate/latency/queued/flight atomics, stale regrouping and bounded promotion search. Keep the two ordered indexes. |
| `resolve.rs:26–154,180–245` | `Slot` monitor, `OnceLock` outcome, `Phase`, `insisted`, waiters, failures, flying count, weight/reserved/claimed/touched/held/listed/users atomics, resolver `Request` and its demand-changing destructor, `Holds` mutex, `Wave`. Keep the public typed `plan::Request`. |
| `resolve.rs:381–543,640–882,1028–1079` | `issued`, `deliver`, subscription sweep, `Until`, claim arbitration, recursive recounting and `is_aliased`. Keep input interpretation and suffix reconstruction. |
| `scan.rs:205–315,632–730,1078–1134` | `Shared`, its 13 atomic fields, opened-set mutex, `Parked`, `Starved`, `Claim`, wake draining, `settled_early`, `check_unissued`, global checked epoch and informed flag. Keep ordinary counters where measured. |
| `ledger.rs:22–37`; `condition.rs:73–84`; `evidence.rs:28–53` | Ledger and proof-cache locks, shared mutable recheck memo. Publish immutable snapshots and return observations. |
| D48 `lifetimes.md:30–61,99–117` | Do not introduce `Inbox`, `Ask`, fresh waiter generations, wake/failure lists, publication epochs or a dispatch drain. |

The fixed source totals **7,412 lines** by reading the file counts, excluding `src/tests/`. The four synchronization files plus the relevant portions of `scan.rs` occupy about 2,500 lines before counting collateral deletions. I would budget under 2,000 replacement lines including the shell, payload handling and resource accounting. This is a size gate, not an achieved saving. Count new crates too.

## 2. The transitions

**The invariant.** For each published input, derive two answers from the same graph.

* Failure obligation follows every live `Need` path from a row frame, including `Out`, ready and credit-blocked frames. An evidence or likely edge breaks that obligation.
* Dispatch authority follows a currently actionable, funded path from a resting frame whose applicable evidence and advice have been processed. A pin contributes neither. A shared run takes the strongest authorized urgency.

A parent waiting for a shared computation delegates authority to its prerequisites. A parent with newly actionable evidence suspends competing reads while that evidence is evaluated. Prerequisites of the evidence itself remain eligible. Independent consumers can still authorize the same bytes.

This distinction is indispensable. A single reference count cannot encode it.

**Opening.** Bind expressions to the root schema, validate advice, projection and query mode outside the lock. Install one frontier frame, or one `Load` frame. `First(0)` ends immediately. A directory's address extent stays distinct from its eventual row count. Preserve `condition.rs:104–124,145–155` and `plan.rs:405–460`.

**Exploring.** Give the worker a bounded region, credit and policy snapshot. It advances the existing cursor, enters declarations before consulting evidence, applies resident facts and builds only needed children. It can return a prefix of batches, a blocked child and untouched siblings together. Advance the parent by its original extent even when refinement shrinks it.

**Publishing.** Validate the turn, install all replacement frames and their scopes, bind every input against current results, remove superseded relationships and update indexes in one transition. A child never has an issuable read before it has an identity. A superseded turn can only retire its payload. A failure during an existing obligation wins over the returning report.

Do not split across a published hard dependency whose position cannot be attributed to either successor. Finish that stage first. Newly discovered dependencies are committed at publication. This gives a definite answer to the child-before-insertion case in `reviews/codex-lifetimes2.md:21`.

**Descending and `More`.** The worker prepares the direct immutable declarations of missing producers. The owner interns distinct producers, connects them and releases ready ones. A parser returns `More` through `Replace`, preserving all earlier positions, successes and active flights. Match likely inputs by identity, reject a non-growing declaration and reject a dependency cycle. Even a resident `More` goes through this transition. Batch independent producer openings into one action.

**Private runs.** A worker groups consecutive missing positions of the same revision, batch, column and urgency. Leaves hold local run ordinals and offsets. A worker sorts and rebuilds extents after every elimination, including a codec declining a likely operand. The owner transfers the old queued reservation to the replacement extents, admitting any increase first. An issued extent stays immutable. Surviving positions reuse its slices.

**Shared cells.** Intern by retained cell allocation. `Here → Out → Finished` allows one opener. Every declaration, live consumer and outstanding flight keeps the identity discoverable. Store successful results through the declaring scope. Keep otherwise reusable successes on an evictable list while affordable. Releasing the last demand withdraws unissued children immediately, even if another child is flying.

**A crossing leaf.** Before publishing either side of a cut, move its recipe and results to one shared frame. Both sides receive the same ID, original coordinates and their own relative masks. A further cut reuses it. Split `Known`, walks and decoded coverage at one physical boundary on the worker. Preserve the coordinate rules in `explore.rs:433–449,625–707` and `batch.rs:358–393`.

**Evidence.** An available evidence result makes its consumer runnable immediately, regardless of outstanding sources. A newly runnable evidence parser takes precedence over optional issue. Apply compatible tables together, revisit values after stronger null facts, and rerun the joint walk until no additional exclusion or proof is found. Save each table once. Failed proofs contribute no facts.

A normal data stage requires all its input positions. Four successive deliveries cause one execution. Evidence uses the first actionable result. An arrival while the body is out remains in the owner. On return, bind against current results and redirect the frame to the new evidence before permitting its surviving reads. If the frame has already finished independently, discard irrelevant evidence.

**Issue.** Under the guard, choose an eligible seed and eligible neighbours, fund gaps, acquire device capacity and move them to `Flying`. Respect `max_reads`. No tentative physical queue outside the scan. The issue point is this transfer. Physical I/O can start later, even after cancellation.

Evidence that wins the lock can shorten or eliminate queued work. Evidence that loses can remove the last consumer of a flight. Retain the flight, charge and identity until settlement, and never wait for it solely because it exists.

**Dynamic advice.** Preserve the current host's dynamic expressions by sampling them outside the lock. Compile immutable generation snapshots. Only `Candidates` accepts advice. Give advice evaluation access to successfully opened or decoded inputs, with no method for binding, opening or requesting `More`. A separately priced optional evidence read remains legal after a bound exists, as D36 allows (`BOARD.md:59`).

Apply exclusions across all packed groups and candidate gaps. Before issue, recheck stale demand off-lock, then commit surviving reads in that same `step`. Use one advice snapshot for that dispatch decision. A tightening concurrent with the decision takes effect on the next one. Requiring the newest possible bound at physical issue can starve a scan under continuous tightening. Required evidence arrivals still invalidate competing issue at commit.

**Successful read.** Verify the whole response length and revision before publication. Install one charged backing and give each run a view. Update the device's aggregate transfer sample. Resolve the affected ports once. No per-page slicing or parsing under the lock.

**Failed read or parser.** Store `Err` in the result position. Follow reverse edges through required recipe inputs to affected row frames in the same transition. At an optional edge, record that the offer failed and consume it once. Never require the other inputs to finish first.

For example, T needs K and stalled Z. Another consumer opens K as evidence and returns `More(C)`. The graph now contains `T → K → C`. Failure of C fails T immediately even if T is out with a worker. A later T which first asks after an exclusively optional failure gets a fresh attempt for C, retaining successful and flying siblings. This resolves the ambiguity in `rounds/waitmodel.md:35–38`.

A failed physical read with one indivisible error fails its currently required members. Where a host needs independent failure attribution for optional neighbours, keep those requests separate. A transport error cannot identify which subrange caused it.

**Order and limit.** Ordered delivery removes only the first live interval. Unordered delivery takes any finished success. Allocate sequence numbers and debit remaining rows once under the lock. For a clipped final array, reserve that delivery, slice outside the lock and commit before publishing success.

Without a limit, any required failure immediately closes the scan, regardless of ordering. Under `First`, retain a later error at its position until it matters or enough certain rows eliminate it. Count certainty only after visibility and required conditions. Preserve the ordered and unordered trimming rules in `scan.rs:980–1031`. Tag errors discovered after a successful prefix with their own position.

**Memory refusal.** Reserve actual stage bytes, including shared metadata once, before making reads eligible. A worker spends only its owned grant. On refusal return the body, accumulated `More` and unmet size, relinquishing the opening turn. Return unused credit. Suppress optional work first. A memory shortage alone returns `NeedMemory`, never `Idle`.

Bound admitted row work separately from bytes. Start with `2W` ahead plus a current head and bounded continuations. Count parked, ready, checked-out and finished work including zero-column output. Reserve room for replacements when granting an exploration. Keep the resident-sibling case in `tests/pruning.rs:460–487` runnable even with one worker.

**End, drop and panic.** Detach the scan's graph and indexes in the terminal transition. Broadcast once and retire its payloads outside. Late reports cannot publish. Late reads return device permits and storage credit without invoking the ended scan's callback. Keep a sticky error for every worker. Explicit host export failure can supersede successful exhaustion as in `tests/host.rs:221–235`. Dropping a worker does nothing to execution lifetime. Dropping `Scan` cancels it.

**D44.** A domain can contain many budgets and devices. Allocation, permit acquisition and issue are one decision. No scan holds a permit awaiting credit. Measurements of overlapping physical deliveries belong to the device. Selectivity, traversal and ordering belong to each scan. No shared flight, schema or cancellation state.

`step_head` permits debt for one call on indispensable dependencies of the selected missing head, including nested `More` and retries. No speculative bytes, widened gaps or extra batches on debt. No automatic exemption per scan.

The merge example has only 2,048 of 3,072 bytes available for a 2,192-byte read. Return `NeedMemory { additional: 144 }`. The host chooses progress, spill or failure. Three retained heads plus the last read still cost 5,264 bytes (`rounds/merge.md:69–89`).

**D47.** A column part can be `Private(Leaf)`, `Shared(Id)` or `Deferred(Walk)`. Stop before committing a coarse fallback or opening an unnecessary child. Resume the same descent over the surviving rows for another filter, output or visibility. Resolve deletes before fallible evaluation and output, including empty projection.

For unresolved cuts, intern crossing children by occurrence and ordinal. The first interested side builds the child outside the lock. Publish one refinement decision for every overlapping walk, including the suffix. Initially decline uncertain splits where this cannot be guaranteed. Keep boundary entries proportional to live cuts and depth. Monotone list offsets permit two boundary handles per pending field. Arbitrary views lack that bound (`BOARD.md:62`, `reviews/codex-late.md:29–38`).

Use D47's two observed means for survival and physical coverage. Buy an early piece of `x` bytes when `p × r_single × L/2 > (1−p) × x`, subject to capacity and credit. The half-trip model reports 1.119 times oracle elapsed and 6.85 times needed bytes at p95 (`rounds/price.md:19–31`).

## 3. Cost and the ready index

### What crosses the lock

Assume four four-byte columns, one revision per column, sufficient capacity, no gaps, one batch per exploration return. Count a claim, a return with issue, individual physical completions, a decode claim and a return with output. The return and issue share a critical section.

| Batch | Private leaves | Run descriptors | Shared references | Flights | Lock entries per batch | Entries for 16 / 64 simultaneous batches |
|---|---:|---:|---:|---:|---:|---:|
| 32K rows, 1K pages, resident | 128 | 0 | 0 | 0 | 2–3 | 32–48 / 128–192 |
| 16K rows, 1K pages, remote | 64 | 4 | 0 | 4 | 8 | 128 / 512 |
| 120K rows, one natural page per column | 4 | 4 | 0 | 4 | 8 | 128 / 512 |
| Either remote case, four warm dictionaries | same | 4 | 4 | 4 | 8 | 128 / 512 |
| Four cold dictionaries, joined with their data | same | 8 | 4 | 4 | 10 | 160 / 640 |
| Four cold dictionaries, separate reads | same | 8 | 4 | 8 | 14 | 224 / 896 |

These are proposed scheduling counts, excluding idle polls and independent last-alias refunds. A resident walk can immediately decode its locally complete batch. Cold dictionaries assume one vector of four openings. If opened separately, add six sections. A dictionary shared by eight batches amortizes its cold work across eight.

Each additional dependent `More` wave costs one report and one new claim plus `F` physical completions, **`2 + F`**. Resident `More` costs two. A shared producer with its own parse adds another pair unless included with other ready producers. A separate dispatch call adds one per issued vector. Four completed data reads create zero intermediate `Continue` executions.

The run count is grounded in `rounds/runs.md:89–104`, which registered 4,104 runs for 65,536 leaves. The experiment also reduced local plus remote batch frees to 0.040 per lent leaf and 0.204 per remote leaf. Retain that advantage.

The real 120K case has different geometry. `rounds/tail16.md:51–62` records a filter, one 2.75 MB projection read, three dictionary opens and a 21.43 ms URL decode. With one filter flight, two stages and one batched dictionary opening, my estimate is ten sections. The long tail remains a decode problem. Keep D43's decision against forced cuts.

**Counterexample to the count.** Sixty-four private pages with 64 unrelated byte islands or distinct shared dictionaries still mean up to 64 runs or producers. Thirty-two 1K groups can have 32 unrelated evidence scopes. The representation eliminates private-page traffic when physical runs exist. It cannot manufacture locality or eliminate independently shared work.

### Expected hold time

Historical evidence, not timings of this proposal:

* `BOARD.md:228–230,605–621` records 3–4 µs per contended leaf, and 336 ms of registry wait in a 364 ms case. Handoff dominates some workloads.
* `rounds/groups.md:25–38` gives 47.74 ms summed hold across locks for 1,027 remote small-page batches at 16 workers, about **46.5 µs/batch**. The resident case is about 9.2 µs/batch.
* `BOARD.md:642–653` still finds scaling trouble with one registration, one issue, four completions and four to five scan sections.

My optimistic estimate for a warm four-run implementation is 0.3–0.6 µs for a simple claim or return, 1.5–3 µs for publication plus issue and 0.25–0.5 µs per completion. That totals **3.4–6.8 µs of serialized service per remote batch**, before handoff, refunds or fanout. Resident work should cost roughly 0.6–1.8 µs. Treat these as targets to falsify.

At the reported 114 µs of single-worker CPU per small-page batch (`rounds/roles.md:166–173`), the saturation thresholds are **7.1 µs at 16 workers and 1.8 µs at 64**. At 4 µs the lock alone caps throughput at 250,000 batches/s. I would expect reasonable results at 16, substantial contention at 64. A shared domain compounds this across scans.

A final backing release through the domain lock can add four more entries per four-flight batch and many more for escaping independent allocations. Measure these separately. If they dominate, isolate one atomic refund counter per budget in the shell, consumed by the owner at admission. Memory refusal already has an explicit host response. No scan decision or notification protocol needs to move into that counter.

### Work permitted inside a transition

Under the lock, move IDs and handles, compare generations, update direct graph edges, grant bytes, splice row intervals, group bounded eligible runs, commit flights, merge scalar observations and select actions.

Outside it, run **all** format functions, lender calls, dynamic expressions, row-set operations, proof evaluation, interval splitting of actual knowledge, private grouping, large sorts, allocating or copying buffers, slicing arrays, clocks, notifications and destruction of retired values. A large cancellation swaps out the entire arena.

An arrival affects its direct consumers. Each altered input position updates the missing-position set. A transition from nonempty to empty readies a data recipe. An applicable evidence result readies its consumer regardless of the rest. Propagate changed urgency, eligibility and failures iteratively through affected producers, deduplicating visits to diamonds. Remove old index keys before inserting new ones in both directions.

A completed dictionary with 128 users costs at least 128 affected relationships. Do not obscure that cost with an average. Bound it through admission. If that remains too expensive, process large fanout in bounded owner actions, withholding issue for the affected dependency component until propagation finishes.

**One independent check.** In simulator and debug builds, reconstruct the graph from live forward inputs after every event, ignoring all indexes. Derive obligations, eligible urgency, ready actions, missing positions, queued extents, row coverage, flight ownership and the byte ledger. Compare every indexed entry and sum. Assert that a live scan with no runnable action has a named external cause, an outstanding job, a capacity restriction or an explicit refusal. Check receipts against an independent backing-allocation audit too.

This catches an omitted index update. It cannot catch a worker returning the wrong candidate rows. Keep the differential row oracle.

## 4. The defect ledger

**I** means the proposed representation or ownership rule excludes the failure sequence. **C** means one designated check must reject it. **S** means still possible. The classifications apply to the proposed design. Several examples are already fixed in `base3`.

The numbered families are H `reviews/codex-hostapi.md:9–166`, P `codex-hostapi2.md:9–135`, E `codex-evidence.md:11–134`, R `codex-runs.md:9–117`, L `codex-lifetimes.md:7–35`, T `codex-handles.md:9–105`.

| Past defect | Disposition |
|---|---|
| L1 lock inversion | **I**. One owner lock, no registry or slot locks, no demand-changing destructors. |
| L2, L3, L5 counted dependencies, early completion, delayed wake at a reused position | **I**. No event subscriptions, countdowns or wake identities. Empty missing sets are runnable. Generational turns identify returns. |
| H3, P1, R1, E1, L4 required failure behind a stalled sibling, parser or `More` | **I**. Published requirement reaches the producer's final result. Failure traverses that relationship immediately. |
| P2, R2, L6 reranking loses a failure, ready or claimed task misses it, failure loses to dispatch | **I**. Failure and issue use the same owner. The worker cannot select another stage over a committed error. |
| H2 ordered failure suppressed, wrong LIMIT position | **C**. One terminal/position rule, exercised with two failures, split prefixes and both output orders. |
| R4, L7 optional failure poisoning promotion, stale attempt, lost flying sibling | **C**. One binding operation replaces failed positions over the entire accumulated recipe. It preserves successful and flying positions. |
| E6, E7, R7, L8 weak flight identity, issued sibling keeping queued work alive, reissue, stale promotion | **I** for identity and pin separation. **C** for derived urgency and queue membership, checked by reconstruction. |
| R6, R8 partial withdrawal, declined likely neighbour, charge missing on rebind | **C**. One replacement path rebuilds every surviving extent and transfers funded coverage. |
| H4, P4, P5, E8, L9 stale packed exclusion, publication before insertion, evidence beaten by optional issue | **I** for the publication race. **C** for applying the eligibility predicate to every seed and neighbour. |
| P3, R3, L10 advice starting required work | **I**. Advice receives successful values only. It cannot return a request. The optional evidence policy is a separate operation. |
| H5, P6, L12 shared metadata exhausting admission, two grants spending the same bytes, starved opener holding K | **I** for double-spending and stranded claims. **C** for the admission bound and head-dependency traversal. |
| H6, P7, E4, R5, L11 flight, loan, gap, cursor and retained storage omitted or counted twice | **I** for mediated backing owners and move-only reservations. **S** for opaque reader and Vortex allocations. |
| H7 closure racing registration | **I**. A terminal core accepts no new frames or flights. Preserve the fixed behavior at `scan.rs:1043–1052`. |
| H8, H9, H10 callbacks after close, destructor deadlocks, constructing dropped-read errors on success | **I** through detached retirement, passive settlement after close and consuming the token. |
| P8 quadratic stale regrouping, L13 private allocations | **I** for retrying stale queue heads through weak upgrades. **S** for allocation, fanout and handoff cost. Measure them. |
| E2, E3, E5 sibling evidence invalidation, stronger null facts, retaining historical prefixes | **C** for one fixed-point walk and a latest-only table set. **S** for an unsound proof algorithm. |
| H1 dynamic substitution descending into its replacement | **C**. Preserve the existing subtree-skip rule in `crates/scandal/src/compile/program/dynamic.rs:62–75`. |
| T4 populated trailing option, repeated `More`; T5 recursive dictionary deltas | **C**. Keep `plan/inputs.rs:134–143`, require progress, detect cycles, evaluate dependency graphs iteratively. **S** for indefinitely fresh declarations. |
| T6 dictionary backing overcount, T7 repeated footer suffix, T8 full-array mismatch | **C** for canonical backing identity, one retained-range lookup, and whole length/type validation before slicing. **S** where ownership is hidden. |
| T1–3 Arrow importers, damaged Lance indexes, eager dictionary expansion | **S**. Reader semantics and allocation policy remain independent of scheduling. |

The second critic adds no need for a waiter. Empty waits, duplicate asks, the zero epoch, an ineligible queue head, child publication, quadratic run polling and stranded opening rights are respectively removed by derived readiness, distinct ports, snapshot decisions, eligible-only indexes, atomic replacement, direct position updates and returning the body on refusal (`reviews/codex-lifetimes2.md:11–27`). Continuous tightening and opaque backing aliases remain genuine limits.

Other review families deserve explicit treatment.

| Family and source | Disposition |
|---|---|
| Lost raises, pending bytes without demand, stale eviction, panic, swallowed callbacks, terminal stuck checks. `reviews/concurrency.md:9–98`, `codex-visit-fixes.md:7–20` | **I** for split publication, counted wakes and stale listeners. **C** for reachability, eviction and guarded shell exit. A host that never drives remains **S**. |
| Wrong child at another depth, abandoned or blocked child built twice. `codex-visit.md:7–51` | **I** through occurrence identity and exclusive opening. **C** for publishing the shared decision before both sides become runnable. |
| Split resurrects deleted rows, speculative child fails despite pruning, clock and stale feedback errors. `codex-explore.md:11–125` | **C** for one physical cut, lazy construction and positive-duration, generation-matched samples. **S** for poor gap pricing and excessive retention. |
| Colliding DuckDB, Vortex and Parquet keys, lost ancestor scopes, cycles and duplicate speculative values. `codex-keys.md:9–70`, `codex-identity-code.md:9–63` | **I** for handwritten derived keys and flight disappearance. **C** for cycle rejection and scope coverage. **S** for a format omitting a declaration or misidentifying a revision. |
| Failed evidence implies `NotNull`, dictionary codes treated as values, Unicode LIKE, truncated maxima, nullable structs and NaN. `codex-corefix.md:9–23`, `pruning.md:9–46`, `codex-hunt.md:9–41`, `codex-nested.md:9–57` | **C** for validating evidence before deriving any fact, ancestor validity and trustworthy upper bounds. **S** for a false semantic promise, including equal-typed codes and values. |
| Projection misses deletes, zero-width output, schema reordered, malformed child, directory gaps. `codex-directory.md:9–27`, `codex-host-api.md:247–256` | **I** if only a row-node constructor accepts deletes. **C** for root binding, edge extent/type and visibility before certainty. |
| Cycles, arithmetic boundaries, exponential diamonds, unlimited empty output and retained pruned pages. `codex-hunt.md:43–92` | **C** for checked geometry, graph visitation, admission and prefix cleanup. **S** for unbounded malicious formats. |
| Cross-scan completion, dormant partitions, consumed errors, runtime shutdown, unstarted partitions, fallible advice, UDF substitution. `codex-datafusion.md:9–74` | **I** for token ownership, broadcast and sticky results. **C** for execution lifetime and guards. **S** for incorrect expression lowering or a host leaking a token. |
| DuckDB overflow and validity, omitted importer behavior, corrupt offsets, decompression sizes, decimal statistics, Iceberg compatibility, false catalog fixtures. `codex-corrupt.md:9–56`, `readers.md:9–96`, `codex-directory.md:29–57` | **C** for visible checked lengths, ranges and types. **S** for reader-owned validation, allocations before returning to the engine, writer compatibility and bad oracles. |

## 5. What enforces it, and where the hypothesis fails

**Separate the dependency direction.** Put `Core` in a small `#![no_std]` crate using `alloc`, `#![forbid(unsafe_code)]`, concrete IDs and descriptors. No Vortex, format, host, clock or synchronization dependencies. Deny atomic, `Arc`, `Cell`, `RefCell`, `UnsafeCell` and synchronization imports there through repository lint checks. `no_std` alone still permits atomics.

Put the format interpreter and worker in a crate which cannot depend on the shell. Its entry point has the owned `Job` signature. It cannot reach `Scan`, `Read`, `Core` or a registry. Private constructors bind typed handles, check growth and produce reports. The shell alone owns the guarded arenas, refund mechanism and CPU turn guard.

Keep `Turn`, `Read`, `Charge`, `Permit` and the mutable body non-`Clone`. Use consuming methods. Make the internals of the indexes private to the transition module. A job cannot fabricate the authority to settle a flight. A scope pin has no operation that requests a read.

Three limits matter.

1. **Actual memory.** A `Paid<ByteBuffer>` wrapper alone is insufficient. Attach credit inside the backing owner before making slices, following `crates/scandal/src/budget/segment_budget/backing.rs:45–68,115–128`. Adopt unique buffers or copy opaque responses. Require a canonical owner for zero-copy lending. Use allocator-mediated credit for decoded storage, and charge a detached small slice before releasing its large backing. The present `Step<T>` weight and arbitrary `Any` cannot enforce a hard allocation bound (`reviews/codex-runs-design.md:148–158`). Unknown expansion needs an advance bound, allocator refusal, or explicit reported debt.
2. **Universal pruning benefit.** Two files can have identical observed prefixes. The next evidence read rejects everything in one and nothing in the other. Waiting costs a round trip in the second. Speculating costs payload bytes in the first. No scheduler can guarantee both minima. Guarantee immediate use of available evidence, withdrawal before issue, no advisory dependency on output, and measure the remaining tradeoff.
3. **Universal progress and scale.** Rust ownership is affine. A host can forget a read, withhold capacity, fail to poll or retain every exported allocation. An arbitrary codec can loop. A single contended domain can saturate. If unrelated scans interfere materially, preserve the per-scan owner and move only budget/device permit acquisition into a resource broker with a strict scan-to-resource lock order. No resource operation may inspect or mutate a scan. The graph and its errors still have one owner.

## 6. Build order and the cheapest disproof

**First build a scheduling replay, without a reader port.** Use the existing scaling geometry from `../tests/scaling.rs:26–75,163–194` and preconstruct reports for four runs, 64 private pages, four dictionary references and a split. Exercise real arena moves, both indexes, the mutex, four individual completions and real charge refunds. Compare one, 16 and 64 workers against the same transition loop with one caller. Include resident runs, immediate transport, one dictionary serving `2W` consumers, and independent scans sharing a domain.

Record productive and idle acquisitions, hold, wait, handoff, p99 fanout, allocations, CPU, throughput and physical work. Add 50 and 114 µs of independent worker work. No simulated disk latency is needed for this first test.

**Stop** if service already consumes the 16-worker allowance, if registration scales with private leaf count at constant run count, or if the 64-worker handoff loses against the existing run implementation. Try vector completion and combining adjacent return/claim transitions before changing ownership. If those fail, a single mutex is refuted for that workload.

Then build in this order.

1. **Serial graph and oracle.** Replay every interleaving from `rounds/waitmodel.md:20–38`, including its mutations, as ordered events. Add all eight failures from `rounds/runstests.md:7–21`, plus child publication, LIMIT and refusal. Assert the independent graph reconstruction after every event.
2. **Shell and storage together.** Move-only reads, closing, panic, grants, permits, charged backings and level-triggered sleep. Loom only the shell boundary. Include late settlement, last-alias release, cancellation and the D44 merge.
3. **Private interpretation.** Reuse the inline page and run layout from `rounds/runs.md:19–23`. Port the fixed typed inputs and incremental evidence. Replace `reads.rs` and `resolve.rs` together. Avoid an intermediate engine with two owners.
4. **Traversal and shared computation.** Preserve `plan.rs`, `plan/inputs.rs`, `known.rs`, `fields.rs`, the geometry and descent in `explore.rs:100–308,433–826`, proof composition in `evidence.rs:225–376`, and evaluation/decoding in `batch.rs:220–393`. Extract pure functions taking snapshots and returning observations. Keep `policy.rs` and the arithmetic of `ledger.rs`. Remove their synchronized access paths.
5. **Resumable columns.** Add deferred walks first without uncertain cuts, then occurrence-local crossings, then D47 pricing. Gate on `tests/pruning.rs:199–235`, the Lance lookup, Q6 and object-store traces. Compare bytes, requests, dependent waits and wall time together.
6. **Independent audit and size gate.** Reuse the backing and overlap audit in `rounds/runstests.md:27–44`. The charge experiment still lost 57 required failures and overlapped 119 flights in 1,000 seeds despite zero accounting discrepancies (`rounds/lifetimes.md:71–80`). Require both audits, reader differentials, simulator fault injection and the production line-count reduction.

My recommendation is to commit to **one owner of published dependencies** immediately. Leave the single mutex across shared resources and exact accounting through arbitrary format values contingent on the first measurements and the storage contract. Those are the two assumptions most likely to fail independently of the dependency design.