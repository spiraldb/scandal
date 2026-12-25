# Queues, adaptive workers and keyed work

**Build three queues per independent part of a scan. Keep the part's dependency table as the authority. Give workers a home part, a preferred role and a measured reason to change either. Share admission across parts.**

Keep the most valuable result of `sn-core` — a job publishes everything it needs in one transition. Remove the scan-wide serialization, the fixed window, the fixed packet duration and the fixed order of choice. Make the format's declaration of a value its key.

The first experiment is whether the bank and the part tables can sustain the required rate. Run it before porting a reader.

## What I verified by reading

Paths below use `D` for `docs/next`, `S` for `crates/scandal-next/src`, and `C` for `/mnt/nvme/sn/core/crates/scandal-next-core`. Reader paths are relative to `crates`. Measurements are from the documents. I did no builds, tests or edits.

- D54 explicitly supersedes the decisions against roles, adaptive queues and format keys. The latest owner retained 31–35% of direct dictionary throughput at 32 workers. Its measured work inside the lock exceeded its stop rule by 3.7–22 times (`D/BOARD.md:941–947`).
- The earlier roles experiment issued **zero reads**. Adjacency alone saved 16% on 1K pages and 34% on dictionaries at 32 workers. Compulsory handover lost 12–19% on most shapes (`D/rounds/roles.md:42–46,141–154`).
- The present engine prices all remaining fields together. Exploration can block on the structure of an output column before the filter runs. These decisions precede the scheduling decision that could save the work (`S/batch.rs:85–109`, `S/explore.rs:485–526,782–808`).
- The core already derives readiness and urgency. Its owner chooses reads before work, and its configuration defaults to eight jobs ahead, 1 ms packets and eight retained values (`C/src/answers.rs:22–39,107–143`, `C/src/owner.rs:62–95`, `C/src/work.rs:229–254`).
- One earlier experiment with eight independent parts and packets retained 90.6/95.0/102.0/88.7/31.6/85.8% on Large/Small/Wide/Dict/Files/More at 32 workers. It concatenated results afterwards and omitted shared streaming pressure (`D/rounds/onelock.md:25–26,33–53`).

Everything below is my design or a deduction from those results. The numbers in the contention section are projections.

## Four changes to the brief

**1. A key cannot be the place a job sleeps.** Require K and Z. K's bytes arrive, its parser asks for another input, and that input fails. Z never returns. A job parked on Z misses the failure. Reversing the choice loses the symmetric case. A dictionary, null proof and exclusion can also make a fourth outstanding proof irrelevant. Keep every dependency visible, including while the job runs (`C/tests/scenarios/hardest.rs:3–38,187–215`).

**2. A scope cannot expire by counting finished rows.** A filter page can die while all its rows remain candidates. An exported array can keep a dictionary alive after every row has left. A scope describes possible future use. Actual references determine storage lifetime (`D/reviews/primitives-critique.md:30–35`).

**3. An output queue needs no worker role.** Finishing a job publishes its result. A host asking for output takes the deliverable prefix. Creating another supplier, queue target and handover adds latency to every resident scan.

**4. A full queue can be a mistake.** Suppose the only outstanding read is a dictionary. In one file it excludes the whole chunk. In another it excludes nothing. The two histories are identical until it arrives. Reading the body now wastes bytes in the first and waiting costs a trip in the second. No policy eliminates both costs. Keep avoidable dependencies out, price the remaining choice, and measure both losses.

## Ownership

A part is a contiguous range of root rows with its own table. One shell mutex protects its transitions. Any worker can take work from it. A worker runs the format, evidence and array code outside the mutex. Several workers can run disjoint regions of one part concurrently.

Split ownership at an already exposed boundary where the two sides cannot name the same unfinished value or overlapping future bytes. Distinct files qualify. Independent row groups qualify when their exposed physical ranges and dependencies establish that fact. A format may declare enclosing spans for descendants, checked on refinement and `More`. Unknown coverage keeps the common owner. Never fetch metadata to make this split possible.

Share already made immutable ancestors across the cut. Keep a crossing dictionary or unresolved common refinement in one part until it is made or abandoned. A **row cut** inside that part remains possible throughout. This changes the proposed duplication of unfinished values at part boundaries (`D/one-owner.md:176–182`).

The cost is explicit. A file with an inseparable dependency graph gets one table. Nearby reads in different parts lose opportunities to join. Prefer contiguous groups of independent children to one part per child. Measure the single-file case separately. A design that scales only across files fails the intended workload.

## Types

Sketch, with storage containers and the existing format types abbreviated. The core remains `no_std` with `alloc`. Only the shell knows locks, notifications and clocks.

```rust
// Format interface
struct Scope { occurrence: Occurrence }
struct Cell<T> { id: Definition, recipe: Arc<Recipe<T>> }
struct Span { object: Revision, range: Range<u64> }
enum Step<T> { Ready(T, Weight), More(Inputs) }
impl Scope {
    fn define<I: Requests, T>(&self, name: Local, inputs: I,
        parse: impl Parse<I, T>) -> Result<Cell<T>>;
    fn children(&self, count: usize, build: impl BuildChild) -> Children;
}

// Core. All ids include their generation.
enum Key { Bytes(Span), Value(Definition) }
enum Kind { Must, News, Spec }
struct Want { key: Key, kind: Kind }
enum Source { Bytes(Slices), Value(JobId) }
struct Bound { source: Source, kind: Kind }
enum Role { Explore, Batch, Make(Definition) }
enum At<J, V, E> {
    Here(J), Out(Generation), Made(Result<V, E>),
    Finished(Result<(V, u64), E>),
}
struct Entry<J, V, E> {
    role: Role, rows: Range<u64>, at: At<J, V, E>,
    wants: Vec<Bound>, judged: Option<AdviceVersion>,
    room: usize, cost_ns: u64,
}
enum Bytes<V, E> { Queued, Flying(FlightId), Here(Result<V, E>) }
struct Extent<V, E> { span: Span, bytes: Bytes<V, E> }
struct Flight { span: Span, joined: bool, members: Vec<ExtentId> }
struct Table<J, V, E> {
    jobs: Slab<Entry<J, V, E>>, makers: Map<Definition, JobId>,
    ranges: IntervalMap<Revision, Extent<V, E>>, flights: Slab<Flight>,
    users: ReverseIndex, order: OrderedPositions,
    interest: Queue<JobId>, dispatch: Queue<ExtentId>, work: Queue<JobId>,
}
struct Bank {
    memory: Budget, slots: Budget, link: Estimator,
    scans: Slab<Front>,
}
struct Front { parts: OrderedParts, sequence: u64, left: Option<u64>, end: End }
struct Worker { home: PartId, last: RoleChoice, next_row: u64, rates: Rates }
enum RoleChoice { Interest, Dispatch, Work }
struct Outing<J> { part: PartId, job: JobId, generation: Generation, job_data: J }
struct Read { part: PartId, flight: FlightId, span: Span, charge: Charge }
enum Progress { Output(Batches), Reads(Vec<Read>), Continue,
                Idle, NeedMemory(usize), Done(Result<(), Error>) }
```

`Outing`, `Read` and `Charge` are private, consuming capabilities. No `Clone` or `Copy`. Drop of an outstanding read reports failure. A delayed transport callback with an obsolete generation cannot complete its successor. The current core exposes copyable issues and cloneable tasks (`C/src/work.rs:115–135`).

## One transition per change of ownership

A job returns its complete replacement filing, including children cut on the way. Install it, bind its wants, withdraw superseded edges and update affected indexes in one part transition. Only the table can do this. No public intermediate operation creates an untied run or removes a flight before landing it.

- **Ready** means any `News` has settled, all of a nonempty set of `Must` have succeeded, or neither kind exists. A failed required path has already failed the job.
- **Issuable** means a path from a filed, unready row job still demands these bytes. A ready or outstanding job retains its dependencies and their failure obligations. Its old filing cannot authorize another read.
- **Urgency** follows the most urgent current path. A head waiting exclusively for news is blocked. Its news precedes later required work. Keep distinct edges when one key supplies both `News` and `Must` (`C/tests/scenarios/failure.rs:238–257`).
- **Indexes** can be reconstructed. Keep reverse edges for finding affected jobs. Bind sorted runs in one pass, visit each affected maker once per transition, stop propagation when its answer is unchanged. Detect actual cycles iteratively. Delete the depth cutoff, which loses a valid chain of 17 makers (`D/reviews/codex-core.md:5–18,44–48`).

There is no missing-input count, wake event per input, or independent readiness flag. A worker owns the mutable payload. The table owns the obligations even while that payload is away.

## The three frontiers

| Frontier | What the worker takes | What it supplies |
|---|---|---|
| Interest | An unexplored region, a deferred descent or newly usable evidence | Current physical needs and runnable jobs |
| Dispatch | Eligible uncovered ranges and actual host permits | Reads the host can start immediately |
| Work | A ready maker, filter, delete or projection | Values, narrower regions, further needs and output |

Run through resident work while it is local and useful. A new proof is useful immediately. A worker hands back a remainder when another worker could use it, when its supplier is short, or when it blocks. Stop at natural boundaries. Forced cuts already cost 14–28% on unpaged strings (`D/BOARD.md:66–67`).

Each worker's local queue is the set of indexes in its home part. The preference for a role and an adjacent position lives on its handle. A worker that stops polling owns no queued jobs. Stealing means taking from another part through its ordinary transition.

## The rule of choice

Use an input region as the accounting unit. Include regions that produce zero rows. Measure separately for materially different stages and layouts. A region can contain many files or page runs. Normalize the observations to the same input population.

The shell supplies elapsed busy seconds per region for interest, dispatch and work, `e,d,w`. It supplies the concurrently available worker count `N`. Count physical requests `q` and physical bytes `x` per region after joining, including wasted reads. The device supplies available concurrency `S`, aggregate bandwidth `B`, single-request bandwidth `r` and base delay `L`.

For request size `s`, let `t = L + s/r`. Replace this estimate with observed lightly queued service by size as observations accumulate.

```text
v = min(N / (e+d+w), B/x, S / (q E[t]), downstream demand)
request rate = v q                  byte rate = v x
desired flights = v q E[t]          desired bytes flying = v q E[s t]
busy workers by role ≈ v (e,d,w)
```

Omit zero denominators. Estimate rates during busy periods. Wall throughput while starved would teach the controller to preserve starvation. The role counts are predictions, never reservations. An asynchronous host can sustain hundreds of flights with less than one worker's worth of dispatch CPU.

[Little's law](https://fisherp.scripts.mit.edu/wordpress/wp-content/uploads/2015/11/ContentServer.pdf#page=2) supplies the steady-state means. Byte residence time is size weighted. `queue length / drain rate` estimates cover only for a comparable population at a continuing rate. It cannot predict the next arrival, a dependency chain or a tail.

For example, the simulated store has 2 GB/s, 30 ms ordinary delay and 128 request slots. Its nominal bandwidth-delay product is 60 MB. With 4 KB requests those slots deliver at most about 17 MB/s before transfer overhead. A controller trying to fill 60 MB by exploring further can exhaust memory without increasing throughput (`D/rounds/objstore.md:11–15,128–138`).

### A concrete first controller

Measure stock in seconds. `F` is actual flying requests and bytes. `Q` is eligible, distinct physical requests and bytes waiting to issue. `P` is the expected yield of already claimed exploration, removed on report. Count a shared range once. Keep unresolved speculation out of estimates of useful ready CPU.

`H` is remaining ready and running work in worker-seconds divided by `v w`. `g` is the recent mean interval between useful work becoming available while its supplier is busy. `a` is the mean time for an interest claim to publish useful needs. Both include measured scheduling overhead.

```text
short(Z) = min(E[t] - Z.requests/(v q), E[s t]/E[s] - Z.bytes/(v x))
score(dispatch) = short(F)       + g - H
score(interest) = short(F+Q+P)   + g - H + a
score(work)     = 0
```

The minimum stops ordinary filling at the first resource covered. Payments for an indivisible required request can cross a soft target. Physical slots and memory remain exact. An exhausted slot budget disables dispatch. A full useful work queue suppresses upstream production. Include already delivered inputs awaiting their other prerequisites in the estimate of pending supply, without calling them ready.

Choose the greatest feasible score. Keep the previous feasible role within the mean absolute error of the last refill predictions. Leave an upstream role when its deficit is gone. Break ties by proximity to output, then adjacency. Within the chosen queue favor the earliest blocking position and useful contiguous work.

For a resident file, omit dispatch and use `score(interest) = a + g - H - expected_work_of_claims/(v w)`. When a numerator or rate is unknown, start the earliest useful unit and learn from its return. A worker that can advance the head always has that option.

Measure `P` at claim time so 32 explorers do not all respond to the same shortage. Partition the device's target among active parts by recent consumption, lending unused capacity to parts with demand. Never give every part a whole device target.

Publish part stock after each transition and worker rates after each returned vector, on separate single-writer lines. Refresh the local estimate at each choice and aggregate other parts when changing home or crossing the band. A remote estimate may be a completed turn old. Discard its predicted contribution when it stops advancing for an estimated refill interval. Exact claims, permits, advice checks, failure and sleep never use that estimate.

Size a vector by the smaller of the time until the next predicted shortage and the ready work available per competing worker. Take at least one natural unit. Increase the amount exchanged when measured exchange time dominates and peers have supply. Never deliberately wait to fill a vector.

### Worker loop

```text
step(worker, permits, arrivals, listener):
    register listener before examining offers
    land arrivals grouped by part, returning slots
    repeat:
        if terminal: return terminal
        if deliverable on demand: return take_prefix()
        read local queue stocks and rates
        choose feasible role with hysteresis
        try home, then another part advertising that role
        if no claim:
            examine exact offers, including the head and bank refusals
            if no progress and only room is missing: return NeedMemory
            if no progress and an external event can help: return Idle
            if no live positions: return finish()
            if no progress is possible: return invariant_error()
            choose the feasible action that advances the earliest blocker
        if dispatch:
            select the blocking path and proposed neighbours
            if stale or newly informed: take its region for judgment
            else: commit current spans and credits, return owned reads
        else:
            move eligible adjacent jobs out, leaving their obligations
        outside locks:
            apply available proofs and resident deletes to closure
            run the chosen work, continuing locally while justified
            record elapsed busy time and actual yield
        under the part lock:
            validate outing, install reports and update indexes
            if this was a judgment: commit surviving eligible reads now
        outside locks:
            release storage, broadcast changed offers, publish samples
        if reads committed: return them
        if this turn exhausted its useful work: return Continue
```

No consumer waits for a stale policy prediction to become true. A failed optimistic choice falls back to an exact search. The shell registers before the last examination, retains the terminal answer and broadcasts changes after unlocking. A host may merge notifications or stop polling one handle (`D/DESIGN.md:124–132`).

### Behaviour at the edges

- **Start.** Use host link estimates. Expose the first independently useful region and issue its prerequisites immediately. Learn CPU demand from busy work. A 4,617-byte footer once suggested 0.29 MB/s on object storage. Retain the bandwidth prior until overlapping transfers identify it. Accept zero observed delay immediately (`D/rounds/link.md:40–53`).
- **End.** Remove targets whose suppliers are exhausted. Steal remaining runnable work. Retire empty parts. No extra cuts merely to occupy every worker.
- **Stalled device.** Freeze the service estimate until arrivals give information. Outstanding requests still occupy slots. Stop exploring once known demand covers the target. Process resident work, decline dispensable evidence and sleep when only the host can help.
- **Selective filter.** Estimate demand from the filter first. Carry the unfinished output walk through the cut. Resume the same descent over survivors. The stage-only experiment gained 2.1× on its selective object case (`D/rounds/dispatch.md:130–136`).
- **Tightening top k.** Recompute surviving pieces before committing each affected read, including neighbours and maker paths. Snapshot the bound for the judgment and commit survivors in that same caller's transition. A subsequent tightening governs the next choice. This permits continuous tightening without starvation (`C/tests/scenarios/demand.rs:143–168,196–209`).

## Which optional work to buy

A declaration or retained handle authorizes no read. First apply every usable proof, including a dictionary implication whose null condition has just become known. Recompute open rows per condition. Preserve deletes, nullable parents, written order for fallible conditions and the separate element domain (`D/DESIGN.md:60–70`).

When evidence can still save work, compare the cost of obtaining it with the physical work it can remove. Consider the coarse alternative and defer output-only refinement. An available proof or a ready parser that can withdraw a request runs before that request. Unrelated reads remain eligible.

Start with D47's two running means — the fraction of groups requiring the body, and the fraction of pages actually touched. For a guarded piece of `x` additional bytes and the appropriate probability `p`, buy early when `p r L/2 > (1-p)x`, provided there is an exposed dependency and a spare permit or an affordable join. Reprice after the mask. A fully hidden wait is worth zero.

This is a starting heuristic. The model's 95th-percentile byte ratio fell from 57.54 to 6.85 with almost unchanged geometric mean time, but the maximum was still 2,129×. The 31-byte dictionary followed by 905 adjacent bytes demonstrates the cost of always waiting (`D/rounds/price.md:23–31,142–157`, `D/rounds/objstore.md:117–126`).

Join adjacent eligible ranges at issue. Buy gaps cheapest first when pending requests would otherwise consume another wave and the saved wait exceeds the transfer cost. Never admit an unpriced speculative neighbour through a required seed. Host transport limits remain constraints.

## What carries over from Umbra

[The AnyBlob paper, §4 and Algorithm 1](https://www.vldb.org/pvldb/vol16/p2769-durner.pdf#page=8) measures processing per worker and retrieval across the system. It adjusts retrieval workers and prepared requests using their throughput ratio. Retrievers continue while the queue supplies work. Carry over that feedback and persistence. Here the host performs retrieval, metadata can itself require exploration, and evidence can cancel a column. Drop the all-columns barrier and the factor-of-two preparation rule.

[Morsel-driven parallelism, §3](https://db.in.tum.de/~leis/papers/morsels.pdf#page=5) contributes disjoint small ranges, local assignment, short decisions and stealing on exhaustion. Carry a region through every unblocked operation. Let physical boundaries and measured supply determine its size. Preserve a shared page opening across two selections. A fixed tuple count cannot price a ten-row file and a contiguous integer page.

## Keys and scopes as the reader writes them

`Scope` is the occurrence of a declaring plan node. The engine constructs its identity from a pinned binding, parent occurrence and checked structural edge, including field, validity and child ordinal. Every binding fixes the schema, options, codec context and object revisions. The format chooses local names, preferably enum variants.

`define` binds a name once. A second declaration is an error even with identical types and inputs. Reuse takes the returned typed handle. Lazy children have one registered constructor and receive their checked ordinal from the engine. Repeated visits share the declaration. No API accepts a second closure alongside a lookup key.

```rust
// Parquet, scope of (row group, column chunk)
let offsets = chunk.define(Offsets, offset_span, parse_offsets)?;
let zones = chunk.define(Zones, (&offsets, column_index), page_zones)?;
let dict = chunk.define(Dictionary, dict_span, parse_dictionary)?;
let whole = chunk.define(Whole, (body, &dict), open_chunk)?;
let pages = chunk.children(count, |page, i| {
    page.define(Data, (span(i), required_if_all_coded(&dict)), open_page)
        .likely_if_mixed(&dict)
});

// Vortex, scope of this occurrence of a zoned layout
let zones = layout.define(Zones, stats_child,
    move |stats| make_zones(stats, rows, zone_len, dtype, aggregates))?;
let values = dictionary_layout.define(Values, value_segments, decode_values)?;

// Lance, scope of (field, page)
let index = page.define(Index, buffer(0), parse_index)?;
let dict = page.define(Dictionary, buffer(2), decode_dictionary)?;
let whole = page.define(Whole, (buffer(1), &index, &dict), open_page)?;
let runs = page.children(count, |run, i| {
    run.define(Data, (subspan(buffer(1), i), &dict), open_run)
});
```

These are declaration sketches. Optional buffers remain optional, and the page constructors become available only when their indexes are known. Parquet mixed encoding can request the same dictionary through `More`. Whole and page zero have distinct identities.

The physical dependencies come from `scandal-next-parquet/src/{chunk.rs:151–166,272–286,pages.rs:26–65,stats.rs:138–151}`, `scandal-next-vortex/src/stats.rs:34–56` and `scandal-next-lance/src/mini_block.rs:174–214`.

The old keys collided even when their input bytes agreed. The Vortex example lost row four through differing zone lengths. The Parquet example lost row one through differing offset indexes. Packing a DuckDB pointer into an integer aliased two valid offsets (`D/reviews/codex-keys.md:9–35`). Checked structural identity eliminates all three constructions.

### Grain, lookup and release

| Work | Identity and storage |
|---|---|
| Physical read | Pinned object revision and interval. A part indexes disjoint coverage, including flights and retained gaps. |
| Metadata, evidence, refinement, dictionary, page opening | Declaring occurrence and local definition. One maker while needed. Private definitions use their position in a local vector. |
| Selective or joint decode | Ordered opened definitions, exact relative ranges, mask and decoding context. Keep coverage with the region. Reuse a covering array by selection. |
| Cheap private work | The same identity is implicit in the owning region and local position. Redo address arithmetic, mask intersections and inexpensive conversions. No shared lookup. |

For a million 1K-row pages, create descriptions lazily. The scheduling unit is a contiguous column run in a region. A four-column 16K batch normally publishes four runs, with 64 local page positions. Local access is an indexed load. Bind a sorted vector of runs with one interval search followed by a linear walk per contiguous sequence, `O(log n + overlaps)` per search. Promote only crossing or genuinely shared openings.

The historical shared lookup cost 1 µs alone and 3–4 µs under contention. The cheap test decoder took about 0.8 µs per page. A global lookup per page loses before decoding begins (`D/BOARD.md:232`, `D/rounds/roles.md:171–173`).

For `[0,100)` flying and `[60,140)` newly needed, bind `[60,100)` to the existing flight and issue `[100,140)` only. Preserve logical offsets. A codec needing contiguous bytes gets a charged assembly only when slices cannot serve it. A flight stays discoverable after every original requester leaves.

`Region` owns the walks and their scope handles. Its one physical partition transfers the handles and shares crossing definitions before either side becomes visible. Keep unfinished walks in batches instead of converting every walk to `()` (`ngates/sn-types:crates/scandal-next/src/region/mod.rs:23–34,132–149,190–224`).

Leaving the last possible walk releases the scope's retention. Actual consumers and flights retain their own references. Evict unpinned successful values earlier under pressure, including unparsed bytes. The recipe survives. Private dependencies default to their immediate consumer's scope. A handle escaping the declared ancestry is a binding error.

For two scans, share committed successes through a host-owned, budgeted table under the same immutable binding. Never wait for another independently driven scan's flight. Its host can stop polling. Every reread must enforce the revision (`D/reviews/primitives-critique.md:184–199`).

### How to catch a lie

The existing interpreter executes recipes, hints and `More`, checks bounds and evidence against decoded values, and compares coarse and refined rows and deletes. It cannot inspect arbitrary captures or establish selective decoding equivalence (`ngates/sn-audit:docs/next/rounds/audit.md:7–19,42–48`).

Add three differential executions of each generated plan — no reuse, maximum permitted reuse, and eviction at every legal cut. Reverse delivery, split through shared leaves, vary masks and compare against the independent reader. Record actual definition paths and fail any access after its declaring scope has closed. Plant the three historical collisions and premature scope closure. The audit must reject them.

A format can still deliberately return the wrong typed handle, capture unrelated data or misstate evidence. Rust cannot establish the semantics of an arbitrary parser. Those remain reader defects detectable by differential testing.

## Contention budget

Count **writes to shared synchronization lines**, expressed as ownership episodes per batch. This is a design budget, not measured cache misses. Give each part one padded control line, each worker its own published statistics line and the bank one serialized admission point. No scan-wide queue cursor or per-page atomic.

Assume `b` adjacent batches per exchange and `m` device waves. Per vector, taking and returning each CPU interval, issuing and landing each wave, and draining output cost `P = 4m+3` part visits. The bank pays two scratch transitions per CPU interval, issue, landing and backing release per wave, plus delivery and output release, `G = 5m+4`. Dict adds one maker take/return per eight batches to both totals.

Here `b=4` for ordinary shapes and 16 for Files, chosen to expose the arithmetic against the earlier experiments. They are **test points**, not scheduling constants. Assume grouped completion and release. Use the recorded raw rates at 32 and double them at 64, as the original projection did (`D/rounds/onelock.md:11–25,29–53,61`).

| Shape | Waves | Part visits/batch | Bank visits/batch | Part M visits/s 32 / 64 | Bank M visits/s 32 / 64 | Bank ns/visit at 64 for 15% |
|---|---:|---:|---:|---:|---:|---:|
| Large | 1 | 1.75 | 2.25 | .39 / .78 | .50 / 1.00 | 150 |
| Small | 1 | 1.75 | 2.25 | .28 / .56 | .36 / .72 | 209 |
| Wide | 1 | 1.75 | 2.25 | .09 / .18 | .11 / .23 | 664 |
| Dict | 1 | 2.00 | 2.50 | .45 / .89 | .56 / 1.11 | 135 |
| Files | 2 | .69 | .875 | 2.31 / 4.61 | 2.94 / 5.87 | **26** |
| More | 3 | 3.75 | 4.75 | .81 / 1.62 | 1.03 / 2.05 | 73 |

Part visits spread over active parts. With eight balanced parts, divide that column by eight for the busiest line. The bank column does not divide. A home worker also publishes one local statistics line per returned vector. Borrow immutable definitions inside a vector. Four separately shared dictionaries cost eight additional reference-count writes per consuming vector if cloned once each.

A read retaining its part by `Arc` adds two reference-count writes per physical request. Backings exported independently add independent release traffic. Count those separately in the experiment. The table above assumes the shell aggregates releases that are actually simultaneous. It cannot defer returning scarce credit to manufacture a better number.

With scalar device callbacks Files adds `2−2/16 = 1.875` bank and part visits per batch. Its projected bank rate at 64 rises to 18.46 million/s before separate backing releases. Fifteen percent occupancy then allows **8 ns** per visit. That is the strongest argument for vector admission and completion, and for keeping resident reads entirely local.

The prediction is that parts recover dictionary scaling. The vulnerable assumption is that enough independent work and sufficiently large exchanges exist. Files already refutes any claim that sharding alone suffices. Measure actual visits, line transfers, hold time, waiting and throughput together.

## Five rules at the edges

**Ordered output.** Keep the smallest live root position in each part. Only the first live part delivers its contiguous finished prefix. Allocate sequence numbers for the prefix in one bank transition. Rejected positions disappear. No tombstones.

**Limits.** Clip delivered rows at the bank. Begin ordered limits with one part and stop admitting positions once certain preceding output covers the remainder. Keep a later required error at its position. Unordered limits fail immediately on required failure. Advice belongs only to candidate scans.

**Memory.** Draw for the current stage, return unused grants on parking and charge each backing through its last export. Evict unused successes first. Report `NeedMemory` when room alone blocks progress. The host can authorize debt for the chosen head path. Decline optional proof instead of borrowing for it. Opaque Vortex allocations still prevent a hard heap guarantee (`D/reviews/codex-runs-design.md:148–158`).

**Failure.** Failure follows all current `Must` paths immediately, including outstanding jobs. Record the first applicable error at the bank before another issue can commit. A failed optional attempt leaves a fresh recipe available. A failed joined transport request retries required pieces alone. An isolated required failure stands.

**End.** Replace a splitting position atomically with its children. Retire a part when its last live position leaves. The last retirement ends the scan, even with irrelevant flights outstanding. Late returns release resources. Cancellation and first failure are sticky. No queue-length observation establishes termination.

## Which defect families remain possible

| Family | Structural protection and remaining risk |
|---|---|
| A, readiness | Filing and landing derive readiness under one owner. Registration precedes a final exact check. No counted wakes or promised worker. Broadcast still permits the empty-worker crowd in case 13 (`D/reviews/defects.md:18–34`). |
| C, failure | Failure follows the obligations retained during work. Retry replaces the entire failed attempt including `More`. Resident-only advice has no operation for requesting another input. Transport error isolation remains a real contract (`:59–79`). |
| D, demand | Only current filed paths authorize issue. Narrow every logical member before joining. Retaining a declaration, value or flight creates no demand. A bad prediction can still buy useless bytes before a proof arrives (`:81–107`). |
| K, wait model | No inbox, separate watcher, unpublished run or epoch sentinel. Distinct same-key edges survive. A refused maker relinquishes its outing. Index maintenance and stale generation checks can still be implemented incorrectly (`:304–324`). |
| L, ownership | The sole lock order is part then bank. No callback, destructor or second part under either. One flight has one physical charge. Judgment and surviving issue share a turn. A poor implementation can still starve a part or create quadratic propagation (`:326–342`). |

## What remains of `sn-core`

Keep the payload-independent core, generational storage, `Role`, `Kind`, whole filings, consuming report model, delayed ordered errors, effects and the bank's decide-and-take interface. Extend the bank with vector operations and real part retirement. Currently `deliver` is called with part zero (`C/src/settle.rs:78–90`, `C/src/bank.rs:135–199`).

Keep the entire scenario world, exhaustive orders, paired scans, generated plans and shrinking. Add part splits, independent completion vectors, arbitrary stale policy snapshots and stopped workers. Recompute every index independently from the primary facts after each transition. Check exact names, coverage, charges and root-row conservation. The current audit shares derivation functions with the implementation (`C/src/audit.rs:31–64,81–134`, `C/tests/scenarios/random.rs:196–221`).

Replace the owner selection loop and the per-job run table. Delete `Source::Nothing`, `Run.key`, `DEPTH`, `ahead`, fixed `packet`, fixed `keep`, `GAIN` and the minimum byte window. Delete the separate waiter, event, sweep, informed and starved protocols from the old engine.

**The concepts left are** region, scoped definition, job with wants, flight, part table, bank and worker. The three queues are views of that table. A vector is a way of calling a transition. A role is a worker's preference.

## What the two callers see

A format author writes a synchronous tree, typed definitions, evidence, legal cuts and codecs returning `Ready` or `More`. The author never sees a worker, queue, permit, cache, clock or query phase.

A host opens a pinned plan against a bank, drives workers with timestamps, arrivals and immediately available permits, and receives output, owned reads, `Continue`, `Idle`, `NeedMemory` or the terminal answer. It may lend resident bytes and complete several reads together. Its async adapter owns all futures and notifications.

## Cheapest refutation and build order

1. **Price the boundary first.** Extend `C/examples/lock/shape.rs:81–109,154–209` with prepartitioned independent ranges, actual vector bank operations and streaming ordered delivery. Keep the same private CPU work. Run Dict and Files first, immediate and separate device completion, scalar and grouped, at 1/32/64 workers. Include one inseparable part. Require identical bytes, ordered checksum and zero outstanding charges.
2. **Stop on the existing gate.** Below 85% of direct on Dict at 32, or above 0.3 µs of serialized work per job, reject the transition layout before porting. If Files saturates the bank, move ordinary admission into bounded part grants with immediate return under pressure. Measure that change independently.
3. **Prove the table.** Port the scenario world before the policy. Randomize every legal choice. Plant missing edges, duplicate completions, obsolete advice, early scope release and charged overlapping ranges. Require all to be caught. Model the shell's lock and sleep protocol separately.
4. **Test the controller in virtual time.** Replay the link, object-store, selective filter, tightening, resident and stalled-device cases. Compare adaptive roles against the same table with fixed roles and against the best fixed window. Measure elapsed time, empty-worker time, role changes, reads, useful and wasted bytes, peak charges and first output. Retain the 15% window comparison from `D/DESIGN.md:273–282`.
5. **Port one physical path at a time.** Parquet dictionary and mixed pages first, then Vortex zones and Lance refinement. Run the independent reader audit, followed by paired measurements of wall time and physical work. Remove the superseded path at each successful cutover.

**The architecture earns its complexity only if the same dependency facts make pruning immediate, sharing safe and scheduling cheap. The first measurement should decide whether distributing those facts across independent parts is enough.**