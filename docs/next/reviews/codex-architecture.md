**Keep D22, D23, D24 and D26. Amend D25.** The three frontiers are a good description of the engine. They need three observable stocks, but they do not need three independent schedulers. The most important changes are to defer output planning, reserve memory at dispatch, and make progress independent of the queueing policy.

I would keep `Cell`, `Leaf` and `Slot`, introduce keys, and postpone `Item` and `Noted`. There is a correctness issue with deletes to resolve before making refinement optional in more places.

I read the requested documents and source. I made no changes and ran no builds or tests. Measurements below are from the board. The controller and proposed fixes are my recommendations.

Source references are relative to `crates/scandal-next/src/`, studies to `crates/scandal-next/tests/`, and documents to `docs/next/`.

## 1. Scope and lifetime

**Verified.** Cells currently use allocation identity, forcing readers to preserve allocations. Every dictionary dependency of a lent leaf still enters the shared cell table. Vortex output can retain dictionary values after the batch finishes (`plan.rs:67–80,113`, `resolve.rs:145–157,509–523`, `crates/scandal-next-vortex/src/flat.rs:123–129`).

**Recommendation.** D22 works if scope answers one question alone. Who should retain this value for future users?

| Case | Owner |
|---|---|
| Page shared between batches | Cursor and batches using it |
| Dictionary or offset index | Chunk visit, its remainders and interested batches |
| DuckDB block with undiscovered users | Scan-wide keyed table with eviction |
| Delete file serving many files | Common ancestor, usually the scan root |
| Finished metadata reusable across scans | Host-owned, independently budgeted store |

Give every result an identity. Private slots already provide one. A decoded selection can use its batch, field and selection as its local identity. Neither needs a global lookup.

For shared values use a typed key containing immutable object revision, interpretation and location. Derived deletes need both file revisions. DuckDB plans also depend on the table selected (`crates/scandal-next-duckdb/src/table.rs:30–39`). Identical Rust types and input spans alone do not establish identical results.

Require revision-conditional reads. Share successful, detached results across scans. Keep flights, failures and waiters scan-local. Otherwise a stalled host can strand another scan (`reviews/primitives-critique.md:184–199`).

One correction to `primitives-design.md:86–94` is essential. A batch's possible future interest must be evictable. An active consumer pins the payload. Represent the former by a key or weak handle and the latter by an `Arc`. Charge the backing allocation until its last alias disappears, including exported arrays. Otherwise late refinement recreates eager memory reservation through strong references.

## 2. Queueing control

**Verified.** Today's controller uses one byte target, a minimum batch size, a gain of two, and a ready limit of twice the workers. Exploration precedes ready work when admitted. Dispatch drains up to the host's limit (`policy.rs:39–40,87–101`, `scan.rs:560–607`, `reads.rs:202–234`).

**Proposed.** Keep three stocks. Count shared inputs once. Never add these stocks together to calculate memory.

| Stock | Refilled by | Drained by | Target |
|---|---|---|---|
| I. Unissued, actionable required bytes | Exploration, filters and `More` | Dispatch or withdrawal | `r × E` |
| D. Physical bytes flying plus useful arrived, unopened bytes | Dispatch | Opening or discard | `r × L` |
| W. Estimated CPU nanoseconds of runnable continuations | Resident exploration, arrivals and completed prerequisites | Worker claims | `p × H` |

Dormant output interests occupy descriptor memory only. Exclude them from I. Count every flight in D until arrival, including cancelled reads and gaps. Lent bytes bypass I and D.

### Estimation

Use host timestamps and these estimates.

- `c` is useful input bytes per busy worker nanosecond. Start with today's prior. Exclude idle time and estimate resident work separately.
- `B` is aggregate delivered bytes per elapsed nanosecond over intervals with sustained demand. `r = min(B, workers × c)`. `p = min(workers, B/c)` estimates how many workers the link can feed. Use available workers for resident execution.
- `L` is lightly queued request latency, preferably measured to first byte. `E` is time to produce another issuable run, including unavoidable metadata dependencies. `H` is the interval between successive publications of runnable work while upstream is supplied.
- Estimate CPU cost from recent busy time per row and input byte by stage. Use one observed work quantum until there are enough samples.

Start from `Config.link`. Update rates once per estimated round trip using an exponentially weighted mean, initially giving new samples one eighth of the weight. Use recent upper-quartile refill times to absorb jitter. Ignore invalid intervals and avoid learning bandwidth from underloaded periods.

These are starting choices for measurement. The lifetime maximum currently cannot recover from slowdown, and simply expiring it after eight round trips improved some workloads while hurting others (`BOARD.md:180–183`, `reads.rs:385–407`).

### Worker choice

D25's important ambiguity is that running ready work **drains W**. A low W should favor actions that make work runnable.

```text
choose(actor):
    deliver any eligible output
    if the head is blocked only by admission:
        advance its next required dependency

    if memory is tight:
        prefer work that releases memory

    for stock in decreasing relative deficit, ties W, D, I:
        deficit = max(0, 1 - (stock + promised) / target)
        skip zero deficit
        find the nearest eligible producer of this stock
        if one exists and fits:
            claim it and record its expected yield
            return it

    run the nearest ready task, if any
    otherwise return Idle, Done or a stuck error
```

For W, favor the last missing prerequisite of a batch, a resident continuation, or work that releases other waiters. For D, issue the best required run. For I, advance a filter or explore. Skip infeasible actions. A CPU worker never issues I/O. `take_reads` applies the dispatch decision with actual host capacity. A combined worker returns to its pump promptly.

Record promises atomically with claims and replace them with actual yield on completion or parking. This prevents 64 workers seeing the same deficit. Recompute after each quantum. Round admission up by one indivisible unit, suppress changes smaller than that unit, and keep the previous target between estimator updates. Remove `GAIN` and the fixed ready count if this wins.

### Behavior

- **One worker.** Expose reads before long CPU work. Continue resident stages inline.
- **Eight workers.** Overlap exploration and decoding. On the object-store preset, the initial D target is 30 MB using today's consumption prior.
- **64 workers.** The same link still targets 30 MB. Additional workers help when CPU becomes limiting. They earn no individual I/O allowance. On the local preset the corresponding target is 300 KB (`scan.rs:52–56`, `policy.rs:25–27`).
- **Bursty storage.** Absorb jitter in refill estimates. Never increase the window merely because workers slept while the transport was saturated.
- **TopK.** Explore by best attainable bound, recheck before issue, and withdraw superseded interests. Stop when every remaining region is proven unable to improve the result, respecting ties. The current `Query` lacks an ordering objective (`scan.rs:28–34`). A dynamic predicate alone cannot express best-first order.
- **Memory pressure.** Reserve actual physical reads including gaps, decoded expansion and retained allocations. Admit later stages before new regions. Allow one head dependency chain to exceed the budget. Unknown expansion reported only after opening makes a strict memory guarantee impossible today (`plan.rs:30–34`).

Give every prerequisite the highest priority of its live consumers, including metadata. Recheck urgency when registering. A promotion can currently arrive before registration and disappear (`resolve.rs:369–371,433–437`, `reads.rs:372–381`). Speculation may consume only remaining capacity. Price its expected exposed wait once per dependent wave, and price bridging separately as a saved request.

## 3. Scaling to 64–128 workers

**Verified.** T10 measured up to 32 workers. Sharding improved large groups substantially, but 1K groups spent 689 of 776 ms idle. After other improvements the scan lock accounted for 43 of 60 ms in one experiment (`BOARD.md:583–597`). Higher worker counts are extrapolation.

I would make changes in this order.

| Likely limit | Simplest change | Measurement that justifies it |
|---|---|---|
| Serial struct exploration (`explore.rs:93–101`) | Split by rows, sharing crossing leaves | Idle worker time while one explorer is busy, on a struct-root fixture |
| `cells` mutex and cell refcounts (`resolve.rs:509–523`) | Resolve once per visit, pass handles down | Dictionary versus plain lending, lookups and wait per leaf |
| Registry maps and two ordered indexes (`reads.rs:63–88`) | Batch registrations and completions, then shard by object if necessary | Registry wait per batch, throughput, unchanged coalescing and bytes |
| Scan task map, ready sets and wake accounting (`scan.rs:174–193,764–795`) | Continue local work within `step`, publish sibling tasks together | Claim wait, wakeups per useful claim, CPU per batch |
| Ledger and shared atomics (`ledger.rs:13–23`, `reads.rs:114–140`) | Accumulate per-step deltas, merge once | Lock wait and scaling with filters enabled |

Only introduce scan-owned worker deques if ready work exists while workers idle or claim contention remains dominant. Steal several tasks at a time. Keep ordered delivery and urgent dependencies globally visible. No worker may own inaccessible work between calls.

Extend `scaling.rs:213–222` with 64 and 128 workers, dictionary columns, filters, struct roots and skew. Compare against direct decoding with identical cuts.

## 4. What I expect to break first

**Dispatch throttling can deadlock.** Give a batch two required reads on different objects, each equal to the target. Complete the first. Its unopened bytes fill D, while the batch waits for both (`batch.rs:111–116,217–223`). The second must issue. Test this with one worker and one transport slot before the experiment in `reviews/primitives-design.md:174–176`.

**Evidence waits too long.** `Visit::look` waits for all admitted offers (`evidence.rs:170–180`). Give it a fast proof excluding everything and a slow unrelated index. Apply independent completed proofs immediately and withdraw unnecessary work.

**The proposed experiment confounds two changes.** Independently vary exploration depth and dispatch throttling. Then measure reservation at dispatch and late refinement separately. Existing `sim/study.rs:97–119` already supplies wide-filter and refinement workloads. Compare elapsed time, stalls, physical bytes, rereads and peak memory on held-out seeds.

The simulator ignores read wakes and polls after every step and completion (`sim/driver.rs:210–220,303–338`). Its TopK study skips the result check (`sim/study.rs:238–247`). Add a wake-only host and compare final TopK against an exact oracle.

## 5. Make correctness structural

The highest-priority issue is **deletes hidden behind optional exploration**. The design permits deletes on any field (`DESIGN.md:60`). `Cursor::new` skips unneeded and proven fields, while `Visit::look` discovers deletes only on visited nodes (`explore.rs:346–362`, `evidence.rs:145–150`).

I infer that projecting `b` can miss deletes attached to `a`, and proving a filter on `a` can change the answer. The existing test projects the affected field (`tests/pruning.rs:140–150`). Hoist visibility requirements to the row-owning plan before any optional descent. Test the same query with evidence enabled and disabled.

Other useful type changes:

- Separate required predicates from advisory exclusions. Only required predicates can establish `Holds`. An advisory operation gets resident inputs only.
- Distinguish logical-value statistics from dictionary-code statistics. Matching dtypes cannot establish matching meaning (`reviews/pruning.md:9–33`).
- Replace independent optional shape and refinement with `Shape::Unopened(cell)` or a readable shape with optional refinement.
- Make a read a scan-bound, single-use completion token. Today's copyable numeric ID permits completion against the wrong scan (`scan.rs:97–105,327`).

**Testable invariants:** candidates only shrink, permanent proofs only grow, every output satisfies visibility and required predicates, policy changes preserve answers, each live key has at most one producer per scan, cancelled flights remain charged, and every blocked task has an outstanding event capable of advancing it. Model memory release against dispatch sleep and promotion against registration in Loom. Those are the two new concurrency tests I would require first.