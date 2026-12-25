**Buy bytes when they shorten the expected critical path of the scan.** Make the decision over the reads competing for the next available slots, and charge for the extra bytes once across those reads. The bandwidth-delay product is a useful guide to how far to look ahead. It is a poor price for an individual decision.

I would start by removing unnecessary dependencies. There is substantial room to improve this comparison without spending any more bytes. For fragmentation, I would let the engine spend several MB on `cb_user`, subject to what it learns about the usefulness of those pages. I would leave the gaps in `cb_full`, `hits_counter` and `hits_full.p` alone.

There is also a host problem to fix before measuring any of this.

I read the code, design documents, report and saved traces in this worktree. The calculations below use those traces. The proposed scheduling changes and their performance are untested. No edits, builds, tests or subagents.

## 1. What a round trip is worth

Use decimal MB throughout. Let `L` be base latency, `B` aggregate delivered bandwidth, `r` the transfer rate of one uncontended request, `C` the rate at which workers consume compressed bytes, and `K` the available concurrency when the device is empty.

For the reported store, the relevant numbers are quite different.

| Quantity | Value | What it tells us |
|---|---:|---|
| `B × L` | 60 MB | Aggregate transfer capacity in one latency |
| `r × L` | 2.70 MB | What one request can transfer in one latency |
| `B / r` | 22.2 | At least 23 simultaneous transfers to reach full bandwidth |
| `B × L / K` | 469 KB | Share of the aggregate latency budget per slot |
| Transfer of 64 KiB at `r` | 0.73 ms | Cost of today's largest gap on an otherwise uncontended request |
| Transfer of 8 MiB at `r` | 93.2 ms | Cost of today's largest combined request, before latency |

The report specifies equal sharing among active transfers, capped at 90 MB/s each, with 128 concurrent GETs. `docs/next/rounds/objstore.md:11–24`, `crates/scandal-next-compare/src/store.rs:34–42`.

**Small reads can exhaust the slots while leaving most of the bandwidth idle.** For equal-sized requests of `b` bytes, an optimistic steady-state throughput bound is

\[
\min\left(B,\frac{K b}{L+b/r}\right).
\]

At 40 KB per request, roughly the mean in `cb_user`, that is just **168 MB/s**. It takes about **567 KB** per request to sustain 2 GB/s at this concurrency, even under favourable assumptions.

Consequently, counting bytes alone cannot tell us whether the pipe is full.

### The host currently conceals the shortage

The remote comparison host passes `remote.store.limit` to every `step`, on every worker. It then spawns the returned reads, which acquire the actual store semaphore later. The engine considers them issued at handoff.

- `crates/scandal-next-compare/src/host.rs:125–141`
- `crates/scandal-next-compare/src/new.rs:87–99`
- `crates/scandal-next-compare/src/store.rs:175–181`
- `crates/scandal-next/src/reads.rs:225–235`

In `cb_user`, GET 228 spent 54.7 ms between handoff and issuance. All of that time it was beyond the engine's ability to withdraw, join or reprioritize it.

The existing `Worker::step` contract already says how many reads the caller can start **now** (`scan.rs:384–393`). Honour it. Reserve real permits before calling, return unused permits immediately, and wake workers when permits become available. Several workers must not spend the same permit.

I would measure that change on its own. It changes both scheduling and the meaning of the latency observations.

## 2. One decision rule

For a small set of alternative ways to serve the currently visible work, choose the feasible alternative minimizing

\[
\boxed{
J = E[T_{\rm finish}]
  + c_b E[\text{bytes transferred}]
  + c_q E[\text{requests issued}]
}
\]

Here `T_finish` includes the effects of the decision on the other reads, worker progress and outstanding work at the end. The two prices are in equivalent units of time. For the comparison, set both to zero. Break ties in favour of fewer bytes, then fewer requests.

Memory, host capacity, legal dependencies and any explicit spending limit are constraints.

This is one rule for waiting, speculating, refining and bridging. **What changes between those decisions is what would happen if the engine declined the offer.**

I would implement a short prediction over the existing frontier, rather than an optimizer over the whole scan.

1. **Construct the baseline.** Schedule known required reads and the evidence the scan would otherwise wait for. Include remaining service on flights. Estimate when each stage can run and when independent work runs out.
2. **Offer alternatives.** Read through an evidence dependency, bring a later column forward, use the coarse leaf instead of its refinement, or join neighbouring reads. Include the option of declining an evidence test altogether.
3. **Compare the change in `J`.** Where several reads share a wait, compare them together. Choose the most beneficial feasible change, update the prediction and repeat while an improvement remains.
4. **Commit only what the host can start.** Reconsider the rest on the next completion, new finding, tighter condition or change in available memory.

The prediction need only cover the next refill and the stages it unlocks. Use a small ordered set of predicted slot-release times, remaining aggregate transfer work, and the amount of independent work ready to consume. Start with a deterministic model and add measured latency distributions if they earn their cost.

### What counts as an exposed wait

Suppose a dependent read would finish at `t_wait` if requested after its guard, or `t_early` if requested now. Suppose `d` is when independent work that can cover that dependency runs out.

The benefit, conditional on actually needing the read, is approximately

\[
[t_{\rm wait}-d]^+ - [t_{\rm early}-d]^+.
\]

For an ordered scan, unrelated work past the blocked output may buy very little cover. For unordered output, other ready batches often buy a lot. Include the time until required flights arrive, rather than assuming every byte in flight is immediately consumable.

A simple initial estimate of cover comes from ready required bytes divided by measured consumption, extended by required deliveries that arrive before that work runs out. Exclude anything waiting on the very decision being evaluated.

This gives the expected behaviour at startup, in a large scan and at its end without a scan-phase flag. It also handles a mid-scan stall when all workers happen to be waiting on evidence.

### A useful exact special case

Consider a small evidence read immediately followed by `x` bytes of data in the same object. Let `p` be the probability that the data will be wanted. Assume the wait is fully exposed, there is no competing work, and the alternatives are two sequential reads or one combined read.

The expected saving from combining them is

\[
pL-(1-p)x/r.
\]

Combine when

\[
p>\frac{x}{rL+x}.
\]

This gives strikingly low thresholds on the reported link.

| Data after evidence | Extra transfer if unnecessary | Break-even probability of use |
|---|---:|---:|
| 304 B | 3.4 µs | 0.011% |
| 905 B | 10.1 µs | 0.034% |
| 34,547 B | 0.384 ms | 1.26% |
| 184,770 B | 2.053 ms | 6.41% |
| 647,128 B | 7.19 ms | 19.3% |

This is the argument for reading through a dictionary. If the evidence would prune nearly every group or the wait is covered, the arithmetic changes. If the data is elsewhere, compare a parallel request too.

For a 100 µs link capable of 3 GB/s on one request, the threshold for 184,770 bytes rises to 38.1%. A different decision falls out of the measurements.

### A gap buys something different

For two certain reads of `a` and `b` bytes separated by `g`, combining them costs `g` additional bytes.

If they would occupy the same slot successively, combining saves approximately `L − g/r`. This is where the proposed 2.7 MB threshold comes from.

If they could run simultaneously with bandwidth to spare, separate completion takes approximately `L + max(a,b)/r`. Combined completion takes `L + (a+g+b)/r`. Even a zero gap can delay the first useful result.

Between those extremes, the engine should value the **actual earlier use of the released slot**. If there are 129 imminent requests and 128 slots, one well-chosen merge can eliminate a second wave. If there are 239 requests, it takes a collection of merges. A greedy comparison that requires each individual merge to shorten the final completion time will miss that opportunity.

I would therefore compare the unmerged schedule with a schedule constructed by taking the cheapest useful joins until the next slot shortage disappears. Recalculate the longest transfer and aggregate bytes as the groups grow. Stop there unless further joins independently pay for themselves.

Tail latency also gives a request a price even with spare slots. From the report's distribution, the probability of at least one draw above 30 ms is `1 − 0.989ⁿ`. It is 93% for 239 requests, 76% for 128 and 21% for 21. This is exposure to a tail, not the probability of an output stall. Measure which completions workers actually waited for.

## 3. What the code does today

Paths in this section are under `crates/scandal-next/src`.

| Location | Verified behaviour |
|---|---|
| `evidence.rs:152–206` | `Visit::look` applies available offers and admits absent evidence. Without a bytes-per-row observation, usable evidence is admitted unconditionally. Otherwise expected decided rows × estimated row bytes must exceed incremental evidence bytes plus a round trip **only at the head**. The loading stage waits for all remaining sources before applying those offers. |
| `evidence.rs:209–223,354–377` | The engine already walks declared dependencies to discount evidence bytes that guarded leaves or refinements would also use. It can discover shared dictionaries. |
| `explore.rs:143–194,375–390,443–478,680–728` | Exploration parks on admitted evidence. It visits filter columns first, considers refinements together, and may wait for structure before cutting a batch. Refinement compares estimated discarded leaf bytes with index bytes and a head-only latency charge. |
| `batch.rs:90–114,193–208,229–245` | A batch requires the next condition's inputs and deletes, or projection when no condition remains. It can speculate on the remaining columns together, subject to memory, spare runway and `speculate`. Feedback concerns the projected bytes needed after the conditions settle. |
| `ledger.rs:113–143,225–239` | Evidence usefulness counts both true and false proofs, with a 25% prior weighing 1,000 rows and backoff after futile attempts. Projection usefulness averages the needed byte fraction per batch, keyed by open conditions, starting at one half. |
| `policy.rs:25–66,88–96` | `speculate` tests `useful × round_trip >= (1 − useful) × bytes`. A round trip is `min(consumption, bandwidth) × latency`. Adaptive runway starts with two such round trips plus a worker allowance, capped by memory. |
| `resolve.rs:443–481` | Declared `likely` dependencies independently use the same `speculate` test with `LIKELY = 0.5`. They have no waiter of their own. |
| `scan.rs:570–580,615–632,728–757` | Spare capacity is a comparison of pending bytes with the lookahead target. Exploration uses required bytes and grants. `step` tries to issue before claiming work. The gap is `min(64 KiB, round_trip_bytes)`. |
| `reads.rs:174–190,211–253,354–374,416–440` | Registration joins touching or overlapping members up to 8 MiB, inheriting the highest urgency. `take` seeds by Required, Evidence, Speculative, then position, and returns up to `max` for one seed task position. `group` expands forwards then backwards across queued neighbours, regardless of class, subject to the gap, 8 MiB and cumulative gaps occupying at most half the read. Dead members are trimmed before issuance. |

Three consequences matter.

- Evidence that costs zero incremental bytes can still introduce a whole latency. The cold-start admission path makes that especially likely.
- The same round trip can be credited to many batches and many `likely` needs. The scan does not have that many independent waits to save.
- The distinction between required and speculative applies strongly to choosing the seed. A speculative neighbour can already travel with a required seed. The existing byte test happens too early to price that decision properly.

The code has the beginnings of all the necessary machinery. I would keep the registry, slots, waiter ownership, and three frontiers.

## 4. Applying the rule to the report

These are predictions from reading. The wall times are the report's five-pair medians, old → new. The range calculations use the separate saved traces, usually at eight workers. Trace and median byte counts can differ. An early read of an extent that was subsequently fetched costs zero **additional** bytes on that trace, while putting the extent at risk before the decision is known.

### Dependency losses

| Case | Observed wall time | Decision and byte cost |
|---|---:|---|
| `one`, 8 | 263 → 310 ms | Read the ship-date dictionary with its adjacent data and offer price concurrently. I found 25 such pairs in the trace. Moving all 25 data reads forward puts **4,619,250 B** at risk and costs **0 extra B** for the observed outcome. Each data read takes 2.05 ms at 90 MB/s. `objstore.md:93–100`, `target/objdata/one.8.new.trace:6–147`. |
| `q6`, 8 | 473 → 570 ms | Treat quantity, discount and date as one opportunity to bypass the dictionary wait. There were 72 separate dictionary tests. The 24 adjacent date bodies alone total **4,434,480 B**, all subsequently fetched. Start the likely filter data together, and advance price where its expected use pays. The traced 646,609 B late price GET is another **0 extra B** if brought forward. Do not promise the 97 ms median gap, which includes a tail draw. `objstore.md:109–115`, `target/objdata/q6.8.new.trace:6–49,172,279–281`. |
| `q1`, 16 | 399 → 523 ms | Expose the common dictionary input to the combined read before issuing either. This could **save 54,578 B** in the 16-worker trace and **103,739 B** at eight by avoiding the observed reread. The CPU component remains. `objstore.md:100–107`. |
| `hits_adv.p`, 8 | 220 → 294 ms | Join the 31 B dictionary and the following 905 B. That is a 936 B GET. The 905 B costs 10 µs of transfer if unwanted. I found 15 adjacent pairs with **34,108 B** of later bodies, **0 extra B** on this trace. Offer RegionID separately. `objstore.md:117–126`, `target/objdata/hits_adv.p.8.new.trace:6–105`. |
| `hits_counter.p`, 8 | 343 → 384 ms | Bring the known tiny filter bodies alongside evidence. Six directly adjacent pairs in the trace add **20,288 B** to the early reads and **0 B** overall. Keep the larger URL extents conditional on their own usefulness. Only 74 post-footer requests were simultaneously outstanding at peak in this trace, so the total GET count alone is misleading. `objstore.md:120–126`, `target/objdata/hits_counter.p.8.new.trace:6–89`. |
| `cb_range`, 8 | 137 → 197 ms | Join the 72 B dictionary and 304 B data. Once resident indexes give the cuts, offer EventTime and the selected output runs together. The observed post-footer ranges form four contiguous extents of **376, 20,865, 91,153 and 40,908 B**. That is **153,302 B**, exactly the trace's existing data cost. It potentially removes two waits. `objstore.md:140–145`, `target/objdata/cb_range.8.new.trace:6–25`. |
| `hits_user.p`, 8 | 213 → 240 ms | Preserve dictionary pruning. Let independent groups ask for their dictionaries while the first 71,120 B is travelling. The next 13 GETs total **2,488,340 B**, all fetched anyway. Advancing those costs **0 extra B** on the trace. Avoid buying back the old engine's 8.24 MB of additional data. `objstore.md:146–150`, `target/objdata/hits_user.p.8.new.trace:10–39`. |
| `hits_phrase.p`, 8 | 329 → 423 ms | Eleven adjacent pairs contain **180,004 B** of later bodies. Combine those and offer UserID in parallel where its pages are likely to survive. No extra bytes for the observed bodies. The first UserID range alone is 118,076 B. `objstore.md:152–158`, `target/objdata/hits_phrase.p.8.new.trace:8–66`. |
| `hits_like`, 8 | 209 → 243 ms | Offer the late 17,699 B UserID range alongside URL. Separate and early costs **0 extra B** on this trace. Joining it across the actual gap costs **14,466 B**. Prefer separate if the extra request has little measured cost. The trace shows little time to recover without tails. `objstore.md:158–163`, `target/objdata/hits_like.8.new.trace:6,24–25`. |

Two details are important for these predictions.

First, a proof of true does not necessarily save the filter column. `hits_adv` projects AdvEngineID, `hits_phrase` projects SearchPhrase, and `q6` projects discount (`crates/scandal-next-compare/src/queries.rs:79–97,136–152`). A proof of true may save evaluation while the bytes are still needed for output. The current evidence ledger combines true and false decisions.

Second, the early dictionary in `hits_user.p` may be valuable. Its being the only outstanding request is the problem. Exploration needs to distinguish a parked task's estimated future yield from useful work that can currently feed workers. A parked explorer retains its grant (`scan.rs:425–434,738–745,829–834`). I would investigate that before speculating on large projected columns.

### `cb_user` is the case for actually spending bytes

At eight workers the median is 213 → 312 ms, with 21 → 241 GETs and 26.22 → 9.99 MB. The trace submitted every data request before the first completed. `objstore.md:128–138`.

I sorted the 239 post-footer ranges in that trace by offset and summed the smallest gaps needed to reach different request counts. The original ranges total 9,503,888 B.

| Post-footer requests | Additional gap bytes | Largest gap crossed | Largest resulting read |
|---:|---:|---:|---:|
| 180 | 2.46 MB | 83,452 B | 660 KB |
| 160 | 4.13 MB | 83,455 B | 660 KB |
| **128** | **6.80 MB** | **83,464 B** | **1.47 MB** |
| 96 | 9.47 MB | 83,465 B | 1.47 MB |
| 64 | 12.14 MB | 83,471 B | 1.47 MB |
| 20 | 15.82 MB | 92,430 B | 2.62 MB |

Source ranges are in `target/objdata/cb_user.8.new.trace:8–254`. At 16 workers the analogous cost to reach 128 is 6.83 MB (`target/objdata/cb_user.16.new.trace:6–249`).

These are offline lower bounds for merging the existing ranges without changing which pages are requested. The online policy will not see them all at once.

The attractive region is around **128 requests for 16.8 MB including the footer**. It retains roughly 9.4 MB of the old engine's excess while eliminating a whole permit wave in the idealized schedule. The added aggregate transfer work is 3.4 ms. The longest combined request takes 16.4 ms of transfer at 90 MB/s, which is a reason to spread the joins more evenly.

For example, taking the cheapest joins that keep each combined read below 469 KB gets to 128 requests for **7.53 MB extra**, with the longest request 430 KB. That costs 0.73 MB more than the minimum-byte solution and reduces the longest uncontended transfer to 4.8 ms. I would test both schedules.

This calculation also refutes simply raising `MAX_GAP`. GETs 13 and 14 are each 20,865 B, separated by 62,599 B. They already pass the 64 KiB limit. They fail the half-gap rule. A pair across the common 83 KB gaps fails both tests. `target/objdata/cb_user.8.new.trace:26,51,69,75`.

The policy must also be prepared to **withdraw some of these pages instead of joining them**. Of the 9.50 MB, the trace already records 3.18 MB wasted, including 2.14 MB bridged. Spending the full 6.80 MB would only be justified if those requests still look useful at dispatch.

### `li_full` is the counterexample

The median at eight is 418 → 484 ms. Both engines read exactly 43,981,998 bytes in 148 GETs.

The 147 data GETs could be brought down to 128 by crossing the 19 cheapest gaps, at a cost of **13,964,376 additional bytes**. The smallest gap is 624,117 B. All 19 are comfortably under `rL = 2.7 MB`.

I would decline that trade on the evidence available. In the no-tail trace, new finished I/O at 321 ms and the scan at 555 ms. Old finished I/O at 392 ms and the scan at 413 ms. There is substantial work to overlap. Issuing useful groups at a rate that lets workers start earlier and keeps memory available is the first experiment.

This case directly refutes both “below one BDP means spare capacity” and “short of slots means bridge up to `rL`”.

`docs/next/rounds/objstore.md:165–177`, `target/objdata/li_full.8.new.trace:16–166`.

## 5. Wins to preserve

| Case, eight workers | Today's result | Behaviour to preserve |
|---|---|---|
| `cb_like` | 1,031 → 507 ms, 322 → 11 GETs | Ten large useful data requests, issued early. No need to manufacture more parallelism, or split them merely because a size formula suggests doing so. |
| `cb_full` | 693 → 347 ms, 38.89 → 22.35 MB | All 30 data GETs fit. Avoid buying the old engine's 16.54 MB of additional bytes across unrequested columns. Adjacent useful extents may still join. |
| `hits_counter` | 296 → 245 ms, 20.96 → 19.20 MB | Eighteen data requests already fit and travel together. Keep unrelated chunks out, even though merging would reduce the GET count. |
| `hits_full.p` | 595 → 500 ms, 154.55 → 122.72 MB | The 100 data requests fit. Preserve the 31.83 MB saving. The 112 MB peak held is a separate reason to watch the scheduling of deliveries. |

`docs/next/rounds/objstore.md:54–59,80–81,202–213`.

`hits_user` makes a useful additional guardrail. At 16 workers the new engine wins by 12.7%, yet its four early EventTime reads account for **1,811,069 unused bytes**. A policy that refuses all uncertain output would risk losing that latency win. A policy that treats idle bandwidth as free would have no way to recognize the waste. `objstore.md:189–198`.

## 6. What the engine needs to see

Most of the necessary format information exists already.

The Parquet reader declares a dictionary as a cell over its own span. Its value evidence depends on that cell. The whole leaf declares the bytes following it and the same dictionary cell. Individual pages declare the dictionary as required or likely. Page zones and refinement both depend on the offset index.

See `crates/scandal-next-parquet/src/chunk.rs:115–180`, `file.rs:78–85,119–129`, `pages.rs:44–65`, `stats.rs:141–154`.

**The main missing link is between evidence admission and the downstream work that it gates.** By the time those reads reach the registry, the opportunity to choose between them has often passed.

I would expose the following inside the engine.

- Which conditions an offer informs, which row spans they affect, and which leaf runs cease to be needed under false, true and unknown outcomes. Preserve sharing when another consumer still needs the bytes.
- A bounded inspection of the current node's next readable inputs. Resolve resident prerequisites first. Follow existing cell dependencies to find common inputs and adjacency. Do not materialize a whole file's pages.
- Which refinement replaces which coarse leaf, and the readily known byte ranges of either choice. Commit to one physical coverage unless an existing read can serve both.
- Which queued runs are waiting on the same condition or evidence result. Which are required now, and which may be withdrawn.
- Remaining service of issued reads, including their ages, and the amount of independent work ready for workers.

If an index is needed to discover a page's location, the location is genuinely unknown. The choices are to read the index, use the coarse extent, or take a declared likely input. A scheduler cannot collapse every dependency.

I would not add a dictionary type, a format-provided probability or a device-kind switch.

### The ledger needs to predict physical work

An average fraction of rows rejected is a poor estimate of data pages avoided. A filter rejecting 99.9% of uniformly distributed rows can still touch nearly every large page.

Record, conditional on the outstanding conditions and current survivors:

- How often a run is subsequently needed, and its bytes.
- How many requests and bytes a proof of false or true actually avoided.
- How often refinement selected a smaller set of runs.
- Whether a declared likely input was eventually requested.

Maintain the existing generation reset and learning from unsuccessful evidence. Start with the existing priors where necessary. Learn from demand whether or not the engine speculated, so speculation does not confirm its own prediction.

## 7. Limits on the rule

**Withdrawal.** Withdrawing unissued I/O costs no transfer. Registration still consumes CPU, memory and synchronization. `Sweep::visit` reserves leaves when they are asked for, and registration joins neighbours (`resolve.rs:443–459`, `reads.rs:354–374`). Keep uncertain interest as cheap handles on runs that the current visit or batch already owns. Do not open a new global registry of potential pages. Never count withdrawn flights as released capacity until they complete.

**Memory.** Reserve the full physical response, including gaps, through its last live slice. Account for the expected cost of opening it and for retained decoded columns. A read that fills otherwise idle bandwidth can displace a useful dictionary or prevent another batch from making progress. Preserve the first-required-task escape from the memory limit. Never use that escape to speculate. The existing peak counter does not capture every backing allocation or decoded array (`docs/next/rounds/membreach.md:6–10,26`).

**Selective scans.** Give speculation a scan-wide budget for unresolved and wasted bytes. Do not replenish it merely because a speculative read completed. Replenish as useful work is established. For a host wanting a strict bound, one possible contract is

\[
\text{wasted}+\text{unresolved optional bytes}
\leq \text{startup allowance}+\alpha\,\text{confirmed useful bytes}.
\]

For example, `α = 1` bounds amplification to twice useful bytes plus the startup allowance. That is an example spending policy, not a universal constant. Charge bridging to the same allowance.

This matters even on the existing simulator. The wide-filter study has 128 KB filters and 4 MB of output per batch with 1% of batches surviving. Its improved version still wasted 74 MB out of 250 MB. At 1% usefulness a fully exposed 30 ms wait buys only 0.3 ms of expected benefit per such decision, against nearly 2 ms of wasted aggregate transfer when bandwidth is contested. `docs/next/rounds/dispatch.md:128–134`.

**Money and shared devices.** Latency, rates and free slots cannot reveal what a byte costs the owner, or how much another scan values the same slot. Two hosts with identical observations can rationally require opposite decisions. With strictly the inputs in the question, optimize elapsed time within memory and report the byte/request trade. If cost protection is required, let the host supply prices or an explicit allowance. The host must also divide permits fairly across scans and supply or measure the scan's available share of bandwidth. Keep flights and their ownership private to each scan.

**Blocking readers.** A thread performing synchronous reads itself has one immediate slot. It should ordinarily use `step(..., 0)` for available CPU work, then `step(..., 1)` when ready to block, or use a pool of dedicated readers with real permits. The model naturally values merging more when requests would run serially. Several blocking reads handed to one thread do not represent parallel capacity.

## 8. Types and implementation order

I would try to keep the additional types private to policy and dispatch. In outline:

```rust
// Extend the existing Link.
struct Link {
    latency_ns: u64,
    bandwidth: f64,
    single_rate: Option<f64>,
    consumption: f64,
}

struct Supply {
    free_reads: usize,
    memory_left: usize,
    ready_bytes: usize,
    // Snapshot of remaining transfer work and slot release times.
    flights: SmallVec<[Service; 8]>,
}

struct Offer<'a> {
    inputs: &'a [Need],
    conditions: &'a [ConditionId],
    rows: Range<u64>,
    useful: f64,
}

#[derive(Default)]
struct Cost {
    finish_ns: f64,
    bytes: f64,
    requests: f64,
}
```

The `Offer` is a view over existing `Visit`, `LeafRef`, `Wave` and slot information. It need not live beyond a decision. The actual queue continues to hold runs. `Supply` should be cheap to snapshot, with aggregates for large numbers of flights. Keep prediction outside the registry lock and validate the chosen runs and capacity when committing.

`Link` today measures aggregate delivery over read lifetimes and estimates base latency from lightly loaded reads (`reads.rs:272–281,391–414`). Add a separate estimate of single-request transfer rate from low-concurrency observations across sizes. An aggregate estimate alone cannot identify it. Treat it as uncertain until observed. Do not bake 90 MB/s into the policy.

**Order of implementation**

1. **Fix the host permits and instrumentation.** Record registration, first eligibility, issuance, arrival, first actual use and release. Distinguish time waiting for a permit from transfer service. Record the dependencies that blocked each stage.
2. **Remove unnecessary evidence barriers.** Let `Visit` compare a separate evidence test with the guarded inputs it can already see. Allow it to decline the separate test and read the shared inputs with the leaf. Apply completed independent offers as soon as they can be used. Release excessive future-yield grants held by parked explorers if the instrumentation confirms that problem.
3. **Replace the gap policy.** Compare grouping alternatives within the registered neighbourhood, with actual capacity and memory. Preserve the one-task handoff and required progress guarantees.
4. **Unify speculation with the same comparison.** Offer later filter and projection runs separately, sharing the value of their common wait. Reconsider unissued interest when evidence arrives. Keep the exploration window bounded.
5. **Add late refinement only where measurements show it is needed.** A late column must share its walk and leaf slots among batches. There is already a detailed account of why doing only half of this failed in `docs/next/rounds/dispatch.md:139–167`.

### What goes away

- `MAX_GAP = 64 KiB` and the half-gap test.
- `LIKELY = 0.5` as an independent per-need policy. Keep the declarative `likely` lists. DuckDB actually uses them (`crates/scandal-next-duckdb/src/directory.rs:49–51`).
- `policy::speculate` and `Shared::has_spare` as independent admission tests.
- The head-only round-trip surcharge in evidence and refinement.
- Eventually `MAX_READ = 8 MiB` as a performance rule. Initially keep it as a safety bound while measuring. `Inner::raise` also uses it to bound its search (`reads.rs:378–382`), so replace that assumption before removing it. Keep representability, host request limits and memory limits.

I would retain `GAIN`, the consumption prior and the existing exploration window for the first study. They govern how much work to discover. There is no evidence here that deleting them improves the decision to spend bytes. Likewise, required versus optional remains necessary for correctness, failure handling and progress.

## 9. The study that would refute it

The current virtual simulator cannot settle this question as written. Its object profile is 30 ms, 1 GB/s and 64 requests. Transfers serialize in arrival order after latency, without a single-request rate cap. Its elapsed time excludes reads nobody waited for. The comparison uses different sharing and charges draining issued requests. `crates/scandal-next/tests/sim/driver.rs:88–138,199–208,320–362`, `docs/next/rounds/objstore.md:11–24`.

Extend that simulator with capped concurrent transfers, permit ownership and the report's latency distribution. Preserve the existing profiles too.

| Experiment | What it isolates |
|---|---|
| Existing policy, existing host versus honest permits | Hidden queuing and its effect on measurements |
| Honest permits plus evidence changes alone | Value of removing dependencies without extra bytes |
| Grouping changes alone | Whether slot-aware merging beats fixed gap and size limits |
| Joint policy versus each component | Whether speculation steals slots or counts a saved wait twice |
| No tails, reported tails, correlated tails | Whether the gains depend on lucky GET ordinals |
| One, eight, sixteen and thirty-two workers, one to 256 permits | Blocking readers, starvation, parallel delivery and CPU cost |
| 100 µs to 100 ms, varying aggregate and single rates | Whether the rule generalizes without device presets |
| Shared devices, changing rates, small memory, ordered LIMIT and tightening TopK | Waste, fairness and progress under pressure |

Build toy cases using the observed physical extents, evidence outcomes and query relationships. Include adjacent dictionaries, absent keys, all-pass and all-reject evidence, clustered versus scattered survivors, and the existing wide-filter and refined studies. Replay the real comparison afterwards. A GET trace alone cannot reconstruct the reads the current engine successfully avoided.

For each, compare against the existing policy, always wait, always advance one level, and a sweep of fixed gap/window combinations. For small instances enumerate the possible legal schedules with known outcomes to establish an optimistic bound.

Measure paired median and p95 time to first output, last output and drain, exposed worker stalls, requests, useful bytes, gap bytes, speculative waste, rereads, request-slot occupancy, peak physical memory and CPU. Keep tuning and held-out seeds separate, as the existing study does (`tests/sim/study.rs:1–4`). Use substantially more than five pairs for tail conclusions.

I would set these proposed rejection criteria before tuning:

- The evidence change cannot remove the extra no-tail waits in `hits_adv.p` and `cb_range` without materially increasing bytes.
- `cb_user` cannot approach one permit wave for roughly 7–8 MB additional transfer on the traced workload, or doing so fails to improve elapsed time.
- Any of the four protected wins regresses by more than 5% on held-out median time without an explicit compensating cost objective.
- The approach spends heavily on `li_full` without an improvement, recreates the wide-filter amplification, or regresses tightening TopK.
- A simple fixed-gap policy with honest permits performs as well across the held-out profiles at comparable physical work.

Correctness, progress, cancellation and failure isolation are separate gates. Include differential oracle cases and Loom models for any changes to registration, withdrawal, waiting or permit wakeups.

There is precedent for being sceptical here. An earlier experiment separated noting reads from issuance and explored three times further. It made object-store TopK materially worse, while reserving memory by stage improved the wide filter by 2.1× (`docs/next/rounds/dispatch.md:3–10,124–134`).

**My recommendation is to implement the first two steps before building a more elaborate scheduler.** The strongest evidence in this report is that the engine sometimes waits 30 ms to decide whether to fetch the next few hundred bytes, and then fetches them anyway. Fixing that should be cheap in both bytes and architecture. The harder question of how many gaps to buy is concentrated in far fewer workloads, and the saved `cb_user` ranges give it a particularly good numerical test.