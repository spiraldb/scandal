**I would keep sticky I/O workers where the host owns threads, keep exploration and decoding together on resident data, and give decoders a preference for adjacent batches. I would not build a role scheduler or work-stealing queues yet.** The proposed split leaves most shared writes intact, introduces a handoff on the cheapest path, and assumes a supply of ready work that the measurements do not establish.

I read the integration checkout and the supplied paper. I made no changes, builds or test runs. Source references below are relative to `crates/scandal-next/src/`, document references to `docs/next/`.

## 1. Where workers meet

**Measured previously.** T10 found 336 ms of registry wait in 364 ms on 32 threads with 1K pages. After removing other bottlenecks, scan-lock wait reached 43 of 60 ms in another experiment. The resulting engine took 1.3–2.1× direct decode with lending and 3.3–5.9× with reads answered from memory (`BOARD.md:587–607,613–630`). These are historical measurements. Nobody measured 128 workers.

**Verified in this checkout.** The table lists synchronization sites and their frequency. Actual cache-line placement and contention are unmeasured. The last column is my inference.

| Shared state | Frequency and source | Effect of splitting roles |
|---|---|---|
| `Shared.state` | Claim, publish exploration, park or starve, finish, unpark. Three sections for a typical inline resident batch, two for an already-ready sibling. `scan.rs:518–529,553–573,705–750,753–809,895–902` | Every role still enters it. Separating a warm batch adds a claim. |
| `Reads.inner` | Nonempty registration wave, each successful take operation, each physical completion. T10 observed six sections per batch. `reads.rs:174–188,211–243,261–292`, `BOARD.md:630` | Fewer readers reduce lock migration. Decoders still register later stages and `More` dependencies (`batch.rs:126–151`, `resolve.rs:249–268,392–395`). |
| `Reads.cells`, cell memo `RwLock` | Lookup per value dependency, including lent dictionary pages, plus retention, eviction and destruction. `resolve.rs:154–162,320–331,397–403,536–603`, `plan.rs:116–129` | Fewer explorers may help. Passing the dictionary slot down the visit removes repeated lookups. |
| Slot mutex, outcome, weight and flags | Per leaf, across initialization, registration, arrival, readiness, claim, publication and release. `resolve.rs:26–39,162,193–212,245–286,424–488,507–530` | Usually private. A handoff moves freshly modified slots between cores. Crossing leaves genuinely share them. |
| `Ledger` mutex | Per cut, evidence consultation, condition ranking, evaluation, projection feedback and some admission decisions. `explore.rs:531`, `ledger.rs:112–239`, `batch.rs:205–208,230–235,266–284` | Both CPU roles still use it. Ranking can lock once per eligible condition, repeatedly. |
| Proof, recheck and dispatch-check mutexes | Per zone proof, dynamic recheck and `take_reads` attempt respectively. A changed epoch also scans tasks twice. `condition.rs:306–314`, `evidence.rs:32–48`, `scan.rs:907–937` | Dedicated issuers reduce competing checks. Proofs still cross roles. |
| Shared scan atomics | `nodes` per fresh visit, `consumed`, `produced`, `leaves_opened` per opening sweep, `busy` per productive step, target and batch bounds at admission or finish, remaining rows under LIMIT. `scan.rs:157–179,316–323,451,652–653,697–702,793`, `resolve.rs:634–647` | Local statistics help. Role labels alone save no writes. The unlimited scan even stores `batch_rows` on every finish. |
| Read accounting and notifications | Pending, required, live, peak, reserved, gone and wasted per nonzero tally. Queued, flights, news and link estimates per registry event. Waiter count per subscription/fire. `reads.rs:27–36,121–142,158–170,197–206,225,314–330` | All roles participate. Reservations and outstanding work must remain visible immediately. |
| Idle count and wake mutex | Idle registration, completion checks, unlock and each callback. `scan.rs:597,847–891` | Separate pumps can reduce futile wakes. Broadcast can undo that gain. |
| `Arc` counts | Every slot clones the same `Arc<Reads>`. Plans, slots, waiters, dictionaries and opened values are also cloned. `resolve.rs:76–79,136–157,306–316,517–530`, `batch.rs:381` | The global `Reads` count remains hot even with private leaves. Handoffs worsen local refcount traffic. |

The opened-leaf set is debug-only (`scan.rs:501–507`). The scaling host itself also locks a signal counter, shares one codec and calls `take_reads` after every step, even when lending (`../tests/scaling.rs:57–66,145–169`). Separate that cost from the engine's.

## 2. What locality is worth

**Verified.** Exploration constructs the batch's knowledge, leaf vectors and slots, registers them together and preferentially runs one immediately (`explore.rs:512–540`, `scan.rs:713–750`). Opening happens immediately before column decoding (`batch.rs:178–185`). T10 measured 83 versus 93 ms when the direct loop opened all columns first (`BOARD.md:606`).

**Inference.** Keep both forms of locality. The first matters most for cheap, resident, fragmented columns. A real I/O wait already breaks much of it. On expensive codecs, preserving open-to-decode locality matters more. Adjacent batches help particularly when they share an opened leaf or dictionary.

One explorer feeding \(D\) decoders needs \(D e \le d\), where \(e,d\) are exploration and decode CPU time per resulting batch. At 32 CPU workers that means exploration takes at most 1/31 of decoding time. At 128, 1/127. The struct split raised peak simultaneous explorers from one to as many as 26, with no wall-time measurement (`rounds/explore.md:7–23`). Capping exploration at one risks restoring the bottleneck.

## 3. The implementation I would build

**Proposal.** Keep `State.tasks: BTreeMap<u64, Entry>` and `ready: BTreeSet<u64>`. A run is consecutive ready batch entries. Give the caller two plain local hints, `next: Option<u64>` and `explored_last: bool`. No shared worker directory.

Under the existing state mutex:

1. Deliver eligible output and advance a runnable head. Feed memory-starved batches in position order.
2. Resume blocked exploration that has become ready, preserving its grant. Such tasks already enter `ready` (`scan.rs:398–408,616–621`).
3. Apply the exploration rule below. Otherwise try the batch starting at `next`, then the earliest ready batch. Disable adjacency preference for ordered, limited and tightening scans.
4. Claim exactly one through `State::start` (`scan.rs:956–975`). Remember its physical end. Publish siblings together. Keep the current inline continuation.

Another worker claiming the hinted batch is the entire stealing operation. No reservation, victim search, private queue or atomic cursor. This saves **no scan-lock trips across output calls**. That is deliberate until measured.

A stopped poller must also own no wake or transport obligation. The checkout still has copyable reads and counted wakes (`scan.rs:100–108,327–346,847–875`). One completion can wake a worker that never returns while another sleeps forever. Implement D29 and D34 (`BOARD.md:52,57`). Arm before stepping, notify all armed waiters once per publication, and transfer issued reads immediately to independently driven transport. Measure wake amplification carefully. T4 reduced 49 scan acquisitions per batch to 11 by reducing wakes (`BOARD.md:214`).

For DataFusion, every polling partition prefers deliverable output and ready batches. After one exploratory quantum, return to that preference. Bound the poll and self-wake on cooperative yield. Never dedicate a partition to exploration. The older adapter's dropped-worker and late-partition tests are useful acceptance cases (`crates/scandal-datafusion/src/exec/tests/partitions.rs:221–247,350–373`).

## 4. Counts, stability and progress

**Proposal.** Use existing admission as the explorer controller. Let \(T\) be `Window::target`, \(G\) granted goals, \(U\) required bytes and \(g\) the next grant goal. While \(U<T\), at most approximately \(\lceil(T-G)^+/g\rceil\) additional equal-sized grants fit. Recompute after each claim under the mutex. Retain memory, LIMIT and `2 * workers` gates (`scan.rs:636–664`). Prefer another exploration when the caller explored last, no explorer is running, or no batch is ready. End that preference when admission closes. Keep inline resident execution.

For blocking readers doing one read each, estimate the preferred count as

\[
R=\min(\text{host capacity},\lceil\min(C,B)(L+s/B)/s\rceil)
\]

where \(s\) is mean physical read size, \(C,B,L\) the existing consumption, bandwidth and latency estimates (`scan.rs:489–496`, `reads.rs:270–279,395–417`). Start with one before samples. Respect available requests. Retire excess readers after completion. With runtime I/O use zero dedicated scan readers and let any permitted caller submit. Never delay a head dependency for these preferences.

This is an estimate. Existing consumption includes exploration and lock waits. Umbra measures processing separately and calibrates retrieval capacity (`p3.txt:959–965,1010–1029`).

**Oscillation counterexample.** Four workers, maximum three retrievers, processing speed one per CPU worker, retrieval saturated at three. Umbra's formula alternates one retriever and three forever. Waiting a refill time merely lengthens the period. Grant accounting bounds simultaneous reactions to a fixed deficit. It cannot guarantee convergence under changing service rates.

**Head starvation.** A head awaiting evidence can lose every issue opportunity to later required reads because class precedes position (`reads.rs:19–24,218`). Prioritize dependencies actually blocking the head, including shared ones. With fair polling, finite dependency chains and completing transport, each runnable head transition then wins the next eligible claim or issue. Apply completed evidence independently too. Today's all-offers barrier still delays pruning (`evidence.rs:182–192`).

## 5. First experiment and deletions

Spend roughly **180 lines** on a benchmark-only change to `../tests/scaling.rs:121–178,213–222` and the chooser. Compare baseline, adjacency alone, sticky exploration with inline continuation, and forced handoff. Independently vary dedicated readers at fixed total threads. Record same-worker continuations, exploration CPU per batch, lock wait, wakes, throughput and physical reads. Run at 1, 8, 32, 64 and 128, including dictionary and selective cases. Time without instrumentation separately.

I would stop if neither affinity nor specialization reproducibly saves 10% wall time at 32 or more workers, or if gains require extra reads, slower single-worker execution or worse pruning. The simulator cannot establish resident exploration cost (`rounds/dispatch.md:175–180`).

Delete the proposed `Role` enum, refill timer, millisecond run target, longest-run search, half-run stealing and role-exclusive ownership of frontiers (`roles.md:18–23`). Keep the byte controller. Further exploration already made simulated object-store TopK read 75% more (`rounds/dispatch.md:65`). A worker's preference must never authorize more work.