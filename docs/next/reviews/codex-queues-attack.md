**Keep the three frontiers, adaptive workers and scoped keys. Reject the proposed ownership and choice rules.** A valid scan can lose work, hang with its head ready, and wait indefinitely for evidence it no longer needs.

`Q` means `/mnt/nvme/sn/core/docs/next/queues.md`, `S` means `crates/scandal-next/src`. **Sure** follows from the written design. **Guess** depends on an unspecified implementation choice. All schedules and calculations below are deductions. I read the code and documents, ran nothing and changed nothing.

## 1. Correctness, most important first

**Sure — a worker loses an item.** `Q:48,57–64,72–78`
1. A worker takes a packet containing A and B. It finishes A.
2. Another worker raises the output slack to 2.
3. The first worker switches stages. Both branches assign a new `taking`. Neither returns B.
4. B disappears. Its rows never close. The same problem arises if a worker stops polling between turns.
Return the remainder before switching. A worker should own nothing indispensable between calls, as in `S/scan.rs:192–201`.

**Sure — refused memory can deadlock a claim holder.** `Q:68–75,109–113,170–171`
1. Head H holds the last available memory in its decoded filter. Later batch B claims dictionary K. H parks on K.
2. A reader takes a packet containing an unrelated later page P and K. P sorts first.
3. The bank refuses P. The reader keeps the packet and stops. K qualifies for debt but is never examined.
4. H cannot release memory until K arrives. Repeating the choice spins or sleeps forever.
Skip refused work. Always admit the head's dependency chain. This is a variant of defect 251 (`docs/next/reviews/defects.md:324`).

**Sure — `Lacks` makes unrelated arrivals wait for each other.** `Q:7–9,68,73–75`
B claims K and requests K's bytes plus its own page P. H parks on K. K's bytes arrive. P stalls. Nobody can make K because the last read owns B's resumption. All 63 other dictionary users can now wait behind one page.
The same barrier defeats a conclusive zone proof and hides a required failure. Existing tests expressly require progress in both cases (`S/tests/incremental.rs:36–44`, `S/tests/ending.rs:46–64`).
Keep the last-read rule only for private inputs that must all succeed. A shared maker must progress independently. Apply evidence on arrival.

**Sure — a terminal wake can be lost.** `Q:56–63,168–169`
A checks `end`, finds no work. B delivers the limit and broadcasts. A calls `prepare` afterwards, checks empty rings and sleeps. Nobody need signal again. Register before the final examination, including `end`, memory and landings.

**Sure — the wrong dictionary fits the types.** `Q:22–36,77,131–136`
Claim dictionaries A and B. Pass B's successful result to `made(claim_a, result_b)`. The next lookup compares A's description with A's description and returns B. Even perfect `Eq` misses this.
Only the engine should invoke the claimed recipe with its bound inputs and install its result. Keep the typed binding already in `S/plan.rs:48–92`.

**Sure — `Split` promises more than its type enforces.** `Q:38–41,74–76,139–141`
`Split(vec![])` loses every row. A legitimate split after a read has no specified transfer of `have` or outstanding claims. Dropping the parent can release K and make both children ask again.
Make splitting one consuming engine operation. Share crossing bytes and openings before publishing either half. The existing cursor already does much of this (`S/explore.rs:437–452,697–711`).

**Sure — the watermark has two incompatible meanings.** `Q:139–141,166–169`
Finish `[0,1)` while `[1,2)` remains open. The lowest open row becomes 1. `next()` seeks 1 and misses the finished batch at 0.
Keep the smallest **undelivered** position, removing empty ranges immediately. I found no specified ordinary EOF transition to prove safe or refute. The existing core has one (`/mnt/nvme/sn/core/crates/scandal-next-core/src/settle.rs:149–157`).

**Sure — scope ownership cycles.** Parent owns `Inner(Arc<Scope>)`, child owns `outer: Arc<Scope>`. Dropping a cancelled scan cannot collect that tree by itself (`Q:27–29,169`). Delete the strong back edge.

I could not make a bare `ask`/`park` race lose a successful publication under the stated slot lock. Nor could I duplicate a non-cloneable claim. Those protections work. They do not cover the waits above.

## 2. The choice rule on paper

**Guess — it oscillates.** The mapping is incomplete. Explore produces ready items, Work produces reads, yet the explanation assigns refill of reads to Explore (`Q:66–76,84–100`).
Give it favorable assumptions. One flight supplies 1 ms of decode. Submission is instantaneous, arrivals are processed immediately, the host drains output immediately. Start with queued reads, measured drain 1 and ample memory.
The stopping threshold is **2 + 3DR** packets. Workers choose simultaneously, one packet each, then observe fresh stock.

| Workers | Cold start | NVMe, R = 0.1 ms | Storage, R = 30 ms |
|---:|---|---|---|
| 1 | 0→1→2 | 0→1→2→3 | 0→1→…→92 |
| 8 | 0→8 | 0→8 | 0→8→16→…→96 |
| 64 | 0→64 | 0→64 | 0→64→128 |

At arrival, stock moves from flying to ready. Output slack is zero. Read slack is positive. Everybody chooses Work.
- **1 worker:** decode 3→2→1→0, issue again at 3.1 ms. On storage, 92→91→…→0, issue again at 122 ms.
- **8 workers:** decode 8→0 or 96→88→…→0. Issue again at 1.1 or 42 ms.
- **64 workers:** decode 64→0 or 128→64→0. Issue again at 1.1 or 32 ms.

The device sits idle during decoding. More accurate drain estimates do not fix that choice.

**Drain is partly self-confirming.** At 30 ms, drains of 1, 8 and 64 stop at 92, 722 and 5,762 packets respectively. The floor prevents permanent zero supply. It does not estimate unused capacity. A single straggler also inflates everybody's target (`Q:85–96`).

**Resident file, slow decode.** One worker splits into eight 125 µs children. They stay in `taking`. At 125, 250, …, 1,000 µs it finishes them alone. With 1 worker that is fine. With 8 or 64, seven or 63 can sit idle (`Q:76`).

**Ordered output can deadlock.** Suppose D=1, R=1 ms. Five later finished packets give slack 2. The head becomes ready. Work is forbidden, and `next()` cannot drain the five. This depends on counting withheld output as stock. Delete the output target entirely.

## 3. Common scans

- **1% filter.** Read 100 filter pages, filter, then request one output page if matches cluster, or all 100 if one row survives per page. Same selectivity, radically different demand. `Run` can express this, but the format would choose the timing. Let the engine resume deferred column descent. Stage-only reservation already gained 2.1× (`docs/next/rounds/dispatch.md:128–136`).
- **Million-row zone maps.** Evaluate one parent table before splitting. Share the resulting knowledge. Preserve the existing incremental proof loop (`S/evidence.rs:246–278`). A shared table alone does not share the evaluation.
- **64 dictionary users, 100 columns.** One dictionary maker is right. One barrier across unrelated columns is wrong. Count expected ready work once per job, or 100 flights can pretend to supply 100 decodes.
- **Ordered top k.** Queue a page, tighten the bound to exclude it, then submit it. The only recheck is in Work, after dispatch (`Q:68–74`). Recheck surviving spans at issue. Keep advice separate from hard limits (`S/scan.rs:45–53`).
- **Tiny files.** `files: Vec<Arc<Scope>>` risks eager allocation and the limit rule stops too late. Preserve lazy footer construction and stop once preceding rows cover the limit (`S/plan.rs:446–452`, `S/scan.rs:1020–1044`).
- **1 GB groups without page indexes.** Open each demanded chunk once, discover page boundaries, share the opening across cuts. Exact-span keys alone cannot do that. Parquet already has the necessary opening (`crates/scandal-next-parquet/src/chunk.rs:169–194`).

## 4. What to delete

Delete format-level `explore` and `Run`, arbitrary `Split`, caller-supplied completion values, the output target and the oldest-flight latency floor.
Keep scoped declarations, independent makers, private column runs and adaptive workers. Measure potential drain from busy time per input and available workers, capped by bandwidth and request slots. Count flights separately from runnable work.
Use the other proposal's exact progress check and dependency semantics (`docs/next/reviews/codex-queues.md:97–106,169–184`). I would defer its partition machinery until measurement earns it.

**Build it with these changes.**