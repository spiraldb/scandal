**Make the run the unit of byte ownership, the batch the unit of private mutable state, and the shared slot the exception.** Keep one dispatch queue initially. For small groups, fix exploration admission and build batches directly across children. Increasing the number of children explored per step alone will miss the problem.

I read `ngates/sn-hostapi` at `e40ea598`, including the uncommitted worker hint in `scan.rs`. Source references below are relative to `crates/scandal-next/src`. I used `/mnt/nvme/scandal-next/docs/next` for the primitives reviews, D22–D37 and measurements. No builds, tests or edits.

## 1. What happens today

Verified by reading, for a fresh, single-span, required leaf without shared inputs, filters or `More`.

| Operation | Work and lock held |
|---|---|
| Explore | Construct the child plan, visit it, allocate an `Arc<Slot>` with mutex, outcome and four accounting atomics. Probe lending. Lock the new slot to install inputs. Clone leaf references at the cut, reserve each by atomic swap, update the ledger under its mutex once per cut. No scan lock. `explore.rs:518–535,611–625`, `resolve.rs:134–160,556–560`, `ledger.rs:232–239` |
| Ask | Collect matching slots, clone each slot and waiter into `Wave`. Under each slot mutex, transition Idle → Wanted, build dependencies, create a weak `Member` per missing span, recount and subscribe the waiter. Value dependencies additionally lock the shared cell table, including on the lent path. `batch.rs:88–109,225–241`, `resolve.rs:72–82,392–413,426–475,528–552` |
| Register | Sort and join members outside the registry mutex. Inside it, upgrade every weak member and lock its slot again to recover racing promotions. Insert each run into a hash map and two ordered sets. One registry acquisition per nonempty wave. `reads.rs:167–192,336–369` |
| Issue | Under the registry mutex, choose and group runs, check withdrawals if necessary, remove indexes, flatten members, upgrade their slots to strong references, sort spans and compute overlap. One acquisition per successful flight. `reads.rs:203–244` |
| Complete | Under the registry mutex, validate length, update link statistics, sort members again and calculate gaps. Outside it, slice the buffer per member, upgrade its slot, lock it, search dependencies, install bytes and collect waiters. Fire subscriptions atomically. Take the scan mutex **even if nobody became ready**. `reads.rs:247–298`, `resolve.rs:205–235`, `scan.rs:562–569` |
| Open and decode | Recollect slots. Lock each for `Here`, again for `Done`, again to claim and clone inputs. Open outside locks. Lock to settle, publish, clear inputs and reweigh. Revisit completed outcomes without locking. Build masks and clone opened values into pieces. Decode once per consecutive identical codec. Release slots with aggregated accounting. `resolve.rs:239–283,485–524,608–637`, `batch.rs:112–171,313–379` |

That is **eight slot acquisitions per leaf including initialization, six when lent**. For 64 leaves and four separate flights in one isolated batch, that means 512 slot acquisitions, nine registry acquisitions and eight scan acquisitions (explore claim/publication, four completions, batch claim/finish). Actual waves can span batches. Lending still pays 768 slot acquisitions for 128 leaves.

The current host issues one owned `Read` per eligible step and broadcasts outside locks (`scan.rs:123–147,573–606,872–894`).

**Measured versus inferred.** The benchmark reports *additional* CPU above direct decoding and voluntary context switches, without attributing them to locks (`../tests/scaling.rs:112–118,290–300`). One-worker overhead is about 1.77 µs per leaf with reads and 1.40 µs lent. Those are arithmetic averages. Neither isolates registry cost. The two-worker collapse makes contention plausible (`rounds/roles.md:156–173`).

## 2. What I would build

**Private leaves.** Move a leaf from the cursor into the batch's column vector. Store its plan, rows, input positions and eventual opened value inline. Only the claiming worker mutates these. Preserve synchronous `open`, `More` and codec-run decoding. Resolve a dictionary once through the declaring visit and pass its handle down.

At a cut crossing a page, give both sides the same shared slot **before publishing either side**. Retain it in the remainder too. Its mutex protects claim-or-subscribe and publication. One opener, one result, independent masks. The existing crossing machinery provides the place to do this (`explore.rs:574–608`). Cells retain the same shared protocol.

**Runs.** At each stage, walk surviving leaves once. Accumulate contiguous spans of one object revision, column, batch and urgency up to `MAX_READ`. Leaves record run index, offset and length. Lent inputs bypass dispatch. Shared pages have independently owned runs so losing either batch cannot withdraw the other's bytes.

Queue weak run handles. Under the registry lock, publish a wave, promote directly by handle, select live neighbours and bind each selected run to the flight's single result and base offset. Keep cross-batch coalescing. Compute coverage from ordered runs once. Completion publishes one immutable buffer or error. Readers slice by position when opening. Subscribe once per required run, preserving the parking sentinel and atomic subscribe-or-observe rule (`reads.rs:27–37`).

Keep queue mutation, promotions and flight accounting synchronized. Keep task publication, readiness and termination under the scan lock. Move all leaf work outside both. Preserve continuous outstanding-read visibility through settlement.

Recheck survivors before issue. Split or remove affected queued runs on partial pruning. Apply independent evidence immediately, without waiting for unrelated evidence (`evidence.rs:171–181`, `scan.rs:908–936`).

**Accounting.** Reserve at stage request, as D23 specifies. Count physical coverage once, including gaps at issue. Cancelled flights stay charged until arrival. Transfer credit to backing allocations until their last alias dies, including opened values, parked columns and exported arrays. Separate required runway from memory.

Exact accounting requires allocation identity and lifetime information beyond today's `Step::Ready(T, usize)`. Parquet retains raw bytes and Vortex can export dictionary aliases (`plan.rs:30–34`, `../../scandal-next-parquet/src/chunk.rs:268–289`, `../../scandal-next-vortex/src/flat.rs:92–129`). A run refcount alone cannot solve that.

**Exploration.** Today `split(BATCH_ROWS)` already leaves a remainder and `run` joins up to 64 regions. Each child still builds a cursor, cuts a batch, locks the ledger and appends it (`explore.rs:93–129,178–221,292–303`). Joining initially stops until opening has produced bytes (`scan.rs:505–509`).

More importantly, lent exploration competes for a link-derived byte target through `granted.goal` (`scan.rs:668–696`, `policy.rs:88–110`). I infer this restricts parallelism even with zero transport work.

Claim a bounded prefix of an opened concat, publish its remainder immediately, then advance one parent visit through successive surviving children into one batch builder. Accumulate ledger updates locally. Publish one wave. Park blocked children independently. Bound resident exploration by ready work, workers and memory. Estimate transport demand from actual nonresident bytes. Preserve LIMIT and head progress.

**Reject sharding initially.** Four objects give little parallelism, one gives none. T10's 64 registries barely helped tiny groups (`docs/next/BOARD.md:597–602`). Private ranges need no deduplication table, but still need the ordered dispatch queue for coalescing and withdrawal.

## 3. What disappears

`Member`, flight `_slots`, per-leaf delivery searches, both member sorts, `RAISE_LOOKS`, private slot monitors and their phases, private waiter subscriptions, and temporary per-group batches. Keep the shared-slot state machine and existing worker hint.

## 4. Order and stopping measurements

Estimated implementation lines, excluding tests.

| Step | Lines | Stop or reconsider if |
|---|---:|---|
| Instrument lock hold/wait, explorer admission denials and queue depths | 60 | Measurements contradict the suspected bottlenecks |
| Separate resident admission and accumulate small groups directly | 130–200 | Eight-worker 1K-group lending fails to improve materially from 64 ms |
| Run registration and single-result flights | 220–320 | Registry hold time still scales with leaves, or two-worker reads barely improve from 185 ms |
| Inline private leaves and reuse cell handles | 180–280 | One-worker lent overhead barely improves from 180 µs/batch |
| Backing-allocation accounting | 120–250+, reader-dependent | Any live alias loses credit or one allocation is charged twice |

Every step needs paired physical reads, bytes, stalls and wall time, plus cancellation, crossing-page and wakeup checks. Reject gains bought with extra pruning I/O or wider speculative exploration. The latter already lost on tightening TopK (`rounds/dispatch.md:3–11`).