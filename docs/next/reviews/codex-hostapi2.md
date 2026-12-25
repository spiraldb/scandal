**I would hold the merge.** The fixes remove the known wrong-row case and several genuine races. Required failures can still disappear or leave workers asleep. Memory accounting still has holes, and the new dispatch preference does not yet deliver incremental pruning.

I reviewed `57784af5..b4532ec3` by reading the diff, implementation, tests and design records. The two subsequent hostapi commits changed documentation only. I made no edits, ran no builds or tests, and started no subagents.

Paths below are relative to `crates/scandal-next/src` unless specified. H, E and R refer to the hostapi, evidence and runs reviews. The code paths are verified by reading. The failure sequences are inferred.

## Findings

### 1. High — A required consumer stops listening before its shared cell finishes

**R1, H3.** `resolve.rs:312–323,327–359,513–518,586–606,791–796`.

1. Batch B needs dictionary K and an unrelated read Z. An explorer also wants K as evidence.
2. K's bytes arrive. `deliver` releases B's subscription. Z remains outstanding.
3. The explorer opens K. Its parser fails, or asks for more bytes that subsequently fail.
4. K releases its current waiters. B is no longer among them.
5. The explorer ignores the optional failure. B remains asleep on Z.

The final failure check in `drive` examines the requested top-level slots. It cannot rescue a task that never runs again.

**Why missed.** `tests/ending.rs:46–65` and `tests/models.rs:166–187,390–402` fail physical inputs directly. Neither has another consumer fail the parser after successful delivery.

**Smallest fix.** Keep required consumers subscribed to failure until the shared cell reaches its final outcome, across successful delivery and `More`. Count successful byte arrivals separately.

### 2. High — Waking a task does not preserve or immediately report its failure

**R2, H2, H3.** `reads.rs:45–53,65–74`, `batch.rs:86–90,112–129,225–239`, `ledger.rs:184–194`, `scan.rs:655–668,972–991`.

Register a batch for independent filters A and C, initially choosing A. Another batch changes their measured costs. Drop A's required read.

The waiter wakes the batch, carrying only a failed bit. The batch chooses its filter again. C now wins. It can wait for C or reject every row and finish successfully without examining A's failure.

There are two other consequences of losing the error itself.

- A single synchronous reader can receive another queued required read from `step(..., 1)` before the failed task runs. That read can block indefinitely.
- A failed mandatory refinement disappears from `wants` because it is done. The explorer can then park on outstanding optional evidence before inspecting the failed refinement (`explore.rs:193–211,793–811`). This is also E1.

The corrected ordered-output guard works once the error reaches `finish`.

**Why missed.** The new failure tests use projection-only batches. `tests/models.rs:314–326` issues all reads before introducing failure. The simulator's error assertion is conditional on an error having been reported (`../tests/sim/oracle.rs:397–400`).

**Smallest fix.** Preserve the first required error on the waiting task. Install it during readiness processing before another dispatch or filter choice, retaining the existing LIMIT exception. Check completed mandatory refinements before waiting on other evidence.

### 3. High — Advice can initiate required I/O and fail an otherwise answerable scan

**R3.** `resolve.rs:205–217,224–228,541–555,590–606`, `batch.rs:150–161,184–186`, `explore.rs:410–425,764–766`.

Use a required filter and advice on A, projecting B. Let page-level evidence prove the filter after the cursor has included A. Give A a leaf with only a cold cell input and configure a lender.

`Slot::leaf` installs a `Dep::Slot` immediately. `is_here` accepts any nonempty idle input list, including that unresolved cell. The advice path calls `drive` with `Class::Required`. It can now issue the cell read and fail the scan.

A codec returning `More` after apparently resident inputs presents the same problem.

**Why missed.** `tests/pruning.rs:35–45` proves the filter before the cursor is built. The simulator always gives its leaves a physical byte input (`../tests/sim/toy.rs:901–912`).

**Smallest fix.** Restrict advice to successfully opened or already decoded inputs. If opening resident inputs for advice is important, give that operation an explicit way to decline `More` without registering further work.

### 4. High — The new informed-explorer preference still issues avoidable evidence

**E8.** `evidence.rs:222–232`, `resolve.rs:586–606`, `scan.rs:434–443,655–668,735–749,1110–1124`, `reads.rs:273–277,425–440,485–508`.

Give one visit two cold tables A and B. A alone excludes every candidate. Issue A with `step(..., 1)` and complete it.

The waiter still counts B. The explorer is never marked informed, so the next step issues B. Even if the explorer ran, `Visit::look` waits for all its sources before applying them.

There are three additional holes in the preference itself.

- Completion before parking enqueues the explorer without adding it to `informed`.
- A grantless explorer loses its informed mark before admission succeeds.
- `optional = false` restricts only the seed. `group` can still add optional neighbours, and `join` can already have combined them with required members.

**Why missed.** `tests/host.rs:122–139` uses two separate groups, each with one table. Its assertion establishes that an explorer ran between two reads. The second read is still expected.

**Smallest fix.** Bring over incremental evidence application and first-event waiting. Mark readiness through one common path for both parking outcomes. Consume the preference when the explorer actually runs, and enforce the restriction when choosing physical neighbours too. Remove the remaining all-reads-needed claim at `scan.rs:104`.

**Starvation and spin.** I found no self-sustaining spin in the preference alone. Each popped mark is consumed, and `scan.rs:668` retries unrestricted dispatch on idle. A large set of informed explorers can delay unrelated optional reads for arbitrarily many steps. The current implementation also spends that preference on explorers that cannot yet run.

### 5. Medium — A completed epoch can still omit batches whose reads are visible

**H4.** `scan.rs:883–903,1082–1106,1117–1123`, `batch.rs:80–81,206–217`.

A worker builds a batch under epoch E. Advice tightens. The worker registers the batch's reads and notifies before acquiring the scan lock to park it. Another issuer checks epoch E+1, finds no parked entry for that batch, and publishes E+1 as checked.

The batch then parks. Its reads can be issued without another check until the next tightening.

There is also a sequential case. Complete a filter read, making its batch ready while its speculative projection remains queued. Tighten advice. The check ignores ready batches, and dispatch precedes execution of the batch's own recheck.

**Why missed.** `tests/pruning.rs:485–513` explicitly parks the work before tightening. It exercises the corrected set subtraction.

**Smallest fix.** Make the check cover the owners of dispatchable reads. Publish the owner before its reads become issuable and invalidate the completed check when older work enters that set. Include ready batches with queued speculation. The global `checked` cache is worth deleting if it cannot cheaply express that invariant.

### 6. High — Shared metadata still permits unbounded parked exploration

**H5, E4.** `scan.rs:790–817,908–913`, `resolve.rs:267–271,513–517,667–688`, `evidence.rs:238–242`.

Use unordered independent exploration, a lender that misses metadata, and many groups whose evidence depends on the same cold index. Give each group a distinct table made solely from that index. Hold transport capacity at zero.

The first explorer charges the index. Every subsequent explorer adds zero physical bytes. All return their grants, evidence provides no required runway, and parked tasks do not count toward ready depth.

The engine can accumulate the entire directory's explorers, table slots and subscriptions behind one small read. Completing it also produces a large burst of work under the scan lock.

Charging the index exactly once is correct. It leaves no bound on the state waiting for it.

**Why missed.** `tests/cost.rs:304–321` gives every group an independent 1 MiB input. `tests/slots.rs:343–358` checks sharing with two consumers, without exercising admission.

**Smallest fix.** Bound parked exploration independently of payload bytes. The existing worker-relative ready-depth limit is a reasonable starting point. Count waiting explorers toward it while preserving the head exception and the resident-sibling case.

### 7. High — Slot ownership still does not cover the lifetime of reserved bytes

**H6, R5, E4.** `resolve.rs:179–182,205–217,259–275,299–309,327–375,541–549`, `reads.rs:89–96,279–295`, `explore.rs:572–587`.

Two examples expose opposite ends of the lifetime.

- **Already issued.** Issue two distant inputs of one evidence cell. Fail the first while the second is in flight. `clear` removes both inputs and `charge` sets the weight to zero. The flight still owns the slot, but that slot no longer carries its reservation. Successfully opening a cell while a declined likely input remains in flight has the same effect.
- **Already retained.** Put a large fully lent projection behind a small remote filter. Disable speculation. `Slot::leaf` retains the buffers during exploration, but the reservation starts only when that leaf is asked for. Park several batches on their filters. The lent projections are outside `reserved` and `peak_bytes`. Lent cell inputs also contribute zero to `charge`.

The original pin-before-dequeue race is fixed. A strong reference cannot preserve a charge that the referenced object has already relinquished.

**Why missed.** `tests/models.rs:262–279` has a single-input leaf. `tests/slots.rs:343–358` does not leave a sibling flight outstanding after the same cell fails. The simulator bounds the engine's reported peak rather than independently counting retained buffers (`../tests/sim/oracle.rs:379–388`).

**Smallest fix.** Keep issued bytes charged through settlement even if their slot stops needing them. Charge lent buffers when retained, or defer acquiring them until admission. Keep those bytes separate from link runway.

### 8. Medium — Retrying stale groups can accumulate quadratic temporary storage under the registry lock

`reads.rs:269–295,300–310,485–508`.

Queue many nearby runs. Keep a long prefix live and withdraw a long suffix. Choose the first live run as the seed.

`group` collects the neighbours. `take` pins the live prefix, encounters the first stale run, appends the pins to `unused`, withdraws one run and starts over. It pins the same prefix again for every stale run.

With N live and N stale runs, this can retain roughly N² strong references until the registry unlocks. Group traversal and reference-count work are also quadratic. The temporary vector was introduced to move destruction outside the lock, but it makes this case substantially worse.

**Why missed.** `tests/slots.rs:297–304` withdraws one run. The flight model uses one slot.

**Smallest fix.** Identify and trim all stale runs in the selected neighbourhood in one pass, retaining each temporary pin once. Recompute the physical extent after trimming. Keep destruction outside the lock.

## Disposition of the twelve original findings

| Original | Verdict | Reason |
|---|---|---|
| H1 | **Cause gone** | Substitution skips the replacement subtree. `crates/scandal/src/compile/program/dynamic.rs:46–79` |
| H2 | **Cause gone for ordered deferral** | `finish` now defers errors only under a limit. Earlier failure publication remains incomplete. `scan.rs:979–991` |
| H3 | **Partial** | Direct failures wake the task, but later shared failures and subsequent stage selection remain unsafe. Findings 1–2 |
| H4 | **Partial** | Combined exclusions and candidate gaps work. Epoch publication still misses work. Finding 5 |
| H5 | **Partial** | Independent cold metadata is charged. Shared dependencies can still accumulate unlimited waiting state. Finding 6 |
| H6 | **Cause gone for the reported race** | Strong references precede dequeue and flight publication. `reads.rs:279–295`. Finding 7 covers premature discharge |
| H7 | **Cause gone for registry closure** | Dispatch closes during the terminal transition, queued indexes are cleared, and later registration is rejected. `scan.rs:1036–1044`, `reads.rs:228–231,395–409` |
| H8 | **Cause gone** | Settlement after termination cannot broadcast through `unlock`. `scan.rs:626–640,1048–1059` |
| H9 | **Cause gone for eviction** | Victims outlive the scan guard. Notification only estimates reclaimable memory. `scan.rs:690–715,775–787`, `resolve.rs:741–769` |
| H10 | **Cause gone** | Successful completion skips abandonment error construction. Unwind notification is protected. `scan.rs:148–155,1061–1068`, `handle.rs:39–40` |
| E4 | **Cause gone for shared remote dependencies** | Each slot charges its own inputs, without recursively summing descendants. `resolve.rs:267–275,348–350,575–576`. Finding 7 covers remaining lifetime gaps |
| E8 | **Partial** | Priority works for an already awakened explorer in the ordinary case. The original same-visit example remains. Finding 4 |

## Which runs findings apply here?

| Runs | Hostapi | Relevant hostapi lines |
|---|---|---|
| R1 | **Yes** | `resolve.rs:317,350,359,586–606` |
| R2 | **Yes** | `batch.rs:86–90,114–127,225–229`, `reads.rs:45–53` |
| R3 | **Yes, with a lender or an already populated slot** | `resolve.rs:205–228`, `batch.rs:150–161` |
| R4 | No | Promotion examines every accumulated input, including `More`. `resolve.rs:334–347,563–574` |
| R5 | **Yes, for fully lent leaves** | `resolve.rs:205–217,541–549`, `explore.rs:572–587`. A mixed miss discards the preliminary lent collection here |
| R6 | No | Surviving leaves retain individual reservations. `batch.rs:120–125,307–309`, `resolve.rs:257–263` |
| R7 | No | The flight retains the actual cell slot through completion. `reads.rs:89–96,279–295,315–364` |
| R8 | No | A finished leaf makes its member stale, and withdrawal rebuilds the surviving extent. `reads.rs:280–289,301–310`, `resolve.rs:357–364` |

## What I checked and found sound

- **Rows.** The snapshot fix correctly skips substituted children while continuing with siblings. I checked the pinned Vortex traversal implementation at `vortex-expr/src/traversal/mod.rs:154–180`. Combined exclusion subtracts from actual candidates, and waiter identity prevents removing a replacement task at the same position. I found no new silent wrong-row case.
- **Exactly one readiness transition.** `reads.rs:35–74` handles failure before, during and after parking. `Event::fail(self)` sets `FAILED` before its destructor decrements the count. The failed bit prevents that decrement or a later successful event from producing a second wake. The running bit assigns responsibility to the parking side when necessary.
- **Ordinary completion races.** The final completion cannot take the early-settlement shortcut. The scan lock protects the transfer from the woken list to runnable tasks (`reads.rs:366–382`, `scan.rs:626–640,1071–1077`). I found no lost final wake in that protocol.
- **Shutdown and destruction.** The registry closes under the scan lock, while abandoned slots, queued runs, removed tasks and eviction victims are destroyed afterwards. The pinned Vortex `external` constructor bypasses its panic-on-message check (`vortex-error/src/lib.rs:125–142`).

**State I would delete.** Now that every issued member has a strong slot reference, `Flight` need not keep both weak members and a parallel strong-reference vector. Store `(Span, Arc<Slot>)` together, sort those for delivery, and remove the impossible failed-upgrade branch at `reads.rs:355–360`. I would also remove the separate informed bookkeeping if readiness can be represented directly in the existing task queues. Keep the distinction between a task becoming runnable and its required operation succeeding. The remaining failure bugs depend on that distinction.