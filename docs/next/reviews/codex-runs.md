**I would hold the merge.** I found eight issues, including two ways to miss a required failure, an advisory condition that can stall output, and gaps in reservation and withdrawal. I found no new silent wrong-row case or double opening of a crossing leaf.

I reviewed `913a57ac..1e66cc2f`, hostapi through `b4532ec3`, and evidence through `d3f27894`. Code observations are verified by reading. The counterexamples below are inferred, without execution. No edits, builds, tests or subagents.

Paths are relative to `crates/scandal-next/src`. **H** denotes hostapi and **E** denotes evidence.

## Findings

### 1. High — A shared cell can fail after its required consumer has stopped listening

`reads.rs:93–108,113–125`, `resolve.rs:280–317,398–413,425–437`.

1. Batch B requires dictionary K and an unrelated read Z. An explorer also wants K as evidence.
2. K's bytes arrive. B's subscription to that run counts down successfully. Z remains outstanding.
3. The explorer opens K. Its parser fails, or returns `More` and the additional read fails.
4. K publishes its failure. B subscribed to the original run, and was never among the waiters that encountered K while it was opening.
5. The explorer ignores the optional failure. B remains asleep on Z indefinitely.

The run's successful delivery is earlier than the cell's final outcome. The new failure notification does not cover that interval.

**Why missed.** `tests/runs.rs:124–145` fails a physical input directly. `tests/models.rs:162–183` also fails the original read. Neither has a second consumer subsequently fail the shared parser.

**Smallest fix.** Keep a required consumer's failure subscription on each unresolved shared cell through its final outcome, including across `More`. Keep successful byte delivery counting down independently.

### 2. High — Changing filter order can discard a required failure

`batch.rs:90–96,112–129,235–240`, `ledger.rs:184–194`, `reads.rs:37–44`, `scan.rs:838–859`.

Register batch B for the first of two independent filters, A and C. While B waits, another batch changes the ledger sufficiently to put C first. Drop B's required A read.

The failure wakes B, but the waiter records only a bit. `Batch::run` chooses its condition again. It can now park on C before examining A's failure. If C rejects everything, B can finish successfully without reporting A's failure at all.

The host branch's sticky terminal error does not help until somebody actually reports the error.

**Why missed.** The dropped-read regressions use projection-only batches. The simulator injects a failing byte but does not require every failed required registration to reach the terminal result (`../tests/sim/oracle.rs:299–306,397–400`).

**Smallest fix.** Preserve the first required error on the task's waiter and consume it before choosing another stage. Keep the host's existing LIMIT exception. A smaller alternative is to retain the registered condition until that stage has been checked.

### 3. High — Advice can start a required read for an unbound private input

`resolve/column.rs:14–22,71–75`, `resolve.rs:179–184`, `batch.rs:149–159,183–185`.

Use a filter on A, advice on A, and project B. Let page-level evidence prove the required filter true after the cursor has already included A. Give A a leaf whose only input is a cold cell.

The private leaf contains `Dep::Unbound`. `Work::here` accepts it through the wildcard arm. It also accepts unresolved `Dep::Cell` inputs. The advice path consequently calls `drive` with `Class::Required`, binds the cold cell and waits for it. A failed read can now fail an otherwise answerable scan.

**Why missed.** The toy codec always gives each leaf a byte input (`../tests/sim/toy.rs:901–912`). The advice tests check whether evidence is requested before a bound exists, without combining a proven filter and an untouched value-only leaf.

**Smallest fix.** Make `here` reject unbound inputs, missing or failed runs and unresolved or failed cells. Advice also needs a path that declines evaluation if opening returns `More` requiring I/O.

### 4. High — Promotion overlooks dependencies appended by `More`

`resolve.rs:187–207,285–291,406–413,485–500`.

An optional cell A parses its header and requests cell B through `More`. B's read fails. Before the explorer revisits A, another task requires A.

A itself still has no outcome, so lookup returns the existing attempt. Promotion only visits `self.inputs.iter_mut().zip(inputs)`, where `inputs` is A's original declaration. B is beyond the end of that zip. Its failed attempt survives promotion and the required consumer receives the optional failure.

The old implementation examined every accumulated dependency on promotion.

**Why missed.** `tests/slots.rs:309–322` covers an input captured before first use. The `More` tests cover successful promotion or failure of a likely byte input. None promotes a parent between an appended child's failure and the parent's next visit.

**Smallest fix.** Bind initial unbound positions separately. On first required use, examine **all** accumulated dependencies and refresh failed optional attempts using their stored span or cell identity.

### 5. High — Lent projection bytes can remain resident without a reservation

`resolve/column.rs:14–22,85–105`, `explore.rs:243–247,567–585,696–713`, `batch.rs:90–108`.

Give each batch a small remote filter column and a large projected column with a lent payload and a missing header. Disable speculation through the cost policy. Leave the filter reads outstanding.

`Page::new` retains the lent payload immediately, including on mixed hits and misses. The first-stage estimate admits batches using the filter bytes. The projection has no urgency yet, so `refresh` skips its weight. Several parked batches can consequently retain large lent payloads outside `reserved`. They are also absent from `peak_bytes`.

This requires no buffer aliasing or exported array.

**Why missed.** `tests/runs.rs:42–54` verifies mixed lending and read counts with a tiny budget. The simulator checks an upper bound on the engine's reported peak, which cannot detect omitted charges (`../tests/sim/oracle.rs:379–389`).

**Smallest fix.** Charge lent bytes when taking ownership and transfer that charge when moving the page into a column or crossing slot. Alternatively, defer retaining the payload until its stage is admitted. Keep lending out of link runway.

### 6. Medium — Partial withdrawal loses the surviving pages' admission requirement

`resolve/column.rs:38–44,78–105`, `resolve.rs:140–159`, `batch.rs:119–126`.

A speculative projection P has two contiguous pages in one queued run. Filter A eliminates the second page. `refresh(true)` withdraws the whole run and clears its owner, releasing its reservation. The surviving page retains its urgency and an index into the empty position.

Now let the batch wait for another filter. Other work can consume the released memory. When P eventually becomes required, `unreserved()` returns zero because urgency is already present. `bind` constructs a new run and charges it without obtaining permission for those bytes.

**Why missed.** `tests/runs.rs:147–161` checks that the surviving read is shortened. It has no intervening stage or competing allocation.

**Smallest fix.** Rebind surviving positions when withdrawing the extent and preserve their reservation, or make admission count positions whose run owner disappeared. Urgency alone no longer establishes that memory is reserved.

### 7. High — A second consumer can issue a cell read while its first flight is still outstanding

`reads.rs:68–73,152–157,292–310`, `resolve.rs:329–336,485–500`.

A private page speculates on an undeclared shared dictionary K. Issue K, then let the page turn out to be plain and release its likely inputs. K loses its last slot owner.

The flight owns the run, but the run has only a weak reference to K's slot. Slot destruction removes the cell-table entry. Another batch requiring K before the first read returns creates a fresh slot and issues the same bytes again. Both flights are charged and the first result has nowhere to go.

This happens before either read completes, without eviction or memory pressure.

**Why missed.** `tests/models.rs:366–384` checks that the issued reservation survives withdrawal. It never reacquires the same cell during that interval. The simulator reports duplicate bytes separately without failing the seed (`../tests/sim/oracle.rs:537–546`).

**Smallest fix.** Keep an issued cell attempt discoverable through settlement. For a single-run cell, retaining its slot in the flight suffices. For multiple inputs, separate retention of issued results from demand for queued siblings.

### 8. Medium — A codec declining a likely input leaves its bytes in a neighbour's queued run

`resolve.rs:140–159,200–218`, `resolve/column.rs:100–103,120–150`.

Two private pages have adjacent likely byte inputs X and Y. Registration combines them. Complete their mandatory headers while the likely run is still queued.

The first page returns `More(X)`. The second returns `Ready`, clearing Y. The column now references only X, but `refresh(false)` refuses to shrink the run. The next sweep promotes and issues the entire X+Y extent as required.

Y can be much larger than X. A failure covering Y can also spoil X.

**Why missed.** `tests/runs.rs:183–195` has one likely input, which is lent. The tail-pruning test removes a leaf through filtering. The toy's likely inputs are cells rather than adjacent byte spans.

**Smallest fix.** Apply the same queued-extent reduction whenever referenced positions disappear, including after opening. Delete the `prune` argument to `refresh` if the same rule can cover both paths. Preserve issued extents.

## Instructions for the merge

The common base with hostapi is `913a57ac`. Evidence forked earlier, at `3e29fcfd`. Port its incremental evidence changes selectively.

| Conflict | Which side should win |
|---|---|
| Registration and flights | **Runs** `reads.rs:248–313`. Keep the two indexes, direct run identity and pin-before-dequeue. Preserve H's transport lifetime guarantee for cells with the correction in finding 7. Delete the old member and promotion machinery. |
| Required failures | **Hostapi** `scan.rs:972–990` for terminal behavior and LIMIT. Keep runs' direct subscription protocol, with findings 1–4 fixed. H's final slot check alone cannot see private leaves. |
| Memory | **Hostapi** `resolve.rs:267–272` for charging metadata from request. Implement this on runs at creation or registration. Remove the cell-specific additional reservation at `reads.rs:305` and corresponding conditional discharge at `:145`. Keep one charge throughout. |
| Eviction and shutdown | **Hostapi** `resolve.rs:741–769`, `reads.rs:395–410`, `scan.rs:1036–1069`. Detach under locks and destroy outside them. Adapt the eviction weight to include retained run bytes. Clear both new queue indexes on close. |
| Evidence application | **Evidence** `evidence.rs:215–257`, `explore.rs:322–325,764–766`. Keep pending and ready sources, immediate application and reconsideration of demand. Preserve runs' consuming cursor and private column representation. |
| Waiting | **Evidence** `reads.rs:26–59`, `resolve.rs:753–779` for first-event evidence waits and stale-subscription cleanup. **Runs** `reads.rs:27–65` for data waits. Apply stale cleanup to run subscriptions as well as opener subscriptions. Preserve the final readiness check before parking. |
| Dispatch | **Hostapi** `scan.rs:643–669,729–748,1082–1125`. Apply informed evidence before optional dispatch. Mark an explorer informed when its event precedes parking, too. Pass the optional-dispatch restriction through physical neighbour selection as well as seed selection. |
| Declarations | Keep one implementation of the declaration table. Prefer E's `Declaration` cleanup and ready-cell shortcut (`resolve.rs:76–114`). Retain successful values without creating demand. Remove the parallel `held`/`declared` implementations. |

## Checked and found sound

- **Row coordinates and cuts.** The physical boundary still divides the cursor and its knowledge together. A crossing leaf keeps its original coordinates, and decoding computes each batch's relative piece and mask independently (`explore.rs:425–439,599–625,678–694`, `batch.rs:377–387`).
- **Private ownership.** Moving a unique plan's leaf or cloning the description of a shared plan preserves the codec and inputs. I found no path that publishes a private leaf to two batches or continues using it after transfer (`explore.rs:696–713,817–823`).
- **Repeated crossings.** `Page::Cut` returns the existing slot on another split. The opening claim is made under its mutex, and the codec runs outside it (`resolve/column.rs:25–35`, `resolve.rs:425–465`).
- **Input order.** Sorting missing spans leaves the original dependency positions intact. Slicing uses the run's physical start, and `More` appends without disturbing preceding inputs (`resolve.rs:140–175,200–209`).
- **Ordinary registration and parking races.** Publication and subscription use the same run lock. The parked and failed bits handle direct completion before or after parking. Waiter identity rejects stale wakes at reused task positions (`reads.rs:27–65,93–125`, `scan.rs:425–435,1066–1076`).
- **Flight visibility and partial responses.** Issue increments the flight count before removing queued entries. Completion validates the entire response length before slicing it. A short response becomes an error for each run. I found no false interval of zero outstanding work in the normal delivery path (`reads.rs:302–320,349–375`).

I would keep the private-leaf representation and run-based registry. The remaining problems concentrate in the lifetime of demand, failure subscriptions and reservations when a dependency changes state.