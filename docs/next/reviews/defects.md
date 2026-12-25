The strongest case for one owner is the history of **publishing work, waiting for it, and withdrawing it**. The same mistakes survived several rewrites, including rewrites that passed Loom and thousands of simulated scans.

The brief overstates the reach of that remedy. A single owner can still lose a required error, resurrect a deleted row, use a false proof, buy an unnecessary read, or admit an unbounded amount of work. Most of those mistakes have perfectly sequential counterexamples.

I read the requested documents, the three branch histories and relevant core source. I made no changes and ran no builds or tests. The test results below are those recorded by the authors.

## Reading the catalogue

- **Main** is `ngates/scandal-next` at `c5358862`. **Base3** is `ngates/sn-base3` at `2b688b2b`. **Wait** is `ngates/sn-waitmodel` at `fb6a7df1`.
- **F** means fixed on Main. **B** means fixed on Base3, with the fix absent from Main or the defect specific to that development line. **D** means fixed in the D38 runs implementation. **X** means fixed in an experiment only. **O** means open in the applicable implementation. **O?** means a credible counterexample from reading, without a recorded reproduction. A qualification in the row takes precedence.
- **T** means a regression test, **S** a simulator or threaded oracle, **L** Loom, **R** reading, **M** measurement or trace. Several findings were first found by reading and subsequently reproduced.
- **S-lock** is the scan-state mutex. **Q** is the reads registry mutex and its queue and flight indexes. **K** is a slot's state mutex and published outcome. **C** is the cell-table mutex and retention list. **W** is the waiter, its atomic count or flags and the wake list. **G** is the ledger mutex and its observations. Names vary between revisions. A dash means the defect needs no stale concurrent view.
- Document paths are abbreviated. `B` = `docs/next/BOARD.md`, `R/` = `docs/next/rounds/`, `C/` = `docs/next/reviews/codex-`, `V/` = `docs/next/reviews/`, `3/` = `/mnt/nvme/sn/base3/docs/next/rounds/`, `W/` = `/mnt/nvme/sn/waitmodel/docs/next/rounds/`. Append `.md` to each stem before the line number.
- I count distinct failure mechanisms, including demonstrated defects in physical work, separately from repeated sightings, consequences and deliberately injected faults. I separate the stopped wait model at the end. Reader implementations, adapter-only errors and faulty test oracles are excluded.

## Catalogue

### A. Readiness, waiting and notification

| # | What goes wrong | Mutable facts and who acted on the wrong view | Found | Source | State |
|---:|---|---|---|---|---|
| 1 | A valid scan fails with “a cell needs its own value”. | `run` publishes `K.outcome` outside Q. `drive` sees running on its first pass and done on its second, subscribes to nothing and diagnoses a cycle. | M T | B:317,99 | F |
| 2 | The engine reports stuck while a read is being trimmed and requeued. | Q temporarily removes a run. The idle checker samples `queued` and `flights` during the gap. | S | B:663 | F |
| 3 | Failure of A can leave its waiter asleep forever after private dependency B disappears. | A clears K's inputs, withdrawing B's last owner. B's subscription disappears without decrementing W. | R T L | C/visit:16–19, R/identity:56 | F |
| 4 | Retrying a failed speculative read with lent bytes waits for an event that will never arrive. | Resolver increments `missing` before discovering `Lent`, retaining both the phantom event and the old charge. | R T | C/visit:28, R/identity:57 | F |
| 5 | A waiter can wake twice before it parks. | Failure, last-event decrement and parking were separate W transitions. Two publishers could both win. | L | R/runs:17 | D |
| 6 | A reader pump has to poll to discover newly registered reads. | Q gains work without publishing a corresponding host notification. | R | B:160,383 | F |
| 7 | Taking exactly a full batch of reads can leave further work queued and all readers asleep. | The pump consumes its notification. `take_reads` fails to announce the remaining Q entries. | T | B:366,383 | F |
| 8 | A withdrawn first run hides the next live task and the worker returns no reads. | Q remembers the task ID of a discarded candidate before it has committed the first flight. | S T | R/hostapi:132, R/link:101 | F |
| 9 | One runnable task repeatedly wakes additional workers. | Each completion uses the whole S-lock ready count and newly idle pollers, including work announced previously. | R T | V/concurrency:60, R/corefix:10 | F |
| 10 | One split remainder is announced twice. | Claiming a split and finishing exploration both count its publication in S-lock. | T | R/corefix2:15 | F |
| 11 | A host that merges notifications into one pending bit can strand the second batch. | S-lock `woken` counts notifications as workers already coming. The host coalesces them and a later delivery deducts a nonexistent worker. | R T L | C/corefix:24, R/corefix2:8 | F |
| 12 | An unpolled worker can consume the only permission to resume, leaving active peers asleep. | The targeted wake protocol assigns work to a particular idle worker without knowing whether that worker will poll again. | R T | C/datafusion:25–38, R/hostapi:59 | F |
| 13 | A single useful event produces a crowd of empty worker steps. | The broadcast protocol exposes a level of readiness to every sleeper, even when only one can claim work. | M S | B:228, R/wakecount:3,13–15 | O, accepted trade-off |

### B. Host ownership, shutdown, panic and re-entry

| # | What goes wrong | Mutable facts and who acted on the wrong view | Found | Source | State |
|---:|---|---|---|---|---|
| 14 | A multithreaded host cannot reconstruct ordered output. | S-lock establishes delivery order, but workers return batches without the sequence established there. | R | B:160,241 | F |
| 15 | Completing a read on the wrong scan can install unrelated bytes of the same length. | Two Q instances reuse a numeric read ID. Completion checks that number and length without owning the issuing scan. | R | C/host-api:254, R/hostapi:11 | F |
| 16 | Dropping a read request can leave a flight outstanding forever. | Q owns the flight, but the former copyable request ID has no abandonment action. | R T | C/host-api:254, R/hostapi:11 | F |
| 17 | A replaced file can mix old metadata with new payload or resident bytes. | Host object number and range identify the bytes. Neither lending nor subsequent reads establish the same immutable revision in the core. | R | V/primitives-critique:191–199, C/keys:82 | O?, host contract |
| 18 | A codec panic strands other workers. | A claimed S-lock task leaves without finishing, closing or waking its peers. | T | B:366,382 | F |
| 19 | A panic while taking or completing reads also strands workers. | I/O entry points consume Q news outside the guard that protects `step`. | R T | V/concurrency:42, R/corefix:9 | F |
| 20 | An explorer panic leaves the active explorer count elevated. | The worker increments `claimed` and `exploring.0` under S-lock and bypasses their ordinary return path. | R | C/explore:108–114 | O?, terminal bookkeeping |
| 21 | Wake callbacks serialize and can deadlock on re-entry. | The engine calls host code while holding the wake mutex. The callback needs the same guard. | R T | V/concurrency:85, R/corefix:13 | F |
| 22 | A second panic during emergency notification aborts the process. | The closing path invokes the same panicking callback while unwinding the first failure. | T | R/corefix2:9 | F |
| 23 | Panicking on the first notification can strand the second worker. | S-lock deducts two idle workers before calling either callback. Emergency close sees neither still waiting. | R | C/visit-fixes:7–8, R/hostapi:12 | F, broadcast contract |
| 24 | Dropping a live read during unrelated unwinding can cause a second panic and abort. | `Read::drop` enters ordinary settlement with `ended=false` and invokes a notifier while the thread is already unwinding. | R T | C/hostapi:162, C/hostapi2:150 | F |
| 25 | Even a successfully completed read allocates an abandonment error and can panic. | `Drop` constructs the error before testing whether `flight` was already taken. | R T | C/hostapi:154–160, R/hostapi:145 | F |
| 26 | One worker sees failure and the others see successful EOF. | The first observer consumes the shared terminal error. Later observers see only an ended scan. | R T | C/datafusion:40, R/hostapi:13 | F |
| 27 | A worker receives a new read after another worker has observed termination. | Cancellation sets S-lock `end`, unlocks, then closes Q. Issue runs between those transitions. | R T | C/hostapi:104–110, R/hostapi:143 | F |
| 28 | Closed scans retain queued work, accept further registration and can panic again evaluating stale bounds. | Q's `closed` flag neither clears its indexes nor gates registration. Dispatch checks that queue before the sticky terminal result. | R T | C/hostapi:112–114, C/hostapi2:147 | F |
| 29 | Dropping a read after cancellation can deadlock its host. | Settlement broadcasts again after `end`. The dropping thread may already hold the host's work-queue mutex. | R T | C/hostapi:122–136, C/hostapi2:148 | F |
| 30 | Cancellation and panic leave stale wake records alive. | Dropping parked tasks fires their events into the W list after the last normal drain. | R T | C/visit-fixes:19–20, R/identity:75 | F |
| 31 | Eviction during notification can deadlock in a format destructor. | S-lock `unlock` asks a supposedly observational admission question. It trims C and destroys victims while S-lock is still held. | R T | C/hostapi:140–150, C/hostapi2:149 | F |

### C. Failure identity, retry and advice

| # | What goes wrong | Mutable facts and who acted on the wrong view | Found | Source | State |
|---:|---|---|---|---|---|
| 32 | An ordered scan without a limit hides its first required failure behind an earlier unfinished batch. | S-lock stores the error as an ordinary positional `Finished` entry. A later head error may win. | R T | C/hostapi:25–37, R/hostapi:141 | F |
| 33 | A failed required leaf waits indefinitely for another input. | W waits for all events. Direct leaf delivery records the failure without making the task runnable immediately. | R T | C/hostapi:39–51, R/runs:17 | F |
| 34 | A late subscriber to an already failed crossing page parks on a second input. | Registration examines remaining run events without publishing the previously installed required failure to the new W. | T | R/runs:32 | D |
| 35 | A consumer observes a failed run while the corresponding cell still appears retryable or unfinished. | Run outcome and K's attempt failure are published under different monitors. | L | R/runs:17 | D |
| 36 | An actual required failure is silently retried as speculative. | B fails while required. Delivery of A's own bytes clears A's urgency. The next sweep infers the old demand from the new urgency. | R T | C/visit:26, R/identity:57 | F |
| 37 | A failed optional load permanently spoils a later required use. | C keeps the failed attempt under the value's identity. Required lookup reuses it. | R T | C/keys:61, R/identity:23 | F |
| 38 | A failed optional byte input poisons a required cell even though the cell itself says it has not failed. | The error is in K's unparsed dependency. `is_failed()` consults only the published cell result. | R T | C/identity-code:51–56, R/identity:41 | F |
| 39 | A lent leaf captures an optional slot before failure and inherits that error on its first required use. | The first-use path sets `insisted` on preassembled inputs without refreshing failed dependencies. Only the promotion path refreshed them. | R T | C/visit-fixes:10–11, R/identity:73 | F |
| 40 | Promotion misses failed optional children requested through `More`. | D38 walks the original declaration and accumulated inputs together. The appended positions fall outside that traversal. | R T | C/runs:51–63, R/runstests:13 | O, D38 only |
| 41 | A required consumer waiting on K and Z sleeps through K's later parse or `More` failure. | Delivery exhausts K's ordinary W event. Another opener subsequently fails K while the consumer remains parked on Z. | R T | C/runs:9–23, R/runstests:7, 3/base3:12–13 | B, open in D38 |
| 42 | Reordering filters can turn a failed required read into successful empty output. | W remembers a failed bit without the error. G changes the winning condition. The resumed batch evaluates C, rejects everything and never inspects failed A. | R T S | C/hostapi2:29–31, R/runstests:9,51 | O |
| 43 | A synchronous reader can block on a further read after a required failure is already known. | Failure wakes the task but does not install an error in S-lock. `step` still issues from Q before starting that task. | R | C/hostapi2:33–42 | O? |
| 44 | A failed mandatory footer disappears behind an outstanding optional zone read. | The failed refinement is `Done`, so the explorer omits it from `wants` and parks before inspecting its outcome. | R T | C/evidence:11–23, R/evifix:7,18 | B |
| 45 | An error encountered after a useful prefix can disappear or cause a second traversal. | `Explore` records a retry of the region instead of preserving its error and position. It assumes the next traversal fails identically. | R | V/simplicity:93–97 | O? |
| 46 | Advisory filtering starts required I/O and can fail an otherwise answerable query. | `is_here` mistakes an installed input list or unbound private position for successful resident data. The advice path drives it as `Required`. | R T S | C/hostapi2:44–50, R/runstests:11,52 | O |
| 47 | Even genuinely resident initial inputs allow advice to initiate more reads. | An opener invoked for advice returns `More`. Ordinary settlement installs the extra requests without preserving the read-only restriction. | R | C/hostapi2:52–56 | O? |
| 48 | A bad speculative neighbour can make a good required range fail. | Q merges several purposes into a physical flight. Settlement distributes a single flight error to required slices that might succeed independently. | R | C/host-api:155, C/runs:111–113 | O?, transport-dependent |

### D. Demand, urgency, publication and withdrawal

| # | What goes wrong | Mutable facts and who acted on the wrong view | Found | Source | State |
|---:|---|---|---|---|---|
| 49 | A required promotion is lost and its bytes stay speculative. | K is raised before its run exists in Q. Registration uses the earlier urgency captured by the sweeping worker. | R T L | V/concurrency:9, R/corefix:7,20 | F |
| 50 | Bytes first described as likely stay speculative after the parser requires them. | `More` moves the input without updating its registered urgency. | R T | V/concurrency:67, R/corefix:11 | F |
| 51 | Another issuer dispatches obsolete reads while a tighter bound is being checked. | `checked.swap(epoch)` publishes success before exclusion and withdrawal finish. The other issuer skips the check. | R | C/hostapi:67, R/hostapi:136–138 | F |
| 52 | New reads escape an already completed tightening check. | A worker registers in Q before parking in S-lock. The checker sees no owner, publishes the new epoch, then the old batch parks. | R | C/hostapi2:78–84 | O? |
| 53 | A ready batch's speculative projection escapes tightening even with one worker. | The epoch check iterates parked entries. A completed filter moves its owner to ready while its projection remains in Q. | R | C/hostapi2:86–90 | O? |
| 54 | Partial exclusions leave unnecessary pieces of a queued batch eligible. | Withdrawal is largely at owner or batch granularity. Dispatch retains the original extent when some candidates survive. | R S | C/registry:36, R/dispatch:124 | O |
| 55 | A synchronous reader gets optional B before the explorer can use A to eliminate B. | `step` prioritizes Q over an explorer newly runnable in S-lock. | R T | C/evidence:122–134, R/hostapi:150 | F, ordinary awakened case |
| 56 | An early arrival misses the preference for an informed explorer. | Completion occurs before parking. That ready-publication path omits S-lock `informed`. | R | C/hostapi2:68, 3/base3:6 | B |
| 57 | An explorer loses its preference without running. | Scheduler removes the `informed` mark before it knows whether admission can give the explorer a grant. | R | C/hostapi2:69, 3/base3:6–7 | B |
| 58 | A restricted dispatch still takes optional reads. | Q checks the seed's class, but neighbour grouping and earlier joining already admit speculative members. | R | C/hostapi2:70, 3/base3:7 | B |
| 59 | Dropping a task leaves its declared index or dictionary queued. | A declaration's strong K reference is indistinguishable from a live request in the registry. | T | R/evidence:17,23, R/runs:33 | B/D |
| 60 | An issued input keeps withdrawn siblings and their child indexes wanted. | Flight ownership pins K. Q interprets that pin as demand for every unresolved input of K. | R T S | C/evidence:90–102, R/evifix:11,21 | B |
| 61 | Narrowing a column issues an unused dictionary. | D38 retains a cell slot after removing its last selected page. | T | R/runs:35 | D |
| 62 | Pruning the tail still issues the entire original extent. | The queued run retains its original member positions after the owner's selection shrinks. | T | R/runs:17 | D |
| 63 | A codec declining a likely trailer still causes it to be fetched as required. | D38 clears Y, retains X, then `refresh(false)` refuses to shrink X+Y before promotion. | R T S | C/runs:105–117, R/runstests:21,57, R/lifetimes:38–41 | X, open in D38 |
| 64 | A second consumer reissues a dictionary while its first read is still outstanding. | D38 flight pins the run and its bytes, but only weakly identifies K. Dropping the last client removes the attempt from lookup. | R T S | C/runs:91–103, R/runstests:20,56 | O, D38 only |
| 65 | A promoted speculative cell rereads data already being fetched. | Promotion searches registered bytes without finding the original derived-value attempt. | R T | C/keys:56, R/identity:22 | F |
| 66 | `More` probes or fetches a lent likely input twice. | D38 matches likely positions incompletely and binds a fresh input for the same span. | T | R/runs:35 | D |
| 67 | A cut loses an optional dictionary needed by a lent crossing page. | The cut transfers page ownership without pinning its cell inputs through the handoff. | T | R/runs:34 | D |
| 68 | Successfully delivered dictionary bytes are discarded and fetched again before projection. | Early rejection or withdrawal drops the last request. Retention covers parsed outcomes but misses delivered, unparsed inputs. | M T S | B:237, C/evidence:104, R/evifix:12–14,22 | B, historical fix regressed |
| 69 | A required consumer leaves but its remaining optional work keeps required priority. | K and Q cache the maximum urgency ever observed. Dropping one demand need not recompute the maximum of those still live. | R | C/lifetimes:23, C/registry:36 | O? |
| 70 | A head waiting for evidence can lose every issue opportunity to later batches. | Q orders class before position. Later required work outranks evidence actually blocking the head. | R | C/roles:67 | O? |
| 71 | Retrying a succession of stale groups accumulates quadratic temporary storage under Q. | Each failed grouping keeps its previously upgraded prefix in `unused` while retrying the remaining suffix. | R | C/hostapi2:123–137 | O? |

### E. Retention, physical memory and admission

| # | What goes wrong | Mutable facts and who acted on the wrong view | Found | Source | State |
|---:|---|---|---|---|---|
| 72 | A scan with a small memory limit can still accumulate a separate 64 MiB cell cache. | C has an independent capacity outside S-lock admission and the scan budget. | T | B:366,381 | F |
| 73 | Unreachable dictionaries stay cached even when no plan can ever request them again. | C's kept list owns the last cell identity and treats it as reusable until pressure. | M | B:847 | F |
| 74 | A resurrected slot can fall out of retention permanently. | Trim moves a slot out of C's kept list. A concurrent weak upgrade still sees `listed=true` and omits reinsertion. | R | V/concurrency:74, R/corefix:12 | O? |
| 75 | Private inputs survive for the entire scan, potentially quadratically many. | An ancestor's `stay` or shared designation propagates down K dependencies that are actually private. | R T | C/keys:42, R/identity:20 | F |
| 76 | Evidence resolves and releases an input before its field's declared lifetime begins. | C can evict the dictionary between finishing evidence and creating the field visit that was supposed to hold it. | R T | C/identity-code:37–42, R/identity:39 | F |
| 77 | A dictionary larger than the budget can be evicted and reopened for successive batches. | Admission and C disagree about future users once the current K references disappear. An over-budget head can repeat the cycle. | R | V/primitives-critique:133–148 | O?, mitigated by declarations |
| 78 | A derived value outlives the input storage it still references and loses its charge. | Settlement releases K's input weights even though the result retained the supplied input `Arc`. | R T | C/keys:49, R/identity:21,26 | F for declared wrapper retention |
| 79 | Cloning an inner buffer or array escapes even the repaired charge. | Alias detection consults the outer `Arc` count. A value retaining its inner allocation is invisible to that test. | R M | C/identity-code:44–49, R/identity:26–27 | O |
| 80 | An unrelated temporary borrower makes a derived value retain an input unnecessarily. | A concurrent worker changes `Arc::strong_count` while settlement infers ownership from it. | R | C/visit:46–51 | O? |
| 81 | A small slice pins a large coalesced allocation for which almost nobody pays. | Q allocates the backing. K accounts for surviving logical slices. The last small owner keeps the entire buffer alive, up to 86 MB unaccounted in the study. | M T S | R/identity:142–155, R/lifetimes:15–16,47–54 | X, open in engine |
| 82 | Overlap and bridged gaps make the physical charge differ from the sum of requested bytes. | Q merges reservations using logical extents without transferring a single exact physical allocation charge to the flight. | T S | R/runstests:65, R/lifetimes:15–16,31–34 | X |
| 83 | A parked batch keeps a whole decoded column for one surviving row. | A `More` wait occurs after the leaf reservation is released and before the cached whole array is compacted. | R T | C/explore:54–65, R/explorefix:11,19 | F |
| 84 | Even compact decoded arrays can remain live outside the budget. | Batch cache owns arrays after K discharges its inputs and opened value. The slot counter no longer observes them. | M S | R/identity:162, R/runstests:68, R/lifetimes:37 | X |
| 85 | Ordered output held behind a stalled head disappears from the reported peak. | Admission consults the separate finished-output total while the peak counter omits it. | T | R/lifetimes:20,27–29 | X |
| 86 | A refined file plan remains live after its charge is removed. | The outer `Arc` returned from K dies. The `Visit` retains the inner `Arc<Plan>` and continues exploring it. | M T | R/membreach:20,26 | F |
| 87 | Arrived, unwanted metadata fills the link window indefinitely. | K retains bytes in `pending` until parsing or eviction, although there is no outstanding transfer or user. | R T | V/concurrency:26, R/corefix:8,21 | F |
| 88 | Retained unparsed metadata disappears from the peak measurement. | Moving it out of `pending` also removes it from the opened-byte-based peak despite its surviving reservation. | T S | R/corefix2:11, R/membreach:16 | F |
| 89 | Cancelling a batch immediately creates fictitious link capacity. | Dropping its K inputs deducts in-flight bytes from runway while the physical flight is still using the device. | S M | B:663 | F |
| 90 | A read leaves the queue with no charge before reaching the host. | Q removes a weak member and unlocks before obtaining its strong pin. The last consumer withdraws and discharges K in between. | R T L | C/hostapi:90–102, R/runs:17, R/hostapi:146 | F |
| 91 | An outstanding flight loses its charge even when the flight has a strong slot reference. | Failure of a sibling or successful opening clears K's inputs and zeros its weight. The flight still owns the storage obligation. | R T | C/hostapi2:114–117, 3/base3:10–11 | B |
| 92 | Lent projections, crossing pages and lent `More` inputs sit in memory without reservations. | Lending installs buffers in cursors or slots before demand. `charge` treats some lent inputs as zero because they need no transfer. | R T S | C/hostapi2:115, R/runstests:15,54, R/lifetimes:12–14 | B for host, X for runs |
| 93 | Many independent cold metadata requests can be queued without consuming memory. | Parked explorers return their grants. The old K accounting begins on arrival, leaving Q's outstanding bytes unreserved. | R T S | C/hostapi:71–88, R/hostapi:147, R/runstests:66 | F, D38 experiment X |
| 94 | Shared metadata is charged twice. | `awaited()` recursively sums two parents' views of the same child instead of charging once at that child. | R | C/evidence:63–65, C/hostapi2:151 | F |
| 95 | An unresolved child is omitted from a parked explorer's grant. | `awaited()` stops at the parent's `reserved` flag after its own bytes arrive, skipping the outstanding descendant. | R | C/evidence:66–72, C/hostapi2:151 | F |
| 96 | An entire directory can park behind one small shared index. | Every new dependency adds zero incremental bytes. S-lock excludes parked explorers from its ready bound and returns their grants. | R | C/hostapi2:92–106 | O? |
| 97 | Ordered zero-column output builds arbitrarily many finished groups behind a blocked head. | Finished empty structs contribute zero buffer bytes and are absent from the work-count admission bound. | T | R/huntfix:37–39 | O |
| 98 | A partial withdrawal admits surviving pages without enough memory. | D38 releases the run reservation but keeps its urgency on survivors. A later sweep treats admission as already done. | R T | C/runs:79–89, R/runstests:17–19, R/lifetimes:38–41 | X, open in D38 |
| 99 | A crossing page briefly counts twice at opening. | The opening result gains its charge before K releases its inputs. One 128-byte page reports 256. | T S | R/runs:37 | D |
| 100 | Speculation can double a full queue or two workers can spend the same free bytes. | The check of free credit and increment of the shared reservation are separate operations. Some likely inputs bypass the check. | R T | C/lifetimes:33, R/lifetimes:19,42 | X for speculative runs |
| 101 | Required follow-on reads exceed the admission granted to their stage. | `More` adds dependencies after the original estimate and bypasses the ordinary unreserved-stage gate. | R | R/lists:93–97, R/lifetimes:42–44 | O |
| 102 | A dynamic recheck retains every historical prefix of its tables. | Each new arrival saves another snapshot containing all earlier ready tables, including incompatible or unrelated ones. | R T | C/evidence:74–86, R/evifix:10,20 | B |
| 103 | A dynamic recheck can retain a table after its charge is released. | The saved proof holds a table value without its K slot, so eviction and accounting cannot see that user. | S T | R/lifetimes:21–23, R/evifix:20 | B |
| 104 | Validity pages accumulate through a wholly excluded region. | The cursor advances its row position without advancing or dropping the corresponding leaf queues when no batch is made. | T | R/nested:74,76 | F |
| 105 | Validity pages still accumulate after one surviving prefix. | The existing cut remains open across later exclusions. It pins every intervening page until another survivor or the end. | T | R/huntfix:33–35, 3/base3:17–18 | B |
| 106 | Parked leaves keep entire page plans alive unnecessarily. | D38 retains the owning plan after moving the leaf description into a batch. | T | R/runs:138 | D |
| 107 | A prefix query constructs every footer cell and holds the directory's full plan up front. | Directory construction materializes the footer collection before any S-lock demand or limit decision. | R T | C/directory:29–37, R/directoryfix:11 | F for eager footer construction |
| 108 | Several scans can independently exceed a supposedly shared hard budget, or deadlock if the host enforces it strictly. | Each S-lock exempts its own head. No shared account owns exported batches and the next minimum input. A 3,072-byte example needs 5,264. | R M | C/grant:8, R/merge:77–90 | O, D44 boundary |

### F. Row coordinates, plan identity and input contracts

| # | What goes wrong | Mutable facts and who acted on the wrong view | Found | Source | State |
|---:|---|---|---|---|---|
| 109 | A limited scan with one byte of memory loses every row on three simulator seeds. | The record identifies the interaction of LIMIT and admission. It does not isolate the specific state transition. | S | B:157 | F by T3 |
| 110 | Evidence from one node removes rows belonging to another. | — `Recheck::excluded` returns a range without clipping it to the node's coordinates. | T | B:366,380 | F |
| 111 | A projection, count, successful proof or empty projection bypasses deletes and returns deleted rows. | — Visibility is attached to optional field descent. The walk never visits the omitted field, or visits it too late. | R T S | B:366, C/host-api:251, C/directory:9–27, R/explorefix:14,20 | F |
| 112 | A short field panics or is accepted against a longer parent. | — Parent row count and child's declared length are checked inconsistently when descending. | T | B:366,374 | F for ordinary fields |
| 113 | A short empty struct silently synthesizes extra rows. | — The projection builder makes the parent's number of empty structs without validating the empty child's length. | T | R/nested:70 | O |
| 114 | Splitting at a gap resurrects a deleted row. | `Ahead.near` and `far` contain different knowledge. The splitter divides the cursor at `cut` and the left task's coverage at the next candidate. | R T | C/explore:16–27, R/explorefix:9,18 | F |
| 115 | An optional parallel split fails a scan on a child that was entirely pruned. | — The splitter constructs a speculative child to discover a boundary without first checking candidate coverage. | R T | C/explore:37, R/explorefix:10,18 | F |
| 116 | A condition compiled against `(a,b)` is used on `(b,a)` and reads or proves the wrong field. | — Ordinals are reused without tying the bound condition to the exact root schema. | R T | C/identity-code:23–28, R/nested:71,76 | F |
| 117 | A refinement silently changes the field type or schema. | — `Visit::refined` checks row count without establishing dtype equality with the replaced node. | R | C/identity-code:26, R/integrate:10 | F |
| 118 | A concat child with swapped fields returns another field's values. | — Descent trusts the child's declared shape after checking only its extent. | R T | R/huntfix:17–19 | B |
| 119 | A struct accepts a nullable child under a non-nullable field or an incompatible validity child. | — The parent schema and the field or validity edge are validated independently. | R T | R/huntfix:19, 3/base3:17 | B |
| 120 | One plan node standing for two different fields is mistaken for a single visit. | The visit memo identifies a location by allocation and base while omitting depth. A second descent reuses the wrong binding. | R T S | C/visit:10, R/identity:55,61–62 | F |
| 121 | Two different derived values silently become one cache entry. | C uses a reader-supplied key and result type as semantic identity. Different derivations can collide and the first result wins. | R T | C/keys:9–35, R/identity:16–18 | F, allocation identity |
| 122 | A parser or codec can panic by indexing a value as bytes or using the wrong result type. | — Positional erased input arrays let the declared request and its consuming accessor disagree. | R T | R/arrowfmt:28, R/handles:105–108 | B, typed requests |
| 123 | A parser can repeatedly request a continuation that the binding layer never exposes. | — `More` after a filled trailing `Option` is accepted although the next binding cannot consume it. | R T | C/handles:45–57, R/apifix:16–21 | B |
| 124 | An overlong decoded array is accepted because the requested slice fits. | — The array path validates after slicing and loses the full leaf-length invariant. | R T | C/handles:95–105, R/apifix:37–41 | B |
| 125 | A codec returns an array of the wrong dtype or nullability and the scan succeeds. | — The declared leaf, codec and actual array carry independent type claims. | R T | R/apifix:37–45 | B |
| 126 | A lazy concat or refinement can descend forever without reducing its range. | — The walk has no ancestor identity for a range-preserving descent. A two-node cycle repeatedly reconstructs the same work. | R T | R/huntfix:25–27 | B |
| 127 | Cyclic cells leak inputs and can remain pending forever. | K dependencies form a strong reference cycle. Lookup and opening previously allowed the edge back to an ancestor. | R T | C/keys:66, R/identity:24,28, R/runs:34 | F/D |
| 128 | A format producing fresh cells forever or returning endless otherwise legal `More` steps never terminates. | — Identity-cycle detection cannot recognize an unbounded succession of distinct identities. | R | R/identity:28–29 | O?, format contract |
| 129 | Coalescing on the last possible object ID overflows. | — The range search forms its upper bound by adding one to `u32::MAX`. | T | R/runs:36, R/huntfix:31 | B/D |
| 130 | Splitting near the end of the row address space overflows. | — The splitter adds the candidate length to an address before checking the remaining distance to `u64::MAX`. | T | R/huntfix:31 | B |

### G. Evidence, null semantics and visibility of predicates

| # | What goes wrong | Mutable facts and who acted on the wrong view | Found | Source | State |
|---:|---|---|---|---|---|
| 131 | Statistics beneath a nullable ancestor prove rows true even when the ancestor may be null. | — The zone satisfaction rule uses the descendant's all-NaN or non-null facts without the ancestor's validity. | R T | R/nested:68,76 | F |
| 132 | Exact filtering through a nested selection loses parent nulls. | — Rebuilding the selected field drops intervening struct validity. The expression receives different values from projection. | R T | R/nested:69,76 | F |
| 133 | Dictionary evidence excludes rows because it conflates a null parent with a null descendant. | — Proof evaluation substitutes one null case for distinct possible first-null positions in a field path. | R T | R/nested:69,76 | F |
| 134 | Attaching validity to a concat or unopened plan silently has no effect. | — The validity setter accepts shapes that never consume its bitmap. | T | R/nested:72,76 | F |
| 135 | `struct IS NULL` reads and can fail on irrelevant payload. | — The dependency walk descends to the child value although only the struct's validity is needed. | T | R/nested:73,76 | F |
| 136 | Replacing a dynamic predicate with a looser one permanently loses rows. | `Known` unions exclusions and never reopens them. The host's generation flag says changed, without establishing implication. | R T | V/pruning:35–46, R/corefix:15,25 | F under tightening contract |
| 137 | Negating a tightening comparison lets a growing predicate discard rows permanently. | — The compiler accepts a dynamic comparison without tracking polarity through negation. | R T | V/pruning:48–49, R/corefix:15,25 | F for recognized forms |
| 138 | A dynamic comparison with no value yet excludes everything through its false default. | The snapshot treats `unset` as an ordinary false predicate. Permanent knowledge consumes it before the first bound. | R T | V/pruning:50–52, R/corefix:15 | F |
| 139 | An optional evidence evaluation error fails the whole scan. | — The proof path propagates its evaluation error as a required execution failure. | R T | V/pruning:60, R/corefix:16 | F |
| 140 | Rejected or wrong-type evidence still proves there are no nulls, producing wrong rows. | The proof path records failure but a separate null-count path still inserts `NotNull` into `Known`. | R T | C/identity-code:16–21, R/corefix2:7 | F |
| 141 | Advisory filtering under a hard LIMIT can underfill the requested result. | — The engine counts delivered candidates toward the limit before the host's authoritative predicate removes false positives. | R | C/host-api:255, R/hostapi:16–17 | F |
| 142 | Advisory evaluation bypasses a necessary guard and throws, for example on division by zero. | — An advisory expression can be fallible and run before the required condition that makes it safe. | R | C/datafusion:56–62, B:59 | F under D36 |
| 143 | Snapshotting a dynamic predicate substitutes inside its own input and silently discards qualifying rows. | — The expression traversal revisits a replacement containing already bound numbered inputs. | R T | C/hostapi:9–23, R/hostapi:139 | F, shared compiler |
| 144 | A Unicode `LIKE` prefix ending in U+10FFFF proves unrelated strings match. | — Failure to increment the final scalar is treated as absence of any upper bound on the prefix. | R T | C/hunt:9–19, R/huntfix:5 | B, shared compiler |
| 145 | An inexact string maximum such as `z` excludes a real value such as `zebra`. | — The proof API accepts a truncated prefix without a directional upper-bound guarantee, including through extension types. | R T | V/pruning:66, R/huntfix:9–15 | B, API counterexample |
| 146 | A packed batch survives withdrawal although several tables together exclude all its rows. | — `check_unissued` asks whether any one recheck covers the batch. It never subtracts their union. | R T | C/hostapi:53–65, R/hostapi:149 | F |
| 147 | A batch with candidate gaps survives even though every actual candidate is excluded. | — The withdrawal check compares against the enclosing physical extent instead of the surviving row set. | R T | C/hostapi:61–65, R/hostapi:149 | F |
| 148 | Statistics belonging to two columns cannot jointly decide a condition. | The first field walk owns its evidence privately. The second walk cannot combine its tables with the first visit's tables. | T | R/identity:79–82,200–201 | F |
| 149 | A conclusive proof waits for every other admitted evidence read, including one that never returns. | W and `Visit::look` both require all sources. A ready proof cannot remove the other waits until the barrier opens. | R T S | C/visit-fixes:13–14, R/evidence:11–14, R/evifix:14 | B |
| 150 | A late zero-null-count fact fails to strengthen an already available dictionary proof. | The visit evaluates each source once. New null knowledge does not invalidate the dictionary's earlier weaker result. | T | R/evidence:15,21 | B |
| 151 | A later column excludes the rows for which an earlier column was still waiting, but the scan remains parked. | The explorer appends A's waits before processing B and never reconciles that list with the new candidate set. | R T S | C/evidence:25–41, R/evifix:8,19 | B |
| 152 | Exclusions establish non-nullness on the survivors, yet the dictionary proof is never reconsidered. | The re-evaluation trigger watches for new `NotNull` facts, missing a change to the domain of existing facts. | R T S | C/evidence:43–55, R/evifix:9,19 | B |
| 153 | A ready weaker dictionary proof disappears during a refinement wait. | The visit drops the proof's source once its own tables arrive, although another pending refinement can still make it decisive. | S | R/evifix:24 | B |

### H. Repeated work, premature decisions and physical reads

| # | What goes wrong | Mutable facts and who acted on the wrong view | Found | Source | State |
|---:|---|---|---|---|---|
| 154 | Shifting file-wide deletes for each batch makes scanning quadratic. | — Every cut rebuilds the full delete set in new coordinates. | T | B:366,374,380 | F |
| 155 | Opening conditions repeatedly subtracts the whole proven set for each child. | — Each child recomputes knowledge for the parent instead of its own range. | T | B:366,374 | F |
| 156 | A resident zone table is ignored because another field's cold table is uneconomic. | — Admission combines available and missing evidence into one all-or-nothing purchase. | T | B:366,374 | F |
| 157 | A field needed solely for a condition already proved true is still opened. | — The field list is derived before subtracting proven conditions and survives that subtraction. | T | B:366,374 | F |
| 158 | Resident deletes fail to prevent avoidable payload reads. | — Registration runs before already available visibility facts shrink the candidates. | T | B:366,380 | F |
| 159 | Cold deletes, filters and output share a wave even when one could eliminate the others. | — The batch fixes its prerequisites together. It cannot exploit a cheap infallible filter or selective visibility result independently. | R | C/host-api:256, R/lancetable:30–35 | O |
| 160 | An unopened output column forces a large metadata read before a filter that rejects every row. | — `Column::descend` blocks `Cursor::cut`. The batch cannot carry the unfinished output descent. The regression waits for 160,000 bytes. | T | R/dispatch:155–161, R/hostapi:181 | O, D23/D47 |
| 161 | Choosing a coarse output leaf before filtering reads megabytes for a single surviving value. | — The coarse/refined decision consumes pre-filter candidates and is irreversible after exact selection. | M | R/lance:88, R/formats:55 | O |
| 162 | Payload addressed by values of surviving rows must be fetched for all rows. | — `open` can ask for more without knowing selection. `decode` knows selection without being able to ask for more. | R M | R/lance:91, R/lists:3,93 | O, prototype exists |
| 163 | A tiny selective result speculatively fetches an entire output column. | — Speculation buys a column rather than separately priced runs. One vector caused a 20 MB read. | M | R/lance:89 | O |
| 164 | The same structural child is constructed repeatedly by different field walks and by estimation. | Separate visits own their own child identities and descend independently. A three-column case builds 60 children instead of 20. | R T | R/identity:83–88,200 | F |
| 165 | A split that is abandoned constructs a child again when the ordinary walk reaches it. | The split probes a child without transferring the discovered visit to the surviving cursor. | R T | R/identity:59 | F |
| 166 | A split rebuilds a child that already awaits refinement. | The split searches the open and early paths but overlooks the existing blocked visit. | R T | C/visit-fixes:16–17, R/identity:74 | F |
| 167 | A shared dependency diamond produces exponentially many waiter events and an inflated size estimate. | Recursive traversal counts paths instead of K identities. Twelve layers turn 100 bytes into 409,600 and 4,096 subscriptions. | R T | R/huntfix:21–23 | B |
| 168 | Delivering scattered spans can take quadratic time. | Each delivery locks K and searches its entire input list for the position belonging to the returned span. | R | R/lists:142–145 | O on host, D38 uses positions |
| 169 | Looking up a pending dictionary's weight panics. | A weight query assumes K's result has been published merely because its identity is registered. | T | R/runs:33 | D |
| 170 | Every tightening evaluates the entire directory's statistics again. | The recheck holds a whole catalog and ignores the surviving file subset when the advice generation changes. | R | R/directory:77 | O? |
| 171 | A restarting parser can reparse a metadata chain quadratically. | `More` restarts the parser with a longer list of prior inputs. No continuation position survives in the generic operation. | M R | B:742, R/chain:35–45 | O in generic API, worked around by cells |
| 172 | A whole-chunk read fetches dictionary bytes already available separately. | The coarse leaf and dictionary describe overlapping physical inputs as independent requests. | M | B:310,485 | F |
| 173 | Different leaves naming the same bytes can fetch them repeatedly. | The registry loses span lookup across owners and completed waves. Cell identity alone cannot share independent leaf declarations. | R M | B:655, R/identity:94–96 | O, allowed by design |
| 174 | Coalescing reads a gap, discards those bytes and later reads them again. | Q creates a wider flight than the declared members. Settlement keeps only requested slices, with no owner for the intervening data. | S M | B:172,748 | O |
| 175 | A footer already contains the requested data but the scan reads it again. | Retained ranges are invisible to lookup after parsing. A later leaf has no means of borrowing the existing bytes. | R T | C/handles:83–93, R/apifix:22–30 | B |
| 176 | A request crossing the start of a retained tail rereads the suffix. | Physical lookup handles wholly contained spans but cannot register just the missing prefix and join it with the suffix. | T | R/apifix:22–30 | B |
| 177 | A parser restart rereads its own earlier inputs, including a byte result returned unchanged. | The retained-range index loses the parser inputs or their alias when the first operation settles. | T | R/apifix:24–34 | B |
| 178 | Withdrawing a missing prefix also loses the original logical range needed on renewal. | Deferred input state remembers the optimized physical request instead of the logical request and retained suffix. | T | 3/base3:21–23 | B |
| 179 | The overlap metric reports zero even while traces show repeated reads. | Q compares members of the same queued or issued group. It has no history of bytes from previous waves. | M | B:498 | O, diagnostic |
| 180 | Dictionary values used for pruning are evaluated again for every batch. | Proof evaluation discards the per-value result and retains only the all-or-none row conclusion. | R | B:804 | O? |
| 181 | The aggregate prototype consumes an unresolved value after its bytes arrive. | Its residual wave confuses arrival with K having reached `Done`. | T | R/aggregates:74–78 | X, aggregate prototype |
| 182 | Aggregate pruning pays to bridge a zone already answered from metadata. | The ordinary coalescer sees two nearby residual requests and ignores the explicitly discharged middle extent. | T | R/aggregates:72–80 | X, aggregate prototype |

### I. Estimates, prices and resource control

| # | What goes wrong | Mutable facts and who acted on the wrong view | Found | Source | State |
|---:|---|---|---|---|---|
| 183 | A shared dictionary or refinement is priced as entirely additional evidence. | — The evidence estimator ignores work already required by the leaves it guards. | M T | B:320,386,485 | F |
| 184 | Removing the dictionary from leaf weight accidentally serializes its row groups. | One weight controls both distinct memory cost and the lookahead target. The dictionary alone fills the target. | M | B:497 | F |
| 185 | Evidence entirely supplied by lending is still charged a round trip. | The evidence price uses the declared span without consulting its actual availability. | R | B:655 | O? |
| 186 | Sparse evidence makes the learned success share too high. | G credits the whole physical proof extent while its denominator counts only tested candidates. | T | R/directoryfix:10 | F |
| 187 | Directory padding overwhelms the selectivity prior. | G counts artificial address space as rows observed. A prior of 0.25 becomes 0.99929. | T | R/directoryfix:10, R/integrate:8 | F |
| 188 | Capping observations independently changes their relative weight. | G gives four million undecided rows and one million excluded rows nearly equal influence. | T | R/directoryfix:10 | F |
| 189 | Evidence above a struct is always worth buying for a directory file. | Admission multiplies savings by the declared `2^40` addresses even after G stopped treating those addresses as measured rows. | R | R/integrate:30 | O |
| 190 | Previous pruning makes the engine underestimate the usefulness of work on survivors. | The prior for the remaining condition is multiplied by the fraction already excluded from the original domain. | R S | V/primitives-critique:72, R/dispatch:169–173 | F |
| 191 | A dynamic filter that once rejected nothing can be disabled for the rest of the scan. | G's `skip` or give-up state survives a change to the predicate it describes. | R T | V/simplicity:47–51, R/explorefix:13 | F |
| 192 | A useful answer fails to clear a previously earned skip. | G resets `futile` but leaves `skip` set. The next decision still uses the old suppression. | R T | C/explore:97–100, R/explorefix:13 | F |
| 193 | Old filter completions retrain a newly tightened condition as useless. | Workers evaluate generation E, another worker renews G for E+1, then the earlier workers record their results against the renewed entry. | R T | C/explore:88–100, R/explorefix:13 | F |
| 194 | Late zone evidence charges the wrong predicate generation. | The evidence completion updates the current G entry using observations begun before renewal. | T | R/explorefix:13,19 | F |
| 195 | A coarse clock makes sparse selections choose whole-column evaluation. | The selector learns zero-duration measurements as real rates in G. | R T | C/explore:73, R/explorefix:12,19 | F |
| 196 | One unusually cold timing determines the evaluation form for the remainder of the scan. | G's cumulative average gives the initial run enduring influence over the competing form. | M | R/explore:39–40 | F |
| 197 | Always compacting filter inputs defeats inexpensive packed comparisons. | — The batch only exposes survivors to the codec, so the planner cannot select whole-block evaluation even when safe and cheaper. | M | B:802, R/explore:39–41 | F |
| 198 | A negated, unusable dynamic condition still causes evidence reads. | Eligibility for proof and eligibility for purchase use different predicate checks. | R T | R/corefix2:10 | F |
| 199 | An unset advisory bound buys metadata and can delay the first useful row. | A true or default snapshot enters evidence admission before its host has published a usable bound. | R | C/datafusion:70–74, B:59 | F under D36 |
| 200 | An unfiltered ordered `LIMIT 10` opens 34 footers when one suffices. | An unopened explorer contributes no expected rows to S-lock's limit accounting. The byte window keeps admitting files. | S T | R/limit:20–24 | F |
| 201 | A filtered LIMIT opens many more files than needed. | Unopened files still contribute zero expected matches. Shrinking grants also make room for further footers. | S M | R/limit:26, 3/base2:11–15 | B mitigated, O residual |
| 202 | Lookahead uses 102 MB for a link needing about 1.5 MB. | The controller multiplies processing rate by delay without bounding consumption by link bandwidth. | S | B:40 | F |
| 203 | The controller spends several round trips learning a cold link before filling it. | No initial device estimate exists. A worker-sized first region is the only initial observation. | S | B:200, V/simplicity:87–91 | F, estimate required |
| 204 | A one-region-per-worker first wave substantially overfills a fast low-latency device. | The region floor scales with worker count even when the estimated link capacity is much smaller. | S | B:200 | O |
| 205 | A permanently slower device never displaces the faster historical estimate. | The rate estimator retains its old maximum or preset. Every later admission uses an obsolete bandwidth. | S M | B:207, R/hostapi:174, R/link:3–18 | B |
| 206 | Variable latency systematically underfills the device. | The controller uses the minimum observed delay, giving 50 ns for an alternating 50/150 ns link. | S T | B:170, R/link:99–101 | B |
| 207 | Transfer time is counted as latency and inflates the window. | The estimator treats the duration of a large read as delay independently of that read's own bytes and estimated rate. | S M | R/hostapi:174, R/link:25–38 | B mitigated |
| 208 | A permanent increase in latency can remain hidden by the old minimum. | The recent mean is still clipped against a bound derived from the historical shortest read. | R S | R/link:40–43 | O |
| 209 | Device queuing is mistaken for jitter, overestimating delay by up to a factor of two. | The estimator has delivery timestamps but lacks the transfer-start information needed to distinguish the two. | S | R/link:40–43 | O |
| 210 | Bunched completions or tied clock readings distort measured bandwidth. | The observed callback intervals are treated as transfer intervals even when the host delayed delivery. | R | R/link:43–44 | O? |
| 211 | A tiny first footer makes a fast device look extremely slow. | The first 4,617-byte sample replaces the prior before enough overlapping deliveries establish a usable rate. | S | R/link:46–49 | B |
| 212 | Retaining the preset on a zero-delay link buys unnecessary data pages. | The startup gate masks a conclusive zero-delay observation along with noisy rate samples. | T | R/link:106–108 | B |
| 213 | Reserving every projected column at cut time suppresses useful concurrency behind a selective filter. | S-lock grants and K reservations include later stages that may never run. | S M | R/dispatch:128–137 | F |
| 214 | Metadata is evicted merely to meet an inflated lookahead target. | The target grows to all memory. Admission trims C to reach this target without an immediately admitted region needing the room. | S | R/hostapi:151–152 | F |
| 215 | A tiny link window unnecessarily serializes entirely resident work. | S-lock uses the same byte horizon for lent bytes and remote transfers. | T M | R/groups:63 | F |
| 216 | A parked explorer blocks runnable resident siblings, including at cold start. | Its outstanding grant is treated as productive runway despite waiting on metadata and doing no work. | T | R/groups:64 | F for lending path |
| 217 | Non-lending evidence I/O can still serialize behind a parked explorer. | S-lock counts a retained exploration goal as runway and divides the remainder among workers. | M R | R/tail16:227–233 | O |
| 218 | Streams that finish early leave the others with artificially small shares. | The scheduler divides memory and lookahead by the configured worker count instead of the workers still participating. | R | R/datafusion:92, R/hostapi:54–56 | F, late-start estimate remains |
| 219 | A large compressed leaf creates huge row batches and excessive resident memory. | The cut policy considers compressed bytes without a row bound or an interior cut. | M | B:318–319,384 | F |
| 220 | A large indivisible last batch leaves most workers idle near completion. | The scheduler cannot transfer part of the remaining decode unit cheaply to another worker. | M | R/cuts:3, B:67 | O, proposed cure rejected |
| 221 | Only one worker explores a struct-root file with chunks inside its columns. | The frontier can split `Concat` but cannot divide structural column walks by rows. | R M | B:803, R/explorefix:18 | F |
| 222 | TopK explores by physical position even when a later region has a much better bound. | S-lock frontier ordering has no representation of the best attainable result for a region. | R | B:366, V/simplicity:199 | O |
| 223 | A fixed gap threshold buys more gap bytes than the saved round trip is worth. | Q's grouping rule uses a constant physical distance without pricing it against the device. | M | B:845 | F |
| 224 | The first wave still overbuys gaps after adaptive pricing. | An unmeasured consumption rate makes the first round-trip credit excessively large. | M | B:845 | F |
| 225 | Cheap dictionary evidence adds a full extra round trip and delays its own neighbouring data. | The cold evidence policy buys a low-byte proof without pricing the new dependency on the critical path. | M R | R/objstore:117–126, C/depth:156 | O |
| 226 | The same avoided round trip is sold repeatedly to separate batches and likely inputs. | Independent local purchase decisions each spend the full estimated wait saving. No shared decision owns that saving. | R | C/depth:157 | O? |
| 227 | Speculative work is still issued after the conditions that justified buying it have changed. | The price and pipeline test run at registration. Q later takes queued work without repricing against current capacity and knowledge. | R S | V/simplicity:207, C/depth:158 | O |
| 228 | Predicted row rejection bears little relation to the number of pages that can actually be skipped. | G learns a fraction of rows. The cost rule applies it to physical page bytes irrespective of survivor distribution. | R M | C/depth:262, R/lance:88 | O |
| 229 | Fragmented requests exhaust the transport's request limit and force another latency wave. | Grouping prices bytes and adjacent gaps without accounting for the shared number of available request slots. | M | R/objstore:128–133 | O |
| 230 | Evidence that is expensive to evaluate can still appear cheap to the policy. | G records useful and futile answers by condition, with insufficient information about evidence CPU, bytes or which field supplied it. | R | V/simplicity:201 | O? |

### J. Contention and cost of the representation

| # | What goes wrong | Mutable facts and who acted on the wrong view | Found | Source | State |
|---:|---|---|---|---|---|
| 231 | Registering individual small leaves serializes the scan. | All workers modify Q's shared maps per leaf. Cache-line movement and lock hold time approach the entire batch time at 32 workers. | M | B:229–230, C/registry:11–18 | F in part, D38 further reduces it |
| 232 | Updating the size estimate for every leaf becomes a second serialization point. | Each leaf takes G's mutex. The measured case takes 128 ms against 44 ms with batch updates. | M | B:653 | F |
| 233 | A private resident leaf still repeatedly enters shared resolution machinery. | Private K state is heap allocated and repeatedly locked, and lent cell inputs also enter C, despite a single batch owning the leaf. | R M | C/registry:11–22, V/primitives-critique:129 | D, open on host line |
| 234 | Each read incurs an unnecessary separate registry crossing. | A worker transfers one Q token per call even when many reads of the same task are immediately issuable. | M | R/hostapi:9,117–119 | F |
| 235 | Every small completion takes S-lock even when it readies nobody. | The completion path drains scan-level state unconditionally, despite another guaranteed completion owning the remaining work. | M | C/registry:15, R/hostapi:117–119 | F in part |
| 236 | Many tiny page allocations create cross-thread allocator contention. | One worker creates the per-page heap state and a different worker frees it. The allocator locks the originating arena. | M | R/groups:135, R/runs:21–23 | D mitigates, open on host line |

### K. Defects exposed by the stopped wait-model implementation

These are actual failures of the proposed implementation in `src/wait.rs` or its model harness. They are separate from the live engine. The first twelve models passed before thirteen additional cases were introduced. The last commit explicitly says the work stopped midway. I have not promoted an apparent repair in that last commit to a verified fix.

| # | What goes wrong | Mutable facts and who acted on the wrong view | Found | Source | State |
|---:|---|---|---|---|---|
| 237 | Dispatch overtakes an already published required failure. | Issuer drains the failed list under S-lock. A completion inserts into the list under run/list locks. The issuer then takes Q and dispatches. | L | R/waitmodel:3–17 | F in model |
| 238 | Dispatch similarly overtakes a wake that can eliminate the queued work. | The issuer's empty wake-list snapshot precedes the publisher's insertion, although it still holds S-lock. | L | R/waitmodel:10–17 | F in model |
| 239 | A resident input parks forever. | The fresh waiter is installed without establishing that any independently completable event remains. | L | W/waitmodel2:8, C/lifetimes2:11 | F in model, `06f239af` |
| 240 | Three private runs install three watchers, repeatedly revisiting the remaining runs. | `Wait::Runs` arms all private positions and rederives the wait after each arrival under S-lock. | L R | W/waitmodel2:8, C/lifetimes2:23 | F in model, `06f239af` |
| 241 | A failed private run counts as successfully resident. | The private readiness test treats an immutable `Err` as a present result without rebinding the position. | L | W/waitmodel2:9, C/lifetimes2:13 | F in model, `6804b757` |
| 242 | A failed intermediate `More` position survives a retry. | The slot's failed flag is cleared but the middle run's immutable failure remains in the input vector. | L | W/waitmodel2:9–10 | F in model, `6804b757` |
| 243 | A failed optional offer is observed as failed twice. | Re-derivation retains the failed offer handle instead of consuming its attempt once. | L | W/waitmodel2:10, C/lifetimes2:13 | F in model, `6804b757` |
| 244 | An optional request overwrites a required one belonging to the same task. | Two request paths use the same inbox and slot identity. The later urgency replaces the stronger live demand. | L | W/waitmodel2:11, C/lifetimes2:15 | F in model, `6804b757` |
| 245 | A newly promoted tail loses to an optional queue head. | Q's ordering reflects the previous urgency. Looking only at its front cannot discover a promoted later run. | L | W/waitmodel2:11 | O, stopped during repair |
| 246 | Epoch zero permits issue from an unparked task. | Zero stands for both no advice and unpublished work. The eligibility comparison cannot distinguish them. | L | W/waitmodel2:12, C/lifetimes2:17 | O, stopped during repair |
| 247 | Replacing a task entry leaves its old work dispatchable. | Publication is associated with a position that can be reused, without checking the current entry and waiter identity. | L | W/waitmodel2:12 | O, stopped during repair |
| 248 | A reader goes idle before parking and receives no notification when the read becomes issuable. | Q registration is announced while ineligible. Publishing eligibility in S-lock creates no new host signal. | L | W/waitmodel2:13, C/lifetimes2:17 | O, stopped during repair |
| 249 | An ineligible first run hides a later eligible run. | Q stops at an inadmissible front entry and returns `None`. The original proposed retry could instead spin holding Q. | L R | W/waitmodel2:14, C/lifetimes2:19 | O, stopped during repair |
| 250 | A required failure disappears before the child task is inserted. | A shared completion publishes `Extra` into the child's inbox. The drain finds no S-lock entry yet and consumes the notification. | L | W/waitmodel2:15, C/lifetimes2:21 | O, stopped during repair |
| 251 | A refused opener leaves the head parked forever. | A later worker owns K's opening claim, needs credit for `More`, and parks retaining the claim. The exempt head needs that very K to release credit. | L | W/waitmodel2:16, C/lifetimes2:27 | O, stopped during repair |

### L. Further credible defects of the proposed shared-state protocol

These remaining counterexamples were found by reading the D48 design. They are useful adversarial cases for a replacement. There is no claim that the production engine executed these particular implementations. I have omitted objections that duplicate cases above.

| # | What goes wrong | Mutable facts and who acted on the wrong view | Found | Source | State |
|---:|---|---|---|---|---|
| 252 | Withdrawal and issue can deadlock. | `take` holds Q and the run lock before acquiring K. Last-demand drop holds K and seeks the run lock. | R | C/lifetimes:7 | F in revised proposal |
| 253 | Looking up and retaining a cell can deadlock. | Lookup holds C while acquiring K. The keep path holds K while acquiring C. | R | C/lifetimes:7 | F in revised proposal |
| 254 | Counting wants as events deadlocks an ordinary parent-child dependency. | The task counts P and C, but only C's bytes can complete independently. The same parked task must open C before P can progress. | R | C/lifetimes:9, R/lifetimes:5–6 | F in revised proposal |
| 255 | A completion during derivation creates a phantom event or counts a change twice. | The task counts wants before arming the subscriptions. The actual armed set differs after a completion or an advice change. | R | C/lifetimes:11 | F in revised proposal |
| 256 | A delayed wake satisfies a different wait of the same task. | A publisher copies an armed ask. The task starts another wait at the same epoch. The delayed publisher mutates the reused waiter. | R | C/lifetimes:15 | F in revised proposal |
| 257 | A wake or failure follows a parent's obsolete position after splitting or advancing. | A lifetime waiter retains immutable `at` while the explorer creates several independently owned child positions. | R | C/lifetimes:15, C/lifetimes2:21 | O in stopped proposal |
| 258 | An old pin can retain a superseded failed attempt after replacement. | K's lookup entry is replaced while an older attempt remains in flight. Its delayed retention or removal acts on the current identity. | R | C/lifetimes:21 | O in stopped proposal |
| 259 | Shared runway can be charged once for every consumer. | Urgency and accounting attach to individual asks while only one physical run is outstanding. | R | C/lifetimes:23 | O in stopped proposal |
| 260 | A pruned private read cannot relinquish demand while still remaining physically in flight. | The private run structurally requires a `Column(Ask)` even after the last logical user disappears. | R | C/lifetimes:23 | O in stopped proposal |
| 261 | Starting re-derivation opens a window in which obsolete work is dispatchable. | `begin` resets the old waiter's state before the new demand is reconciled. An issuer sees eligibility under the old dependency set. | R | C/lifetimes:25 | O in stopped proposal |
| 262 | A stream of tightening events can prevent any surviving read from issuing. | Every issue attempt sees yesterday's published epoch and wakes its owner. Rechecking and committing surviving work occur in separate turns. | R | C/lifetimes2:19 | O in stopped proposal |

## Root causes and what one owner would change

There are **236 engine and experimental implementation findings**, **15 wait-model findings**, and **11 additional design counterexamples** under the counting rule above. These are historical findings, not 262 independent bugs present at the current tip. In particular, the rows of the last two tables should not be used to inflate the production defect count.

The following is a partition of the catalogue. The counts describe the primary architectural cause. Several cases cross boundaries.

| Group | Numbers | Count | What made the defects possible | Effect of the brief |
|---|---|---:|---|---|
| A. Readiness | 1–13 | 13 | Readiness is reconstructed from independently maintained event counts, claims, lists and announcements. | **Largely removes.** Derive ready work from current inputs. Host wake efficiency remains. |
| B. Host and termination | 14–31 | 18 | The core exposes partially completed transitions, and host calls and destruction can re-enter those transitions. | **Partial.** One terminal transition helps. Owned tokens, unwind safety and out-of-lock destruction still matter. |
| C. Failures | 32–48 | 17 | Failure is variously a byte result, cell state, waiter bit, scheduling hint or output. Requiredness can be reconstructed after the fact. | **Partial.** One publisher helps. The semantics of obligation, attempt and failure still need defining. |
| D. Demand | 49–71 | 23 | The owner, wait record, slot, run and dispatch index each represent a different version of what is wanted. | **Strongest gain.** Derive eligibility from live requests in the same transition that commits issue. |
| E. Memory | 72–108 | 37 | Reference counts, reservations, grants, demand, decoded values and physical allocation lifetimes are treated as interchangeable. | **Partial.** A real charged allocation type removes much of this. One owner by itself does little. |
| F. Rows and contracts | 109–130 | 22 | A position, schema, value identity, continuation or length can be represented several inconsistent ways. | **Little direct effect.** Checked plan construction and row operations are the remedy. |
| G. Evidence | 131–153 | 23 | Knowledge is detached from its domain, assumptions, generation and validity. Different consumers implement different proof rules. | **Partial for the last five.** The semantic mistakes survive unchanged. |
| H. Physical work | 154–182 | 29 | The interface commits to an execution choice before its prerequisites or economic alternatives are known. Traversals and byte identities are duplicated. | **Little direct effect.** Requires resumable descent and explicit physical alternatives. |
| I. Control | 183–230 | 48 | One estimate stands for different quantities. Purchases spend overlapping savings. Feedback loses its population or generation. | **Little direct effect.** A single owner can compute all these wrong answers consistently. |
| J. Representation cost | 231–236 | 6 | Shared state and allocation are paid per private leaf or event. | **Conditional.** Batching removes it. Moving the same operations under one mutex can worsen it. |
| K. Wait model | 237–251 | 15 | Publication, eligibility and attempts remain independent state machines with cross-lock notifications. | **Mostly removes the races.** The retry, priority, credit and empty-wait cases still require correct sequential rules. |
| L. Proposed protocol | 252–262 | 11 | The protocol tries to reconstruct a coherent decision from independently mutable participants. | **Removes the internal lock inversions and delayed internal wakes.** Ownership of outstanding work remains essential. |
| **Total** | | **262** | | |

## Where I disagree with the brief

1. **“What is wanted is what waiting work names” is false.** Ready work, an outstanding opener, a partially completed exploration and a worker currently executing a stage can all still need a shared value. Cases 41, 52–53, 64, 91 and 250 test this. The owner must retain an explicit record of work it has handed out, including its obligations. `one-owner-brief.md:14–17`.
2. **“A failure is a value” is insufficient.** Case 42 never asks for that value again. A transition must record the first failure of a required attempt against the work that required it, before choosing another stage or issuing more reads. LIMIT determines when that obligation may be discharged.
3. **“A thing is either in the core or out with one worker” is too strong for shared storage.** One physical allocation can have many slices, an opened dictionary, a parked batch and a returned array. Give the backing allocation one charge and let references share it. Give the mutation of its accounting one owner.
4. **Pure workers return obsolete answers.** A worker can finish under advice E after E+1, produce a child of a cancelled parent, or return work already covered by a proof. The owner must validate the result against the current task identity, attempt and assumptions in one place.
5. **A recomputable readiness index is worth keeping.** Recompute it from the authoritative state in the simulator after every transition, independently of the incremental index. Do the same for demand and charged storage. This is the most valuable testable promise in the brief.
6. **Level-triggered host waiting needs an actual protocol.** Observe idle at version v, register interest, recheck v, and retain terminal state. A version counter does not itself prevent the host from sleeping between observation and registration.
7. **One lock is a cost hypothesis.** The existing evidence against per-leaf shared work is unusually strong. Measure time holding the owner, work returned per crossing, allocation and lock wait at 1K pages, 32 and 64 workers. Include `More`, simultaneous completions and a large proof fan-out. B:228–230,653, R/groups:135, `one-owner-brief.md:22–24`.
8. **A per-scan owner cannot enforce shared device or memory limits.** The host needs to own cross-scan credit, including exported arrays. Below the minimum working set it must spill, reread, reduce fan-in or refuse admission. R/merge:77–90.

## What would remove the sequential defects

I would require these interfaces of either architecture. Several are small changes to types already present on Base3.

| Defect family | API or type that would prevent it or put the check in one place |
|---|---|
| Wrong row coordinates, holes, split resurrection, deletes | `Candidates` with private domain and mask, `split_at`, `intersect`, `exclude` and `to_root`. Splitting returns two disjoint subsets of exactly the original candidates. `Visibility` belongs to the row-bearing struct. No field-level delete setter. |
| Empty structs, schema substitution, malformed child or refinement | `Plan::checked_child`, `Plan::checked_refinement`, `Plan::array` and `BoundQuery`. Validate the full row count, dtype and validity at every edge, including empty projections. Bind the query at opening. |
| Key collisions and mutable objects | `Cell<T>` by allocation for derived identity, `ObjectRevision` and `Span` for immutable physical identity, and an owned `Read` that can complete once. Require revision-checked lending and fetching. |
| Positional binding and malformed continuation | Base3's typed `Inputs` and `Plan::array`, with a single continuation operation that returns a typed appendable request. A completed optional position cannot accept another append. |
| Infinite descent | `DescentPath` checks identity at the same range. A declared finite input or continuation bound is necessary for untrusted fresh recursion. Identity alone cannot establish termination. |
| False zone and dictionary proofs | `Proof` with private constructors for `Unknown`, `Excluded` and `Satisfied`, carrying the exact candidate domain and assumptions. `InclusiveUpper` is a good example. A rejected table supplies no facts, including null facts. |
| Parent nulls and conditional expressions | A single `FieldPath` evaluation and projection builder carrying ancestor validity. `Validity` distinguishes the first null along the path. Use the same semantics for exact evaluation and dictionary proof. |
| Dynamic conditions, unsafe advice and limits | `Tightening<T>` with an explicit absent value and a checked monotonic update. `Advice::peek` accepts only successfully opened values. `Wanted::Candidates` alone accepts advice. Required conditions retain their guard order. |
| Stale evidence and unnecessary waits | `Knowledge::apply` returns the changed candidate and proof sets. `Visit::advance` derives remaining dependencies from the resulting knowledge until stable. One operation handles initial evidence, later arrivals and tightening. |
| Premature output reads | `Column::advance(selection) -> Ready / Needs / Deferred`, sharing the same traversal before and after filtering. A batch can carry an unfinished column. The physical description must allow selection-dependent payload requests. |
| Duplicate physical reads and lifetime | `RetainedRange` and a range lookup that yields borrowed slices plus only the missing intervals. `Charged<Buffer>` follows the actual backing through slicing and opening. Keep logical ranges separate from optimized physical requests. |
| Failure disappearance and retry | `Attempt<T>` with an immutable outcome and a distinct successor. `Required` is an obligation of the acquiring task. Its failure is recorded once regardless of later stage choice. `Optional` is explicitly disposable and cannot silently become required. |
| Memory and unbounded work | A transferable `Grant` consumed at registration or retention, plus an independent bound on unfinished tasks and finished entries. A `More` result releases the opener before waiting for credit. Reserve progress for the earliest dependency chain. |
| Bad statistical learning | `Observation { generation, tested, decided, excluded, elapsed }` over actual candidates. Reject obsolete generations, invalid denominators and insufficient timing samples at ingestion. Distinguish `RowCount` from `AddressExtent`. |
| Bad estimates of savings | `PhysicalAlternative` describing additional unique bytes, requests, dependencies and removable work. Compare alternatives against the same current selection. `LinkEstimate` separately represents bandwidth, delay and uncertainty. |
| Double-spent latency savings | One purchase decision over the marginal physical plan and available device slots. Price a saved dependency wave once. Reconsider the remaining alternatives at dispatch. No type can guarantee the future selectivity or latency forecast is right. |

The last distinction matters. The price study found a byte-window rule cutting p95 waste from 57.54× to 2.81× while increasing the fraction of pairs losing more than 5% on time from 20.65% to 39.41%. A separate example fills all 128 request slots with speculation. Neither locking nor stronger Rust types settles that trade-off. `R/price:3–7`, `3/price:92–94`.

Two qualifications to the historical record matter. The reported large-footer breach was a defect in the oracle's allowance, although tracing it found the real accounting defects 86 and 88 (`R/membreach:14–26`). Conversely, the concurrency round dismissed `listed` as superseded, but the retention flag and removal path survive in both engine trees. I retain 74 as credible, with no claim to have reproduced it (`V/concurrency:74`, `R/corefix:12`, `crates/scandal-next/src/resolve.rs:675–680,721–760`).

## The five hardest tests of a replacement

1. **Required failure after apparent success — 41.** Require K and Z, deliver K's bytes, withhold Z indefinitely, let an evidence worker open K, request another input and fail it. Change filter costs meanwhile. The first required error must win before further dispatch, even if the new cheapest filter would reject everything.
2. **Publication during tightening — 52.** Pause a worker after it derives its reads and before it returns its batch. Tighten advice, let another worker check and issue, then return the old batch. Repeat with the owner ready, parked and waiting for credit. No obsolete physical work may escape the decision.
3. **A shared physical allocation with disappearing demand — 81.** Coalesce distant logical inputs, retain a tiny slice, cancel a sibling, fail another, reacquire the shared value and park a decoded array. Independently count actual backing allocations at every transition. Require one physical read per live attempt and exactly one charge per backing until the final release.
4. **A split through a deleted hole — 114.** Split where the physical cut differs from the next candidate, with a crossing leaf, nested validity and a delete already applied on only one side. Check both halves separately against a row oracle. Their union must equal the unsplit input exactly, under every execution order.
5. **Proof closure across columns — 152.** Deliver a dictionary first, partial null knowledge second and exclusions from another column last. Withhold the remaining optional read forever. The engine must recover the stronger proof over the surviving rows, withdraw irrelevant work, preserve nullable-parent semantics and finish without waiting. This is the hardest test of whether the new design has actually made pruning simpler.