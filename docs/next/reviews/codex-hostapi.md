**I would block 913a57ac as the new base.** I found a silent wrong-row case, two ways required failures wait behind other work, and regressions in memory admission and token destruction. The broadcast protocol itself looks substantially better.

I reviewed `3e29fcfd..913a57ac` against the design, previous reviews, implementation, tests and simulator. The worktree was clean at `913a57ac`. No edits, builds, tests or subagents. The implementation details below are verified by reading. The counterexamples are inferred rather than reproduced.

Paths are relative to `crates/scandal-next/src` unless otherwise specified.

## Findings

### 1. Critical — A dynamic predicate can silently discard qualifying rows

`condition.rs:325–335,350–367`, `crates/scandal/src/compile/program/dynamic.rs:46–74`, pinned Vortex `vortex-expr/src/traversal/mod.rs:72–78,154–172`.

This commit changes row evaluation to use the snapshotted expression. Snapshotting substitutes numbered dynamic inputs with `transform_down`, which continues descending into the replacement.

Consider two Boolean table columns named `"1"` and `b`. Give a dynamic expression two inputs, `NOT column("1")` and `column("b")`. Its current predicate simply returns input zero.

Substitution replaces input zero with `NOT column("1")`, then mistakes the real column `"1"` inside that expression for dynamic input one. The result is `NOT b`.

A row with `"1" = false, b = true` qualifies and is discarded. The host cannot recover it by rechecking. The same substitution can recurse indefinitely when an input contains its own numbered reference.

**Why missed.** The simulator generates single-column dynamic comparisons, never dynamic expressions with computed inputs (`tests/sim/oracle.rs:174–185,256–271`).

**Smallest fix.** Return `TraversalOrder::Skip` when substituting an input. The replacement has already been snapshotted.

### 2. High — Ordered scans can lose the first required failure

`scan.rs:925–947,671–689`.

Use ordered output without a limit. Delay the first group’s read. Let the second group fail and let a worker process that failure.

`finish` stores the error in `Work::Finished` because the group is not first. Other workers can go idle waiting for the first group. If that group subsequently fails, its error wins and the earlier failure disappears. If it never completes, nobody hears about the known failure.

Order cannot make this error irrelevant. Only a limit can.

**Why missed.** `tests/host.rs:177–197` injects one failure and settles the other reads. The simulator chooses one failing byte (`tests/sim/oracle.rs:296–303`).

**Smallest fix.** Change the error guard to `first || !self.is_limited()`. Preserve deferral where a limit can actually suppress the error.

### 3. High — Dropping one required read can leave the scan asleep

`resolve.rs:251–286,538–542,601–614`, `reads.rs:29–47`, `scan.rs:149–150`.

Give the first projected leaf two nonadjacent required byte inputs. Issue both and drop the first token.

The cell-specific failure path publishes a terminal failure immediately. The leaf path instead stores the error, sees another missing input and returns without releasing its waiter. Every worker can now return `Idle`. The dropped token has settled, but the scan cannot report its failure until the other read completes.

This is a failure-progress problem, not a lost notification after both reads settle.

**Why missed.** The two-read Loom model completes both successfully. The dropped-token model has one read (`tests/models.rs:324–338,354–364`).

**Smallest fix.** Publish failure immediately for a leaf whose required inputs have been insisted upon. Release its remaining dependencies and waiters. Preserve retry for speculative inputs.

### 4. Medium — Packing groups defeats withdrawal after tightening

`batch.rs:60–65,80–85`, `scan.rs:1033–1061`, `evidence.rs:32–48,71–75`.

Warm up the scan, then pack two small groups into one batch. Each group has its own resident zone table. Queue the batch’s reads and tighten the bound so that both groups are excluded.

`check_unissued` asks whether **one** recheck excludes the entire batch. Neither does. Together they exclude every candidate, yet the scan issues the reads and can wait for them before discovering that the batch is empty.

The bounds-based test also misses exclusions covering every surviving candidate when there are gaps between candidates.

**Why missed.** The tightening test at `tests/pruning.rs:139–154` checks clipping across chunks. The simulator checks surviving rows and measures waste, without an exact withdrawal oracle for independently proven packed groups.

**Smallest fix.** Subtract each available exclusion from the batch’s candidates until nothing remains. Use the same operation in normal rechecking. Perform the row-set work outside the scan lock.

There is a separate race in the same path. `checked.swap` publishes the epoch before exclusion has finished, allowing another issuer to skip the check and take the reads. Publish completion of the check after withdrawal.

## Memory

### 5. High — Returning a parked explorer’s entire grant permits unbounded metadata registration

`scan.rs:757–782,863–867`, `resolve.rs:239–248,287–293,504–518`, `evidence.rs:237–246`.

Use unordered output, no advice or limit, a static filter, and a lender which misses metadata. Give each group an independent cold evidence cell. Hold transport capacity at zero while stepping.

1. The first explorer registers the evidence and parks.
2. The new code returns its entire grant because a lender exists.
3. Evidence contributes no required runway. Its cell has no reservation until its bytes arrive.
4. The next group is admitted. Repeat.

Before any leaf observation, evidence admission also defaults to yes. The scan can therefore walk the entire directory, allocating parked explorers, slots, waiters and queued runs despite a fixed memory budget.

The regression is the removal of the remaining bound on parked exploration.

**Why missed.** `tests/pruning.rs:454–480` deliberately checks that two blocked groups allow resident siblings to run. It uses eight-byte metadata cells and no long sequence of misses. Simulator directories contain at most 40 files.

**Smallest fix.** Return unused grant, retaining the amount committed to outstanding metadata. Alternatively retain the existing grant until cell byte reservations are made at registration.

### 6. High — A flight can lose its memory charge before it reaches the host

`reads.rs:238–253`, `resolve.rs:347–355`, `scan.rs:1050–1061`.

The new `take` removes runs, increments flight counters and unlocks the registry **before** upgrading their weak slot references.

An issuer takes one of several queued reads. Between unlocking and upgrading, another issuer tightens the condition and removes the batch. Its last leaf reference disappears. The slot discharges its reservation and required bytes. The first issuer then fails to upgrade it and returns a physical read anyway.

The read still occupies transport and requires a buffer. Admission believes those resources are available again.

**Why missed.** The registry models cover outstanding counters and withdrawal, but use ordinary `std::sync::Arc` and do not model tightening between removal and pinning. The simulator counts the slot’s reported memory, which has already disappeared.

**Smallest fix.** Acquire the strong references before committing the flight. Restore that part of the previous implementation. Keep sorting and overlap calculation outside the registry lock.

### 7. High — Terminal state and registry closure are published separately

`scan.rs:453–463,631–649,990–1006`, `reads.rs:188–204,351–368`.

Cancellation installs `state.end`, releases the scan lock, destroys the removed tasks and only then closes the registry.

During destruction, another worker can observe the terminal error through `step(..., 0)`. A subsequent worker with read capacity can still obtain queued reads whose slots have not yet been destroyed. Issuing precedes checking the terminal result.

Even after closure, queued runs and their indexes remain allocated. An explorer already running can add more because `register` ignores `closed`. A retained DataFusion execution keeps that registry alive.

There is a second observable consequence. A permanently panicking dynamic bound can continue panicking on subsequent steps because the stale queue causes `check_unissued` to run before the sticky error is checked.

**Why missed.** The simulator marks cancellation after `cancel()` returns (`tests/sim/threads.rs:85–90`). The bound panic test disarms the panic and subsequently uses zero-capacity steps (`tests/faults.rs:62–70`, `tests/mod.rs:199–202`).

**Smallest fix.** Close dispatch and detach queued runs under the terminal transition, following the existing scan-to-registry lock order. Reject subsequent registrations. Destroy detached data after unlocking. Check the terminal result before invoking host code on a subsequent step.

## Drops and locks

### 8. High — Dropping a token after cancellation can deadlock its host

`scan.rs:142–150,613–627,996–1015`.

Suppose the host keeps pending tokens and its notification epoch behind one mutex.

1. The host cancels the scan. The cancellation broadcast finishes.
2. It locks the pending queue and clears it.
3. A token destructor enters `complete`.
4. `unlock` sees `ended`, closes the registry again and calls `notify` again.
5. The notifier tries to acquire the pending-queue mutex already held by the destructor’s caller.

The host callback never calls into the scan. The documented callback restriction therefore does not prevent this deadlock.

**Why missed.** `tests/host.rs:148–166` tests whether the engine holds locks during notification. It does not drop tokens under a host lock. The simulator uses separate notification and read-storage mechanisms.

**Smallest fix.** A completion that finds an already-ended scan should settle its counters and return without closing or notifying again. Document that live tokens must be removed from host queues before being destroyed outside their locks.

### 9. High — Token settlement can destroy format values under the scan lock

`scan.rs:613–627,737–742,765–766,996–1003`, `resolve.rs:692–715,381–393`.

Dropping a token can enter `unlock` with a memory-starved batch or an explorer waiting for admission. To decide whether to notify, `unlock` calls `feeds` or `admits`. Both can evict cells.

`Reads::trim` releases the cell-table mutex before destroying its victims, but the caller still holds the **scan mutex**. An evicted cell can own arbitrary format or host values.

A destructor releasing a host resource under a mutex can consequently deadlock against another thread holding that mutex and reading `scan.stats()`. Even an ordinary large dictionary teardown serializes every worker.

**Why missed.** The dictionary destructor in `tests/cost.rs:113–125` only decrements an atomic. The notification lock test never forces eviction.

**Smallest fix.** Remove eviction from the notification decision. Have admission return eviction victims to its caller and destroy them after releasing the scan lock, using the existing deferred-drop pattern.

### 10. Medium — Every successful read constructs a dropped-read error

`scan.rs:140–150`, `handle.rs:25–30,39–40`, pinned Vortex `vortex-error/src/lib.rs:45–57,132–142,515–517`.

`complete(self, ...)` consumes the flight. Rust then runs `Read::drop`, which eagerly constructs `vortex_err!` before `settle` discovers that the flight is absent.

Every successful read therefore formats and allocates an error and invokes backtrace capture. With `VORTEX_PANIC_ON_ERR=1`, even a successful completion panics outside the completed guard.

There is also an unwind hazard on genuine abandonment. If an I/O task is already panicking when its token drops, ordinary settlement can invoke a panicking notifier while `ended` is still false. The existing `ended && panicking()` protection does not cover that first notification.

**Why missed.** The panic test starts with an ordinary explicit completion. Neither the simulator nor the tests exercise successful completion with Vortex’s panic-on-error setting or token destruction during an unrelated unwind.

**Smallest fix.** Test `flight.is_some()` before constructing the abandonment error. Protect notification whenever the thread is already unwinding. Use a non-panicking error construction path in unwind guards.

## Sleep and wake audit

I found one return site for `Idle` (`scan.rs:696–703`). These are the distinct reasons a worker can reach it.

| Why the worker sleeps | Who wakes it | Assessment |
|---|---|---|
| Reads queued, caller has no capacity | Host returns transport capacity | Sound if host implements the additional wake |
| Waiting for leaf or cell bytes | Last subscribed event, followed by completion and `unpark` | Sound on ordinary completion. Finding 3 covers failure |
| Waiting for another worker to open a slot | `Slot::settle`, then `ready_woken` | Sound |
| Another worker owns the runnable task | Its publication, parking, delivery or terminal transition | Sound |
| Waiting for memory | Completion, delivery or task removal makes `feeds` succeed | Head exception prevents circular memory waits. Findings 5, 6 and 9 remain |
| Frontier denied by lookahead or ready depth | Work consumption or completion changes admission | Sound for eventual progress |
| Ordered output blocked behind earlier positions | Earlier task finishes, disappears or delivers | Sound for rows. Finding 2 covers failure |
| Limit trims outstanding tasks | `unlock` broadcasts when entries disappear or the scan ends | Sound for ordinary limit completion |
| Advice tightens | A subsequent step checks unissued work, or the next task rechecks | No independent wake from changing the bound. Finding 4 limits withdrawal |
| Cancellation or dropping the scan | `end_in` broadcasts | Terminal dispatch race in finding 7 |
| Dropping a worker | No wake required, because it owns no claim between calls | Sound |
| Codec or parser panics | `Unwinding::drop` ends the scan and broadcasts | Sound with ordinary destructors and notifier |
| Dropping a read | Same settlement path as a failed completion | Findings 3, 8 and 10 |

DataFusion’s `notified()` before stepping and `Slot::drop` capacity broadcast correctly cover its two independent reasons for sleeping (`crates/scandal-next-datafusion/src/host.rs:77–82,90–104`).

## What I checked and found sound

- **Packed row coordinates.** The parent advances by the original child extent, including when refinement shrinks it. A parked child leaves following siblings separately runnable. Joining requires compatible fields and epochs. Candidate and proof sets remain in root coordinates (`explore.rs:121–168,210–234,254–281`, `batch.rs:55–71`).
- **Crossing leaves.** Moving completed leaves and cloning only crossing ones preserves coverage across valid group boundaries (`explore.rs:619–630`).
- **Deletes and limits.** Deletes remain prerequisites for fallible conditions. Ordinary ordered output truncates globally under the scan lock. The new `Wanted` distinction excludes advice from hard limits (`batch.rs:135–151`, `scan.rs:312–317,807–825,957–977`).
- **Parking races.** The initial waiter count covers completion before parking. Pointer identity rejects stale events after position reuse (`reads.rs:29–47`, `scan.rs:425–435,1066–1076`).
- **Concurrent completions.** The compare-exchange in `settled_early` leaves at least one outstanding completion responsible for taking the scan lock. I found no lost final wake through that shortcut (`reads.rs:322–339`, `scan.rs:613–627`).
- **Token identity.** Safe Rust cannot complete an owned token twice or attach it to another scan. A worker that leaves cannot strand an engine claim.
- **Sticky errors once installed.** `State::end` preserves the first installed error, including against subsequent cancellation, and permits a host export failure to replace successful completion (`scan.rs:453–463`).

I would retain `Worker::step`, owned tokens, broadcast notification and direct batch construction. The first fixes should be snapshot substitution, required failure publication and making closure a single dispatch transition.