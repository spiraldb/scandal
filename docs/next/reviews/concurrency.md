# Concurrency review of the slot rewrite

Read at 8acfb57b, `crates/scandal-next/src`. By reading only: nothing was built or run, so the interleavings below are derived, not reproduced.

I found no reachable deadlock, lost task wake, false "stuck" error, double claim or eviction of a cell in use. What I found is lost urgency, one sum that never comes down, and a panic path outside the guard.

## Medium

### 1. A raise is lost if it overtakes the registration
`resolve.rs:433-437`, `resolve.rs:369-372`, `reads.rs:371-375`

`visit` marks the slot `Wanted` at once, but the bytes reach the registry only when that sweep finishes. `Inner::raise` does nothing if no run covers the span. It cannot tell "in flight" from "not registered yet".

1. T1 explores the next region. Its `ask` visits dictionary cell C with class Speculative. C becomes `Wanted`, and `(C, Speculative)` sits in T1's `sweep.asked`. T1 goes on through the rest of the wave.
2. T2 runs an earlier batch that has passed its filter. It visits C with class Required, sets `state.urgency = Required`, subscribes and pushes the span to `raised`.
3. T2 finishes its sweep: `raise` finds no run and returns. T2 parks.
4. T1 finishes: the run is queued as Speculative.
5. Later visits do not raise it, because `urgency < before` is false: the slot already says Required.

T2's batch then waits behind every Required and Evidence run. While the transport is the limit and exploring keeps adding required work, that goes on until admission stops. In ordered output that can be when finished batches have filled the memory. It is not a hang.

Fix: keep the urgency where `register` can read it (an atomic on the slot, or the slot's state, which the lock order allows) and queue each member with the slot's urgency at that moment. If T2 raised first, T1 then queues it as Required. If T1 registered first, the raise finds the run.

Loom: not caught. No model has two urgencies or looks at the order of `take`. It needs: T1 visits as Speculative and finishes, T2 visits as Required and finishes, then `take(1)` with a second Required run queued at a later position must return the shared one.

### 2. Kept cells that nobody parses stay in `pending` for ever
`resolve.rs:218-224`, `resolve.rs:99-106`, `scan.rs:465`

When a cell's bytes arrive, `deliver` clears the urgency, so `required` falls, but `recount` leaves the bytes in `pending`. The slot goes to `kept`.

1. A batch reads its projection speculatively, including a dictionary.
2. The dictionary arrives. The filter rejects all rows, and the batch drops its leaves.
3. `kept` holds the cell with unparsed bytes. It is evicted only when memory is over the limit.
4. This repeats for each row group. Once the sum passes the lookahead target, `has_spare` is false for the rest of the scan (`batch.rs:99`), so later batches pay the extra round trip that speculation should save.

No race is needed. The bytes are counted in `reserved` too, correctly. `peak_bytes` is too high for the same reason.

Fix: while the urgency is None, count a slot's arrived bytes in `reserved` only. The next visit already recounts.

Loom: not a matter for it, and no model uses a cell. A plain test can check that `pending()` is zero after such a batch.

### 3. A panic on an I/O thread is outside the guard
`scan.rs:306-311`, `scan.rs:794-827`; the guard is only in `step`, `scan.rs:294`

`take_reads` evaluates dynamic conditions over zone tables through `check_unissued`. A panic in a kernel there does not close the scan.

1. Reads are queued. `announce` takes `news` and wakes reader R.
2. R calls `take_reads`, `prove` panics, and R's thread or task ends.
3. `news` is false, so no other reader is told. The runs stay queued.
4. Workers see `any_outstanding()` and return `Idle`. Nobody wakes them.

If the host propagates the panic this is harmless. If it swallows it, as a detached task does, the scan hangs, which D11 rules out. A wake callback that panics inside `take_reads` (line 309) also loses the reads that were just taken.

Fix: put the `Unwinding` guard into `take_reads` and `complete` too.

Loom: not caught. `tests/faults.rs` only panics in a codec's `open` on a worker.

## Low

### 4. Ready tasks are counted again for every wake
`scan.rs:752-765`

`woken` is `min(idle, ready.len() + ...)`, with nothing subtracted for workers that were woken but have not arrived. With 8 idle workers and 4 completions in a row that ready one task each, the wakes are 1, 2, 3 and 2: all 8 wake for 4 tasks. The rest take the scan lock, run `admits`, and go idle again. Workers that read for themselves make it worse: each `Idle` adds to `idle` even if that thread never sleeps, which also defeats the short cut at `scan.rs:317`.

Fix: count wakes that no `claim` has answered yet and subtract them from the work. Decrement at each `claim`, down to zero. That count has to be conservative, because a worker that was not woken may answer first.

### 5. Bytes named in `likely` stay speculative once they are required
`resolve.rs:236-243`

If `parse` answers `More` with a byte span that it listed as likely, `settle` moves the dep to `inputs` and does not raise it. The slot's urgency is already Required, so no later visit does either, except one with an earlier position. This is deterministic whenever the likely run is still queued. It is latent: Parquet lists only a value there, which is visited again and raised, and Vortex lists nothing.

Fix: push `(span, state.urgency)` to `sweep.raised` if the moved dep is missing.

### 6. An evicted cell that is taken up again is never kept again
`resolve.rs:544`, `resolve.rs:572-582`, `resolve.rs:512`

1. `trim` pops cell C, whose only strong reference is `kept`, moves it to `gone` and unlocks the table.
2. T2 calls `cell(C)`. The upgrade succeeds, because `gone` is still alive.
3. T1 drops `gone`. T2 uses C.

`listed` is still true and C is done, so nothing puts it back. It is lost with T2's last reference and has to be read and parsed again. The accounting stays right.

Fix: clear `listed` in `trim` under the table lock, and have `cell()` put back a done slot that is not listed.

### 7. The wake callback runs under the `wake` mutex
`scan.rs:771`, `scan.rs:778`

The guard in `if let Some(wake) = self.wake.lock().clone()` lives to the end of the block. All workers and I/O threads therefore ring one at a time under one lock, and a callback that calls `set_wake`, or runs a task inline that steps, deadlocks. The contract forbids calling back in, so this is contention rather than a bug. The `clone` shows that it was not intended.

Fix: `let wake = self.wake.lock().clone();` as a statement of its own.

### 8. The stuck check has nothing to trigger it after the last read
`scan.rs:317-319`, `scan.rs:537`

The check runs only in `choose`. If every worker is idle and the last read settles without readying a task, or `take_reads` withdraws the last run, nobody steps again. A scan whose tasks wait for nothing then hangs instead of failing. I found no way into that state, so this is only a net with a hole.

Fix: in `unlock`, wake one worker if some are idle, nothing is claimed and nothing is outstanding. The short cut in `complete` must look at `idle` again after `settled()`.

## Checked and sound

- **Parking.** Waiters start at one and the parker fires last, under the scan lock. An event before that makes `park` ready the task. One after it finds it `Parked`. `unpark` compares the waiter's address, so stale waiters of dropped or repeated sweeps do nothing. Each drive uses the position its task is parked at.
- **Claims.** A slot is claimed or subscribed to in one lock section, and `settle` publishes and takes the waiters in one. `More` registers before its waiters fire. The bytes that another thread has asked for but not registered are covered by its `claimed` count.
- **False stuck errors.** `take` raises `flights` before it lowers `queued`, `withdraw` holds a place in `queued`, and `any_outstanding` reads them in that order, all SeqCst. A completion that readies a task settles under the scan lock. The short cut settles without it only if no waiter reached zero, so every parked task still has another event to come.
- **"A cell needs its own value".** The second sweep always subscribes or claims unless there is a real cycle, including one built by two threads through `More`.
- **`Idle`.** Counted under the scan lock, and each `unlock` sees it. Tokens may be too many, never too few. If a claimed task has been trimmed, `Continue` brings its worker back.
- **News.** Set under the registry lock and swapped outside it. Two announcers may exchange wakes, but one is always sent. A reader that leaves runs behind announces again.
- **Locks and drops.** Order is scan, registry, slot, table. Slots dropped under the scan or registry lock take only the table. `trim`, `close`, `settle` and `unlock` drop after unlocking. No path from the table lock drops a last reference to a slot.
- **Relaxed atomics.** The sums only steer policy, and `sum` clamps a passing negative. `reserved` and `weight` could be counted twice if `reserve` met `weigh`, but a leaf is reserved before any other thread can see it, and a cell only goes through `weigh`, in lock order.
- **Accounting.** `flying`, `granted`, `finished`, `required`, `reserved` and `gone` balance over cancel, withdrawal, failure and late delivery. A panic can leave drift, but the scan is closed then.
- **Failed and late reads.** Short reads become errors. Unknown or repeated ids are ignored. An error reaches only consumers that need the value. Bytes for a slot that is gone or done are dropped and counted.
- **Cancellation** while explored, queued, in flight, arrived, running or finished: the entry goes, claimed work finds that out in `unclaim`, `close` breaks the cycle from flights and kept cells back to the registry, and idle workers are all woken.
- **Eviction.** A new reference to a kept cell can only come from the table, under its lock, or from a flight. Cells with another holder, or whose value has one, are not evicted. Reusing a cell's address is safe, because the slot holds the cell.

## What the Loom models cover

Five models on leaves with one byte input each, one urgency and at most three threads. They cover claim against subscribe, delivery, withdrawal and the two outstanding counters.

They do not cover:
- cells: `keep`, `trim`, `forget`, the table lock, `Slot::drop` against `cell()`
- `Step::More`, `likely`, values under a leaf, failed reads
- urgency and `raise`
- `close` against `take` and `complete`
- the scan lock: `park`, `unpark`, `idle`, `unlock` and the short cut in `complete`. `State` uses `parking_lot` and std atomics directly, so Loom cannot see them. The models imitate that part.

None of the findings above would be caught. Most worth adding: finding 1, `trim` against `cell()` (6), and the idle and completion protocol moved behind `sync.rs`.
