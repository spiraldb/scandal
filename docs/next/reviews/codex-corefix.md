**I would block the merge.** The new handling of failed evidence can turn a type mismatch into silently wrong rows. I also found a wake suppression case with a coalescing host, a process-abort path, and two accounting and scheduling regressions.

I reviewed `fb5a49db...f3a75ae8` only. D22–D26 and the primitives reviews were absent from this checkout, so I read them at `8e5fbe08`. Everything below is from reading. The failing examples are derived, not reproduced. I made no edits and ran no builds or tests.

Paths below are relative to `crates/scandal-next/src` unless otherwise stated.

## Findings

### 1. High — Failed zone evidence can still eliminate matching rows

**Verified.** `evidence.rs:246–249` converts a failed proof into an empty proof, then independently extracts `NotNull` from the same table. `condition.rs:208–212` rejects a table of the wrong type. `condition.rs:521–524` extracts null counts without that check.

**Failing input.** Nullable `i64` column `[NULL, 7]`, predicate `a IS NULL`, and two resident evidence sources, in order:

- A misplaced `i32` zone table covering both rows, with zero nulls.
- A valid dictionary containing `[7]`.

The zone proof fails, but its null count establishes `NotNull`. The dictionary proof consequently skips evaluating null and excludes both rows (`evidence.rs:233–238`, `condition.rs:278–286`). The correct result contains the first row.

The base returned an error. The new test at `tests/pruning.rs:173–190` exercises the two evidence kinds separately on a nonnullable column, so it misses their interaction.

**Smallest fix.** On `prove` failure, record the futile consultation and `continue` before extracting any facts from that table.

### 2. High, conditional on host behavior — Merged wakes can strand ready work

**Verified.** `scan.rs:523` subtracts one outstanding wake per initial claim. `scan.rs:784–790` subtracts outstanding wakes from available work. Only another `Idle` clears the excess.

**Failing interleaving.**

1. Three workers are idle. One read completes and readies two batches sharing a leaf.
2. The scan sends two wakes. The host merges them into one pending notification.
3. One worker claims and delivers the first batch. `woken` is now one, one batch remains ready, and `idle` is one.
4. `finish` calls `unlock` (`scan.rs:738–740`). It sends zero wakes. The worker waits for downstream capacity before requesting another batch.

The second batch has no remaining event to wake a worker. The base would send a wake at step 4.

A host that immediately drains work through `Idle` recovers. The counted-token threaded host also avoids this case (`crates/scandal-next/tests/sim/threads.rs:21–36`). The stronger claim about merged wakes in `docs/next/rounds/corefix.md:23` does not hold generally.

**Smallest fix.** Delete `woken`. Limit completion notifications by how many tasks that completion actually readied, retaining the wake on batch delivery when runnable work remains. Arbitrary dropped notifications still require a host-side guarantee.

### 3. High — A panic on an I/O thread can now abort the process

**Verified.** `scan.rs:318–327` extends the unwind guard to I/O calls. Its destructor closes the scan and invokes the host callback through `unlock` (`scan.rs:363–368`, `797–813`).

**Failing interleaving.** Three workers are idle. A completion readies one. Its wake callback panics because the host's notification channel has closed. During unwinding, the guard tries to notify the other two through the same callback. A second panic aborts the process.

The base lacked this second invocation on the I/O path. The author acknowledges the risk at `docs/next/rounds/corefix.md:22`. The test deliberately disarms the panic after its first occurrence (`tests/faults.rs:52–54`).

**Smallest fix.** Catch callback panics during emergency shutdown so they cannot escape the destructor. Preserve the original panic.

### 4. Medium — The engine waits for evidence it has decided never to evaluate

**Verified.** `condition.rs:166–168,189–191,269` disables proofs for nonmonotone dynamic conditions. `batch.rs:137` disables their optional exact evaluation too. Evidence admission and waiting remain unchanged (`evidence.rs:151–180,269–295`).

**Failing input.** Project `b` with the sole advisory predicate `NOT(a < dynamic_bound)`. The root offers a nonresident zone table for `a`. On the first region, `admit` accepts it without a cost estimate (`evidence.rs:186`). Exploration parks for that read although no future bound can make this expression eligible for a proof.

The old code could use the table, albeit unsafely. The new code makes the wait useless by construction.

**Smallest fix.** Exclude permanently ineligible conditions when constructing evidence offers and rechecks. Keep required guard evaluation separate. An unset bound deserves separate treatment because it can acquire a value.

### 5. Low — Peak memory now misses retained, unopened cells

**Verified.** Arrival removes these bytes from `pending` while retaining their reservation (`resolve.rs:99–107,228–233`). `reads.rs:161–162` still computes the peak exclusively from pending and opened bytes.

**Failing input.** Fetch ten distinct 1 MiB speculative dictionaries sequentially, retain their cells, and reject every batch before parsing its dictionary. With sufficient memory, reservations reach 10 MiB while the reported peak can remain 1 MiB.

This weakens the oracle's memory check (`crates/scandal-next/tests/sim/oracle.rs:351–352`). I found no corresponding loss of reservation enforcement.

**Smallest fix.** Include retained unopened bytes in peak accounting independently of runway.

## Checked and found sound

- **Lock order.** Registration now takes registry then slot. The normal sweep releases slot locks before registration, and cell eviction drops removed slots after unlocking (`reads.rs:173–180`, `resolve.rs:385–388,461,583–600`). I found no internal inverse acquisition.
- **Urgency.** The registration race and promotion of missing `likely` bytes are addressed (`reads.rs:176`, `resolve.rs:249–252`).
- **Parking.** The initial waiter count and identity check protect completion before parking and stale notifications (`reads.rs:29–36`, `scan.rs:382–391,865–874`).
- **Required conditions and errors.** Static predicates and dynamic guards still use the required evaluation path. Required delete and decode errors still propagate (`scan.rs:243–246`, `batch.rs:117–133,235–245`). Skipping other dynamic conditions is consistent with host rechecking.

**Another deletion worth making.** D19 already retires `Cell::with_likely` (`docs/next/BOARD.md:48`). I found no production reader using it. Removing that API would eliminate much of the newly tested cell-specific speculation machinery.