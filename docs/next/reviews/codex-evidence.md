**I would hold the merge.** I found no new silent wrong-row case, but the combined branches can stall on unnecessary reads, suppress a required failure, misaccount metadata memory and issue reads that incremental evidence should have eliminated.

I reviewed `d3f27894` against its parent and the host worktree through `593139c4`, including the fixes committed there during this review. I excluded the findings already reported in the requested reviews.

The implementation details below are verified by reading. The counterexamples are inferred, without execution. No edits, builds, tests or subagents.

Paths are relative to `crates/scandal-next/src`. **H** denotes the host worktree.

## Hangs and failure propagation

### 1. High — A failed required refinement can disappear behind optional evidence

`explore.rs:160–178`, `resolve.rs:765–776`, **H** `resolve.rs:301–311,786–793`, `explore.rs:194–212`.

Give an unopened file a required footer and an optional zone table. A resident proof already establishes that some rows qualify. Issue both reads, drop the footer token and leave the table outstanding.

The failure wakes the explorer. On its next visit the footer is done, so the explorer omits it from `wants`. The host branch's new required-failure check examines only the slots in `wants`. The explorer parks on the optional table before reaching `visit.refined`, which would report the footer error.

The scan can remain idle indefinitely despite knowing about a required failure.

**Why missed.** The new host failure tests cover leaves, multiple columns and nested value dependencies (**H** `tests/ending.rs:46–65`). The incremental tests stall evidence alongside successful evidence. Neither combines a failed refinement with outstanding evidence.

**Smallest fix.** After applying available exclusions, check an already-failed mandatory refinement before parking on anything else. Keep the optional coarse-leaf fallback.

### 2. High — A later column can invalidate an earlier column's wait without releasing it

`explore.rs:445–485,714–766`, `evidence.rs:248–257`.

Put evidence on children below each field's initial concat. Query `WHERE a >= 0 AND b >= 0 SELECT c`.

1. A's first table proves its condition on the first half. A second table remains outstanding.
2. B's table arrives and excludes the second half.
3. The explorer revisits A first and records its outstanding request.
4. It then applies B's exclusion. The first row survives, so `Descent::Excluded` does not restart the walk.
5. `cut` returns the previously collected `wants` and parks.

Every remaining candidate already satisfies A. Nevertheless, its stalled table prevents output. The same problem extends to an outstanding refinement of the now-unneeded filter column.

**Why missed.** `tests/incremental.rs:63–79` places both tables on the same struct visit, where the final retention pass sees both findings. The simulator eventually settles outstanding reads.

**Smallest fix.** When a later descent changes knowledge, reconsider earlier blocked columns before parking. Recompute whether a filter-only column still has any open condition on the surviving rows.

### 3. High — Exclusions can strengthen a dictionary proof without triggering reconsideration

`evidence.rs:237–252,313–326`.

Take nullable A with values `[7, NULL]`, dictionary `[7]`, and a zone table establishing zero nulls on the first row only. Query `a >= 0 AND b >= 0`.

Initially the dictionary cannot prove A true everywhere. Now B's table arrives, excluding the second row. An additional A evidence request is still outstanding.

`seen.lacking(NotNull(a))` would now be empty. But the dictionary reruns only when it arrives itself or a new nonempty `NotNull(a)` finding appears. B supplied an exclusion. The additional A request survives and the explorer waits for it.

**Why missed.** `tests/incremental.rs:94–111` supplies a late null count covering the whole node. It never establishes non-nullness through the intersection of an earlier count and a later exclusion.

**Smallest fix.** Reconsider ready values when exclusions shrink their candidate set sufficiently to establish non-nullness. Remember whether the dictionary has already been evaluated with that stronger assumption.

## Memory

### 4. High — The host's new metadata grant can both double-charge and omit dependencies

**H** `explore.rs:205,292,359`, `resolve.rs:257–265,313–324`, `scan.rs:783–789,885–889`.

The host fix computes a parked explorer's reservation by recursively summing `slot.awaited()`. Incremental waking makes two problems particularly visible.

- Two evidence cells share one 8 MiB index. Both walks count it, reserving 16 MiB for one physical dependency.
- A table needs its own bytes and an index. Its own bytes arrive first. `deliver` reserves the table's bytes, although the index is still missing. On the next incremental park, `awaited()` returns zero immediately for the reserved table, skipping the entire outstanding index.

The first suppresses useful admission. The second permits admission against memory already promised to other reads.

**Why missed.** **H** `tests/pruning.rs:453–481` uses independent eight-byte cells. The simulator checks `peak_bytes`, which does not measure the grants that govern admission.

**Smallest fix.** Charge pending cell bytes once at their slot when registered and adjust that charge on delivery, resolution or withdrawal. Delete the recursive `awaited()` calculation and the parked-task copy of that charge.

### 5. Medium — Incremental advice retains every historical prefix of the ready tables

`evidence.rs:29–34,329–352`, `explore.rs:153–157,719–720`, `resolve.rs:372–380`.

Give one offer 100 fields, each with an advisory comparison, and deliver their tables separately.

Each arrival builds `tables` from **all** ready sources. Only newly informed conditions are selected, but each new `Recheck` retains the entire table vector. The visit therefore retains 5,050 table references and paths for 100 tables.

There is also a charge-lifetime problem. A field needed only for advice can lose its visit and slot when the cursor is constructed. Its table remains alive through these rechecks after the slot discharges its weight.

**Why missed.** The simulator generates one dynamic comparison (`../tests/sim/oracle.rs:176–187`). Its memory oracle observes slot accounting, excluding the accumulated vectors and tables surviving their slots.

**Smallest fix.** Keep only tables used by the saved conditions, and keep their charged slots. Consolidate rechecks for the same condition and compatible cuts instead of appending successive prefixes.

## Withdrawal and duplicate reads

### 6. High — An issued member keeps unissued siblings alive after withdrawal

`reads.rs:62–78,245–266`, `resolve.rs:44–55,166–186,406–418`, **H** `reads.rs:81–90,270–289`.

Give evidence B two distant byte inputs, or its own bytes and a separate index. Issue its first input and leave the other queued. Now let evidence A prove the filter true, making B unnecessary, while projected rows remain.

Dropping B's offer does not drop B's slot. The outstanding flight owns it. Consequently its unissued input remains missing, its dependency remains strongly referenced, and the registry still considers the queued member wanted.

The host's improved flight pinning preserves this behavior even more reliably.

**Why missed.** `tests/incremental.rs:115–129` withdraws a wholly unissued index. The stalled-read tests use separate single-input cells. Neither partially issues the cell being withdrawn.

**Smallest fix.** Separate consumer demand from flight ownership. When the last consumer disappears, withdraw outstanding unissued dependencies while preserving the issued flight's charge until settlement.

### 7. High — A successfully delivered declared dictionary can be read twice

`resolve.rs:102–112,307–318,645–666,699–709`, `evidence.rs:248–252`, `../../scandal-next-parquet/src/chunk.rs:115–129,169–181`.

Use a projected dictionary-coded column whose dictionary is also evidence.

1. Issue its dictionary read and another table that can prove its filter.
2. The table proves the filter true. The dictionary evidence offer disappears.
3. The dictionary read completes while the explorer still waits for unrelated evidence.
4. `deliver` calls `keep`, but the dictionary is declared and has no parsed outcome. `keep` retains nothing.
5. The flight releases its last reference. Projection subsequently creates a fresh slot and reads the same dictionary again.

This needs neither eviction nor memory pressure.

**Why missed.** The ample-memory oracle asserts that metadata was not **parsed** twice (`../tests/sim/oracle.rs:404–406`). The first dictionary was never parsed. Rereads are reported separately without failing the case (`:544–555`). The round already reports 54 additional cases with repeated bytes (`docs/next/rounds/evidence.md:53–56`), although those aggregate counts cannot establish their cause.

**Smallest fix.** Retain successfully arrived inputs of declared cells when no further physical inputs are outstanding. Keep declaration alone incapable of initiating a read.

### 8. High — `Worker::step` defeats withdrawal on the ordinary single-reader path

**H** `scan.rs:102–105,635–655`, `reads.rs:255–289`, `tests/mod.rs:199–205,257–265`.

Repeat `tests/incremental.rs:48–60` with a real host using `worker.step(now, 1)`.

The first table completes and readies the explorer. The next step has one free transport slot. It calls `issue` before `claim`, immediately returning the second table's token. Only a subsequent step can apply the first table and discover that the second was unnecessary.

A synchronous host can consequently block on precisely the read this commit was intended to eliminate. With greater capacity, the host can receive the entire evidence wave together.

**Why missed.** The evidence regression explicitly steps before taking more reads. The host test rig preserves that artificial separation using `step(..., 0)` and a test-only `issue`. The simulator measures aggregate waste without asserting this particular physical read sequence.

**Smallest fix.** Give an explorer awakened by evidence a chance to consume that evidence before issuing its remaining optional reads. Preserve independent required dispatch. Delete the `Progress::Reads` documentation claiming one task waits for every returned read and that they should finish together. D33 invalidates that contract.

## Checked and found sound

- **Candidate and proof monotonicity.** Earlier exclusions and true proofs are subtracted when determining remaining work. I found no new path that restores excluded rows (`evidence.rs:143–153,284–305`, `known.rs:54–59,73–98`).
- **Joint proofs.** An arriving field is evaluated with earlier ready fields. Missing statistics remain unknown and incompatible zone cuts produce no proof (`evidence.rs:329–337`, `condition.rs:218–258`).
- **Nullable ancestors.** Dictionary evaluation still tests nullable ancestors independently. A failed zone evaluation cannot establish non-nullness through the new path (`condition.rs:270–302`, `evidence.rs:335–344`).
- **Advice.** Dynamic satisfaction stays out of permanent knowledge (`evidence.rs:287–288`). The host merge should preserve its corresponding `is_advice()` guard.
- **First-event parking.** The two initial counts and atomic first-event election handle delivery before, during and after parking. I found no lost notification in that protocol itself (`reads.rs:26–59`, `scan.rs:415–424,972–981`).
- **Declaration identity.** Holding the cell allocation prevents address reuse. Removing the last declaration releases its retained slot outside the cell-table lock (`resolve.rs:75–112`).
- **Ordinary data batches.** They retain their existing all-input waiting behavior. Required and optional refinement remain distinguishable from actual evidence offers (`explore.rs:322–325`, `batch.rs:131–149`).

I would keep incremental application, the first-event waiter and owned read tokens. The most important merge changes are to reconsider outstanding demand after every relevant proof, distinguish flight ownership from consumer demand, and let ready evidence run before dispatching the reads it may eliminate.