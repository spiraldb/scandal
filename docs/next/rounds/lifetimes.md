# Lifetimes, step 2

4c2e70e2 replaced the design during this run. Its core still matches 1e66cc2f.
The orchestrator's note in life-critique.out.md stops this job after charges.
Steps 3 and 4 are on hold. The old counted wait can deadlock a parent and
child on the same task. The revised design calls for a separate Loom model.
I left critique 1–10 and 13 to that work, except for withdrawal in 9. There
is no new per-input Away copy. I did not change dispatch or failure policy.

## Reproduced before changing code

- All eight tests of sn-runstests failed. R5 reported 32,768 bytes for 65,536
  retained. A cursor blocked on refinement counted 8 of 136. A crossing page
  and a lent More reported (0, 100, peak 0) instead of (100, 300, peak 300).
- Across a 20-byte gap, two 100-byte runs counted 200 in flight and 100 with
  one slice left. Both should count 220. The H6 and P7 flight cases passed on base,
  including failure of a cell while its second flight was out.
- R6 spent 64 bytes alongside 456 under a 512-byte limit. R8 requested 16
  bytes after declining half. A likely input doubled a full 64-byte queue.
  Ordered output behind a stalled read left 800 of 1,600 outside the account.
- After charging loans, physical buffers and parked arrays, the audit still
  found deficits on 219, 286, 583 and 698. All had dynamic conditions.
  Letting rechecks hold the slots of their zone tables cleared all four.

## Changes and limits

- Removed Reads.live, count, Slot.weight, both column counters and the separate
  finished totals. Admission and peak use one account. Its Arc is the existing
  Reads handle. The size is atomic so eviction can read it under the cell table
  lock without acquiring the slot lock. Mutation stays with the owner.
- Runs charge even queued cell bytes. A coalesced flight merges reservations
  at issue, adjusting once for overlap and gaps. Its runs share the charge
  through the last slice. A single run keeps its inline charge. Failure
  releases missing storage. The issued marker still prevents re-registration.
- Critique 11 applies. During exploration the grant covers the cursor. At handoff
  cursor and batch loans count in aggregate. A crossing page charges its slot.
  Parked decoded arrays and held output count until resumed or delivered.
- Removed the prune switch and empty owners. After withdrawal, compact the run
  positions and return survivors to Missing. Admission counts these bytes on
  next use, so a later stage can wait for room. Issued extents stay intact.
  This also fixes R8 before the planned change of demand.
- Critique 12 applies. try_new uses one CAS for speculative runs. Required
  dependencies, including More, still have the old grant rules. Splitting
  grants and enforcing non-head limits across retries belong to D48 step 10.
  The account measures retained work at event boundaries. It excludes
  transient allocations inside a codec or an active task.
- Both oracles failed at seed 2204 after charging physical buffers. A small
  neighbour kept a 2,709,765-byte flight through a 2,700,952-byte opening.
  Peak reached 8,385,019 against 7,135,721 allowed. Capping coalescing at
  the budget passed but took 622,437 simulator reads and split the new
  808-byte regression at 800. Instead, when a flight exceeds the budget
  and one run covers over half, copy and charge the smaller slices on
  delivery. This trades transient space for releasing the large backing
  as soon as the large run goes away. Both hosts passed the replay.
  As before, a codec retaining bytes in its result must report their weight.
  The run charge cannot follow arbitrary clones made by format code.

## Checks

- Core 6,465 to 6,567 lines (wc -l under crates/scandal-next/src excluding
  tests), 233 added and 131 deleted. The 115 lines of test changes
  put the combined diff over 400. target/life2-red.patch separates 98 lines
  of tests and their probe for step 1, leaving 381 changed Rust lines.
  target/life2.patch includes both against HEAD.
- Ohm offline, four jobs, test profile with scandal-next opt-level 2 and
  debug 0. sn-runstests 1db49f6d applied for verification only. The audit
  probe reads the account directly, unwraps the charged finished output and
  checks copied buffers for uniqueness exactly like the original backings.
  target/life2-audit.patch adapts the separate sn-runstests probes after
  combining the branches. target/copied.patch adds all probes to step 2 alone.
- The audit found zero accounting differences on seeds 0–999. Overall it
  passed 48/64 and 747/1,000. Of the latter 1,000, 119 overlapped a flight,
  32 overlapped arrived data, 57 lost a required failure, 63 waited without
  need and 28 waited on declined data. These groups overlap.
- Full suite passed at 1,000 during development and 5,000 on the final tree.
  Both oracles and naive passed 5,000 each. The simulator used 544,206 reads.
  All 12 Loom models passed (19,758 interleavings), including the CI log
  check. No old engine, physical study, CPU timing or wall measurements.
  R5, R6 and R8 pass. Cancellation leaves just the flight charged,
  then zero after teardown. R1–4 and R7 still fail when selected explicitly.
- As in runs.md, median exploration allocations per private leaf over three
  scans of 65,536 1K pages. Columns are for 1, 2 and 8 workers.

| Group | Host | 1 | 2 | 8 |
|---|---|---:|---:|---:|
| 128K | Lends | 1.2540 | 1.2556 | 1.2561 |
| 128K | Reads | 1.7052 | 1.8559 | 1.8889 |
| 1K | Lends | 10.9221 | 10.9221 | 10.9221 |
| 1K | Reads | 11.3600 | 11.3606 | 11.3668 |

No new per-leaf allocation or atomic by inspection. Still zero accounting
atomics per lent input and one Run::used increment per delivered input used.
Joined runs share one allocation. Detached slices add one each. Against runs.md,
the 8-worker reads rows rose by 0.0008 and 0.0001 respectively. Worker
overlap changes run counts. The 1K lent result matches the baseline, which
already exceeds the old rounded 10.92 cutoff.
