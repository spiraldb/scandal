**Verdict: send back.** I found no wrong-row counterexample with honest evidence and monotone advice. I found remaining unnecessary waits, lost proofs and two scaling problems.

Read-only review of `d531bbf6..0f231e80` and the requested files at the pinned commit. No builds or tests. The cases below are inferred from code. Rust paths are relative to `crates/scandal-next/src`.

## Findings

**1. High — Parent evidence can still stall exploration.**  
`evidence.rs:228–231`, `condition.rs:279–289,325–330`.

For `s.x IS NULL OR s.x > 0`, let the first row have a positive lower bound and unknown parent validity. It passes either way. The second row has known parent validity and unknown `x`. An outstanding parent table survives because one row lacks validity and another lacks satisfaction. No row needs both.

An all-null parent table also contributes nothing to `s.x IS NULL` without a direct child table.

**Fix:** Test missing validity on open rows only. Apply all-null ancestor evidence through the existing first-null outcome.

**2. High — A weaker table can still destroy an OR proof.**  
`condition.rs:190–195,279–289,322–324`.

For `a > 0 OR s.x > 0`, give nonnullable `a` a minimum of 1 and zero nulls. Its branch establishes satisfaction independently. Add a matching-cut counts-only table for `s.x` beneath nullable `s`. The entire satisfaction evaluation is now disabled. If A arrives first, its satisfaction survives.

**Fix:** Evaluate satisfaction with unsafe nested inputs unbound. Delete the group-wide veto.

**3. High — Tightening misses parked exploration and newly available validity.**  
`scan.rs:1090–1102`, `condition.rs:273–285`, `region/rows.rs:241–249`.

Park exploration on another metadata read with resident minimum 7 and advice `a < 10`. Tighten to 5. Dispatch checks parked batches only, so the redundant read can still issue or hold up progress.

Separately, start `a IS NULL OR a < bound` without a bound, with minima and zero counts on different cuts. The initial proof discards validity. Rechecking ignores the new proof’s validity, losing the joint exclusion.

**Fix:** Include parked explorers in withdrawal. Retain validity independently of predicate usability.

**4. Medium — Useful counts can exhaust backoff.**  
`evidence.rs:211–225`, `region/rows.rs:78–89,203–213`, `ledger.rs:92–102`.

Repeat five groups with nullable `a > 0`, dictionary `[7]` and a counts-only zero table. Counts arriving first earn four futile observations despite enabling every dictionary acceptance. The fifth table is skipped. Dictionary-first arrival instead discharges pending work before the count trial records its observation.

**Fix:** Credit supporting evidence when it enables a decision. Avoid recording unresolved validity as futile immediately.

**5. High — Large sparse leaves repeatedly copy the remaining suffix.**  
`explore.rs:431,450–453`, `region/rows.rs:124–143`, `crates/scandal/src/kernel/row_set/mod.rs:1098–1113`.

One large projected leaf with scattered deletes and many 64K-candidate batches repeatedly materializes every remaining run to count candidates. Binary-search splitting copies more subsets. Total work grows quadratically with batches at fixed run density.

**Fix:** Count and select by rank without materializing intersections. Add this shape to the scaling test.

**6. High — Delayed deletes can cause quadratic stretch movement.**  
`region/rows.rs:229–237`, `tests/work.rs:20–26,57–75`.

Let page evidence create thousands of stretches, then deliver deletes emptying alternate stretches. Repeated middle removals shift surviving `VecDeque` elements quadratically.

**Fix:** Compact survivors once. The scaling counters omit deque movement, allocations, bitmap operations, source searches and binary seeks. The reported run improvements are credible within those limits.

## CPU and first-review disposition

`condition.rs:295–319,325–332,353–363,638–656`, `docs/next/rounds/types.md:94–110`.

Thirteen additional dictionary trials, validity extraction, root-coordinate conversion, per-slot count arrays and scalar-by-scalar merging remain plausible costs. Delete duplicate synthetic-zero binding before merging columns. The identical-input replay weakens the exact-evaluator explanation. Five positive deltas warrant investigation. One A/A difference establishes no noise threshold.

First-review **#1, #2 and #3** remain partially open. **#4** is substantially addressed. **#5** fixes projection reconstruction, though unrelated pages still iterate conditions. **#6, #7 and #8** fix their original mechanisms. Findings 4–6 expose remaining weaknesses in accounting and scaling.