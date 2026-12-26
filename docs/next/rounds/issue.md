# Parked issue records on joined3

Forecast before measurements against 14a4bd86. LIKE at 32 has about 2.06 parks
and 2.03 issue visits per group. I expect 12.3 → 11 µs per park from moving
classification and ordering out, 4.8 → 4.7 µs per issue from cached payload state.
That saves about 4 ms over 1,465 groups. Expect under 5% change in wall and CPU
on both scans. Interval edits, wake checks and wave construction still run under the gate.

At the first comparison two submissions differed with the whole logical span at
the cursor. Restoring each missing piece's boundary for the scheduler's first
span fixed it. All 94,399 device submissions matched across seeds 0..19,999
(revision, span, wanted bytes, order and wave boundaries). generated_cases passed
6,250 executions with zero skips. Timing and parallel runs pending.
