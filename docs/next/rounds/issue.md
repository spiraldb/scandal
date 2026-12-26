# Parked issue records on joined3

Forecast before measurements against 14a4bd86. LIKE at 32 has about 2.06 parks
and 2.03 issue visits per group. I expect 12.3 → 11 µs per park from moving
classification and ordering out, 4.8 → 4.7 µs per issue from cached payload state.
That saves about 4 ms over 1,465 groups. Expect under 5% change in wall and CPU
on both scans. Interval edits, wake checks and wave construction still run under the gate.
