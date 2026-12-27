# After pruning

* DuckDB P-T12 had eight purchases of one map kind and test before
  its first answer. Another history bought again after 24 samples.
  The key already spanned files. Only retries reserved a turn, and
  a full map had been weighted by its buyer's surviving rows.
  Fund outstanding purchases from the remaining expected saving,
  accounting for misses. A cold prior funds discovery. Once a full
  trial has produced no wins, only earned retries can restart it.
* Both readers time formation and landing around the actual transfer.
  This measures processor occupancy including contention, excluding
  the I/O interval. It misses work inside the host's I/O call and
  task dispatch before the pull. Hidden wait removes neither this
  charge nor the measured judgment and refinement costs.
* Compare the cost of both continuations. Carry separate surviving
  fractions for rows and pages through exact tests and proof misses.
  Setup and transfer depend on page survival, marginal CPU on rows.
  Test samples describe the rows that actually reached the test.
* DuckDB V-C33 control, 1,647 reads. Reverting only file lead,
  first-pull demand or description accounting gave 1,635, 1,636,
  1,634. Removing the transfer cap gave 1,378. A transfer limit had
  shortened the planning refill before coalescing. Keep the CPU
  horizon within a file and the transfer cap on reader demand.
* The idle-seat test still checks the wait, page reuse and both
  values across any unordered batches. Its single-batch assertion
  predated the projection split. The list validity case passed
  unchanged, including 30 repetitions on 7a6273030.
* Discounting even the first trial reversed which column map landed
  first on one-worker delayed V-C22. URL saw 8.38M rows instead of
  0.30M. Use potential savings for discovery, learned hit probability
  for retry credits. In the 1% partial-hit fixture that cuts the
  consecutive failed purchases after 1,000 opportunities to nine.
* A forecast of rejection on a proof miss belongs in its price.
  Saving it for the next pick turned two cold halves into a permanent
  zero for the buyer. Later exact samples already describe survivors.
  Dropping the forecast brought V-T6 and V-T12 reads down in controls.

## Checks against 7a6273030

One DataFusion count per build at eight workers. The last column counts
millions of rows passed to predicates, including whole pages and excluding
reuse of a mask. Bytes are after/before. All ten answer hashes matched.

| Query | Reads | Byte ratio | Evaluated M |
|---|---:|---:|---:|
| P-T6 | 369 → 241 | 1.000 | 7.71 → 8.02 |
| P-T8 | 508 → 305 | 1.000 | 24.75 → 12.74 |
| P-T9 | 546 → 320 | 1.000 | 29.07 → 13.57 |
| P-T12 | 535 → 306 | 1.000 | 12.55 → 10.32 |
| V-T6 | 70 → 60 | 1.000 | 7.85 → 8.39 |
| V-T8 | 269 → 224 | 1.002 | 21.96 → 14.16 |
| V-T9 | 267 → 234 | 1.000 | 22.93 → 14.61 |
| V-T12 | 97 → 92 | 1.000 | 10.49 → 11.14 |
| V-C21 | 1652 → 1573 | 1.003 | 99.14 → 107.84 |
| V-C22 | 2893 → 2502 | 0.854 | 115.59 → 117.31 |

DuckDB V-C33 and V-C34 at eight workers, one pair each, 1678 → 1343
and 1644 → 1346 reads, bytes within 0.1%, matching hashes. The cost
of extra evaluations on T6, V-T12 and V-C21 against fewer reads
remains workload dependent. No claim across the interrupted sweeps.

Ohm release, File::pick on 20 conditions and five losing maps. Both
builds bought the original fixture's maps and panicked. Used the maximum
span in both so the same 20,000 choices repeat per sample. Thread CPU
ratio 1.000 (0.962–1.007). To rebuild from this checkout run
`python3 /mnt/nvme/sn/bench/j15plan/j20hot/fixed`. In that script’s directory,
`bash ab.sh` runs ab.py on the two instrumented twenty_conditions tests.
`python3 count.py` and `python3 pt8.py` recorded the predicate counts.
Targeted tests passed including both contracts, both host modules and
five generators at 2,000. No full suites or clippy.

## DataFusion CPU against 7a6273030

With ab.py, one worker / eight workers (one round at eight), P-T6
0.978/0.962, V-T6 0.951/0.851, V-C21 0.858/1.002, V-C23 1.013/0.996.
C21 needed two files to show the extra tests, C23 one. T6 and T12
used one SF1 file per table. T6 did not consistently add rows at one worker.
From /mnt/nvme/sn/bench/j15plan/j21ab, build.py from the checkout
rebuilds the pair, then `python3 check.py run PT6 VT6 VT12 PC23 VC23 VC21`.

V-T12 1.008/1.055. At eight the refill committed all 12 lineitem
stretches with zero marginal CPU and identical half rejection priors.
Cheap ship mode went first on all 12, previously four. Receipt date
rejects 85% against 71% for mode. Both order-key tests also tied cold.
The first rejected only 107 of 1.5M rows and ran first on 12 stretches
against eight. The cold estimate outlives its usefulness across a refill.

P-C23 1.031/0.999. Both traces tested URL first on all 1M rows.
A new bound split one 54 → 10 check into 54 → 24 → 10. Those 24 extra
checks do not establish the cause of the CPU difference. No competing
filter price explained it. Left pricing unchanged.
