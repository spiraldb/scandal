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
