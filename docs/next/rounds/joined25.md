# Joined25

* Mergefn on joined23. One decoder handles length-only pages.
  DuckDB borrows the input across vectors. DataFusion states its session
  batch size. Dropping a partition with a private Arrow split left only
  35,256 of 70,000 rows. The scan owns all untaken batches.
* Joined15 supplies the picker, proof purchases and samples, including
  dynamic join and ranking advice. Scalar map and data waves also use
  the link and per-piece CPU. Both hosts keep their file handles and
  time each submission. With a 100 us wait the two-key test buys the
  extra byte (0.33 ns) with its leading key. With zero wait it takes
  two trailing values for the two ties. Both give the same winner.
* Wave supplies the only cross-scan store. Bind-local versions still
  detect a replaced duplicate path. Publish each occurrence's pin when
  making its footer, even if a previous occurrence opened the path.
  The duplicate-file test went from one read to zero and kept both rows.
  The picker and the reader use the same registry for shared ranges.
  Kept joined23's FileOps, position bounds and map view conversion.

## Integration checks

* Final tips joined22 b7699529a, joined23 95228f8cb and wave a95978aff.
  The last joined22 merge changes a DuckDB test and notes only.
  Library clippy, targeted tests of both sides and one fuzz generator
  at 2,000 per merge. After repairs, 151 focused library tests and 2,000
  cases each of workers, Top-N and gather. Full suites stay with integration.
* DataFusion, Ohm release, ab.py -w 8. All 126 pairs matched each other
  and the stored hashes (seven queries × two formats × nine distinct
  parent builds). Repeated the matrix after repair. Commands and
  ratios in bench/j15plan/j25, pairs.py PARENT BUILD ROUNDS [queries].
* T6 Parquet spent 54 of 736 samples enumerating runs to price the
  refinement. Count edges in bitmap words or walk the occupied pages
  for the same quote. CPU against mergefn 1.12 → 0.99. T21 shared that
  walk. Late join filters gave 1.41M or 3.17M scan rows on both arms.
* C28 Vortex expanded dictionary views to shed a coalesced read.
  One 835 kB view held 7.7 MB and expanded to 3.1 MB. Detach selected
  codes for a single handoff. Prepare a page once before it supplies
  several host vectors. Full query CPU against mergefn 1.107 → 1.017.
* C23 planned 105 fields in 100 files. Open plain projection fields
  on demand after ranking, including provisional overlap. Settle unused
  pages inline. CPU against mergefn fell from 1.95/1.94 to 0.97/0.82
  on Parquet/Vortex. Bound arrival moves both bytes and CPU.

The final DataFusion CPU medians across 14 cells were 0.954 vs joined23,
1.004 vs mergefn, 0.975 vs joined15, 0.951 vs wave and 0.931 vs joined22.
The initial wave tip and the first three merge commits gave 0.972,
0.967, 0.957 and 0.983. One pair per cell, repeats for CPU losses over
5%. Largest remaining ratio 1.048 (V-T9 vs cc83e3e2e). No repeatable
loss over 5%. Skipping the inline read zero-fill saved only 1% on V-C21.
Scatter pricing on the last Top-N wave added bytes. Dropped both trials.
