# Sharing a coarse scan

At file description every stretch competes for the workers left by the open
stretches and the estimated work in unopened files. Cut again if reducing
row work from W/k to W/(k+1) pays for dispatching the tests, assembly and
delivery. W uses requested rows and the fastest sampled ns/row for each
condition generation and assembly. Cold guesses are 1 ns per operation per
row and 1 µs per dispatch until polling measures it. This estimates all tests
running and omits downstream host cost. The host batch limit still cuts output.
A page has one read and decode. Neither decode nor a cached whole-page
predicate becomes parallel just because more stretches use the result.

Eight workers on cores 20–31. Fresh alternating pairs against ea340ea3c,
three rounds total if wall or CPU moved over 5% (327 of 464). All hashes
matched. Sums of medians in seconds, trunk and candidate. Loss counts are
wall and CPU above 1.05, including noise. D is DuckDB, F DataFusion.
Raw pairs in bench/slowtail/rounds. The explicit-position cost correction
does not apply to these SQL requests. Lance uses binding 2658e57db on both.

| Queries | Format | Wall | CPU | Losses |
|---|---|---:|---:|---:|
| D TPC-DS SF1 | Vortex | 10.32 → 9.32 | 33.53 → 34.37 | 17 / 50 |
| D TPC-DS SF1 | Parquet | 10.68 → 10.66 | 42.87 → 43.40 | 22 / 23 |
| D TPC-H + ClickBench | Vortex | 39.88 → 39.82 | 297.20 → 296.41 | 21 / 9 |
| D TPC-H + ClickBench | Parquet | 56.48 → 56.15 | 428.82 → 425.78 | 10 / 6 |
| F TPC-H + ClickBench | Vortex | 53.95 → 55.37 | 358.20 → 362.51 | 15 / 9 |
| F TPC-H + ClickBench | Parquet | 64.91 → 65.32 | 440.76 → 445.21 | 10 / 7 |
| F T2/11/16/22/18, C0 | Lance | 1.25 → 1.05 | 4.44 → 4.43 | 0 / 1 |

* D Vortex Q26/29/50 wall ratios 0.89/0.77/0.61. Q45 CPU 1.04.
  Q88 wall 1.21. Its 208 pages decoded in 85/80 ms summed, but local
  reads rose 145 → 181. CPU samples in tests and other scheduler work
  outside decode and preparation rose 99 → 126. D Parquet Q36 wall 1.41
  narrowed to 41.5/47.4 ms in the trace, decode 115/122 ms.
* F Vortex C32 accounts for 1.16 of 1.42 s lost. In a separate operator
  trace the 100M-group final aggregate took 41.70/45.07 summed seconds,
  scan decode 119/94 ms. Hash repartition emitted 1,820/1,600 batches.
* Lance T2 wall 0.77, CPU 1.09. For 642 outputs, 1,603,875 values tested,
  three pages and 15.99 MB read on both, decode rose 6.43 → 12.00 MB
  and 7.8 → 16.4 ms. Ordinary payload already waits for coverage. A key
  needed by a test can be demanded before neighbouring tests finish.
  Queue order cannot guarantee those tests finish first. Waiting would
  need dependencies across stretches with potentially opposing test orders.
