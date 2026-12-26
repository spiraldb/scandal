# Eight-worker Vortex outliers

52273580, arms harness, Ohm 1.100.0-18 defaults off, release without LTO,
16 CGUs. Each comparison alternated in one quiet.sh session. All 100
answers in the ten-round repeat matched within host and query. Times
are median wall/CPU ms. Differences below 5% count as noise.

| Ten rounds | DataFusion | DuckDB |
|---|---:|---:|
| Q1 first | 376/398 | 367/394 |
| Q1 new | 92/483 | 82/526 |
| Q1 first Parquet | 95/611 | 77/522 |
| C24 first | 634/1131 | 99/397 |
| C24 new | 546/1552 | 291/1399 |

**Q1 first, 10/10 both.** One worker effectively ran the scan. Joined5
trace showed all 45 internal cuts crossed projected leaves with shipdate
unresolved. To avoid independent filters sharing an output segment,
Region::cut waited until row 6,001,215 (e150905a). One four-group partial
vs 12 new and 49 Parquet. Both Vortex engines read 39.8 MB. Removing the
filter in a separate DF control took 386 → 55 ms, 4 → 364 rows handed
over. Joined5 already emitted four rows on both hosts. No change.

**C24 first, 10/10.** Similar bytes (102/101 MB), different proof work.
DF has dynamic tests on both fields, DuckDB a time bound. The nonempty
SearchPhrase test intersected mixed dictionaries with zone bounds 874
vs 150 times. Domain::dictionary took 233/321 vs 1/157 SIGPROF samples,
221 DF samples probing individual OnPair strings. Skipping just these
optional intersections took DF 648/1171 → 140/542, answers equal.
Joined5 → proof in three pairs was 657 → 639 and 99 → 101. No change.

**C24 new.** DuckDB was slower than DF only 2/10. CPU exceeded two
seconds 3/10 on DuckDB and 5/10 on DF. Five DuckDB rounds gave joined5
615/1191, pqreads 116/589, topk 522/1898, proof 610/2175 (proof grouping
kernel at both intermediate stops). With topk (9aec5000), a suffix with
a lower minimum could outrank completed prefixes, delaying heap updates
and the feedback that grows deliveries beyond K. Slow DuckDB traces cut
1096–1319 prefixes vs 184–253 fast. Directory retain/sweep took 209/1331
PC samples in one slow run. Closing completed prefixes first reduced a
descending K=2 regression from 64 regions to at most eight.

Five proof → fix pairs, equal answers. DuckDB 243/1068 → 121/638,
340 → 365 reads, 102 → 115 MB. DF 930/2183 → 183/690, 460 → 422 reads,
106 → 99 MB. Neither host crossed two CPU seconds after the fix.

C25/26 matched in three pairs. C26 wall fell 332 → 166 / 532 → 135.
C25 timings tied, DuckDB handoffs varied widely (684–1.20M before,
371–1.73M after). scandal-next --lib passed 657, one ignored.
2,000 generated seeds passed (6,250 executions). No full suite.
