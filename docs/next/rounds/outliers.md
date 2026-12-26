# Eight-worker Vortex outliers

52273580, arms SQL and counters, Ohm 1.100.0-18 defaults off, release
without LTO, 16 CGUs. Ten rotating rounds in one quiet.sh session.
All 100 digests agreed within host and query. DataFusion / DuckDB, ms.

* Q1 repeated 10/10 on each. First 376 / 367 (398 / 394 CPU), new
  92 / 82, both 39.8 MB. First Parquet 95 / 77. Four groups times
  1, 12 and 49 partials respectively. With the filter removed in a
  separate three-pair DF control, 386 → 55 ms and 4 → 364 output
  rows (different query). Joined5 trace: all 45 internal boundaries
  crossed a projected leaf with the shipdate guard unresolved. Only
  row 6,001,215 let Region::cut end the batch. This avoids independent
  filters on a shared output segment (e150905a).
* First C24 repeated 10/10. 634 / 99 (1131 / 397 CPU), 102 / 101 MB.
  SIGPROF stacks put 233/321 vs 1/157 samples in Domain::dictionary.
  221 DF samples probed OnPair strings one at a time under that call.
  Both push SearchPhrase != ''. DF carries dynamic tests on both fields,
  DuckDB a time bound. Mixed dictionary/zone intersections for the string
  test ran 874 / 150 times (three-run medians). Skipping just those
  optional intersections cut DF 648 → 140, CPU 1171 → 542, same answers.
  Joined5 → proof in three paired runs: 657 → 639 / 99 → 101 (noise).
  Neither control changed. Joined5 Q1 also emitted four rows on both.
* New C24 reversed the host ordering. Medians 546 / 291, CPU 1552 /
  1399. Over two CPU seconds in 5/10 and 3/10. DuckDB took 122–760 ms,
  including three runs at 601–760. DF took 190–249 or 844–1001.
  Five rotating DuckDB rounds with the proof harness (grouping kernel
  held fixed at the two intermediate stops), wall/CPU: joined5 615/1191,
  pqreads 116/589, topk 522/1898, proof 610/2175. 9aec5000 ranked a
  finished prefix against its suffix. A lower suffix minimum could
  postpone close, so neither the host heap nor the next delivery size
  saw the output. Slow DuckDB runs cut 1096–1319 prefixes vs 184–253
  fast. Directory retain/sweep took 209/1331 PC samples in one slow run.
  Closing finished prefixes first lets deliveries grow. A descending
  128-row test with K=2 went from 64 regions to at most eight.
