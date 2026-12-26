# Eight-worker Vortex outliers

52273580, arms SQL and counters, Ohm 1.100.0-18 defaults off, release
without LTO, 16 CGUs. Ten rotating rounds in one quiet.sh session.
All 100 digests agreed within host and query. DataFusion / DuckDB, ms.

* Q1 repeated 10/10 on each. First 376 / 367 (398 / 394 CPU), new
  92 / 82, both 39.8 MB. First Parquet 95 / 77. Four groups times
  1, 12 and 49 partials respectively. With the filter removed in a
  separate three-pair DF control, 386 → 55 ms and 4 → 364 output
  rows (different query). The gated cut rule predates joined5.
* First C24 repeated 10/10. 634 / 99 (1131 / 397 CPU), 102 / 101 MB.
* New C24 reversed the host ordering. Medians 546 / 291, CPU 1552 /
  1399. Over two CPU seconds in 5/10 and 3/10. DuckDB took 122–760 ms,
  including three runs at 601–760. DF took 190–249 or 844–1001.
