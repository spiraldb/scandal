# Top K on the SQL hosts

The nine losses in sn-suite are C24–26 on both DuckDB formats, C24–25 on
DataFusion Vortex and C25 on DataFusion Parquet. Include the other three
DataFusion combinations as controls. The hits checkout has the earlier
10M study. The comparison here uses all 100 clickbench_partitioned files.

On sn-advice (d803358e), both hosts pass advice but neither selects
best_first. The ranked admission limit therefore does not apply.
A projected single key also breaks even on its first test. Suppressing
that trial for ranked scans would leave the ledger without observations.

At eight workers, first engine / sn-advice C25 handoffs on Vortex were
111,040 / 314,748 (DuckDB) and 168,398 / 545,409 (DataFusion).
DuckDB Vortex C24 and C26 CPU remained 405 / 1,189 and 396 / 1,246 ms.
DataFusion Parquet C25 returned 5,723 / 280,167 rows at 347 MB each.
All twelve pairs agreed on the result in three warm rounds via quiet.sh.

Both hosts now supply a primary sort field, direction and heap capacity.
Sending K once left the rest of a group exposed to the first weak
bound. At eight workers C25 Vortex still sent 737,801 DuckDB and
890,381 DataFusion rows. Deliveries now grow with the ledger's count
of completed output. Guards keep their coverage and the host rechecks.
A selected single-part test can compare entries once per generation and
gather codes when that costs less than testing the survivors. A mixed
entry mask leaves zone reasoning intact without scalar intersection.

Ohm 1.100.0-18 with defaults off, release without LTO, 16 CGUs.
glibc mmap/trim 1e9/1e11. Process reads and bytes include host work.
The examples temporarily report NextExec output_rows and DuckDB next_rows.
SCANDAL_CASE_COUNT=2000 generated_cases passed 6,250 executions.
