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
