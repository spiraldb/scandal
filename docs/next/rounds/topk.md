# Top K on the SQL hosts

The nine losses in sn-suite cover DuckDB C24–26 on both formats,
DataFusion (DF) C24–25 on Vortex (V) and C25 on Parquet (P).
The hits checkout has the earlier 10M study. These runs used all 100 files.

At eight workers, first engine / sn-advice (d803358e) Vortex C25 handoffs
were 111,040 / 314,748 for DuckDB and 168,398 / 545,409 for DF.
DF P C25 handed over 5,723 / 280,167 rows at 347 MB each.
DuckDB V C24 and C26 CPU remained 405 / 1,189 and 396 / 1,246 ms.

Both hosts passed advice but neither activated ranked admission. They now
pass the primary sort key, direction and heap capacity including offset.
Running turns count toward the payload wave. Sending K once still let
DuckDB V C25 hand over 737,801 rows at eight workers. Deliveries now grow
with completed output per worker. Short deliveries reuse filter decodes.
Row tests on paid inputs get a trial at break-even. Rejecting a whole sample
keeps a probe competitive. A single-field test can compare dictionary
entries once per generation and gather codes where cheaper. A mixed mask
leaves zone reasoning intact. The host still checks the candidates.

Each cell gives new core / first engine for **rows handed over, CPU, bytes**
in that order. Bold values exceed 1.10, 1.10 or 1.00 respectively.

| Host, file, query | 1 | 8 | 32 |
|---|---|---|---|
| DF P C25 | 0.019 1.029 1.000 | **22.014** **1.138** 1.000 | **11.579** 1.052 1.000 |
| DF V C24 | 0.012 **1.175** 0.767 | 0.060 0.744 0.885 | 0.004 **1.193** 0.477 |
| DF V C25 | 0.006 1.019 0.997 | 0.013 0.791 0.998 | **1.897** 0.513 0.999 |
| DuckDB P C24 | 0.008 0.914 0.758 | 0.083 1.068 0.909 | 0.018 **1.219** 0.970 |
| DuckDB P C25 | 0.019 1.069 1.000 | **1.354** **1.217** 1.000 | 0.121 **1.180** 1.000 |
| DuckDB P C26 | 0.008 0.909 0.758 | 0.009 **1.204** **1.015** | 0.042 **1.232** 0.952 |
| DuckDB V C24 | 0.012 **1.136** 0.767 | 0.007 **1.398** 0.833 | 0.008 **1.167** 0.440 |
| DuckDB V C25 | 0.006 1.001 0.998 | 0.045 0.911 0.998 | **13.755** 0.728 0.998 |
| DuckDB V C26 | 0.012 **1.130** 0.766 | 0.077 **2.199** **1.471** | 0.007 **1.373** 0.516 |

10 of 27 met all three thresholds.
DuckDB V C25 at eight sent 5,449 rows vs 121,329 on the first engine. At 32 the new
core sent 1,916 to 6,168,650 across three runs. Short ranked deliveries
now gather sparse codes before export. Admission still permits more
reads on DuckDB C26 at eight. The CPU and handoff gaps remain open.

All 36 pairs agreed including controls. quiet.sh, warmup then three
alternating rounds, medians, Ohm 1.100.0-18 defaults off, release without
LTO, 16 CGUs, glibc mmap/trim 1e9/1e11. Temporary NextExec output_rows
and DuckDB next_rows counters. Process CPU and bytes include host work.
D101 serial1/2 matched at 1 and 8. SCANDAL_CASE_COUNT=2000 passed 6,250 executions.
SCANDAL_NEXT_ENGINE=owner passed 35 DF and 139 DuckDB tests (3 ignored).
Lattice and core suites passed (1 ignored), including eight core Loom models.
