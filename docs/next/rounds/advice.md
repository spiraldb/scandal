# Row evidence from host advice

On joined5 (c0767b8c) both hosts already supply Wanted::Candidates.
The split-enabled owner still returned 6,001,215 lineitem rows on DF Vortex T9.
The lattice priced optional metadata but never offered a row test.
It skipped binding the expression and ignored advisory row results.

An infallible snapshot now competes with emit and metadata once the
required predicates have covered a projection. It adds its marginal bytes
and observed test cost. Rejections save other output work, handoff
(3 ns per field) and a host probe estimated at the test rate.
At break-even, try a key already needed for output unless the host can tighten a top-N bound.
The ledger learns rejection and cost per scan and generation.
A pass proves nothing. An evaluation key prevents retesting survivors
until a new generation arrives. Opening projected inputs reprices the
choice before decode, including a bound published during the read.

## SF1 joins on real hosts

[All 80 pairs](advice.csv) cover T2–5 and T7–22 at eight partitions.
Values below sum query medians, present/owner. Compare within each pair.
All answers matched. Rows sum scan outputs including partial groups.

| Host and format | Rows | Wall ms | CPU ms | MB | Reads |
|---|---:|---:|---:|---:|---:|
| DataFusion Parquet | 17,732,202/22,811,352 | 1,944/2,340 | 11,233/13,038 | 1,183/1,171 | 3,892/8,052 |
| DataFusion Vortex | 19,896,595/19,266,166 | 1,384/1,569 | 6,826/6,259 | 894/894 | 2,852/2,880 |
| DuckDB Parquet | 18,804,574/18,816,882 | 1,515/1,948 | 8,309/11,758 | 1,114/1,101 | 3,594/6,835 |
| DuckDB Vortex | 18,803,452/18,679,684 | 1,009/1,331 | 4,158/5,087 | 842/842 | 2,501/2,666 |

DF Vortex T9 now hands over 319,404 lineitem rows on both arms at
59.92 MB each for that scan. The full query returned 175 rows with
135/134 ms wall (within noise), 860/672 ms CPU and 71.38/71.36 MB.
DuckDB Vortex T4 handed over 202,087 rows on both after trying the projected key.
DuckDB Vortex T9 matched scan rows but still cost 110/266 ms wall.
Owner took longer overall in all four suites. Parquet needed many more reads.

Scan rows matched in 60 pairs. DF Parquet T18 accounts for 4,501,183
extra rows from grouped SUM (1,500,032/6,001,215). Both advised scans
matched at 57 orders and 399 lineitems. T5 still sent 665,286 extra rows.
Arrival order and learned prices can change which probes pay.

## Method and checks

Both arms used Ohm 1.100.0-18, defaults off, release without LTO, 16 CGUs.
quiet.sh, glibc mmap/trim thresholds 1e9/1e11, warmup then three
alternating rounds. Process CPU and syscr/rchar include host work.
Temporary example counters summed DF NextExec output_rows after execution
and DuckDB next_rows deltas on separate present and owner connections.

D101 `compare --engines new,owner` matched all answers on Parquet lineitem.
At 1 and 8 partitions, serial1 wall medians summed to 945/1112 and
213/322 ms. For serial2 the sums were 356/426 and 95/134 ms.

scandal-next --lib passed 620 with one existing ignored lookahead case.
Tests cover sparse host rechecks, skipping expensive and unselective
probes, arrival during I/O, tightening during a test and Parquet T2's
missing subscription when dictionary codes arrive before the size.
SCANDAL_CASE_COUNT=2000 generated_cases passed 6,250 executions.
