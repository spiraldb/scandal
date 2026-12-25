# Emit

Next takes Project, Unnest and Aggregate. Each host uses the same aggregate rules
for both engines. DataFusion keeps fixed-width expressions of equal or greater
width when they save no column slot. The aggregate rule can still bind them
as arguments or keys. DuckDB keeps optional Top-N bounds out of required
aggregate filters, including the one on C18. The host still checks them.

Next runs the shipped grouping kernels and accumulators per decoded batch.
Hosts merge groups. DataFusion merges scalar states per partition and streams
DISTINCT to Final. DuckDB merges as workers drain. Empty scalar scans emit one row.
For decoded dictionaries the kernels can group by code or visit referenced
entries for DISTINCT. This does not change codecs that expand fixed-width
values or add cross-batch sharing. Measure is gone. ExactI64 still supplies
whole visible zone answers for scalar i64 inputs. Other types use rows.

## Release measurements

Both modes matched native in both hosts on 43/43 ClickBench queries (334 rows)
and 22/22 TPC-H SF1 (20,086 rows). Parquet shards 0–9, 10M hits, repacked for
DuckDB. Suite float tolerances, deterministic ties, one-based C and Q numbers.
Both sides used cargo +ohm 1.100.0-18, -Zohm-defaults=no, release, LTO off, 16 codegen units.
DataFusion compare used 16 partitions and --engines df,off,new --plan.
DuckDB native suites used 8 threads, COMPARE_EMIT=1 and SCANDAL_BENCH_PHASES=1.

Only aggregate pushdown toggled. Changed plans below show off→on medians
from three interleaved rounds. S means scalar, G grouped or DISTINCT, — no
change. Bytes sum encoded array nbytes before host conversion across all
scans, including shared buffers. Zero-column batches cost zero. CPU is
process seconds on cores for the entire query. Treat changes below 5% as level.

| Query | DF bytes | DF CPU | DuckDB bytes | DuckDB CPU |
| --- | ---: | ---: | ---: | ---: |
| C1 | — | — | S 0→328 | 0.023→0.017 |
| C2 | S 0→237 | 0.120→0.117 | S 0→224 | 0.107→0.105 |
| C3 | S 40000000→2863 | 0.174→0.148 | S 40000000→3608 | 0.095→0.091 |
| C4 | S 80000000→2243 | 0.117→0.108 | S 80000000→1804 | 0.142→0.107 |
| C5 | G 80000000→86407372 | 0.690→0.786 | G 80000000→86405560 | 0.555→0.776 |
| C6 | G 117247508→81031704 | 1.538→0.817 | G 143976172→114624320 | 1.045→0.996 |
| C7 | — | — | S 80000000→1476 | 0.058→0.057 |
| C8 | G 404268→405984 | 0.132→0.144 | G 404268→405948 | 0.136→0.125 |
| C9 | G 120000000→132866064 | 1.131→1.416 | — | — |
| C13 | G 84096852→95448360 | 1.101→0.965 | G 98510356→109794448 | 1.040→1.148 |
| C15 | — | — | G 101258622→105403038 | 1.166→1.248 |
| C16 | G 80000000→99222116 | 0.694→0.748 | G 80000000→99216680 | 0.699→0.975 |
| C17 | — | — | G 223976172→258718748 | 2.089→2.757 |
| C18 | — | — | G 223976172→258718748 | 2.020→2.834 |
| C21 | S 0→160 | 1.386→1.405 | S 0→154 | 2.364→2.317 |
| C22 | G 103289784→24587058 | 1.604→1.661 | G 169601739→34642781 | 2.634→2.645 |
| C28 | G 119992272→40003246 | 1.721→1.548 | G 119992272→40007460 | 2.308→2.324 |
| C30 | S 20000000→875 | 0.143→0.131 | S 20000000→1804 | 0.126→0.134 |
| C31 | G 13741330→46565246 | 0.966→1.007 | — | — |
| C32 | G 21986128→31809164 | 1.183→0.976 | — | — |
| C33 | G 160000000→250250648 | 4.653→4.485 | — | — |
| C34 | G 504850975→509389911 | 6.356→4.377 | G 980458692→1019864932 | 5.205→5.822 |
| C35 | G 504850975→509389911 | 6.128→3.867 | — | — |
| C36 | G 40000000→58446820 | 0.799→0.846 | G 40000000→58393264 | 0.673→0.949 |
| C37 | G 55249632→57896440 | 0.511→0.455 | G 85075966→88165582 | 0.460→0.556 |
| C38 | G 13373978→13893110 | 0.174→0.159 | G 13362104→13879028 | 0.162→0.172 |
| C39 | G 47408780→47554136 | 0.209→0.204 | G 76774606→76919446 | 0.287→0.293 |
| C41 | G 1198480→1774944 | 0.094→0.108 | G 1198480→1774832 | 0.108→0.110 |
| C42 | G 343752→574008 | 0.086→0.081 | G 343752→570312 | 0.101→0.098 |
| Q6 | S 1826560→2254 | 0.423→0.415 | — | — |
| Q18 | G 103035900→85401868 | 1.473→1.506 | — | — |
| Q22 | S 6019992→5715099 | 0.207→0.204 | — | — |

## What costs CPU

On C5, C16 and C36 both hosts pay for integer hash probes and table growth in
Next before the host merge. C16 cuts 10M rows to 1.6M groups, yet retained
key buffers and counts raise handoff from 80 to 99 MB. DF C9 and DuckDB
C17–18 hash and compare tuple keys in Next before grouping again in the host.
DuckDB C13 and C15 still send 0.94M and 1.30M partials for 1.37M rows.
C34 and C37–38 pay for string hashing and retain the source buffers. DF C34–35
benefit from cutting 10M URLs to 3.71M rows before repartitioning.
DuckDB C30 replaces a native sum with 82 partials. Integer reduction took
80 of 1,595 CPU samples with pushdown. Five more pairs showed +11% on C30
and level CPU on C38. DF C41 hashes two keys and sends 48% more bytes.
Five more DF pairs showed +6% on C41 and level CPU on C8 (0.129→0.127).

## Checks and size

CI profile passes (ignored) were Next 244 (11), shipped core 1,151 (23),
DataFusion 179 (1), DuckDB 356 (3), excluding one nested rerun. Included
SCANDAL_CASE_COUNT=2000 generated_cases. The threaded oracle timed out
during a freeze and passed on rerun. No evidence, condition or region edits.
loc.py Rust lines before→after were Next 6,284→6,283, DataFusion 18,304→18,421
(bridge 642→710, shared crate 17,662→17,711), DuckDB 18,511→18,568
(3,390 unchanged, adapter 15,121→15,178). Shipped kernel +33, DuckDB C++ +10.
