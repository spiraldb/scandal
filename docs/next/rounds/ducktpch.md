# DuckDB TPC-H SF1 Parquet, 3fbb2c7b

Trunk lost duckstats parity. Parquet now derives zones from the resident footer.
Cell::resident skipped these recipes. Q10 lost the lineitem join filter (1,478,870 rows)
and returned 42,509 customers. DuckDB now drives Scan::load with zero read capacity
once per requested field. The date test failed at 200 estimated rows vs 10, then all
52 table_scan_multi_file tests passed. No scan core changes or broader suite.
Afterwards EXPLAIN ANALYZE matched all 15/38 operators and extra_info modulo names.
Both bind join filters at scan init, before any batches. Q10 filters l_orderkey,
then c_custkey and c_nationkey. Q22 filters o_custkey after building on customer.
Rows and engine batches at eight threads, shipped/Next, in one callback trace.
Q10 nation 25 1/1, orders 57,069 25/13, lineitem 114,705 49/49, customer 37,967 6/2.
Q22 positive customer 136,308 8/2, all customer 150,000 8/2, orders 190,069 25/13.
All eight entered each customer scan. Output owners were 6/2, 7/2 and 7/2.
Time with ≤2 callbacks active was 43/99%, 35/93%, 52/96% of those scan lifetimes.
One owner got 31,139, 111,629 and 122,880 rows. No reopened leaves or async I/O waits.
Explore::split stops at children. Region::cut lets the first interval exceed 32 Ki rows
until 131,072 candidates or 8 MiB. Q10 spent 62 of 74 customer CPU ms before export.
Rewriting only customer with DuckDB Zstd, 122,880 → 16,384 rows/group gave Next
2 → 10 batches, eight owners. Q10 fell 160 → 97 ms, Q22 61 → 36 at eight threads
(65.84 → 65.88 and 9.54 → 9.52 MB). Encoding can also change. Parallelism dominates.

Three alternating rounds after warmup, quiet.sh 55 s, Ohm 1.100.0-18 release no LTO, 16 units.
Every result matched native DuckDB cell by cell with suite float tolerances.
Medians shipped/Next, wall ms, CPU ms, adapter requests, MB. Logs in /mnt/nvme/sn/bench/ducktpch/fixed.
| Q | One thread | Eight threads |
|---|---|---|
| 1 | 530/544 530/544 56/108 52.4/52.8 | 80/99 538/743 72/108 52.4/52.8 |
| 6 | 249/217 250/219 108/224 48.2/48.6 | 40/42 258/284 135/223 48.2/48.6 |
| 10 | 450/419 450/419 193/209 66.9/66.8 | 103/160 590/619 275/200 68.9/66.9 |
| 22 | 109/108 110/109 26/32 10.9/10.7 | 45/65 194/154 77/36 13.3/10.7 |

Before the fix Next Q10 took 505/156 ms at 1/8, Q22 104/63. The parallel loss remains.
Floor reproducer (bench/ducktpch/scenario.rs), Shape::Large, n=1, eight workers.
Read Column(0) → Open(8 µs) → eight independent Decode(100 µs) → Batch.
Token::run drained one block serially. In the floor host, a 122,880-row Plan::piece
with 8 ms modeled decode and cuts every 15,360 rows raised peak decoders 1 → 3/6
(resident/device), one 64 KiB read and open, same row sum. Lower legal cuts and costs
into independent regions sharing keyed opens when queues drain. Price repeated skips.
