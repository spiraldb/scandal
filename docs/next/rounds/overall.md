# Against the current engine

`ngates/scandal-next` at 59bb206c: no host API rewrite, no hint for neighbouring batches, no runs (D38). Release build with ohm, 16 cores, other builds frozen, local NVMe, files likely in the page cache, `MALLOC_*` as in `rounds/roles.md`. Raw output and the script in `data/overall-*`.

## Scans: 21 Parquet cases

Same rows in every run of every case.

| Workers | Geometric mean of time, new / old | Worst | Best |
|---:|---:|---|---|
| 1 | 0.94 | hits_user.p +12% (8.1 to 9.2 ms) | hits_adv.p -26% |
| 8 | 0.95 | cb_full +8% | hits_user.p -19% |
| 16 | 0.98 | hits_counter.p +38% (17.4 to 24.1 ms) | cb_like -17% |

- Reads: fewer or equal in 20 of 21, often by far (cb_full 253 to 31, q1 491 to 108, hits_full.p 295 to 102). cb_range needs 10 instead of 8.
- Bytes: equal or fewer in 20, hits_full.p 145 to 123 MB. hits_adv.p reads 2.0 instead of 1.9 MB.
- `hits_counter.p` at 16 workers is unexplained.

## Queries through DataFusion, 16 partitions

All 22 TPC-H queries at scale factor 1 and all 18 ClickBench-style queries give the rows of DataFusion's own reader. The program counts reads and bytes, not time.

- TPC-H reads: fewer than the current engine in 17 of 22, more in Q1, Q6, Q12, Q14 and Q15. Q18 reads 51 MB where the others read 35 to 38, probably for want of column statistics.
- Top k by time: 9.6 MB against 26.3 for the current engine and 91.0 for DataFusion. By watch id: 59.6 against 91.6 and 92.1.

## Not covered

Time of whole queries, Vortex, DuckDB and Lance files, object stores, memory, more than 16 workers.
