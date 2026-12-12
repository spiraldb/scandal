Median warm final time in milliseconds. Ratios divide Scandal by the corresponding native median. Smaller is better.

| Store | Query | Native PQ | Scandal PQ | PQ + rules | Vortex | Scandal VX | VX + rules | PQ ratio with rules | VX ratio with rules |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| NVMe | Q1 | 40.078 | 40.598 | 41.000 | 26.253 | 31.655 | 30.355 | 1.023 | 1.156 |
| NVMe | Q6 | 19.388 | 10.665 | 11.665 | 3.848 | 3.284 | 3.372 | 0.602 | 0.876 |
| NVMe | CB-Q1 | 0.545 | 0.323 | 0.346 | 0.488 | 0.317 | 0.329 | 0.635 | 0.674 |
| NVMe | CB-Q20 | 2.425 | 0.991 | 0.685 | 0.569 | 0.505 | 0.426 | 0.282 | 0.749 |
| s3_50ms | Q1 | 879.932 | 451.073 | 450.748 | 368.887 | 333.963 | 342.332 | 0.512 | 0.928 |
| s3_50ms | Q6 | 1590.689 | 446.396 | 446.066 | 435.478 | 276.985 | 276.357 | 0.280 | 0.635 |
| s3_50ms | CB-Q1 | 108.253 | 54.664 | 53.832 | 161.218 | 55.043 | 55.600 | 0.497 | 0.345 |
| s3_50ms | CB-Q20 | 113.686 | 58.850 | 59.607 | 109.237 | 56.193 | 53.906 | 0.524 | 0.493 |

Each query has equal weight in the geometric mean.

- NVMe scandal-df-pq / df-parquet across 4 queries = 0.606
- NVMe scandal-df-pq+opt / df-parquet across 4 queries = 0.576
- NVMe scandal-df-vx / vortex-datafusion across 4 queries = 0.878
- NVMe scandal-df-vx+opt / vortex-datafusion across 4 queries = 0.846
- s3_50ms scandal-df-pq / df-parquet across 4 queries = 0.440
- s3_50ms scandal-df-pq+opt / df-parquet across 4 queries = 0.440
- s3_50ms scandal-df-vx / vortex-datafusion across 4 queries = 0.564
- s3_50ms scandal-df-vx+opt / vortex-datafusion across 4 queries = 0.563

By suite, with the number of slower queries in parentheses.

- NVMe TPC-H scandal-df-pq / df-parquet = 0.746 (1/2 slower)
- NVMe TPC-H scandal-df-pq+opt / df-parquet = 0.785 (1/2 slower)
- NVMe TPC-H scandal-df-vx / vortex-datafusion = 1.014 (1/2 slower)
- NVMe TPC-H scandal-df-vx+opt / vortex-datafusion = 1.007 (1/2 slower)
- NVMe ClickBench scandal-df-pq / df-parquet = 0.492 (0/2 slower)
- NVMe ClickBench scandal-df-pq+opt / df-parquet = 0.423 (0/2 slower)
- NVMe ClickBench scandal-df-vx / vortex-datafusion = 0.759 (0/2 slower)
- NVMe ClickBench scandal-df-vx+opt / vortex-datafusion = 0.710 (0/2 slower)
- s3_50ms TPC-H scandal-df-pq / df-parquet = 0.379 (0/2 slower)
- s3_50ms TPC-H scandal-df-pq+opt / df-parquet = 0.379 (0/2 slower)
- s3_50ms TPC-H scandal-df-vx / vortex-datafusion = 0.759 (0/2 slower)
- s3_50ms TPC-H scandal-df-vx+opt / vortex-datafusion = 0.767 (0/2 slower)
- s3_50ms ClickBench scandal-df-pq / df-parquet = 0.511 (0/2 slower)
- s3_50ms ClickBench scandal-df-pq+opt / df-parquet = 0.511 (0/2 slower)
- s3_50ms ClickBench scandal-df-vx / vortex-datafusion = 0.419 (0/2 slower)
- s3_50ms ClickBench scandal-df-vx+opt / vortex-datafusion = 0.413 (0/2 slower)
