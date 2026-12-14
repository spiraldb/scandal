Median warm final time in milliseconds. Ratios divide Scandal by the corresponding native median. Smaller is better.

| Store | Query | Native PQ | Scandal PQ | PQ + rules | Vortex | Scandal VX | VX + rules | PQ ratio with rules | VX ratio with rules |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| NVMe | Q1 | 40.078 | 40.598 | 41.000 | 26.253 | 31.655 | 30.355 | 1.023 | 1.156 |
| NVMe | Q6 | 19.388 | 10.665 | 11.665 | 3.848 | 3.284 | 3.372 | 0.602 | 0.876 |
| NVMe | CB-Q1 | 0.545 | 0.323 | 0.346 | 0.488 | 0.317 | 0.329 | 0.635 | 0.674 |
| NVMe | CB-Q20 | 2.425 | 0.991 | 0.685 | 0.569 | 0.505 | 0.426 | 0.282 | 0.749 |

Each query has equal weight in the geometric mean.

- NVMe scandal-df-pq / df-parquet across 4 queries = 0.606
- NVMe scandal-df-pq+opt / df-parquet across 4 queries = 0.576
- NVMe scandal-df-vx / vortex-datafusion across 4 queries = 0.878
- NVMe scandal-df-vx+opt / vortex-datafusion across 4 queries = 0.846

By suite, with the number of slower queries in parentheses.

- NVMe TPC-H scandal-df-pq / df-parquet = 0.746 (1/2 slower)
- NVMe TPC-H scandal-df-pq+opt / df-parquet = 0.785 (1/2 slower)
- NVMe TPC-H scandal-df-vx / vortex-datafusion = 1.014 (1/2 slower)
- NVMe TPC-H scandal-df-vx+opt / vortex-datafusion = 1.007 (1/2 slower)
- NVMe ClickBench scandal-df-pq / df-parquet = 0.492 (0/2 slower)
- NVMe ClickBench scandal-df-pq+opt / df-parquet = 0.423 (0/2 slower)
- NVMe ClickBench scandal-df-vx / vortex-datafusion = 0.759 (0/2 slower)
- NVMe ClickBench scandal-df-vx+opt / vortex-datafusion = 0.710 (0/2 slower)
