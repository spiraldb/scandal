Median warm final time in milliseconds. Ratios divide Scandal by the corresponding native median. Smaller is better.

| Store | Query | Native PQ | Scandal PQ | PQ + rules | Vortex | Scandal VX | VX + rules | PQ ratio with rules | VX ratio with rules |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| NVMe | Q1 | 50.274 | 44.905 | 44.067 | 31.322 | 34.755 | 32.461 | 0.877 | 1.036 |
| NVMe | Q2 | 10.671 | 13.458 | 13.210 | 8.101 | 8.480 | 8.674 | 1.238 | 1.071 |
| NVMe | Q3 | 24.008 | 25.551 | 24.811 | 8.998 | 9.711 | 9.716 | 1.033 | 1.080 |
| NVMe | Q4 | 15.436 | 15.655 | 15.780 | 9.000 | 9.399 | 9.308 | 1.022 | 1.034 |
| NVMe | Q5 | 31.623 | 30.437 | 31.514 | 16.174 | 15.416 | 15.296 | 0.997 | 0.946 |
| NVMe | Q6 | 20.188 | 14.117 | 11.747 | 3.963 | 3.503 | 3.659 | 0.582 | 0.923 |
| NVMe | Q7 | 37.543 | 36.347 | 36.511 | 19.537 | 19.869 | 19.646 | 0.973 | 1.006 |
| NVMe | Q8 | 44.762 | 41.290 | 42.058 | 15.501 | 17.301 | 16.974 | 0.940 | 1.095 |
| NVMe | Q9 | 57.724 | 44.972 | 45.846 | 22.376 | 21.736 | 21.907 | 0.794 | 0.979 |
| NVMe | Q10 | 44.183 | 38.844 | 38.669 | 14.332 | 16.238 | 15.742 | 0.875 | 1.098 |
| NVMe | Q11 | 7.824 | 8.998 | 8.961 | 5.235 | 5.346 | 5.367 | 1.145 | 1.025 |
| NVMe | Q12 | 17.988 | 14.642 | 14.008 | 8.808 | 8.302 | 8.054 | 0.779 | 0.914 |
| NVMe | Q13 | 27.740 | 25.950 | 26.429 | 13.952 | 16.871 | 16.268 | 0.953 | 1.166 |
| NVMe | Q14 | 20.918 | 20.158 | 20.389 | 4.903 | 4.706 | 4.677 | 0.975 | 0.954 |
| NVMe | Q15 | 31.038 | 29.795 | 29.302 | 8.222 | 9.007 | 8.733 | 0.944 | 1.062 |
| NVMe | Q16 | 9.267 | 8.969 | 8.564 | 6.850 | 7.622 | 7.568 | 0.924 | 1.105 |
| NVMe | Q17 | 36.906 | 40.370 | 40.636 | 33.838 | 19.472 | 18.706 | 1.101 | 0.553 |
| NVMe | Q18 | 30.564 | 41.249 | 43.185 | 44.674 | 28.301 | 28.585 | 1.413 | 0.640 |
| NVMe | Q19 | 27.075 | 22.620 | 23.030 | 7.272 | 6.823 | 6.324 | 0.851 | 0.870 |
| NVMe | Q20 | 22.195 | 22.290 | 22.144 | 11.742 | 14.740 | 14.152 | 0.998 | 1.205 |
| NVMe | Q21 | 45.481 | 44.431 | 44.562 | 30.140 | 30.779 | 30.953 | 0.980 | 1.027 |
| NVMe | Q22 | 14.990 | 11.330 | 11.689 | 5.231 | 5.185 | 5.229 | 0.780 | 1.000 |
| NVMe | CB-Q0 | 0.193 | 0.075 | 0.077 | 0.127 | 0.079 | 0.077 | 0.399 | 0.606 |
| NVMe | CB-Q1 | 2.225 | 1.492 | 2.845 | 1.315 | 1.345 | 2.134 | 1.279 | 1.623 |
| NVMe | CB-Q2 | 4.677 | 3.251 | 14.853 | 4.149 | 2.238 | 7.326 | 3.176 | 1.766 |
| NVMe | CB-Q6 | 0.184 | 0.097 | 0.111 | 0.153 | 0.099 | 0.098 | 0.603 | 0.641 |
| NVMe | CB-Q20 | 33.229 | 39.949 | 39.766 | 7.739 | 10.910 | 8.279 | 1.197 | 1.070 |
| NVMe | CB-Q23 | 41.258 | 37.960 | 36.725 | 18.743 | 12.928 | 17.905 | 0.890 | 0.955 |
| NVMe | CB-Q24 | 25.296 | 5.205 | 5.021 | 13.601 | 2.952 | 4.833 | 0.198 | 0.355 |
| NVMe | CB-Q29 | 32.128 | 29.777 | 27.517 | 24.066 | 24.452 | 21.103 | 0.856 | 0.877 |
| NVMe | CB-Q33 | 114.944 | 129.365 | 129.343 | 116.494 | 102.098 | 109.989 | 1.125 | 0.944 |

Each query has equal weight in the geometric mean.

- NVMe scandal-df-pq / df-parquet across 31 queries = 0.856
- NVMe scandal-df-pq+opt / df-parquet across 31 queries = 0.914
- NVMe scandal-df-vx / vortex-datafusion across 31 queries = 0.897
- NVMe scandal-df-vx+opt / vortex-datafusion across 31 queries = 0.949

By suite, with the number of slower queries in parentheses.

- NVMe TPC-H scandal-df-pq / df-parquet = 0.954 (7/22 slower)
- NVMe TPC-H scandal-df-pq+opt / df-parquet = 0.948 (6/22 slower)
- NVMe TPC-H scandal-df-vx / vortex-datafusion = 0.991 (13/22 slower)
- NVMe TPC-H scandal-df-vx+opt / vortex-datafusion = 0.977 (13/22 slower)
- NVMe ClickBench scandal-df-pq / df-parquet = 0.657 (2/9 slower)
- NVMe ClickBench scandal-df-pq+opt / df-parquet = 0.836 (4/9 slower)
- NVMe ClickBench scandal-df-vx / vortex-datafusion = 0.703 (3/9 slower)
- NVMe ClickBench scandal-df-vx+opt / vortex-datafusion = 0.885 (3/9 slower)
