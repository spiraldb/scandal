Median warm final time in milliseconds. Ratios divide Scandal by the corresponding native median. Smaller is better.

| Store | Query | Native PQ | Scandal PQ | PQ + rules | Vortex | Scandal VX | VX + rules | PQ ratio with rules | VX ratio with rules |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| NVMe | Q1 | 42.182 | 42.914 | 44.043 | 32.826 | 35.055 | 34.983 | 1.044 | 1.066 |
| NVMe | Q2 | 10.763 | 13.386 | 13.042 | 7.966 | 9.114 | 8.824 | 1.212 | 1.108 |
| NVMe | Q3 | 24.479 | 26.049 | 24.812 | 9.550 | 9.819 | 10.099 | 1.014 | 1.057 |
| NVMe | Q4 | 16.495 | 16.069 | 16.086 | 8.816 | 9.718 | 9.439 | 0.975 | 1.071 |
| NVMe | Q5 | 31.568 | 31.184 | 31.015 | 16.329 | 15.530 | 15.417 | 0.982 | 0.944 |
| NVMe | Q6 | 20.190 | 11.583 | 11.884 | 3.978 | 3.323 | 3.454 | 0.589 | 0.868 |
| NVMe | Q7 | 37.211 | 36.240 | 34.912 | 19.657 | 20.076 | 19.552 | 0.938 | 0.995 |
| NVMe | Q8 | 45.417 | 41.745 | 41.430 | 16.350 | 17.585 | 17.510 | 0.912 | 1.071 |
| NVMe | Q9 | 56.444 | 45.065 | 45.206 | 23.437 | 22.031 | 22.018 | 0.801 | 0.939 |
| NVMe | Q10 | 43.644 | 38.135 | 37.820 | 14.859 | 16.462 | 16.168 | 0.867 | 1.088 |
| NVMe | Q11 | 7.762 | 8.993 | 8.965 | 5.496 | 5.487 | 5.591 | 1.155 | 1.017 |
| NVMe | Q12 | 18.147 | 14.252 | 14.332 | 8.659 | 8.470 | 7.968 | 0.790 | 0.920 |
| NVMe | Q13 | 28.434 | 26.580 | 26.691 | 13.911 | 16.964 | 16.838 | 0.939 | 1.210 |
| NVMe | Q14 | 21.256 | 20.631 | 20.021 | 4.916 | 4.582 | 4.623 | 0.942 | 0.940 |
| NVMe | Q15 | 31.159 | 29.523 | 29.714 | 8.142 | 8.948 | 8.971 | 0.954 | 1.102 |
| NVMe | Q16 | 9.641 | 8.708 | 8.884 | 7.042 | 7.510 | 7.937 | 0.921 | 1.127 |
| NVMe | Q17 | 36.728 | 41.419 | 40.615 | 35.210 | 20.318 | 19.033 | 1.106 | 0.541 |
| NVMe | Q18 | 30.716 | 41.475 | 41.922 | 44.874 | 28.184 | 29.030 | 1.365 | 0.647 |
| NVMe | Q19 | 28.586 | 22.948 | 22.887 | 7.348 | 6.519 | 6.378 | 0.801 | 0.868 |
| NVMe | Q20 | 21.731 | 22.471 | 22.315 | 11.823 | 14.648 | 14.435 | 1.027 | 1.221 |
| NVMe | Q21 | 45.065 | 44.281 | 44.454 | 30.707 | 31.018 | 30.294 | 0.986 | 0.987 |
| NVMe | Q22 | 14.489 | 11.929 | 11.597 | 5.096 | 5.243 | 5.164 | 0.800 | 1.013 |
| NVMe | CB-Q0 | 0.169 | 0.080 | 0.087 | 0.138 | 0.081 | 0.079 | 0.515 | 0.572 |
| NVMe | CB-Q1 | 2.289 | 1.550 | 2.962 | 1.414 | 1.391 | 2.142 | 1.294 | 1.515 |
| NVMe | CB-Q2 | 4.749 | 3.323 | 3.436 | 4.010 | 2.374 | 2.543 | 0.724 | 0.634 |
| NVMe | CB-Q6 | 0.215 | 0.104 | 0.109 | 0.176 | 0.105 | 0.106 | 0.507 | 0.602 |
| NVMe | CB-Q20 | 33.572 | 38.706 | 40.690 | 7.456 | 10.922 | 8.332 | 1.212 | 1.117 |
| NVMe | CB-Q23 | 40.865 | 45.622 | 38.828 | 18.947 | 13.036 | 16.482 | 0.950 | 0.870 |
| NVMe | CB-Q24 | 25.327 | 5.157 | 4.863 | 13.604 | 3.237 | 4.808 | 0.192 | 0.353 |
| NVMe | CB-Q29 | 31.933 | 29.707 | 28.037 | 24.581 | 23.929 | 20.850 | 0.878 | 0.848 |
| NVMe | CB-Q33 | 111.364 | 131.236 | 129.429 | 111.318 | 102.496 | 109.230 | 1.162 | 0.981 |

Each query has equal weight in the geometric mean.

- NVMe scandal-df-pq / df-parquet across 31 queries = 0.863
- NVMe scandal-df-pq+opt / df-parquet across 31 queries = 0.876
- NVMe scandal-df-vx / vortex-datafusion across 31 queries = 0.893
- NVMe scandal-df-vx+opt / vortex-datafusion across 31 queries = 0.911

By suite, with the number of slower queries in parentheses.

- NVMe TPC-H scandal-df-pq / df-parquet = 0.952 (7/22 slower)
- NVMe TPC-H scandal-df-pq+opt / df-parquet = 0.946 (7/22 slower)
- NVMe TPC-H scandal-df-vx / vortex-datafusion = 0.982 (13/22 slower)
- NVMe TPC-H scandal-df-vx+opt / vortex-datafusion = 0.976 (12/22 slower)
- NVMe ClickBench scandal-df-pq / df-parquet = 0.680 (3/9 slower)
- NVMe ClickBench scandal-df-pq+opt / df-parquet = 0.725 (3/9 slower)
- NVMe ClickBench scandal-df-vx / vortex-datafusion = 0.706 (1/9 slower)
- NVMe ClickBench scandal-df-vx+opt / vortex-datafusion = 0.770 (2/9 slower)
