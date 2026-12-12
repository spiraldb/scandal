Median warm final time in milliseconds. Ratios divide Scandal by the corresponding native median. Smaller is better.

| Store | Query | Native PQ | Scandal PQ | PQ + rules | Vortex | Scandal VX | VX + rules | PQ ratio with rules | VX ratio with rules |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| NVMe | Q1 | 40.158 | 39.566 | 40.573 | 31.681 | 32.293 | 30.677 | 1.010 | 0.968 |
| NVMe | Q2 | 10.309 | 14.114 | 13.535 | 8.028 | 8.415 | 8.483 | 1.313 | 1.057 |
| NVMe | Q3 | 23.523 | 24.606 | 25.553 | 8.701 | 9.403 | 10.134 | 1.086 | 1.165 |
| NVMe | Q4 | 15.552 | 15.576 | 15.427 | 7.975 | 9.749 | 9.361 | 0.992 | 1.174 |
| NVMe | Q5 | 30.221 | 27.511 | 29.495 | 14.495 | 14.954 | 14.529 | 0.976 | 1.002 |
| NVMe | Q6 | 19.394 | 10.605 | 10.718 | 3.927 | 3.251 | 3.155 | 0.553 | 0.803 |
| NVMe | Q7 | 36.591 | 31.593 | 31.005 | 18.917 | 18.374 | 19.162 | 0.847 | 1.013 |
| NVMe | Q8 | 42.537 | 39.644 | 37.538 | 13.622 | 16.056 | 15.304 | 0.882 | 1.124 |
| NVMe | Q9 | 53.173 | 39.433 | 39.866 | 20.831 | 20.030 | 19.097 | 0.750 | 0.917 |
| NVMe | Q10 | 42.968 | 36.819 | 35.809 | 13.692 | 14.582 | 15.133 | 0.833 | 1.105 |
| NVMe | Q11 | 7.951 | 9.288 | 10.178 | 5.641 | 5.395 | 5.551 | 1.280 | 0.984 |
| NVMe | Q12 | 17.712 | 13.933 | 14.002 | 8.682 | 8.637 | 7.858 | 0.791 | 0.905 |
| NVMe | Q13 | 26.623 | 27.675 | 27.594 | 10.248 | 15.943 | 16.378 | 1.036 | 1.598 |
| NVMe | Q14 | 19.764 | 17.525 | 18.165 | 4.569 | 4.418 | 4.243 | 0.919 | 0.929 |
| NVMe | Q15 | 29.907 | 25.722 | 26.380 | 7.429 | 8.431 | 8.477 | 0.882 | 1.141 |
| NVMe | Q16 | 9.061 | 8.575 | 8.384 | 6.769 | 7.507 | 7.535 | 0.925 | 1.113 |
| NVMe | Q17 | 35.321 | 36.672 | 36.161 | 29.806 | 19.125 | 18.456 | 1.024 | 0.619 |
| NVMe | Q18 | 29.251 | 36.853 | 38.126 | 40.020 | 27.312 | 26.434 | 1.303 | 0.661 |
| NVMe | Q19 | 26.602 | 22.053 | 22.517 | 7.325 | 6.463 | 6.230 | 0.846 | 0.851 |
| NVMe | Q20 | 20.903 | 20.086 | 19.870 | 10.540 | 14.092 | 13.620 | 0.951 | 1.292 |
| NVMe | Q21 | 40.419 | 41.030 | 41.734 | 27.163 | 28.781 | 28.947 | 1.033 | 1.066 |
| NVMe | Q22 | 14.182 | 12.069 | 12.096 | 5.078 | 5.280 | 5.515 | 0.853 | 1.086 |
| NVMe | CB-Q0 | 0.179 | 0.080 | 0.077 | 0.130 | 0.089 | 0.080 | 0.433 | 0.614 |
| NVMe | CB-Q1 | 0.556 | 0.363 | 0.349 | 0.451 | 0.339 | 0.312 | 0.627 | 0.693 |
| NVMe | CB-Q2 | 0.567 | 0.341 | 0.348 | 0.464 | 0.368 | 0.354 | 0.613 | 0.763 |
| NVMe | CB-Q6 | 0.166 | 0.103 | 0.100 | 0.149 | 0.106 | 0.101 | 0.599 | 0.674 |
| NVMe | CB-Q20 | 2.357 | 0.898 | 0.959 | 0.571 | 0.525 | 0.421 | 0.407 | 0.738 |
| NVMe | CB-Q23 | 3.126 | 1.345 | 1.430 | 1.240 | 1.036 | 0.998 | 0.457 | 0.806 |
| NVMe | CB-Q24 | 3.665 | 1.440 | 1.168 | 0.951 | 0.694 | 1.034 | 0.319 | 1.087 |
| NVMe | CB-Q29 | 1.622 | 1.202 | 0.871 | 1.192 | 0.901 | 0.909 | 0.537 | 0.763 |
| NVMe | CB-Q33 | 5.805 | 2.667 | 1.865 | 2.284 | 2.139 | 1.621 | 0.321 | 0.710 |

Each query has equal weight in the geometric mean.

- NVMe scandal-df-pq / df-parquet across 31 queries = 0.784
- NVMe scandal-df-pq+opt / df-parquet across 31 queries = 0.767
- NVMe scandal-df-vx / vortex-datafusion across 31 queries = 0.944
- NVMe scandal-df-vx+opt / vortex-datafusion across 31 queries = 0.924

By suite, with the number of slower queries in parentheses.

- NVMe TPC-H scandal-df-pq / df-parquet = 0.934 (8/22 slower)
- NVMe TPC-H scandal-df-pq+opt / df-parquet = 0.942 (8/22 slower)
- NVMe TPC-H scandal-df-vx / vortex-datafusion = 1.017 (13/22 slower)
- NVMe TPC-H scandal-df-vx+opt / vortex-datafusion = 1.006 (13/22 slower)
- NVMe ClickBench scandal-df-pq / df-parquet = 0.511 (0/9 slower)
- NVMe ClickBench scandal-df-pq+opt / df-parquet = 0.465 (0/9 slower)
- NVMe ClickBench scandal-df-vx / vortex-datafusion = 0.787 (0/9 slower)
- NVMe ClickBench scandal-df-vx+opt / vortex-datafusion = 0.752 (1/9 slower)
