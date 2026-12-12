Warm median time (ms). DataFusion store is NVMe.

| Query | Engine | 1 thread(s) | 4 thread(s) | 8 thread(s) | 18 thread(s) |
|---|---|---:|---:|---:|---:|
| Q1 | df-parquet | 237.350 | 67.430 | 41.052 | 24.030 |
| Q1 | scandal-df-pq+opt | 230.443 | 71.458 | 41.869 | 33.060 |
| Q1 | vortex-datafusion | 142.923 | 48.425 | 33.304 | 19.478 |
| Q1 | scandal-df-vx+opt | 158.416 | 48.295 | 33.083 | 24.802 |
| Q1 | duckdb-pq | 146.204 | 44.309 | 27.527 | 15.745 |
| Q1 | scandal-pq+opt | 163.044 | 47.026 | 30.615 | 17.201 |
| Q1 | vortex-v1 | 67.374 | 22.263 | 15.191 | 9.740 |
| Q1 | scandal-vx+opt | 65.823 | 21.391 | 14.120 | 9.355 |
| Q6 | df-parquet | 108.008 | 31.374 | 19.733 | 12.075 |
| Q6 | scandal-df-pq+opt | 60.628 | 22.106 | 11.910 | 7.330 |
| Q6 | vortex-datafusion | 10.450 | 4.843 | 4.189 | 4.679 |
| Q6 | scandal-df-vx+opt | 11.518 | 4.314 | 3.264 | 2.693 |
| Q6 | duckdb-pq | 72.670 | 21.746 | 14.499 | 8.307 |
| Q6 | scandal-pq+opt | 59.027 | 18.093 | 11.794 | 6.477 |
| Q6 | vortex-v1 | 15.781 | 6.817 | 5.010 | 3.997 |
| Q6 | scandal-vx+opt | 9.187 | 3.415 | 2.594 | 2.183 |
| CB-Q2 | df-parquet | 20.249 | 7.029 | 5.001 | 4.400 |
| CB-Q2 | scandal-df-pq+opt | 14.691 | 14.717 | 14.832 | 14.900 |
| CB-Q2 | vortex-datafusion | 5.951 | 4.159 | 4.269 | 4.842 |
| CB-Q2 | scandal-df-vx+opt | 7.234 | 7.289 | 7.454 | 7.363 |
| CB-Q2 | duckdb-pq | 18.031 | 7.028 | 5.539 | 5.544 |
| CB-Q2 | scandal-pq+opt | 27.062 | 7.665 | 4.622 | 3.143 |
| CB-Q2 | vortex-v1 | 2.626 | 1.705 | 1.648 | 1.498 |
| CB-Q2 | scandal-vx+opt | 8.835 | 9.237 | 10.684 | 19.216 |
| CB-Q20 | df-parquet | 205.177 | 56.229 | 31.342 | 16.746 |
| CB-Q20 | scandal-df-pq+opt | 202.082 | 58.661 | 36.032 | 21.020 |
| CB-Q20 | vortex-datafusion | 28.841 | 10.340 | 7.989 | 6.234 |
| CB-Q20 | scandal-df-vx+opt | 31.806 | 11.811 | 8.560 | 6.762 |
| CB-Q20 | duckdb-pq | 304.785 | 80.556 | 48.268 | 23.838 |
| CB-Q20 | scandal-pq+opt | 202.102 | 56.662 | 33.169 | 16.613 |
| CB-Q20 | vortex-v1 | 38.531 | 15.826 | 11.304 | 7.977 |
| CB-Q20 | scandal-vx+opt | 32.136 | 11.060 | 7.656 | 4.713 |
| CB-Q33 | df-parquet | 537.098 | 175.790 | 114.106 | 95.685 |
| CB-Q33 | scandal-df-pq+opt | 537.434 | 181.233 | 138.005 | 101.712 |
| CB-Q33 | vortex-datafusion | 370.441 | 157.256 | 119.344 | 97.557 |
| CB-Q33 | scandal-df-vx+opt | 515.922 | 171.707 | 125.683 | 98.215 |
| CB-Q33 | duckdb-pq | 659.361 | 196.617 | 131.163 | 76.870 |
| CB-Q33 | scandal-pq+opt | 619.844 | 190.405 | 124.204 | 75.960 |
| CB-Q33 | vortex-v1 | 513.899 | 165.098 | 112.730 | 71.793 |
| CB-Q33 | scandal-vx+opt | 515.139 | 169.482 | 110.442 | 69.247 |

Geometric mean of T1/Tn across 5 paired queries. Efficiency divides speedup by n.

| Engine | Threads | Speedup | Efficiency |
|---|---:|---:|---:|
| df-parquet | 1 | 1.00× | 100.0% |
| df-parquet | 4 | 3.30× | 82.4% |
| df-parquet | 8 | 5.24× | 65.5% |
| df-parquet | 18 | 7.75× | 43.1% |
| scandal-df-pq+opt | 1 | 1.00× | 100.0% |
| scandal-df-pq+opt | 4 | 2.46× | 61.5% |
| scandal-df-pq+opt | 8 | 3.60× | 45.0% |
| scandal-df-pq+opt | 18 | 4.92× | 27.3% |
| vortex-datafusion | 1 | 1.00× | 100.0% |
| vortex-datafusion | 4 | 2.27× | 56.7% |
| vortex-datafusion | 8 | 2.78× | 34.8% |
| vortex-datafusion | 18 | 3.23× | 18.0% |
| scandal-df-vx+opt | 1 | 1.00× | 100.0% |
| scandal-df-vx+opt | 4 | 2.34× | 58.5% |
| scandal-df-vx+opt | 8 | 3.02× | 37.7% |
| scandal-df-vx+opt | 18 | 3.67× | 20.4% |
| duckdb-pq | 1 | 1.00× | 100.0% |
| duckdb-pq | 4 | 3.24× | 81.1% |
| duckdb-pq | 8 | 4.87× | 60.9% |
| duckdb-pq | 18 | 7.81× | 43.4% |
| scandal-pq+opt | 1 | 1.00× | 100.0% |
| scandal-pq+opt | 4 | 3.41× | 85.3% |
| scandal-pq+opt | 8 | 5.44× | 67.9% |
| scandal-pq+opt | 18 | 9.41× | 52.3% |
| vortex-v1 | 1 | 1.00× | 100.0% |
| vortex-v1 | 4 | 2.41× | 60.3% |
| vortex-v1 | 8 | 3.22× | 40.2% |
| vortex-v1 | 18 | 4.40× | 24.5% |
| scandal-vx+opt | 1 | 1.00× | 100.0% |
| scandal-vx+opt | 4 | 2.34× | 58.5% |
| scandal-vx+opt | 8 | 3.06× | 38.2% |
| scandal-vx+opt | 18 | 3.70× | 20.5% |
