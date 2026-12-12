Warm median time (ms). DataFusion store is NVMe.

| Query | Engine | 1 thread(s) | 4 thread(s) | 8 thread(s) | 18 thread(s) |
|---|---|---:|---:|---:|---:|
| CB-Q2 | df-parquet | 21.299 | 7.198 | 5.693 | 4.647 |
| CB-Q2 | scandal-df-pq+opt | 14.806 | 6.344 | 4.041 | 2.342 |
| CB-Q2 | vortex-datafusion | 6.685 | 4.455 | 4.768 | 4.840 |
| CB-Q2 | scandal-df-vx+opt | 8.174 | 3.593 | 2.597 | 1.883 |
| CB-Q2 | duckdb-pq | 17.971 | 7.131 | 5.831 | 5.777 |
| CB-Q2 | scandal-pq+opt | 24.712 | 8.282 | 5.050 | 3.146 |
| CB-Q2 | vortex-v1 | 2.573 | 1.699 | 1.593 | 1.508 |
| CB-Q2 | scandal-vx+opt | 9.650 | 3.650 | 2.500 | 2.008 |
| CB-SUM | df-parquet | 7.155 | 3.707 | 2.899 | 2.428 |
| CB-SUM | scandal-df-pq+opt | 3.099 | 2.131 | 1.805 | 1.052 |
| CB-SUM | vortex-datafusion | 2.525 | 2.232 | 2.541 | 2.472 |
| CB-SUM | scandal-df-vx+opt | 1.416 | 1.187 | 0.850 | 0.659 |
| CB-SUM | duckdb-pq | 5.976 | 3.264 | 3.152 | 3.429 |
| CB-SUM | scandal-pq+opt | 9.265 | 3.224 | 1.982 | 1.512 |
| CB-SUM | vortex-v1 | 0.799 | 0.798 | 0.714 | 0.815 |
| CB-SUM | scandal-vx+opt | 4.662 | 2.000 | 1.397 | 1.175 |
| CB-AVG | df-parquet | 14.787 | 4.901 | 3.535 | 2.448 |
| CB-AVG | scandal-df-pq+opt | 11.552 | 4.277 | 3.138 | 1.643 |
| CB-AVG | vortex-datafusion | 3.302 | 2.429 | 2.350 | 2.557 |
| CB-AVG | scandal-df-vx+opt | 3.434 | 1.598 | 1.395 | 1.241 |
| CB-AVG | duckdb-pq | 13.371 | 5.100 | 4.142 | 3.526 |
| CB-AVG | scandal-pq+opt | 15.970 | 5.190 | 3.380 | 2.152 |
| CB-AVG | vortex-v1 | 2.091 | 1.284 | 1.403 | 1.332 |
| CB-AVG | scandal-vx+opt | 5.102 | 1.830 | 1.374 | 1.299 |

Geometric mean of T1/Tn across 3 paired queries. Efficiency divides speedup by n.

| Engine | Threads | Speedup | Efficiency |
|---|---:|---:|---:|
| df-parquet | 1 | 1.00× | 100.0% |
| df-parquet | 4 | 2.58× | 64.6% |
| df-parquet | 8 | 3.38× | 42.3% |
| df-parquet | 18 | 4.34× | 24.1% |
| scandal-df-pq+opt | 1 | 1.00× | 100.0% |
| scandal-df-pq+opt | 4 | 2.09× | 52.3% |
| scandal-df-pq+opt | 8 | 2.85× | 35.6% |
| scandal-df-pq+opt | 18 | 5.08× | 28.2% |
| vortex-datafusion | 1 | 1.00× | 100.0% |
| vortex-datafusion | 4 | 1.32× | 33.0% |
| vortex-datafusion | 8 | 1.25× | 15.6% |
| vortex-datafusion | 18 | 1.22× | 6.8% |
| scandal-df-vx+opt | 1 | 1.00× | 100.0% |
| scandal-df-vx+opt | 4 | 1.80× | 45.0% |
| scandal-df-vx+opt | 8 | 2.35× | 29.3% |
| scandal-df-vx+opt | 18 | 2.96× | 16.4% |
| duckdb-pq | 1 | 1.00× | 100.0% |
| duckdb-pq | 4 | 2.30× | 57.4% |
| duckdb-pq | 8 | 2.66× | 33.3% |
| duckdb-pq | 18 | 2.74× | 15.2% |
| scandal-pq+opt | 1 | 1.00× | 100.0% |
| scandal-pq+opt | 4 | 2.98× | 74.4% |
| scandal-pq+opt | 8 | 4.76× | 59.5% |
| scandal-pq+opt | 18 | 7.09× | 39.4% |
| vortex-v1 | 1 | 1.00× | 100.0% |
| vortex-v1 | 4 | 1.35× | 33.8% |
| vortex-v1 | 8 | 1.39× | 17.4% |
| vortex-v1 | 18 | 1.38× | 7.7% |
| scandal-vx+opt | 1 | 1.00× | 100.0% |
| scandal-vx+opt | 4 | 2.58× | 64.5% |
| scandal-vx+opt | 8 | 3.63× | 45.4% |
| scandal-vx+opt | 18 | 4.22× | 23.4% |
