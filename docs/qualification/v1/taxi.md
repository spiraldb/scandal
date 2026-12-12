Total elapsed time in ms. Warm excludes round 1. Ratios divide warm Scandal times by same-round native Parquet or Vortex v1 times. P95 uses nearest rank. Remote DuckDB Vortex has no native pair.

| Backend | Workload | Engine | Rounds | Round 1 total | All median | Warm median | Warm p95 | Baseline | Median ratio | p95 ratio |
|---|---|---|---:|---:|---:|---:|---:|---|---:|---:|
| local | dense | df-parquet | 5 | 5.646 | 4.403 | 4.380 | 4.452 | — | — | — |
| local | dense | scandal-df-parquet+opt | 5 | 4.201 | 3.005 | 2.987 | 3.227 | df-parquet | 0.675 | 0.741 |
| local | dense | vortex-datafusion-v1 | 5 | 3.379 | 2.708 | 2.696 | 2.783 | — | — | — |
| local | dense | scandal-df-vortex+opt | 5 | 2.228 | 2.192 | 2.165 | 2.292 | vortex-datafusion-v1 | 0.789 | 0.881 |
| local | dense | duckdb-parquet | 5 | 7.144 | 7.144 | 6.705 | 8.561 | — | — | — |
| local | dense | scandal-duckdb-parquet | 5 | 8.110 | 2.675 | 2.640 | 2.879 | duckdb-parquet | 0.390 | 0.483 |
| local | dense | vortex-duckdb-v1 | 5 | 2.755 | 2.158 | 2.112 | 2.283 | — | — | — |
| local | dense | scandal-duckdb-vortex | 5 | 2.220 | 2.129 | 2.103 | 2.140 | vortex-duckdb-v1 | 0.980 | 1.041 |
| local | limit | df-parquet | 5 | 5.051 | 1.074 | 1.065 | 1.111 | — | — | — |
| local | limit | scandal-df-parquet+opt | 5 | 2.309 | 1.014 | 0.985 | 1.117 | df-parquet | 0.942 | 1.005 |
| local | limit | vortex-datafusion-v1 | 5 | 2.144 | 1.473 | 1.453 | 1.524 | — | — | — |
| local | limit | scandal-df-vortex+opt | 5 | 1.179 | 0.922 | 0.899 | 1.043 | vortex-datafusion-v1 | 0.624 | 0.684 |
| local | limit | duckdb-parquet | 5 | 2.317 | 0.904 | 0.898 | 0.924 | — | — | — |
| local | limit | scandal-duckdb-parquet | 5 | 1.958 | 1.008 | 0.987 | 1.065 | duckdb-parquet | 1.128 | 1.286 |
| local | limit | vortex-duckdb-v1 | 5 | 7.273 | 2.794 | 2.776 | 2.824 | — | — | — |
| local | limit | scandal-duckdb-vortex | 5 | 1.314 | 0.970 | 0.933 | 1.022 | vortex-duckdb-v1 | 0.334 | 0.366 |
| local | selective | df-parquet | 5 | 89.050 | 17.236 | 16.715 | 17.345 | — | — | — |
| local | selective | scandal-df-parquet+opt | 5 | 19.405 | 5.499 | 5.326 | 5.684 | df-parquet | 0.320 | 0.330 |
| local | selective | vortex-datafusion-v1 | 5 | 14.214 | 4.585 | 4.548 | 4.586 | — | — | — |
| local | selective | scandal-df-vortex+opt | 5 | 6.122 | 3.994 | 3.849 | 4.059 | vortex-datafusion-v1 | 0.873 | 0.900 |
| local | selective | duckdb-parquet | 5 | 11.794 | 10.547 | 10.436 | 10.889 | — | — | — |
| local | selective | scandal-duckdb-parquet | 5 | 15.407 | 4.262 | 4.186 | 4.328 | duckdb-parquet | 0.404 | 0.419 |
| local | selective | vortex-duckdb-v1 | 5 | 14.063 | 4.995 | 4.960 | 5.166 | — | — | — |
| local | selective | scandal-duckdb-vortex | 5 | 6.913 | 5.071 | 5.064 | 5.118 | vortex-duckdb-v1 | 1.021 | 1.069 |
| s3 | dense | df-parquet | 5 | 222.932 | 145.591 | 135.381 | 186.115 | — | — | — |
| s3 | dense | scandal-df-parquet+opt | 5 | 137.951 | 111.460 | 101.750 | 229.235 | df-parquet | 0.643 | 2.057 |
| s3 | dense | vortex-datafusion-v1 | 5 | 208.533 | 181.678 | 172.685 | 231.105 | — | — | — |
| s3 | dense | scandal-df-vortex+opt | 5 | 213.785 | 168.469 | 144.927 | 225.536 | vortex-datafusion-v1 | 0.991 | 1.289 |
| s3 | dense | duckdb-parquet | 5 | 219.356 | 37.494 | 35.739 | 85.735 | — | — | — |
| s3 | dense | scandal-duckdb-parquet | 5 | 278.175 | 30.427 | 30.113 | 31.425 | duckdb-parquet | 0.833 | 0.958 |
| s3 | dense | scandal-duckdb-vortex | 5 | 214.024 | 28.721 | 27.720 | 30.250 | — | — | — |
| s3 | limit | df-parquet | 5 | 104.117 | 174.245 | 175.130 | 197.040 | — | — | — |
| s3 | limit | scandal-df-parquet+opt | 5 | 43.474 | 43.474 | 57.049 | 106.790 | df-parquet | 0.459 | 0.613 |
| s3 | limit | vortex-datafusion-v1 | 5 | 348.840 | 266.234 | 264.517 | 270.343 | — | — | — |
| s3 | limit | scandal-df-vortex+opt | 5 | 37.755 | 44.169 | 45.866 | 50.101 | vortex-datafusion-v1 | 0.179 | 0.185 |
| s3 | limit | duckdb-parquet | 5 | 292.323 | 24.719 | 24.672 | 29.036 | — | — | — |
| s3 | limit | scandal-duckdb-parquet | 5 | 91.353 | 35.424 | 34.191 | 84.223 | duckdb-parquet | 1.386 | 3.566 |
| s3 | limit | scandal-duckdb-vortex | 5 | 84.640 | 29.537 | 28.093 | 29.770 | — | — | — |
| s3 | selective | df-parquet | 5 | 555.578 | 771.313 | 784.644 | 1241.289 | — | — | — |
| s3 | selective | scandal-df-parquet+opt | 5 | 335.818 | 375.866 | 480.687 | 655.902 | df-parquet | 0.508 | 0.734 |
| s3 | selective | vortex-datafusion-v1 | 5 | 564.860 | 886.321 | 959.844 | 1102.636 | — | — | — |
| s3 | selective | scandal-df-vortex+opt | 5 | 523.084 | 523.084 | 485.323 | 753.112 | vortex-datafusion-v1 | 0.556 | 0.683 |
| s3 | selective | duckdb-parquet | 5 | 461.896 | 41.393 | 39.874 | 45.949 | — | — | — |
| s3 | selective | scandal-duckdb-parquet | 5 | 517.949 | 34.360 | 32.244 | 39.354 | duckdb-parquet | 0.843 | 0.864 |
| s3 | selective | scandal-duckdb-vortex | 5 | 415.088 | 33.563 | 33.476 | 89.288 | — | — | — |

Validated (trips, tip_checksum) — dense (3339715, 1208332780), limit (1024, 204800), selective (414513, 447249131)
