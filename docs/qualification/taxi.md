Total elapsed time in ms. Warm excludes round 1. Ratios divide each warm time by its same-round baseline. P95 uses nearest rank. Remote DuckDB Vortex has no native pair.

| Backend | Workload | Engine | Rounds | Round 1 total | All median | Warm median | Warm p95 | Baseline | Median ratio | p95 ratio |
|---|---|---|---:|---:|---:|---:|---:|---|---:|---:|
| local | dense | df-parquet | 6 | 5.651 | 4.413 | 4.404 | 4.455 | — | — | — |
| local | dense | scandal-df-parquet+opt | 6 | 4.397 | 2.721 | 2.713 | 3.011 | df-parquet | 0.619 | 0.681 |
| local | dense | vortex-datafusion-v1 | 6 | 3.624 | 2.658 | 2.649 | 2.697 | vortex-datafusion-v2 | 0.994 | 1.050 |
| local | dense | vortex-datafusion-v2 | 6 | 2.994 | 2.672 | 2.672 | 2.704 | — | — | — |
| local | dense | scandal-df-vortex+opt | 6 | 2.399 | 2.337 | 2.331 | 2.402 | vortex-datafusion-v2 | 0.872 | 0.945 |
| local | dense | duckdb-parquet | 6 | 5.894 | 4.811 | 4.795 | 4.870 | — | — | — |
| local | dense | scandal-duckdb-parquet | 6 | 4.319 | 2.361 | 2.326 | 2.548 | duckdb-parquet | 0.485 | 0.528 |
| local | dense | vortex-duckdb-v2 | 6 | 2.350 | 1.792 | 1.735 | 1.916 | — | — | — |
| local | dense | scandal-duckdb-vortex | 6 | 2.105 | 1.935 | 1.927 | 1.965 | vortex-duckdb-v2 | 1.050 | 1.141 |
| local | limit | df-parquet | 6 | 5.325 | 1.075 | 1.048 | 1.134 | — | — | — |
| local | limit | scandal-df-parquet+opt | 6 | 2.342 | 0.972 | 0.969 | 1.123 | df-parquet | 0.963 | 0.990 |
| local | limit | vortex-datafusion-v1 | 6 | 2.530 | 1.451 | 1.427 | 1.483 | vortex-datafusion-v2 | 0.979 | 1.013 |
| local | limit | vortex-datafusion-v2 | 6 | 2.125 | 1.478 | 1.408 | 1.593 | — | — | — |
| local | limit | scandal-df-vortex+opt | 6 | 1.166 | 0.960 | 0.956 | 1.021 | vortex-datafusion-v2 | 0.634 | 0.679 |
| local | limit | duckdb-parquet | 6 | 2.596 | 0.837 | 0.811 | 0.905 | — | — | — |
| local | limit | scandal-duckdb-parquet | 6 | 1.643 | 0.802 | 0.784 | 0.880 | duckdb-parquet | 0.972 | 1.046 |
| local | limit | vortex-duckdb-v2 | 6 | 6.783 | 2.874 | 2.842 | 2.937 | — | — | — |
| local | limit | scandal-duckdb-vortex | 6 | 1.135 | 0.853 | 0.826 | 0.885 | vortex-duckdb-v2 | 0.301 | 0.326 |
| local | selective | df-parquet | 6 | 73.176 | 14.669 | 14.636 | 14.757 | — | — | — |
| local | selective | scandal-df-parquet+opt | 6 | 16.059 | 5.181 | 5.169 | 5.278 | df-parquet | 0.353 | 0.359 |
| local | selective | vortex-datafusion-v1 | 6 | 12.171 | 3.530 | 3.405 | 3.668 | vortex-datafusion-v2 | 1.103 | 1.151 |
| local | selective | vortex-datafusion-v2 | 6 | 5.006 | 3.193 | 3.188 | 3.314 | — | — | — |
| local | selective | scandal-df-vortex+opt | 6 | 4.228 | 3.368 | 3.367 | 3.793 | vortex-datafusion-v2 | 1.053 | 1.243 |
| local | selective | duckdb-parquet | 6 | 16.232 | 10.444 | 10.312 | 10.665 | — | — | — |
| local | selective | scandal-duckdb-parquet | 6 | 16.346 | 4.612 | 4.604 | 5.068 | duckdb-parquet | 0.467 | 0.475 |
| local | selective | vortex-duckdb-v2 | 6 | 15.140 | 4.745 | 4.653 | 5.580 | — | — | — |
| local | selective | scandal-duckdb-vortex | 6 | 6.184 | 4.998 | 4.946 | 5.062 | vortex-duckdb-v2 | 1.056 | 1.124 |
| s3 | dense | df-parquet | 6 | 201.708 | 219.911 | 220.242 | 248.459 | — | — | — |
| s3 | dense | scandal-df-parquet+opt | 6 | 137.123 | 150.782 | 162.522 | 210.105 | df-parquet | 0.728 | 1.195 |
| s3 | dense | vortex-datafusion-v1 | 6 | 168.962 | 323.562 | 358.218 | 427.826 | vortex-datafusion-v2 | 1.653 | 2.180 |
| s3 | dense | vortex-datafusion-v2 | 6 | 219.919 | 208.308 | 196.697 | 396.640 | — | — | — |
| s3 | dense | scandal-df-vortex+opt | 6 | 127.880 | 286.443 | 333.702 | 440.001 | vortex-datafusion-v2 | 1.342 | 1.704 |
| s3 | dense | duckdb-parquet | 6 | 215.604 | 35.061 | 34.920 | 37.747 | — | — | — |
| s3 | dense | scandal-duckdb-parquet | 6 | 220.297 | 35.219 | 35.099 | 38.305 | duckdb-parquet | 1.022 | 1.097 |
| s3 | dense | scandal-duckdb-vortex | 6 | 215.376 | 31.213 | 31.043 | 32.175 | — | — | — |
| s3 | limit | df-parquet | 6 | 118.633 | 189.787 | 194.402 | 231.706 | — | — | — |
| s3 | limit | scandal-df-parquet+opt | 6 | 45.736 | 76.743 | 84.810 | 154.272 | df-parquet | 0.454 | 0.666 |
| s3 | limit | vortex-datafusion-v1 | 6 | 137.794 | 156.427 | 174.458 | 247.834 | vortex-datafusion-v2 | 1.276 | 2.126 |
| s3 | limit | vortex-datafusion-v2 | 6 | 151.194 | 129.669 | 122.665 | 138.533 | — | — | — |
| s3 | limit | scandal-df-vortex+opt | 6 | 38.877 | 42.254 | 42.555 | 51.327 | vortex-datafusion-v2 | 0.342 | 0.371 |
| s3 | limit | duckdb-parquet | 6 | 226.632 | 25.025 | 24.848 | 25.306 | — | — | — |
| s3 | limit | scandal-duckdb-parquet | 6 | 94.794 | 30.225 | 30.196 | 33.865 | duckdb-parquet | 1.198 | 1.382 |
| s3 | limit | scandal-duckdb-vortex | 6 | 96.460 | 26.248 | 26.016 | 29.037 | — | — | — |
| s3 | selective | df-parquet | 6 | 397.436 | 629.042 | 642.979 | 717.013 | — | — | — |
| s3 | selective | scandal-df-parquet+opt | 6 | 354.937 | 346.222 | 337.507 | 377.206 | df-parquet | 0.509 | 0.619 |
| s3 | selective | vortex-datafusion-v1 | 6 | 575.943 | 698.119 | 753.399 | 969.355 | vortex-datafusion-v2 | 1.291 | 1.431 |
| s3 | selective | vortex-datafusion-v2 | 6 | 540.867 | 577.726 | 614.584 | 759.821 | — | — | — |
| s3 | selective | scandal-df-vortex+opt | 6 | 929.435 | 516.779 | 508.646 | 617.103 | vortex-datafusion-v2 | 0.874 | 1.103 |
| s3 | selective | duckdb-parquet | 6 | 416.292 | 39.225 | 38.165 | 45.014 | — | — | — |
| s3 | selective | scandal-duckdb-parquet | 6 | 477.608 | 34.600 | 32.632 | 40.346 | duckdb-parquet | 0.845 | 1.016 |
| s3 | selective | scandal-duckdb-vortex | 6 | 500.371 | 32.969 | 32.772 | 39.093 | — | — | — |
| s3-no-file-cache | dense | duckdb-parquet | 6 | 253.281 | 162.569 | 157.190 | 199.672 | — | — | — |
| s3-no-file-cache | dense | scandal-duckdb-parquet | 6 | 274.350 | 188.268 | 185.801 | 199.005 | duckdb-parquet | 1.162 | 1.272 |
| s3-no-file-cache | dense | scandal-duckdb-vortex | 6 | 324.600 | 275.358 | 264.988 | 387.534 | — | — | — |
| s3-no-file-cache | limit | duckdb-parquet | 6 | 257.374 | 166.636 | 162.248 | 284.508 | — | — | — |
| s3-no-file-cache | limit | scandal-duckdb-parquet | 6 | 157.457 | 129.576 | 128.567 | 147.482 | duckdb-parquet | 0.816 | 0.862 |
| s3-no-file-cache | limit | scandal-duckdb-vortex | 6 | 174.894 | 185.873 | 194.687 | 213.189 | — | — | — |
| s3-no-file-cache | selective | duckdb-parquet | 6 | 351.070 | 403.520 | 430.974 | 504.511 | — | — | — |
| s3-no-file-cache | selective | scandal-duckdb-parquet | 6 | 355.653 | 393.065 | 395.844 | 422.734 | duckdb-parquet | 0.906 | 1.125 |
| s3-no-file-cache | selective | scandal-duckdb-vortex | 6 | 566.170 | 677.239 | 687.918 | 765.770 | — | — | — |

Validated (trips, tip_checksum) — dense (3339715, 1208332780), limit (1024, 204800), selective (414513, 447249131)
