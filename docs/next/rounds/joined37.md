# Joined37

Base 4a7e88a39. No position bindings. Three ab.py pairs against each
immediate predecessor, median CPU ratio. Parquet SF1 unless marked.
One worker for the 50% selection kernel, eight for the queries.

| Change | Work | CPU |
|---|---|---:|
| Reserve dictionary output once | 61,500 of 122,880 rows | .705 |
| Share word ranks with PLAIN | Q2 | .892 |
| Export nullable codes in bulk | SF10 Q93 | .914 |
| Preaggregate left join counts | DataFusion T13 | .800 |

The first query group uses DuckDB TPC-DS. T13 reads fell from 68 to
55. The rule checks the counted provider and eligibility for grouping.
It assigns no price.

The two AVX-512 paths are not in the branch. Repeated with eight pairs,
membership bits gave .981 on Q69 (control .997) and expansion .998 on Q62,
.982 on SF10 Q69 and .981 on SF10 Q99, for 180 lines, most of them unsafe.
Q2 repeated at .874 and Q93 at .906.

Net Rust lines from git diff including tests are scandal-parquet -5,
scandal-duckdb-adapter +32, scandal-datafusion +30 and
scandal-next-datafusion +77. Total +134, none in the engine.

Gate passed on this content. Workspace 2,617, DuckDB 335 + 75, Clippy for
scandal and scandal-parquet, format. No-default 1,061, docs 15 and all 35
generators at 2,000 passed with the AVX-512 paths in. scandal-parquet's
generators were repeated without them. No concurrency changes, so no Loom.

DuckDB Parquet, eight workers, one run. All 99 SF1 and ten SF10
answers and 20 reader controls matched the stored hashes.
CPU / native reader with the AVX-512 paths in, geometric mean 1.117. Raw data in bench/joined37.
| Scale | Mean | Ratios in query order from the first table in duckpq.md |
|---|---:|---|
| 1 | 1.182 | 1.456 1.296 1.092 1.246 1.114 1.132 1.159 1.287 1.031 1.068 |
| 10 | 1.055 | 1.362 1.087 1.041 .921 .895 1.011 .834 1.549 1.192 .865 |
