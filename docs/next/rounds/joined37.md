# Joined37

Base 4a7e88a39. No position bindings. Three ab.py pairs against each
immediate predecessor, median CPU ratio. Parquet SF1 unless marked.
One worker for the 50% selection kernel, eight for the queries.

| Change | Work | CPU |
|---|---|---:|
| Reserve dictionary output once | 61,500 of 122,880 rows | .705 |
| Share word ranks with PLAIN | Q2 | .892 |
| Gather membership bits | SF10 Q69 | .966 |
| Expand and select codes | Q62 | .945 |
| Export nullable codes in bulk | SF10 Q93 | .914 |
| Preaggregate left join counts | DataFusion T13 | .800 |

The first query group uses DuckDB TPC-DS. Q62 ranged from .912 to
1.104 CPU and had a 1.082 wall median. Its speedup is uncertain.
T13 reads fell from 68 to 55. The rule checks the counted provider
and eligibility for grouping. It assigns no price.

Runtime dispatch checks AVX-512F for membership and also BMI2 for
expansion. Both tests compare with portable code on this machine,
including tail masks, missing values and unaligned selections.

Net Rust lines from git diff including tests are scandal +71,
scandal-parquet +119, scandal-duckdb-adapter +32, scandal-datafusion
+30 and scandal-next-datafusion +77. Total +329.

Gate passed. Workspace 2,619, no-default 1,061, DuckDB 335 + 75,
docs 15. Both Clippy and format checks passed. All 35 generators
passed at 2,000 cases plus both mixed modes. No concurrency changes,
so no Loom or separate parking campaign.

DuckDB Parquet, eight workers, one run. All 99 SF1 and ten SF10
answers and 20 reader controls matched the stored hashes.
CPU / native reader, geometric mean 1.117. Raw data in bench/joined37.
| Scale | Mean | Ratios in query order from the first table in duckpq.md |
|---|---:|---|
| 1 | 1.182 | 1.456 1.296 1.092 1.246 1.114 1.132 1.159 1.287 1.031 1.068 |
| 10 | 1.055 | 1.362 1.087 1.041 .921 .895 1.011 .834 1.549 1.192 .865 |
