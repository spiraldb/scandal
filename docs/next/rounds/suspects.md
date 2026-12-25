# Scalar function identity and DuckDB WALs

The prefix rule accepts both substr and substring by name. The get_field rules already check GetFieldFunc, and aggregate lowering checks the implementation.

Neither DataFusion nor the DuckDB adapter checks for a WAL. The SQL table function in DataFusion uses the same local or object store provider paths. The DuckDB extension expands paths before binding the reader. The shared DuckDbFile and DuckDbDatabase readers see only the supplied database object. They have no filesystem for sibling lookup. The direct DuckDB and simulated S3 benchmarks also open the main file alone. The TPC-H 22 benchmark uses the provider. I found no separate Scandal CLI for this format.

## Reproductions before the fixes

With an identity UDF and Parquet strings ab and abc, SELECT s FROM t WHERE "substr"(s, 1, 2) = 'ab' ORDER BY s returned only ab on native DataFusion and both strings on Scandal. Without quotes DataFusion 56 plans the built-in on both paths. The test pins the native result and also covers "substring". The prefix optimization now requires SubstrFunc.

DuckDB v1.5.2 created t with id 1, checkpointed, disabled checkpoint on shutdown and inserted 2. SELECT id FROM t ORDER BY id returned 1 and 2 in DuckDB and only 1 via the DataFusion provider. On a live database the extension returned 1 for SELECT COUNT(*) FROM scandal_duckdb(path, 't') while native COUNT(*) returned 2.

## Snapshot requirement

FileFormat declares the unsupported sidecar extension because a diagnostic format name or a filename suffix cannot identify the configured reader. Local DataFusion paths check before opening. Object stores check with HEAD at registration or at query planning for lazy registration. Only NotFound counts as absent. DuckDB checks each expanded path through the client filesystem at bind. The simulated S3 example checks before copying bytes. The direct extension benchmark already runs CHECKPOINT on both paths.

Any WAL, even empty, is rejected. These checks assume a stable snapshot. They do not lock out concurrent writers, replay transactions, or detect a WAL omitted from a copy. Callers supplying raw bytes or their own snapshots must supply checkpointed data.

## Verification

The scandal, scandal-datafusion (duckdb enabled) and scandal-duckdb-format suites passed with 1,355 tests and 27 ignored, including generated_cases with SCANDAL_CASE_COUNT=2000. The separate scandal-duckdb and scandal-duckdb-adapter suites passed with 350 tests and three ignored, excluding a nested rerun of local_metadata_eviction from the total. The live extension test also verified the same query after CHECKPOINT. git diff --check passed. No external S3 endpoint or benchmark run.
