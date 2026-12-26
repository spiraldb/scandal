# Cursor in DuckDB

`SET scandal_next_cursor=true` runs next_* scans on DuckDB's query device.
The cursor uses the same bank, clock, wake queue, snapshot checks, workers
and sinks as owner. All twelve requested SQL cases ran at eight workers
with matching Parquet and Vortex hashes in a first pass.
