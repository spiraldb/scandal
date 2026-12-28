# Binding directories

DataFusion installs next_parquet, next_vortex and next_duckdb(path, table) through
register_table_functions. Synchronous SQL planning needs multi-thread Tokio. ListingTableUrl
enumerates once. Physical glob matching includes key=value components. Each expansion is
sorted, explicit lists preserve order. Listed object metadata supplies the version.

A DataFusion collection infers a union. Explicit lists, NextTable::open_partitioned with
caller-supplied Arrow types and filename alias, and DuckDB by default take the first schema.
DuckDB union_by_name requests all schemas. Each bound plan stays with the directory.
Union necessarily inspects files before a query filter exists. First-schema binding needs
one footer even when a later filter excludes that file.

DuckDB MultiFile supplies file lists, options, automatic Hive detection and typed values.
Its reader binding would open DuckDB readers, so Scandal binds its own schemas. Empty
matches with allow_empty expose DuckDB's empty BOOLEAN column. Directory zones and group
constants come from the same scalars. Numeric casts use SchemaEvolution's safe promotions.
DataFusion replaces exact partition names and appends the keys. DuckDB folds ASCII
case and keeps the physical position of an overridden key. Nested evolution remains limited.

10,000 one-row Parquet files at bind. DataFusion object store counts (LIST, HEAD, GET)
were (1,0,10000) for native and union and (1,0,1) with a filename column and first schema.
DuckDB EXPLAIN on 10,000 local links opened one Parquet file and read 197 bytes in one
pread64 for both readers (strace). Counts exclude fixture creation.

With 100 files, a DataFusion dynamic predicate, SQL filter and join on the schema file's
partition touched one distinct file in total. The hint was present before execution.
No assertion about already-issued reads when a join key arrives late.
