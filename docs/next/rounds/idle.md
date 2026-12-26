# Eight workers with 100 files

At 52273580 both hosts open the handles in a loop and require a single
cell over every footer before returning a schema. In seam/load.rs the
helpers fetch spans. The caller drives one region and runs its parsers.
Neither scan has a worker yet. DataFusion times this in NextTable::open.
DuckDB times the query bind after view registration, so distinguish the
two binds when counting cache hits.

The cursor branch shares both binds. Its device/mod.rs Describe takes
a root child straight to columns_of. It needs to resolve an unopened
child before that visit to consume a Directory.

[Earlier single-file study](idle-single.md)
