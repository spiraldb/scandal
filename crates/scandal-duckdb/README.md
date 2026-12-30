# scandal-duckdb

This DuckDB v2.0 extension provides ScanDAL table functions and native Vortex integration.
Call `initialize` to register the readers and optimizer rules.

| Function | Reads |
| --- | --- |
| `read_vortex`, `vortex_scan` | Native Vortex reader with filter and aggregate pushdown. `VORTEX_SCAN` or `set_scan_mode` selects its executor. |
| `scandal_parquet`, `scandal_vortex`, `scandal_arrow`, `scandal_lance_file` | Files, globs and lists of paths through DuckDB's filesystem. |
| `scandal_duckdb(path, table)` | Tables in checkpointed DuckDB database files. |
| `scandal_delta`, `scandal_iceberg`, `scandal_lance` | Table snapshots. |
| `scandal_revision_*`, `scandal_take_*` | Snapshot revisions and physical-position gathers for every registered `scandal_*` function. |

`COPY ... TO ... (FORMAT vortex)` uses the native Vortex writer.
Install and load `httpfs` for HTTP and S3 paths. Use `ORDER BY` with a unique
tie-breaker for deterministic `LIMIT` results. See [ScanDAL in DuckDB](../../docs/engines/duckdb.md)
for pushdowns, physical positions, and registration of custom formats.

## Build and test

The crate sits outside the Cargo workspace because it builds and links DuckDB. Install `ninja`,
`cmake`, and a C++20 compiler, then run:

```bash
cargo test --manifest-path crates/scandal-duckdb/Cargo.toml
```

- `adapter/build.rs` downloads a prebuilt DuckDB (`DEFAULT_DUCKDB_VERSION`). `DUCKDB_SOURCE_DIR` and
  `DUCKDB_VERSION`, which must be set together, compile the bridge against a local DuckDB source
  tree but do not link DuckDB (the duckdb-vortex CI setup).
- `VX_DUCKDB_DEBUG=1` gives a debug build of DuckDB; adding `VX_DUCKDB_SAN=1` enables ASAN/TSAN.
- Lints follow upstream Vortex: see the `[lints]` table and the crate's own `clippy.toml`.

## Benchmarks

```bash
cargo run --manifest-path crates/scandal-duckdb/Cargo.toml --release --example duckdb_native_suites
cargo bench --manifest-path crates/scandal-duckdb/Cargo.toml --bench decimal_export
```
