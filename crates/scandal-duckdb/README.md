# scandal-duckdb

DuckDB v2.0 extension powered by the ScanDAL scan engine. It is the only DuckDB integration in
this repository.

The DuckDB bridge started as a vendored copy of upstream
[`vortex-duckdb`](https://github.com/vortex-data/vortex/tree/develop/vortex-duckdb) and now
belongs to this crate. It is a copy rather than a dependency because upstream writes generated
files into its own source tree and declares `links = "duckdb"`. `docs/UPSTREAM_VORTEX.md` tracks
the upstream fixes that would let it become a plain dependency again. Upstream files keep their
`SPDX-FileCopyrightText: Copyright the Vortex contributors` headers.

## Table functions

| Function | Formats | Notes |
| :--- | :--- | :--- |
| `read_vortex`, `vortex_scan`, `COPY ... (FORMAT vortex)` | Vortex | C++ filter, aggregate, and unnest pushdown; DuckDB `FileSystem` I/O through `DuckDbVfs` |
| `scandal_vortex(path)` (alias `vortex_table_scan`), `scandal_parquet(path)`, `scandal_duckdb(path, table)` | Vortex, Parquet, `.duckdb` | One ScanDAL scan across every file a path, glob or list names; DuckDB `FileSystem` I/O; native filter, projection and complex-filter pushdown |

`initialize` registers every function. The `scandal_*` functions share one C++ table function
(`cpp/table_scan.cpp`) that carries a Rust `TableFormat`. DuckDB globs the files. Bind reads the
first file's metadata for the schema. Each query then scans one `Plan::RowSequence` holding a lazy plan
per file, so files open on DuckDB's async pool as workers reach them, and workers steal chunks
across files. Use `WHERE` and `LIMIT` to filter and limit: DuckDB pushes them down. `http://` and
`s3://` paths go through DuckDB's `FileSystem`, so they need `httpfs`.

To add a format, implement `TableFormat` and `BoundTable` beside the existing formats in
`src/table_scan/`, then add the function to `TABLE_SCAN_FUNCTIONS`. Formats cache metadata only.
Each query has its own I/O scheduler, so a format builds its file plans per query.

`VORTEX_SCAN=v1|v2|v3|v3+opt` (or `set_scan_mode`) chooses the executor behind `read_vortex`.
`v1` and `v2` are the stock Vortex scans, kept as benchmark baselines. `v3` and `v3+opt` run
ScanDAL.

## Build and test

The crate sits outside the Cargo workspace because it builds and links DuckDB. Install `ninja`,
`cmake`, and a C++20 compiler, then run:

```bash
cargo test --manifest-path crates/scandal-duckdb/Cargo.toml
```

- `build.rs` downloads a prebuilt DuckDB (`DEFAULT_DUCKDB_VERSION`). `DUCKDB_SOURCE_DIR` and
  `DUCKDB_VERSION`, which must be set together, compile the bridge against a local DuckDB source
  tree but do not link DuckDB (the duckdb-vortex CI setup).
- `VX_DUCKDB_DEBUG=1` gives a debug build of DuckDB; adding `VX_DUCKDB_SAN=1` enables ASAN/TSAN.
- Lints follow upstream Vortex: see the `[lints]` table and the crate's own `clippy.toml`.

## Benchmarks

```bash
cargo run --manifest-path crates/scandal-duckdb/Cargo.toml --release --example duckdb_scandal_bench
cargo run --manifest-path crates/scandal-duckdb/Cargo.toml --release --example duckdb_s3_5way
cargo run --manifest-path crates/scandal-duckdb/Cargo.toml --release --example duckdb_native_suites
cargo bench --manifest-path crates/scandal-duckdb/Cargo.toml --bench decimal_export
```
