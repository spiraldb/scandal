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
| `scandal_vortex(path)`, `scandal_parquet(path)`, `scandal_duckdb(path, table)` | Vortex, Parquet, `.duckdb` | One generic ScanDAL table function; register them with `register_scandal_functions`. Named parameters `filter := '...'` and `row_limit := n` |

The `scandal_*` functions are one `ScandalScan<O>` parameterized by a `TableOpener`. An opener
turns a path, plus any extra positional arguments, into a ScanDAL `Plan` and says where its bytes
live (a local file or an `http://` URL). Binding, projection and filter pushdown, worker threads
and export into DuckDB vectors are shared. To add a format, write an opener next to the existing
ones in `src/scandal_scan/opener/` (they share crate-internal helpers for file backing, caching
and sans-IO metadata reads) and register it with `register_scandal_scan`.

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
