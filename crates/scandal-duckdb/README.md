# scandal-duckdb

DuckDB v2.0 extension powered by the Scandal scan engine. This package provides the
built-in readers, SQL aliases, Vortex optimizer and COPY support. The
[adapter](adapter/) owns the native DuckDB dependency and runs plans for other plugins.

Scandal table scans can return batches in any order. Use `ORDER BY`
with a unique tie-breaker when you need deterministic `LIMIT` results.

The DuckDB bridge started as a vendored copy of upstream
[`vortex-duckdb`](https://github.com/vortex-data/vortex/tree/develop/vortex-duckdb) and now
belongs to this crate. It is a copy rather than a dependency because upstream writes generated
files into its own source tree and declares `links = "duckdb"`. `docs/UPSTREAM_VORTEX.md` tracks
the upstream fixes that would let it become a plain dependency again. Upstream files keep their
`SPDX-FileCopyrightText: Copyright the Vortex contributors` headers.

## Table functions

| Function | Formats | Notes |
| :--- | :--- | :--- |
| `read_vortex`, `vortex_scan`, `COPY ... (FORMAT vortex)` | Vortex | C++ filter and aggregate pushdown; DuckDB `FileSystem` I/O through `DuckDbVfs` |
| `scandal_vortex(path)`, `scandal_parquet(path)`, `scandal_duckdb(path, table)` | Vortex, Parquet, `.duckdb` | One ScanDAL scan across every file a path, glob or list names; DuckDB `FileSystem` I/O; native filter, projection, complex-filter, and unnest pushdown |
| `next_vortex(path)`, `next_parquet(path)`, `next_duckdb(path, table)` | Vortex, Parquet, checkpointed `.duckdb` | Experimental single-file scans using `scandal-next`, DuckDB file handles and async tasks. See [host tests and limits](../../docs/next/rounds/duckhost.md). |

`initialize` registers every function. The `scandal_*` functions use
[TableScan](adapter/src/registration.rs). DuckDB expands globs and lists. Binding reads
the first file's metadata for the schema. Each execution scans one directory of lazy
per-file plans. DuckDB workers open files as needed and share work across files. HTTP
and S3 paths use DuckDB's filesystem and need `httpfs`.

For single-file scans with exact physical row positions, DuckDB can fetch the
winning rows of a Top-N query by row ID. Keep the file unchanged throughout a
query. Reusing its metadata does not pin a file version across reads by path.

The generic table scans can apply DuckDB hash joins’ optional prefix range filters
to direct integer columns. A bitmap miss can reject a row or an entire zone whose
key interval has no matches. DuckDB still checks the join. The separate
`read_vortex` multi-file driver evaluates optional join filters, including Bloom
filters, on exported chunks.

The remote Parquet and Vortex registrations opt into
`TableScan::with_remote_footer_reuse`. The binding query can use the first
file's parsed metadata directly. A later single-file bind validates the
connection, path, arguments, strong version tag and size before reuse.
The registration keeps one entry. An eviction or a later EXECUTE of a
prepared statement falls back to lazy opening. Formats with independently
mutable sidecars should leave reuse disabled. The [30 ms measurements](../../docs/performance/footer-opening.md)
separate the host's open from the suffix read and payload traffic.

To add a format in your own extension, depend on `scandal-duckdb-adapter` and
register your reader or plan with `DatabaseRef::register_table_scan`. See the
[consumer tests](consumer/tests/plugin.rs). For the bundled extension, the alias
list and factories live in [formats.rs](src/formats.rs).

`VORTEX_SCAN=v1|v2` (or `set_scan_mode`) chooses the executor behind `read_vortex`.
`v1` and `v2` are the stock Vortex scans, kept as benchmark baselines.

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
cargo run --manifest-path crates/scandal-duckdb/Cargo.toml --release --example duckdb_scandal_bench
cargo run --manifest-path crates/scandal-duckdb/Cargo.toml --release --example duckdb_s3_5way
cargo run --manifest-path crates/scandal-duckdb/Cargo.toml --release --example duckdb_native_suites
cargo bench --manifest-path crates/scandal-duckdb/Cargo.toml --bench decimal_export
```
