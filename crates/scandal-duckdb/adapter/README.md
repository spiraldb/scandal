# scandal-duckdb-adapter

Register ScanDAL readers in an embedded DuckDB application or a standalone extension. The host supplies its readers and the session they share.

```rust
db.register_formats(session, Formats::new().file(reader).table(catalog))?;
```

Registration installs the ScanDAL optimizer rules and merge aggregates once per database. Each reader installs a scan, revision and take function. File functions accept a path, glob or path list. A table function takes a location, required arguments in declaration order and optional arguments by name. If a file and table share a name, the file function gains the suffix `_file`.

DuckDB owns registrations, lists objects and performs reads through its filesystem. The adapter validates metadata before reuse. A prepared statement rebinds so a replacement cannot invalidate the optimizer's file statistics. Keep objects stable during each execution.

See the [separate consumer tests](../consumer/tests/plugin.rs) and [downstream linker setup](../consumer/build.rs). Run these commands in the DuckDB workspace to check the adapter in isolation.

```sh
cargo tree -p scandal-duckdb-adapter -e normal
cargo test -p scandal-duckdb-consumer
```

On Linux, the example also builds a standalone shared library for an embedded DuckDB host. The smoke test loads it, calls its registration entry point and queries a sequence through DuckDB's C API. Use the library's matching DuckDB version and retain the library until after database shutdown.

```sh
cargo build --profile ci --locked -p scandal-duckdb-consumer --example sequence_plugin
python3 consumer/tests/load_plugin.py "${CARGO_TARGET_DIR:-target}/ci/examples/libsequence_plugin.so"
```
