# scandal-duckdb-adapter

Register a ScanDAL scan in a DuckDB application or extension. This package owns the native DuckDB bridge. The application supplies the SQL name, signature, plan or reader, and optional execution resources. It can do so without initializing the bundled extension.

* `db.register_next_formats(session, Formats::new().file(reader).table(catalog))?` installs one SQL function per registered reader. A table function takes a path, required arguments in declaration order and optional arguments by name. If a file and table share a name, the file function gains the suffix `_file`. The host lists paths and loads requested metadata through DuckDB's filesystem.
* `db.register_table_scan("events", TableScan::reader("evt", reader))` accepts a path, glob or list. DuckDB lists the objects. The extension is a listing hint. Explicit paths can use other suffixes.
* `TableScan::files("evt", 1, |input| …)` adds one positional VARCHAR after the paths. The factory receives the resolved paths, options, session and remote-storage hint. Return an `Arc<dyn FileFormat>`. Bind discovers the first schema. Each execution reopens files on demand, including the first one, and checks their schemas. A prepared statement retains the path list and schema. Its row count is an estimate because a path may have been replaced. Keep objects stable during an individual execution.
* `TableScan::plan(0, move |_| Ok(Arc::clone(&root).into()))` supplies a restartable root directly. DuckDB calls the function with no arguments. Use a nonzero argument count for catalog lookups. The root defines the schema. `PlanBinding::for_execution` accepts a declared schema and creates a fresh concrete plan on each scheduler. A mismatched execution schema fails before scanning.

Use `with_session` to set execution resources. Ordinary paths use DuckDB's filesystem and reopen on each execution. DuckDB manages its own file cache. Its generic read API cannot enforce a requested revision, so the default reader accepts only unversioned objects with an empty scope.

With the built-in session, parallel local reads use DuckDB's default C++ allocator. A buffer and any slices that share its storage can outlive the worker that read it. ScanDAL keeps charging the live segment bytes until the last owner releases them. This allocator is independent of DuckDB's buffer manager. A custom session allocator or `VORTEX_DUCKDB_ALLOCATOR=0` bypasses this selection.

For immutable snapshots, storage validators or a nonempty scope, use `PlanBinding::with_reader` to supply an `ObjectReader` that enforces the full object identity. An optional `ObjectBinding` handles discovery. Never retain scheduler IDs across executions.

Factories and readers must be safe for concurrent binds. DuckDB owns the registration. File replay is opt-in via `with_file_replay` for deterministic bindings that can be reconstructed from the paths and arguments. Plan bindings cannot be serialized.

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
