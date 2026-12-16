# AGENTS.md — `vortex-scandal` Engineering Standards

1. **Concrete `enum Plan` + Clean Rust Traits**:
   - Use concrete `enum Plan` with normal Rust traits (`LeafNode`, `LazyNode`, `PartitionSource`, `ZoneSource`, `SecondaryIndex`, `FieldSource`, `AsyncLeafNode`, `DeleteSource`, in `crates/scandal/src/plan/traits.rs`) where polymorphism is needed.
   - **Zero manual VTables** — use standard Rust traits cleanly.
2. **Idiomatic, Discoverable Rust**:
   - Aim for canonical, high-quality, idiomatic Rust on par with `parquet-rs` and DataFusion.
   - Prefer methods on types or extension traits with blanket impls over naked free functions so APIs are easy to discover and navigate.
   - Don't shy away from borrowed lifetimes where zero-copy or avoiding `Arc` refcount churn matters on hot paths; everywhere else, prioritize clarity, readability, and easy navigation over cleverness.
   - Use state-machine `enum`s naturally where phases benefit from exhaustive matching, not as forced ceremony.
3. **Sans-IO Execution Core**:
   - Async `BoxFuture`s inside `LazyNode`, `ZoneSource`, `SecondaryIndex`, `AsyncLeafNode`, and `DeleteSource` are state-machine sugar only.
   - Keep syscalls, blocking locks across waits, runtime spawns and clock reads out of the core. Hosts supply explicit `u64` nanosecond timestamps to APIs such as `IoScheduler::observe_transfer_sample_ns`. See `crates/scandal-tokio/src/object_store_driver.rs` for an example.
4. **Isolated Pure `kernel/` Modules**:
   - Every bitset, binary-search, compression-probe, loser-tree, coalescing, row-key, and late-materialization cost algorithm sits in synchronous zero-I/O code in `crates/scandal/src/kernel/` for direct differential testing and Divan benchmarking.
5. **High-Signal Testing Only**:
   - Ban trivial getter tests, mock tautologies, and duplicate happy-path cases.
   - Invest in differential property tests on `kernel/` against brute-force oracles across skewed selectivities (`0%`, `0.1%`, `50%`, `99.9%`, `100%`), explicit state-machine + `S0`–`S9` edge-case fault tests, and Loom models for concurrency changes. See the Loom job in `.github/workflows/ci.yml` for target-scoped flags and log verification.
   - Before reporting a change to scan/split/io/probe/merge as clean, run `SCANDAL_CASE_COUNT=2000` of `generated_cases` (about 20–30 s; see `docs/SCAN_TESTING.md`) and add any failure as a regression JSON.
6. **File Hygiene**:
   - Keep files focused (~150–400 LOC), module-level `use` imports only, and promote `foo.rs` to `foo/mod.rs` + `foo/tests.rs` as tests grow.
7. **Declarative format lowering**
   - Formats describe physical structure, dependencies, available evidence, legal boundaries and decoding capabilities. Scandal decides which optional work to perform, when to perform it and how much to run concurrently. Hosts supply resources and drive progress. Keeping metadata across scans must never imply fetching optional metadata.
   - For every read or scheduling decision, ask whether another operation could eliminate it or Scandal could schedule it independently. Expose those dependencies to the planner. Keep snapshot, coordinate and decoding prerequisites explicit.
   - Recover eager performance through scheduling, coalescing and caching. Remove superseded paths. Require independent architectural review, correctness tests and paired measurements of physical work and performance. Document measured justification for exceptions.
