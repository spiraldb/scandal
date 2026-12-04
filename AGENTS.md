# AGENTS.md — `vortex-scandal` Engineering Standards

1. **Concrete `enum Plan` + Clean Rust Traits**:
   - Use concrete `enum Plan` with normal Rust traits (`LeafNode`, `LazyNode`, `ZoneSource`, `FieldTable`, `NestedNode`, `DeleteSource`) where polymorphism is needed.
   - **Zero manual VTables** — use standard Rust traits cleanly.
2. **Idiomatic, Discoverable Rust**:
   - Aim for canonical, high-quality, idiomatic Rust on par with `parquet-rs` and DataFusion.
   - Prefer methods on types or extension traits with blanket impls over naked free functions so APIs are easy to discover and navigate.
   - Don't shy away from borrowed lifetimes where zero-copy or avoiding `Arc` refcount churn matters on hot paths; everywhere else, prioritize clarity, readability, and easy navigation over cleverness.
   - Use state-machine `enum`s naturally where phases benefit from exhaustive matching, not as forced ceremony.
3. **Sans-IO Execution Core**:
   - Async `BoxFuture`s inside `LazyNode`, `ZoneSource`, `NestedNode`, and `DeleteSource` are state-machine sugar only.
   - Zero syscalls, blocking locks across waits, runtime spawns, or `Instant::now()` inside core (explicit `now_ns: u64` passed into `step()`).
4. **Isolated Pure `kernel/` Modules**:
   - Every bitset, binary-search, compression-probe, loser-tree, and coalescing algorithm sits in synchronous zero-I/O code in `crates/scandal/src/kernel/` for direct differential testing and Divan benchmarking.
5. **High-Signal Testing Only**:
   - Ban trivial getter tests, mock tautologies, and duplicate happy-path cases.
   - Invest in differential property tests on `kernel/` against brute-force oracles across skewed selectivities (`0%`, `0.1%`, `50%`, `99.9%`, `100%`), explicit state-machine + `S0`–`S9` edge-case fault tests, and Loom tests for `Cursor`, `FlightTable`, and `Waiter`.
6. **File Hygiene**:
   - Keep files focused (~150–400 LOC), module-level `use` imports only, and promote `foo.rs` to `foo/mod.rs` + `foo/tests.rs` as tests grow.
