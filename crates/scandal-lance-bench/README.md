# Lance scan comparison

Run from the workspace root with positive arguments for input rows, rounds and maximum rows per file. The first command shows the defaults. The second exercises snapshot planning across fragments.

```sh
cargo +ohm run --release -p scandal-lance-bench -- 1000000 5 1000000
cargo +ohm run --release -p scandal-lance-bench -- 1000000 5 125000
cargo +ohm test -p scandal-lance-bench
```

The harness writes a temporary, deterministic Lance v2.2 event log. Each query reads the same files through the Lance scanner, DataFusion SQL with Lance's pushdown-capable `LanceTableProvider`, and a Scandal table plan. A single-file dataset also runs through Scandal's file reader directly.

Workloads include a narrow projection, a mixed projection based on Lance's `benches/scan.rs` (integer, float, string, two-float vector and binary plus row ID), an 18-column projection, clustered and scattered filters, and a filtered LIMIT. An untimed pass checks projected names, unique qualifying IDs, every value and total cardinality against the generator. Without ORDER BY, LIMIT permits different valid subsets.

Each CSV sample measures warm query construction through collection of Arrow batches. Dataset creation, opening the snapshot or file, validation, counters and output are outside the timer. Engines rotate between rounds. Use per-query medians and keep individual samples to see variance. All paths allow unordered scans. Scandal uses up to the Tokio worker count, bounded by the plan's initial work estimate. Lance uses its own scan scheduling.

Read operations and payload bytes are Lance object-store counters or Scandal pump dispatches and returned bytes. These measure work at different reader boundaries and include reads satisfied by the OS page cache. They cannot establish physical disk traffic. Scandal uses its NVMe coalescing preset for local files, with up to 64 concurrent reads per file. The harness leaves the OS page cache intact between scans.

The sparse positional take uses one deterministic pseudo-random offset per 1,024 input rows. The offsets are sorted and unique across the snapshot. Lance calls `Dataset::take`. Scandal applies a positional `RowRestriction` and delivers one ordered stream. The verifier also checks result order. DataFusion SQL has no equivalent positional API and skips this case.

For LIMIT, native and DataFusion-Lance I/O counters are best effort because cancellation may leave reads in the background. Scandal waits for the pump to become idle outside the measured interval before sampling its counters.
