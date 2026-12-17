# Lance scan comparison

See the [one-million-row results and raw samples](../../docs/performance/lance-v2.md) for both file layouts and the Lance thread settings used in each run.

Run from the workspace root with positive arguments for input rows, rounds and maximum rows per file. The first command shows the defaults. The second exercises snapshot planning across fragments.

```sh
cargo +ohm run --release -p scandal-lance-bench -- 1000000 5 1000000
cargo +ohm run --release -p scandal-lance-bench -- 1000000 5 125000
cargo +ohm test -p scandal-lance-bench
```

For a separate sensitivity run, repeat the same workload in a fresh process with explicit Lance thread settings. Report those samples separately from the default configuration.

```sh
LANCE_CPU_THREADS=8 LANCE_IO_THREADS=64 cargo +ohm run --release -p scandal-lance-bench -- 1000000 5 125000
```

The harness writes a temporary deterministic Lance v2.2 event log. It checks that the requested file size in rows produces the expected number of fragments. All engines read the same snapshot.

Workloads include a narrow projection, a mixed projection based on [Lance's scan benchmark][scan] (integer, float, string, two-float vector and binary plus row ID), an 18-column projection, clustered and scattered filters, a filtered LIMIT and a sparse take. Before timing each query, the harness checks every engine's projected names, exact Arrow data types, unique qualifying IDs, values and row count against the generator. Without ORDER BY, LIMIT permits different valid subsets.

## Native controls

Source links below refer to the pinned Lance 14.0.3 source revision.

- `Lance` uses the native dataset scanner with [typed schema projection][projection] as in [Lance’s scanner planner][planner] and [typed filter expressions][filter]. Filtered workloads compare its default heuristic with `LanceAllLate` and `LanceAllEarly`. These force the two [materialization policies][style] Lance recommends exploring for known selectivity. Report each separately since choosing the fastest policy after the run assumes prior knowledge.
- `DataFusionLance` runs SQL through [LanceTableProvider][provider], including SQL planning and pushdown.
- `LanceFile` runs [FileReader::read_tasks][reader] directly on single-file unfiltered scans and sparse takes. It reuses the open reader, a 128 MiB metadata cache and a 2 GiB scheduler budget, with batch sizes of 16,384 for scans and 1,024 for takes. Scans use `buffer_unordered(16)` as in [Lance’s reader benchmark][reader-bench]. Sparse takes use `buffered(16)` to preserve requested order.
- `ScandalTable` scans the manifest plan. `ScandalFile` scans the same single file directly, including filtered cases.

## Sparse take

The input has one deterministic pseudo-random offset per 1,024 rows. Offsets are sorted and unique across the snapshot. `Lance` calls [Dataset::take][take] with ordinal positions. Scandal applies a positional `RowRestriction` and delivers one ordered stream. The verifier checks the exact result order. DataFusion SQL has no equivalent positional API and skips this case.

`LanceKnownRowIds` calls [Dataset::take_rows][ids] as in [Lance's take benchmark][take-bench]. It assumes the caller already has internal row IDs. Before timing, the harness maps ordinals to [row addresses][address] using actual fragment IDs and physical lengths in manifest order. It checks that the dataset has no deletion files and uses non-stable row IDs. This additional control excludes the cost of discovering IDs.

## Timing and read counters

Each CSV sample measures warm query construction through collection of Arrow batches. Scandal requests the fixture's exact Arrow output types inside the timer, including Utf8, Binary and FixedSizeList. Verification performs no casts. Dataset creation, snapshot and file opening, verification, counter snapshots and printing are outside the timer. Engines rotate between rounds. Use per-query medians and keep individual samples to see variance. Scans allow unordered output. Scandal uses up to the Tokio worker count, bounded by the plan's initial work estimate. Lance uses its own scheduling.

Read operations and payload bytes are Lance object-store counters or Scandal pump dispatches and returned bytes. These measure work at different reader boundaries and include reads satisfied by the OS page cache. They cannot establish physical disk traffic. Scandal uses its NVMe coalescing preset with up to 64 concurrent reads per file. The harness leaves the OS page cache intact between scans.

After each LIMIT execution, including the verification pass, every engine gets a 100 ms pause outside the timer to reduce interference with the next sample. This pause does not guarantee that outstanding reads have completed. For LIMIT, native and DataFusion-Lance I/O counters are best effort because cancellation may leave reads in the background. Scandal waits for the pump to become idle outside the measured interval before sampling its counters.

[scan]: https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/benches/scan.rs
[projection]: https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/scanner.rs#L1867
[filter]: https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/scanner.rs#L2106
[style]: https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/scanner.rs#L2004-L2018
[provider]: https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/datafusion/dataframe.rs#L146
[reader]: https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance-file/src/reader.rs#L2158
[take]: https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset.rs#L1794
[ids]: https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset.rs#L1836
[take-bench]: https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/benches/take.rs#L93
[address]: https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance-core/src/utils/address.rs#L37
[planner]: https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/scanner/planner.rs#L391
[reader-bench]: https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance-file/benches/reader.rs#L87-L122
