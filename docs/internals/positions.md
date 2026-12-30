# Row positions and Gather

Fetching rows by physical address is the same problem as a scan whose filter has already been evaluated, except that callers supply addresses in arbitrary order, may repeat them, and often know batches ahead. In ScanDAL, every row has a stable 64-bit address before its file opens. One engine, [`Gather`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/mod.rs), resolves address streams through the same plans, I/O scheduler, decoders, and memory bank as a scan. Wide columns after a join, index lookups, and shuffled training epochs therefore share one mechanism.

## Stable addresses and pinning

As [plans](plans.md) describes, a [`Directory`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) places file *i* at `i * 2^40`, leaving holes past each file's end and at deleted rows instead of renumbering survivors. Each address splits directly into file index and physical row, so callers can store and route positions without opening unrelated files. In `gather/tests.rs`, requesting 32 rows scattered across a 1,000-file lazy directory opens 32 footers and issues 32 data reads, leaving 968 files untouched.

An address holds only against one ordered snapshot of files and metadata. Manifest pruning at bind time would renumber later files, and replacing or reordering a file would redirect saved addresses. Hosts exposing or fetching positions therefore resolve the complete unpruned snapshot and pin every object up front.

For external indexes that outlive one table handle, we serialize the ordered directory and pinned metadata into a revision token (`position_revision`), pairing each path with a validator: length plus a strong `ETag` or version on object storage, or length, device, inode, `mtime`, and `ctime` on local Unix filesystems once both timestamps are at least one second old so sub-tick writes cannot alias. An object without a validator cannot mint a token, confining its addresses to the live binding. Reopening with `at_revision` in DataFusion or `revision='...'` in DuckDB fails if any file changed or moved.

## Shared scheduling, lookahead, and request order

Because `Gather` walks the same `Plan` tree as a scan, formats need no separate lookup path. Unopened files open on demand, refinements such as Parquet offset indexes use the same cost model and link estimate, and deletion masks run before payload columns, reporting deleted or out-of-range ordinals in `Delivery::missing`.

`Gather` shares the pull-based read queue from [I/O scheduling](io.md) and the host's memory bank, with two adjustments for scattered reads. Coalescing is capped by remaining decode headroom so bridging gaps cannot crowd out decompression space; after `end` closes input, bridged reads compact into exact slices when credit allows, freeing gap bytes before decode. Only the delivery head may borrow past the memory budget while later batches park until promoted, keeping lookahead from deadlocking the oldest consumer.

Callers submit batches ahead with `announce(id, positions)`, drop them with `cancel(id)`, and collect results in announcement order with `pop`. We admit a prefix of queued batches as one wave, sizing the lead from observed per-wave decode and transfer overhead against available memory so the head does not wait on more work than sharing saves. Admitted positions route together by file, row group, and page, so each touched page reads and decodes once for all subscribers and scatters into each batch in request order, preserving duplicates.

One test in `gather/tests.rs` runs over four 3-row pages (`0..3`, `3..6`, `6..9`, `9..12`). It announces `7: [2, 8]`, `3: [5, 1, 5, 6, 0]`, `2: [0, 8, 1]`, and `1: [10]`, cancels `1` before reads form, and cancels `7` in flight. Only three reads issue because page 3 has no remaining subscriber. The reads finish in reverse order, and `Gather` delivers batch `3` then batch `2` in three page decodes.

| Page (rows) | Batch 3 | Batch 2 | Reads | Decodes |
| --- | --- | --- | ---: | ---: |
| 0 (`0..3`) | `1`, `0` | `0`, `1` | 1 | 1 |
| 1 (`3..6`) | `5`, `5` | none | 1 | 1 |
| 2 (`6..9`) | `6` | `8` | 1 | 1 |
| 3 (`9..12`) | none | none | 0 | 0 |

*Table 1. Page sharing across overlapping batches `[5, 1, 5, 6, 0]` and `[0, 8, 1]`.*

Reuse also spans waves. When a later announced batch touches a page whose codec decodes whole blocks, we cache the decoded unit by column and row range under the last batch that wants it, evicting entries wanted furthest in the future under memory pressure. If consecutive waves visit different fine pages under a coarse leaf, we decode and retain the whole leaf once cumulative visits reach its row count. At publication, primitive columns scatter into host-allocated buffers, and string columns copy referenced bytes so one selected string never pins a source page.

## Three workloads on one primitive

For late materialization across a join, a query scans filter columns, join keys, and the virtual position column, runs the join, and fetches wide columns such as `note` only for surviving rows. Optimizer rules in [DataFusion](../engines/datafusion.md) and [DuckDB](../engines/duckdb.md) rewrite an inner equality join on the position column into a position-gather operator, preserving input order and dropping null or deleted addresses.

Index lookups use saved `(position, revision)` pairs: direct predicates on the position column (`WHERE pos IN (...)`) restrict a scan via `Query::rows`, while joining an index result against the table runs through `Gather` after verifying the revision. Shuffled training epochs know their permutation up front; the `epoch.rs` example in `scandal-datafusion` shuffles row indices, announces batches ahead through [`Take`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/take.rs), and refills the window as deliveries return.

## Scattered access cost and limitations

Random access remains bounded by the format's decode unit. On `orders` in Parquet with 20,000-row pages, fetching one row per page when the codec decodes pages whole reads 160 KB to keep 8 bytes of `amount`, or 12 MB to keep 600 bytes of `note`.

Lookahead amortizes that cost only when the window hits pages repeatedly before eviction. For *W* uniformly random positions across *P* pages, expected hits per page are *W / P* and per touched page are *(W / P) / (1 − e^(−W/P))*. Table 2 evaluates `amount` across *P* = 50,000 pages (one billion rows).

| Window *W* | *W / P* | Hits per touched page | Bytes read per 8-byte row |
| --- | ---: | ---: | ---: |
| 2,048 rows | 0.04 | 1.02 | 157 KB |
| 50,000 rows | 1.0 | 1.58 | 101 KB |
| 500,000 rows | 10.0 | 10.0 | 16 KB |

*Table 2. Expected page reuse and read amplification on 160 KB, 20,000-row pages with P = 50,000.*

Holding all 50,000 decoded pages for the 500,000-row window takes 8 GB for `amount` or 600 GB for `note`. When *W << P* or the working set exceeds memory, scattered lookups stay limited by page granularity.

Several limits remain. Delivery is strictly FIFO in announcement order, so a slow page in the head batch holds back completed batches behind it. DataFusion's position-join operator announces one upstream batch at a time; DuckDB's take operator overlaps one batch ahead per worker unless a batch-indexed sink requires synchronous delivery. Deletion masks bypass `Gather`'s resident-block shortcut and route through per-block delete checks. No PyTorch DataLoader wrapper exists beyond `epoch.rs`.

Source: [`gather/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/mod.rs), [`files.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/files.rs), [`take.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/take.rs), [`position.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/position.rs), [`epoch.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/examples/epoch.rs), [`take.rs` (DuckDB)](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan/take.rs).
