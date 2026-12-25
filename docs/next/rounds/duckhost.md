# DuckDB as a second host

The DuckDB workspace registers `next_parquet(path)`, `next_vortex(path)` and
`next_duckdb(path, table)` beside the existing functions. One file per call.
All paths below are relative to `crates/scandal-duckdb`.

## Ownership

One step loop fits. DuckDB owns the global state with the scan. One local
state per pipeline task owns the worker, its wait registration and the exporter
part way through a batch. Any thread resuming the task gets that same local
state exclusively. No thread map, worker pool or transfer on a context switch.
`adapter/src/table_scan/next.rs` checks that the new worker state is Send and
the global host is Send + Sync. The old exporter still crosses the C++ boundary
under DuckDB's exclusive local-state contract.

* Bind needs a schema and has no blocked return. The same loop drives
  `Scan::load` synchronously. Execution uses the resulting plan, a pinned local
  handle or an object version checked on reopen. A prepared query rebinds.
  The DuckDB reader checks all three log paths through the client's filesystem.
* At execution one local read runs on the caller. Remote reads go straight
  into the existing DuckDB async tasks. Each carries the file and one owned
  token. It cannot take more work, and destruction settles a discarded token.
  DuckDB resumes the issuing task after the group. Other tasks can work meanwhile.
* An idle peer needs a different blocked return. Sample the wait queue epoch
  **before** stepping. On Idle, register against that epoch. Retry on an
  intervening notification. The adapter's park waker handles the second race
  between registration and copying the interrupt state. A synchronous caller
  uses the existing latch. Retire a wait before dropping its worker.
* DuckDB's interrupt flag is checked between steps. An export failure cancels
  peers. If DuckDB stops asking for batches, dropping the global scan ends
  unfinished work. A read already inside FileHandle::Read can still finish.

## What did not fit

The old global initializer couples expression conversion to scheduler setup.
The new branch calls the existing filter conversion directly and shares the
projection index mapping and chunk exporter. DuckDB retains aggregates,
computed projections and UNNEST. No physical row IDs, multi-file input,
unversioned remote snapshots, progress percentage or cross-query cache.
The memory setting is per scan. It does not reserve space from DuckDB.

For plain pushed LIMIT the optimizer supplies count plus offset. One ordered
worker gets `Wanted::First`. DuckDB still applies the final offset and limit.
With advice only DuckDB can count surviving rows. Unsupported optional terms
can be left to DuckDB.

## What I got wrong

I first treated SQL equality as evidence that the join filter had been pushed.
It hid a complete miss. The join returned 200 correct rows, but the scan handed
DuckDB 70,000. Adding an assertion on accepted advice failed with
`missing join advice`. Logging the rejected expression gave
`advice that may fail: scandal.duckdb.join_filter($.id, opts=join#2)`.
The adapter's integer lookup inherited the conservative default. It has no
value-dependent errors and discards partial writes on an unavailable lookup.
Declaring that property on the existing function in
`adapter/src/convert/join_filter.rs` reduced the scan output to 200 on all
six runs. The one-thread Parquet scan fell from 8 reads / 359,088 bytes to
3 / 152,446. The earlier run already accepted Top-N advice.

The interface caught this correctly. I discarded the diagnostic when declining
optional advice. A different worker loop would not help. A counter for accepted
advice and one for rows returned exposed the mistake. I would keep the separate
`Wanted` variants. A loose join bound cannot consume a hard LIMIT.

I also expected the interrupt test to see three requests before sending the
interrupt. It was still waiting while the query computed the cross product.
I stopped that test and moved the signal to the second file request on this
fixture. Coalescing makes read number a poor proxy for progress. For the damaged
page test I check that the new scan actually delivered rows before the error.

## Core requests

* Return a typed completion for a load. Today the host has to rule out Output
  and then look the same cell up again after Done. A wrong cell is type-correct.
* Carry read alignment on the token. The host currently requests 64-byte
  alignment even for ranges used only by Parquet.
* Expose progress in input rows or completed regions for the DuckDB progress
  callback. Output rows cannot estimate work when a filter rejects most rows.

## Results

All 48 local comparisons matched on typed values and row order, including
nulls and zero rows. Each uses the old and new functions and a reference
(`read_parquet`, the extension's existing `read_vortex`, or DuckDB's own
table from a read-only ATTACH). DuckDB has no built-in Vortex reader here.
The first file from `tests/table_scan_multi_file.rs::write_files` has
70,000 rows and four columns. The test uses one and four configured threads.
LIMIT selects equal-valued matches so an unordered prefix is unambiguous.
DuckDB's plan reports Scan Limit. The scan delivered 50 matches for
LIMIT 37 OFFSET 13 in all six runs.

Query names follow `tests/table_scan_multi_file/next.rs`. Project filters on
`cat=3 AND id<200` and emits `s,id`. Nulls uses `s IS NULL OR cat=4`. Top
orders by id and takes eleven. Join matches the integers in [100,300). Full
computes `sum(id), count(s), sum(cat)`.

The table shows reads / requested bytes at DuckDB's FileHandle::Read, including
bind. It excludes opens and size checks. The counts measure requests above the OS
cache. Each pair uses a fresh connection to avoid the old adapter's footer
cache. Counts are from one serial run. Adaptive coalescing and parallel
completion order can change them.

| Format | Query | Old 1 | Next 1 | Old 4 | Next 4 |
|---|---|---:|---:|---:|---:|
| parquet | project | 3 / 152,951 | 5 / 152,951 | 3 / 152,951 | 4 / 152,994 |
| parquet | nulls | 13 / 364,213 | 11 / 360,600 | 13 / 364,213 | 9 / 360,600 |
| parquet | empty | 1 / 65,536 | 1 / 65,536 | 1 / 65,536 | 1 / 65,536 |
| parquet | count | 1 / 65,536 | 1 / 65,536 | 1 / 65,536 | 1 / 65,536 |
| parquet | limit | 2 / 66,041 | 3 / 66,041 | 2 / 66,041 | 3 / 66,041 |
| parquet | top | 8 / 527,142 | 5 / 238,621 | 13 / 643,448 | 8 / 359,088 |
| parquet | join | 3 / 152,446 | 3 / 152,446 | 3 / 152,446 | 3 / 152,446 |
| parquet | full | 5 / 348,389 | 8 / 360,600 | 5 / 348,389 | 8 / 360,600 |
| vortex | project | 3 / 154,288 | 4 / 154,288 | 3 / 154,288 | 2 / 154,444 |
| vortex | nulls | 3 / 154,444 | 2 / 154,444 | 3 / 154,444 | 2 / 154,444 |
| vortex | empty | 1 / 65,536 | 1 / 65,536 | 1 / 65,536 | 1 / 65,536 |
| vortex | count | 1 / 65,536 | 1 / 65,536 | 1 / 65,536 | 1 / 65,536 |
| vortex | limit | 2 / 92,196 | 2 / 92,196 | 2 / 92,196 | 2 / 92,196 |
| vortex | top | 4 / 127,732 | 2 / 154,444 | 4 / 127,732 | 2 / 154,444 |
| vortex | join | 3 / 127,628 | 2 / 154,444 | 3 / 127,628 | 2 / 154,444 |
| vortex | full | 2 / 92,300 | 2 / 154,444 | 2 / 92,300 | 2 / 154,444 |
| duckdb | project | 3 / 536,576 | 3 / 536,576 | 3 / 536,576 | 3 / 536,576 |
| duckdb | nulls | 3 / 536,576 | 3 / 536,576 | 3 / 536,576 | 3 / 536,576 |
| duckdb | empty | 2 / 274,432 | 2 / 274,432 | 2 / 274,432 | 2 / 274,432 |
| duckdb | count | 2 / 274,432 | 2 / 274,432 | 2 / 274,432 | 2 / 274,432 |
| duckdb | limit | 3 / 536,576 | 3 / 536,576 | 3 / 536,576 | 3 / 536,576 |
| duckdb | top | 4 / 798,720 | 3 / 536,576 | 4 / 798,720 | 3 / 536,576 |
| duckdb | join | 3 / 536,576 | 3 / 536,576 | 3 / 536,576 | 3 / 536,576 |
| duckdb | full | 3 / 536,576 | 3 / 536,576 | 3 / 536,576 | 3 / 536,576 |
| **Total** | | **78 / 6,652,378** | **75 / 6,225,983** | **83 / 6,768,684** | **73 / 6,346,649** |

Two reductions did more work. The new Vortex full reduction reads 62,144
extra bytes and the Parquet full reduction takes three more reads. DuckDB
performs these reductions above the new scan. Even `count(*)` exports
70,000 zero-field rows. Parquet Top-N accounted for much of the savings.
It sent 20,480 rows with one worker and all 70,000 with four. A tightening
bound can arrive after the other workers have started reading.

The four-thread local runs had zero blocked read groups, 75 parks and 54
changes of thread between local initialization or the previous drive and the
next drive. A separate four-thread Parquet scan over loopback HTTP matched both
readers and recorded 10 blocked groups, 13 parks and 15 changes of thread.
Scheduling varies across runs. The wait test checks a
notification before registration, broadcast to live peers and retirement.

All three Parquet readers reported interruption and the same connection
worked afterwards. All three rejected a copy with a destroyed page header in
the middle row group. Next reported byte 984706 after earlier output.
A prepared DuckDB file scan saw a replacement file and then refused to
execute after a nonempty WAL appeared.

## Reproduction

Use the shared Ohm environment, offline mode, the worktree target and
`CARGO_BUILD_JOBS=4`. The default build refused to share `custom-labels`
because of opaque linker arguments. Unsetting the two trust opt-ins alone
still failed. I left them unset and used `-Zohm-defaults=no` with Ohm.
I reused cached DuckDB 2.0.0 headers and library. Run these commands in
`crates/scandal-duckdb`.

```sh
cargo +ohm -Zohm-defaults=no test --profile ci -p scandal-duckdb --test table_scan_multi_file next:: -- --nocapture --test-threads=1
cargo +ohm -Zohm-defaults=no test --profile ci -p scandal-duckdb -p scandal-duckdb-adapter --lib native_io::tests -- --test-threads=1
```

The counters are process-wide, hence the isolated run. The HTTP test requires
an installed httpfs extension and ran here. I also ran both complete test
binaries serially. All 230 adapter unit tests and all 49
`table_scan_multi_file` integration tests passed.

From the repository root I also ran the existing engine regression suite.
All 2,000 seeds passed. The DuckDB comparisons above exercise the new host.

```sh
SCANDAL_CASE_COUNT=2000 cargo +ohm -Zohm-defaults=no test --profile ci -p scandal --test generated_execution generated_cases -- --exact --nocapture
```

I made no core edits. I did not run a release build, a timing study, a real
object store or an independent review.
