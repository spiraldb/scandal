# Test an integration

A reader that passes on one file can still fail silently. Tight statistics drop rows. Sparse filters expose off-by-one page masks, and unchecked lengths from damaged files panic.

The tests for the `.tiny` reader from [Add a file format](file-format.md) live in [`examples/file-format/tests/reader.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/tests/reader.rs):

```sh
cargo test -p tutorial-file-format --test reader -- --nocapture
```

Building a query-engine integration? Jump to [Test a host adapter](#test-a-host-adapter).

## Audit the plan and check sparse selections

Enable `features = ["audit"]` on `scandal` in `[dev-dependencies]`. The tutorial puts it under `[dependencies]` in [`Cargo.toml`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/Cargo.toml) because its binaries run the audit too.

In [`reader.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/tests/reader.rs):

```rust
use scandal::audit;
use scandal::plan::Span;
use scandal::session::new_scan_session;
use tutorial_file_format::Layout::Paged;
use vortex_error::VortexResult;
use vortex_expr::{col, gt_eq, lit};

#[path = "../../../crates/scandal/tests/support/shares.rs"]
// ...
mod shares;

#[test]
fn selections_match_source_rows() -> VortexResult<()> {
    let data = Paged.sample()?;
    let session = new_scan_session();
    let tail = Span::trailer(0, data.len() as u64);
    let rows = audit::file(Paged.open_file(tail, &session), &data, &session)?;
    assert_eq!(rows.len(), 80_000);

    let source = (0..80_000usize).map(|id| {
        let status = if id == 40_500 {
            "refunded"
        } else {
            ["paid", "shipped", "pending"][(id % 20_000) % 3]
        };
        (id as u64, vec![(id as i64).into(), status.into()])
    });
    shares::check(
        || Paged.plan(data.len() as u64, &session),
        &shares::file(&data),
        &session,
        "id",
        &[0, 1],
        source,
    );
    Ok(())
}
```

The test prints the row counts kept:

```text
id: kept [80000, 0, 80, 40000, 79920, 80000] of 80000
```

`Span` names a byte range in an object, and `Span::trailer(0, len)` requests the tail of object zero. `new_scan_session()` creates a `VortexSession` holding Vortex codecs and the buffer allocator. `audit::file` resolves your opening [cell](../reference/glossary.md#cell "A part of a plan that may still have to be read. Until then it holds the bytes it needs and the function that turns them into a value.") against object zero and decodes the [plan](../reference/glossary.md#plan "The tree with which a format describes a file or a table.") eagerly with no query or pruning. It returns all visible rows as a Vortex `ArrayRef`. For an already-built `Plan` or multiple objects, call `audit::audit` with `&Plan`, `&[(u32, &[u8])]`, and `&VortexSession`.

The audit checks decoded types, row counts, and `ZoneTable` statistics against the actual rows. It verifies that each [refinement](../reference/glossary.md#refinement "A finer layout of rows that a plan already describes, such as the pages listed in a Parquet offset index.") decodes to the same values, row addresses, and deletes as its coarser layout.

An eager full decode never exercises partial page masks. `shares::check` tests selective scans against an independent row source instead. The relative `#[path = ...]` works only inside this repository because `shares` is a test helper rather than part of the `audit` feature. External crates copy [`shares.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/shares.rs).

The closure `|| Paged.plan(data.len() as u64, &session)` returns a fresh `Plan::unopened` wrapping the opening cell, so each scan exercises file opening again. `shares::file(&data)` builds one `(Object, bytes)` pair for object zero. Your inputs must meet four preconditions:

- Project the key column first in `fields`.
- Yield visible `source` rows in physical order after deletes, pairing each address with Vortex `Scalar` values in projection order.
- Include at least one non-null key.
- Ensure the maximum key plus one fits in `i64` and the key column's type.

`shares::check` builds four `RowSet` address selections: all rows, empty, every thousandth address below `2^20`, and its complement among visible rows. For each selection, it runs one unfiltered scan and five `<` predicates targeting 0%, 0.1%, 50%, 99.9%, and 100% of non-null keys. Ties or nulls can shift counts from those targets.

The six printed counts cover only unrestricted addresses. `80000` appears twice: first for the unfiltered scan, and last for `id < max + 1`.

## Verify that pruning skips work

Returning the right rows does not prove your reader skipped work. Compare `Stats` from `Scan::stats()` between an unfiltered scan and a selective one.

In [`reader.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/tests/reader.rs):

```rust
#[test]
fn pruning_saves_reads_and_decoding() -> VortexResult<()> {
    let data = Paged.sample()?;
    let (_, full) = Paged.scan(&data, "full scan", None)?;
    let filter = gt_eq(col("id"), lit(65_000i64));
    let (rows, filtered) = Paged.scan(&data, "high ids", Some(filter))?;
    assert_eq!(rows, 15_000);
    assert_eq!(filtered.zones_stats, 3);
    assert_eq!(filtered.values_tested, 20_000);
    assert!(filtered.reads < full.reads);
    assert!(filtered.bytes_read < full.bytes_read);
    assert!(filtered.pages_decoded < full.pages_decoded);
    Ok(())
}
```

Both scans print their counters and fetched byte ranges:

```text
full scan: rows=80000 reads=5 bytes_read=800460/800460 values_tested=0 zones_stats=0 zones_dict=0 pages_decoded=8
  spans: [734925..800460, 0..200000, 200000..400000, 400000..600000, 600000..734925]
high ids: rows=15000 reads=2 bytes_read=200460/800460 values_tested=20000 zones_stats=3 zones_dict=0 pages_decoded=2
  spans: [734925..800460, 600000..734925]
```

`Stats` reports physical I/O, pruning hits, and decoded pages for a finished scan. Fewer bytes read and fewer decoded pages do not prove statistics pruning ran, because late reads can skip `status` without bounds. The test above asserts neither pruning counter. Add `filtered.zones_stats == 3`, `filtered.values_tested == 20_000`, and `filtered.bytes_overlapping == 0` to prove footer bounds settled three of the four groups.

ScanDAL credits only the first proof that rejects a zone. Providing an index, dictionary, or Bloom filter does not guarantee hits in `zones_index`, `zones_dict`, or `zones_bloom` if statistics already settled those rows.

For refinements, record fetched byte ranges in your read callback and vary the simulated `LinkEstimate` in `Config::link`. For one selected row, [`metadata.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/tests/metadata.rs) asserts ScanDAL fetches the offset index and one page at low latency (`10 µs` to `1 ms`). At `30 ms` for the same row, it asserts ScanDAL fetches the whole column chunk, because an index round trip costs more than the chunk.

To prove pruned groups never expand, panic in `Plan::groups` or `ColumnPlan::lazy` callbacks for excluded indices.

## Reject damaged files

A reader parses untrusted offsets, lengths, and counts from storage. Every sampled truncation must return an error. Every flipped footer or trailer byte must return normally without panicking, including `Ok` for a valid mutation.

In [`reader.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/tests/reader.rs):

```rust
#[test]
fn truncation_fails_and_footer_corruption_never_panics() -> Result<(), Box<dyn std::error::Error>> {
    let mut data = Paged.sample()?;
    let session = new_scan_session();
    let read = |bytes: &[u8]| {
        let tail = Span::trailer(0, bytes.len() as u64);
        audit::file(Paged.open_file(tail, &session), bytes, &session)
    };
    let trailer = data.len() - 8;
    let size = u32::from_le_bytes(data[trailer..trailer + 4].try_into()?) as usize;
    let footer = trailer - size;
    for len in (0..16)
        .chain((16..footer).step_by(4096))
        .chain(footer..data.len())
    {
        assert!(read(&data[..len]).is_err(), "truncated to {len}");
    }
    for index in footer..data.len() {
        data[index] ^= 0xff;
        let _ = read(&data);
        data[index] ^= 0xff;
    }
    Ok(())
}
```

The flip loop discards each return value and checks no allocation bound.

For compressed formats, add a paired page-body test like [`scandal-parquet/tests/differential.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/tests/differential.rs). Leave headers intact and corrupt the Zstd magic in a middle page. Decoding all rows must fail, while selecting around that page must succeed and return the right values.

## Compare generated files against a reference reader

Generate seeded random files and compare ScanDAL against a reference reader or plain decoder across random filters and projections. Print the seed, filter, and projection on failure so you can replay it directly. [`scandal-parquet/tests/differential.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/tests/differential.rs) compares against `parquet-rs` and shards seed ranges with [`shards.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/shards.rs).

## Test a host adapter

For a [host](../reference/glossary.md#host "The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop.") [adapter](../reference/glossary.md#adapter "The code that connects ScanDAL to one host, such as the DuckDB adapter.") from [Embed it in an engine](engine.md), start with [`cancel.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/cancel.rs):

```sh
cargo run -p tutorial-engine --bin cancel
```

It stops at 5,000 rows, confirms `Scan::next_read` returns `None`, and prints:

```text
cancel result: host stopped after 5000 rows
```

`cancel.rs` stops by returning an error from its callback and never steps other workers. Test cancellation and failed reads separately across multiple workers. Calling `Scan::cancel` before `Progress::Done` must fail every worker, while cancelling after `Progress::Done` must preserve `Progress::Done`. Returning `Err` to `Read::complete` must fail every worker too. See [`crates/scandal/src/tests/host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/tests/host.rs) for both checks.

Answers must not depend on worker count or read completion order. [`image::scan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/image.rs) drives its own workers on one thread, calls `fetch` directly, and reorders reads with a `pick` callback. Supply named `sources` in `Setup` and return a pending read index in `0..n` from `pick`, or the harness panics. Because `image::scan` bypasses your adapter, test partition failure, dropped partitions, revision changes, and runtime moves through the real adapter, as [`lifetime.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/tests/lifetime.rs) does.

Run scans under a small `Config::memory` cap or a shared `Memory::shared_accounted` bank so speculative reads pause without deadlocking. To check for leaks, install a live allocator counter that adds on `allocate` and subtracts on `deallocate`, like `CountingAllocator` in [`memory.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/memory.rs). That example retains a `Store`, asserts a cache hit on the second run, and prints the live count. In a leak test, drop the scan, all batches, and any shared caches before comparing against your baseline.

When your adapter pushes operators down, check both the plan and the work done. [`payload.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/tests/pushdown/payload.rs) runs a 17-column Top-N query across eight row groups. It asserts `top_n=10` in the plan, checks the returned values, and asserts `pages_decoded == 24`: eight key pages plus sixteen payload pages for the winning group. It asserts only `bytes_read` below the file size, because coalescing and speculative reads may fetch extra pages first.

Dependency checks and tests for changes to ScanDAL itself (generated plans, the virtual-clock simulator, and Loom models) live in [Contributing](../reference/contributing.md).
