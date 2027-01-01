# Test an integration

A reader that passes on one file can still fail silently. Tight statistics drop rows, sparse filters expose off-by-one page masks, and unchecked lengths from damaged files panic.

The `.tiny` reader tests live in [`examples/file-format/tests/reader.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/tests/reader.rs), and the `mini` table tests live in [`examples/table-format/tests/steps.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/table-format/tests/steps.rs). Building a query-engine integration? Jump to [Test a host adapter](#test-a-host-adapter).

## Audit the plan and check sparse selections

Enable `features = ["audit"]` on `scandal` in `[dev-dependencies]`. In [`reader.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/tests/reader.rs):

```rust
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

Run `cargo test -p tutorial-file-format --test reader -- --nocapture`. The check prints the six unrestricted row counts kept: `id: kept [80000, 0, 80, 40000, 79920, 80000] of 80000`.

`audit::file` resolves an opening [cell](../reference/glossary.md#cell "A part of a plan that may still have to be read. Until then it names the bytes it needs and the function that turns them into a value.") ([Open a file](file-format.md#open-a-file)) against object zero and decodes the [plan](../reference/glossary.md#plan "The tree with which a format describes a file or a table.") eagerly, returning all visible rows. For an already-built `Plan` or multiple objects, call `audit::audit(&plan, &objects, &session)`. The audit verifies disjoint inputs, retained bytes, decoded types, row counts, `ZoneTable` facts, and that every [refinement](../reference/glossary.md#refinement "A finer layout of rows that a plan already describes, such as the pages listed in a Parquet offset index.") decodes to the same values, addresses, and deletes as its coarser layout.

An eager full decode never exercises partial page masks, so `shares::check` tests selective scans against an independent row source. External crates copy [`shares.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/shares.rs). Project the key column first in `fields`, yield visible `(position, scalars)` rows in physical order with at least one non-null key, and ensure `max_key + 1` fits in `i64` and the key type. `shares::check` runs four `RowSet` selections across an unfiltered scan and five `<` predicates targeting 0%, 0.1%, 50%, 99.9%, and 100% of non-null keys.

## Check table positions and trusted delete counts

An eager audit of a pruned plan cannot catch a manifest that was wrongly omitted or a trusted manifest count that skipped a delete file. Compare visible rows and physical positions against a plain concatenation of the raw files, and verify how trusted counts behave. In [`steps.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/table-format/tests/steps.rs):

```rust
#[test]
fn deletes_preserve_physical_positions_across_files() -> VortexResult<()> {
    let plain = Orders::Plain.write()?;
    let all = scan(plain.path(), None)?;
    // The first file predates note. The second deletes its middle row.
    let notes = ["null", "null", "null", r#""rush""#, r#""gift""#, r#""vip""#];
    let expected = (0u64..)
        .zip(all.rows.iter().zip(notes))
        .filter(|(position, _)| *position != 3 + 1)
        .map(|(position, (row, note))| (position, format!("{row}, {note}")))
        .collect::<Vec<_>>();

    let evolved = Orders::Note.write()?;
    let visible = scan(evolved.path(), None)?;
    let actual = visible
        .positions
        .into_iter()
        .zip(visible.rows)
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);
    Ok(())
}

#[test]
fn trusted_zero_deletes_hides_the_delete_file() -> VortexResult<()> {
    let dir = Orders::Deletes.write()?;
    let manifest = dir.path().join("manifest.json");
    let text = fs::read_to_string(&manifest)?;
    fs::write(manifest, text.replace(r#""count": 1"#, r#""count": 0"#))?;
    let answer = scan(dir.path(), None)?;
    assert_eq!(answer.count, Some(Exact(6)));
    assert!(!answer.files().contains(&"part-1.del"));
    assert!(answer.positions.contains(&4));
    Ok(())
}
```

Run `cargo test -p tutorial-table-format --test steps`. The first test confirms that adding `note` and deleting row `1` of `part-1.parquet` drops position `4` while keeping position `5`. The second rewrites `"count": 1` to `"count": 0` and shows that ScanDAL trusts the manifest count, never reads `part-1.del`, and returns deleted position `4`.

## Verify that pruning skips work

Returning the right rows does not prove your reader skipped work. Compare `Stats` from `Scan::stats()` between a full scan and a selective one in [`reader.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/tests/reader.rs):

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

Keep schedule-independent answer checks (`rows == 15_000`) alongside fixture-specific proof counters (`zones_stats == 3`, `values_tested == 20_000`). Fewer bytes or decoded pages alone do not prove statistics pruning ran, because late reads already skip `status` without bounds. Removing `with_statistics` drops `zones_stats` to `0` and fails this test.

ScanDAL credits only the first proof that rejects a [zone](../reference/glossary.md#zone "A run of rows that one statistic summarizes, such as a Parquet page or row group, or a Vortex zone spanning several pages."), so `zones_index`, `zones_dict`, or `zones_bloom` stay zero when statistics already settled those rows. For refinements, vary `Config::link` and inspect fetched byte ranges as in [`metadata.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/tests/metadata.rs), which checks that a single-row selection takes the offset index at `10 µs` to `1 ms` and reads the whole chunk at `30 ms`. To prove pruned groups never build, panic in `Plan::groups` or `ColumnPlan::lazy` callbacks for excluded indices.

## Reject damaged files

A reader parses untrusted offsets, lengths, and counts from storage. Every truncation must return `Err`, and every single-byte flip in the footer or trailer must return normally without panicking, including `Ok` for a valid mutation. In [`reader.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/tests/reader.rs):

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

Because the flip loop discards `Ok` results and checks no allocation bound, pair it with a malformed-length check that asserts `Err` under a bounded allocator, and rely on an independent reference decoder to catch valid mutations that change values. For compressed formats, add a page-body corruption test like [`scandal-parquet/tests/differential.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/tests/differential.rs) where corrupting a middle page fails a full scan while selecting around it succeeds. That same suite generates seeded random files across random filters and projections against `parquet-rs`, printing the seed on failure and sharding ranges with [`shards.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/shards.rs).

## Test a host adapter

For a [host](../reference/glossary.md#host "The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop.") [adapter](../reference/glossary.md#adapter "The code that connects ScanDAL to one host, such as the DuckDB adapter.") from [Embed ScanDAL in an engine](engine.md), start with [`cancel.rs`](engine.md#cancel-a-scan), then test cancellation and read failures across multiple workers. Calling `Scan::cancel` before `Progress::Done` must fail every worker, while cancelling after `Progress::Done` preserves `Progress::Done`. Completing a required read with `Err` must fail every worker, whereas failing an abandoned speculative read must still let the scan finish with `Done`, and dropping a wanted read lets ScanDAL issue another attempt ([Errors and cancellation](../reference/host-api.md#errors-and-cancellation)). See [`crates/scandal/src/tests/host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/tests/host.rs) and [`pull.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/tests/pull.rs) for both cases.

Answers must not depend on worker count or read completion order. [`image::scan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/image.rs) drives workers on one thread and reorders pending reads with a `pick` callback returning an index in `0..n`. Because `image::scan` bypasses your adapter, test failed or dropped partitions, revision changes, and runtime moves through the real adapter as [`lifetime.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/tests/lifetime.rs) does.

Run scans under a small `Config::memory` cap or a shared `Memory::shared_accounted` bank so speculative reads pause without deadlocking. To check for leaks, install a live allocator counter like `CountingAllocator` in [`memory.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/memory.rs), then drop the scan, all batches, and any shared caches before comparing against your baseline.

When your adapter pushes operators down, assert both the plan marker and the work done. [`payload.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/tests/pushdown/payload.rs) runs a 17-column Top-N query across eight row groups, checking `top_n=10` in the plan, the returned values, exact `pages_decoded == 24`, and `bytes_read` below the file size.

Commands, seed replay, dependency checks, and engine-internal test suites live in [Contributing](../reference/contributing.md).
