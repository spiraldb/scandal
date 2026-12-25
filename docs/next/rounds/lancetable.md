# Lance tables on scandal-next

## Boundary

The host selects a committed version and pins its objects. `Table::manifest`
checks that version against a complete manifest buffer. `Table::new` also
accepts an already decoded Lance `Manifest`. The host supplies a pure lookup
from relative path to object number and byte length. In particular, Lance
deletion descriptors don't supply the length. Listing, manifest I/O and the
choice of version precede the scan, as with the Iceberg snapshot. The
manifest schema is needed to bind conditions.

`Directory::lazy` visits fragments in manifest order. A visit constructs a
struct in physical rows with one held footer cell per file. A requested
logical field follows its ID to a manifest column index and then through
the shared footer to the corresponding file field. Using a schema ordinal
as the physical index would break after a dropped multi-column field.
The new `open_columns` in scandal-next-lance uses the same footer parser
and column plans as `open`. No codec was added.

`Table::projection` maps IDs to scan paths. `Table::column` maps an ID to
the current column expression for arbitrary filters. Missing nullable fields
have a constant null leaf and resident values evidence. One deletion cell
on the struct converts Arrow IPC or Roaring offsets into a checked local
RowSet. Its scope covers the fragment even with no projected fields.
The format issues no reads, spawns no tasks and retains no scan cache.

## Limits and changes wanted in core

- The scan can skip deletes when evidence has already excluded the rows.
  It needs deletes before a fallible condition, since evaluating that
  condition on a deleted row can fail. For an infallible filter, let the
  engine compare the cost of applying deletes first with waiting for
  survivors before requesting the cell. This would allow zero delete reads
  for rejection by row evaluation. See scandal-next/src/batch.rs, before
  the first condition.
- Allow output-only column refinement after the filter stage (D23).
  Exploration currently descends all demanded columns to leaves. A
  projected file can therefore lose its footer read only if earlier
  evidence suffices. A file with no demanded fields needs no footer.
- Give hosts a way to bind discovered paths to immutable objects and
  lengths if manifest discovery moves inside scans. The current Span
  needs an object number and length before the host sees it.
- A typed, fallible directory child constructor and an input-free constant
  leaf would remove the empty span vectors. The latter could supply
  evidence automatically, including nulls.

Flat schema only, with known physical row counts and the file reader's
structural page support. Missing required fields error when demanded.
No overlays, external bases, type changes, nested fields, blobs or row
lineage columns. Each delete file must fit a u32 span. The deletion weight
uses serialized bitmap size as an estimate. As in D39, a repeated Lance
field would need parent-row decoding in the file reader.

## What Iceberg and Lance could share

Both need a pinned path lookup, ID-to-query binding, a constant column
with evidence, and a host test driver that counts object reads and bytes.
Both can attach a checked local RowSet to a struct. Keep the translation
to that row space separate. Iceberg can share one position file across
data files and slices positions per Parquet group. Lance already has
fragment-local offsets and shares a footer across sibling fields.
Iceberg's partition defaults, name mappings and widening aren't Lance
column indices. A common table planner would hide those differences.

## Checks

Both tests passed with `SCANDAL_CASE_COUNT=64 cargo +ohm -Zohm-defaults=no test -p scandal-next-lance-table -- --nocapture`
offline, four jobs, shared Ohm build directory, both trust variables unset.
The first build started before vortex-expr was added to the crate manifest
and failed with E0432. Rerunning with the current manifest succeeded.
The standalone file reader passed its three differential tests with
`SCANDAL_CASE_COUNT=12` (48 random queries, vectors and nested rejection).
No core edits, old-engine tests, workspace build, formatting, Clippy or timing.

Lance 14.0.3 wrote 64 temporary V2.1 datasets with random keys, fragment
sizes and filter bounds, a dropped field, a renamed field and a column
added by SQL. Deleting multiples of 101 produced Arrow IPC and multiples
of 2 produced Roaring. A naive pass over the original keys removes those
positions, computes the derived value, applies the filter and compares
ordered columns and row counts. The host opens a file on its first issued
read, completes reads in reverse order within each wave and checks bytes
against scan stats.

| Case | Data opens / listed | Delete reads | Reads | Bytes |
|---|---:|---:|---:|---:|
| 320 scans of 116 fragments across 64 tables | 696 / 1,160 | 580 | 2,900 | 55,799,868 |
| 100,000 rows, two fields in one file | 1 / 2 | 1 | 6 | 480,352 |
| Same table, filter rejects all after decoding | 2 / 2 | 1 | 5 | 346,236 |
| Missing-field proof rejects all | 0 / 1 | 0 | 0 | 0 |

Counts are per scan and exclude listing and manifest reads. All 464
undemanded data-file references stayed unopened. Each required delete
file was read exactly once, including for empty projections. In another
128 scans, removing just the first fragment's added file from the in-memory
manifest tested null output and filtering. In the large case a deliberately
wrong delete count failed a count scan but was never read under the
missing-field proof. The row rejection case shows why the stronger
requirement to wait for final predicate survivors does **not** fit.

## Lines by purpose

Physical lines including comments and blanks. Existing files show additions and removals.

| Purpose | Lines |
|---|---:|
| Manifest validation, directory, projection and filter binding | 99 |
| Fragment, shared footers and nulls | 51 |
| Arrow and Roaring delete cells | 38 |
| New production Rust | 188 |
| File reader footer binding and export | +40 / −8 |
| Test host and counters | 106 |
| Lance writer and version selection | 37 |
| Random oracle and physical work assertions | 73 |
| Multi-batch and inconsistent delete count | 30 |
| Crate manifest, membership and lockfile | 64 |
