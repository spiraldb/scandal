# Iceberg on scandal-next

## Boundary

The host supplies manifest bytes **before planning**. Parse v3 table JSON with
`TableMetadata::parse`, select the snapshot, call `SelectedSnapshot::manifests` on the
list, then `Manifest::decode` on each object. Pass the selection, decoded manifests
in any order, a path-to-object-number lookup and a session to `scandal_next_iceberg::plan`.
The host pins object revisions. The lookup must not open objects.

The resolver checks completeness, restores list order, inherits sequence numbers
and joins deletes across manifests. Only then are all paths and the directory
size known. A cell could parse already routed manifest spans, but cannot register the
new paths it discovers with the host. There is no second scan loop or private cache.
The old crate still rejects position files through its original entry point.
The new one shares the Avro, schema, default, partition, metrics and Puffin parsers.

## Shape and scope

- One directory zone per file, keyed by logical ordinal. Metrics are looked up by
  Iceberg ID. An all-null file covers a full directory stride for null proofs.
  Truncated statistics stay inexact. No table for a field with no evidence.
- `Directory::lazy` makes the footer cell on a visit. Parquet exposes the parsed
  schema during refinement. Embedded IDs take precedence over explicit name
  mappings. Identity partitions supply missing values ahead of initial defaults
  and nulls. The logical group redirects unchanged fields and their group zones.
  A widening codec delegates open and casts selected values after decode.
  It preserves page refinement but drops statistics in the old type.
- A Parquet position file is one span, decoded from memory into sets by path.
  Only file_path and pos are decoded. A file shared across targets is declared
  at the directory. A data file holds the union of its applicable sets or the
  range of its own Puffin vector. Each group intersects and shifts that set
  into local rows for `Struct.deletes`. Empty projections take the same path.
- Limits include flat Parquet data, whole Parquet position files below 4 GiB,
  canonical position columns, and one Puffin blob per referenced file. No
  equality deletes, lineage projection, nested evolution or encrypted metadata.
  The resolver rejects overlapping applicability of a vector and a position file.
  Position matching scans the data file list per delete file. The cell weights
  are estimates, not measurements of retained allocation sizes.
  Partition-wide position files may be relevant to several files even when
  their contents mention only one. Without more manifest evidence the engine
  must inspect the file to distinguish these cases.

## What I would change in core

1. Let an unopened row node declare a visibility dependency available before
   refinement. The engine knows whether a predicate remains unproved. With
   none left and a known nonempty file it could issue deletes with the footer.
   With one left it could wait for group evidence. A format cannot choose this
   without seeing a query. If only the footer can reject every group, no API can
   guarantee both simultaneous dispatch and no unnecessary delete read.
2. Add a lossless column cast operation preserving child and codec identity.
   The current wrapper reconstructs leaves, page concats and refinement cells,
   and cannot safely reuse physical evidence under a changed type.
3. For lazy manifests, give the host a way to bind paths discovered during
   refinement to revision-pinned objects. A `Span` already needs a numeric
   route. This is unnecessary for the eager manifest boundary used here.

## Measurements and failed attempts

Six integration tests passed with `cargo +ohm -Zohm-defaults=no test -p scandal-next-iceberg -- --nocapture`.
Four jobs, offline, shared Ohm build directory, both trust settings unset.
Unsetting them alone still hit the `custom-labels` linker-argument sharing error.
The existing Iceberg metadata filter passed 8 tests with the lowering feature.
The Parquet differential target passed all 3 tests with SCANDAL_CASE_COUNT=12
(12 files, 12 directories and the nested rejection case). No core edits,
formatting, Clippy, timing, external datasets, old-engine generated cases or
full workspace run.

The 300 deterministic random tables use real Avro lists and manifests, Parquet
files and Puffin blobs. The naive reader walks generated rows in file order,
skips deleted positions and evaluates the predicate in Rust. The test compares
all four columns including nulls. It also asserts each expected manifest
exclusion and counts issued spans by object. The small random files fit in one
Parquet tail. Counts exclude pre-plan metadata. A wave is all reads issued on
Idle before completing any of them, with replies delivered in reverse order.

| Description | Data files opened / listed | Delete reads / listed | Same wave as footer | Total reads | Bytes |
|---|---:|---:|---:|---:|---:|
| Group demands deletes, retained | 691 / 1,004 | 467 / 668 | 0 | 1,158 | 2,775,276 |
| Delete cell as likely input of footer, removed | 691 / 1,004 | 467 / 668 | 342 | 1,158 | 2,775,276 |

Both returned the same ordered rows. All 313 manifest exclusions avoided opening
the file. No delete was read more than once in either random run.

**The two dispatch requirements do not both fit.** In a separate test with no
manifest bound and four rejected groups, `Cell::with_likely` read the vector,
failing the zero-read assertion. With a position file shared by two data files
and an empty projection, the same hint produced two reads instead of one.
I removed the hint. The first case now reads only the footer. The second reads
two data files in wave 0 and the shared delete once in wave 1, 4,158 bytes in
total, yielding 21 rows. The excluded third data file and its vector never
travel. A 40-group file larger than the tail took two data reads and one
vector read, 227,178 bytes. A group survives here if exploration still has
candidates for it, before evaluating remaining row predicates.

Other checks cover overlapping deletes, out-of-range positions, and a corrupt
vector that errors only for a required scan. The first fixture used a bare
Avro array where the parser expects the nullable bounds union. The first CRC
test corrupted the magic instead of the bitmap. Corrected both fixtures.

## Lines by purpose

Physical lines including blanks and comments. Diffs in existing files are additions / removals.

| Purpose | Lines |
|---|---:|
| Snapshot, directory and manifest zones, src/lib.rs | 107 |
| Field binding, group masks, constant and widening codecs, src/file.rs | 149 |
| Parquet positions, union and Puffin cells, src/deletes.rs | 82 |
| **New production Rust** | **338** |
| Wire fixtures, tests/common/mod.rs | 156 |
| Host, read assertions and oracle, tests/snapshot.rs | 239 |
| Existing Iceberg resolver and metadata exports | +86 / −34 |
| Expose existing name-mapping and validated DV parsers | +2 / −2 |
| Parquet footer binding hook and export | +13 / −3 |
| Crate manifest, workspace membership and lockfile | +53 / −0 |
