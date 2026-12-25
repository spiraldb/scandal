# Reader forms against ngates/scandal-next at 67acab56

## Red before changes

- Asking for Parquet footer zones returned a decoded table. After deferring it,
  asking twice gave different keys. Each field now owns one cell.
- The dictionary charged 90,890 bytes for a 26,890-byte page. The lookup
  accepted malformed UTF-8 and postponed validation to row decoding.
- The mixed test lacked Plan::forms (E0599). A filter fetched 32 bytes
  instead of using ready plain values. A larger resident dictionary also lost
  to a 32-byte read. A zero-entry dictionary accepted code zero. Tests poison
  unchosen reads and check both invalid codes and valid all-null rows.
- Source checks in target/contracts.py found no declarations in five readers,
  row-count heuristics in three, three Parquet OnceLocks and eager evidence
  in Arrow, Iceberg, Lance, Lance table, Parquet and Vortex. They also caught
  Lance's read size and missing coarse fixed leaf, DuckDB's speculative growth,
  reader suffix sizing and a column index decoded inside zone conversion.
  A host check found DataFusion skipped deferred footer cells. Its statistics
  pass now drives Scan::load with zero reads and caches the summary.

## Description

Plan::forms pairs same-type recipes for one extent. Plan::dictionary supplies
the ordinary expansion for native dictionary arrays in Arrow IPC, DuckDB,
Vortex and Lance. The engine picks once before making a leaf slot. Sharing
across cuts and merging runs still follow slot and codec identity.
Parquet dictionary page, entries and expansion lookup have distinct keys in
chunk scope. Evidence and codes name the very same entries. Indexed page
headers can reveal a dictionary dependency, declared likely until then.
The offset index suffices for refinement. Only zones need both indexes.
The shared decoder exposes eager values and validated lookup construction.
PageData and three OnceLocks went. Dictionary now names recipes. Entries
distinguishes opened inputs, Coded binds the second input signature and
Expand supplies shared expansion. Added one test codec. Rust +701/-377
including tests. No changes to scan.rs, reads.rs or resolve.rs.

A coarse leaf owns its decompressed pages, including an unlisted dictionary.
Without offsets the plan cannot expose separate page keys before the read.
The coarse open now decompresses even unselected pages. Only indexed leaves
can skip those opens. DuckDB DictFsst can reveal literal storage only at open.
Page and block decoders can produce a mixture of physical representations.
The current engine still uses scan-local allocation identity and scope holds.
UTF-8 validation covers every entry, including unreferenced ones.

## Checks

Generated 2,000 cases, 6,250 executions. DuckDB extension passed eight suites.
Both oracles passed seeds 0..4999. Extra reads and repeated metadata in the
toy plans remain diagnostics. Iceberg snapshot tests passed after a source
check caught all-column manifest bounds decoding before zone construction.

## Format callbacks and visible inputs

- Directory::lazy gets a file number. Children::new and Plan::lazy get a
  field or child number. They return descriptions from captured metadata.
- Evidence::Zones and Values get a relative field path and return a cell.
- Cell::read and read_likely parsers see bound declared inputs and any
  previous discoveries. More names needs first known from those inputs.
  Cell::zones sees only the declared metadata. Hints supply no handles.
- Plan::array sees its bound inputs. Codec::dtype sees the descriptor.
  Codec::open gets a part and bound inputs. Codec::decode gets a run of
  opened pieces, row ranges, masks and an execution context.
- Parquet open_with binds a decoded file. Lance open_columns supplies a
  function of physical ordinal and target type. Table hosts map paths to
  object IDs. No callback receives a query, bound, queue or worker count.
