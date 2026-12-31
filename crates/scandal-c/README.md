# ScanDAL from C

A *host* is the program that runs ScanDAL. The host supplies threads, a monotonic
clock and access to storage. ScanDAL chooses which byte ranges to request and
when to decode them. It returns a *batch*, a group of result rows that can still
be encoded. An *exporter* converts those rows into the host's column representation.

## Build and run the example

The default bundle builds a shared library and a static archive named
`libscandal`. From the repository root on Linux, build the bundle and link the
[one-worker example](../scandal-c-bundle/examples/scan.c) against the shared library.

```sh
cargo build --locked --profile ci -p scandal-c-bundle
lib="${CARGO_TARGET_DIR:-target}/ci"
cc -std=c11 -Wall -Wextra -Werror \
  -Icrates/scandal-c -Icrates/scandal-c-arrow -Icrates/scandal-c-bundle \
  crates/scandal-c-bundle/examples/scan.c -L"$lib" -lscandal \
  -Wl,-rpath,"$(realpath "$lib")" -o "$lib/scan"
"$lib/scan" orders.parquet
```

Use the [engine tutorial's file](../../docs/extend/engine.md) or any local
Parquet file with signed 64-bit integer columns named `customer` and `amount`.
To make a small input with DuckDB, run this SQL in the same directory.

```sql
COPY (SELECT i AS customer, i * 1000 AS amount FROM range(1, 9) AS t(i))
TO 'orders.parquet' (FORMAT PARQUET);
```

The example selects both columns for positive customer numbers. A *dynamic
predicate* is a filter whose expression the host can replace while a scan
runs. The example starts with a predicate that accepts every amount. After
the first batch it requires an amount of at least 5,000. The change applies
when ScanDAL next reads the predicate. It leaves earlier results intact.
A small file can fit entirely in the first batch. The program prints the
batch sizes and the scan's counters.

After building the bundle, run
`cargo test --locked --profile ci -p scandal-c-bundle --test link -- --ignored`.
The test compiles a C host with `cc`, generates local files and exercises every
function in the bundle's four headers. Set `SCANDAL_ASAN=1` to compile the C host with
AddressSanitizer.

## Libraries and headers

| Crate | Header | Responsibility |
| --- | --- | --- |
| `scandal-c` | [scandal.h](scandal.h) | Sessions, resources, plans, queries, scans and batches |
| `scandal-c` | [scandal_table.h](scandal_table.h) | Format selection, options, tables and path lookups |
| `scandal-c-arrow` | [scandal_arrow.h](../scandal-c-arrow/scandal_arrow.h) | Export to the Arrow C Data Interface |
| `scandal-c-bundle` | [scandal_formats.h](../scandal-c-bundle/scandal_formats.h) | Link the core, default formats and Arrow exporter |
| `scandal-c-vectors` | [scandal_vectors.h](../scandal-c-vectors/scandal_vectors.h) | Link the core, Parquet and an exporter to flat integer, byte and dictionary vectors |

The core and Arrow exporter are Rust libraries. A host building its own final
library can use `scandal_c::ffi` to borrow a session, return a validated set of
formats and take a batch with its execution context. Use `call` at the boundary
to turn Rust errors and panics into C errors. Link one final library and use
its headers and destructors together. The interface tracks the Rust API.

## Open and scan

A *session* holds the type and function registries and the allocator for value
buffers. A *plan* describes the physical layout and known facts about a source.
A file retains its opening session. Derived plans and batches retain it too.

1. Select a file reader and check the path. A *lookup* asks the host for
   directory entries, sizes or bytes until a file check, table or plan is ready.
   For a table, pass the selected readers and options when opening it.
2. A *load* resolves a file into a plan or supplies bytes to a lookup. Step
   the load, pull reads when idle and step again after completing or returning
   each read. A completed load belongs to the matching lookup or to
   `scandal_load_finish`. A lookup resumes only when the host passes it the
   completed load.
3. Describe the request in `scandal_query`. Choose the input positions, filter,
   output expressions, order and wanted rows. Use `scandal_query_dtype` to
   check the request and get the batch type. A scalar aggregate produces
   partial states. Pass them to the merger before exporting the final row.
   For grouped output the host combines partial states by key.
4. Open the scan and claim a worker for each participating thread. Step each
   worker until it finishes or reports an error. Pull a read only when the host
   can start it. Complete it, fail it or return it unused with `scandal_read_free`.
   Another thread may complete the read. Export or free every batch.

For a host that sleeps, record wake counters before stepping or pulling reads.
Wait after an idle step only if the counters are unchanged. A worker's *seat*
is the number passed to its wake callback. A shared host must wake every
matching seat across its scans. Even a single worker may need a wake when
another scan returns memory. See [scandal.h](scandal.h) for the reader queue
and cancellation protocols.

A *memory account* tracks charges to a shared pool. The session allocator
provides the storage. Both can outlive a scan through outstanding reads or
exported arrays. A buffer with a release callback transfers ownership to
ScanDAL, including on failure. Without the callback ScanDAL copies the bytes.
Release each Arrow array and schema independently with its own callback.

## Encode requests

Use the Vortex [protobuf definitions](https://github.com/vortex-data/vortex/tree/f76cabae2ba99fb8d7291ffa7b9dd59b1b2e712f/vortex-array/proto)
for expressions, aggregate functions, types and scalars. The example embeds
encoded messages so it needs no protobuf library. Use `vortex.root` for the
input row. A `vortex.dynamic_expression` node carries a four-byte little-endian
index into the enclosing array of dynamic sources. Its children supply the
inputs. A replacement body sees those inputs as nullable fields named
`"0"`, `"1"` and so on.

The session accepts serializable functions registered with Vortex and the
ScanDAL aggregates listed in [scandal.h](scandal.h). Empty numerical options
set `skip_nans` to false. ScanDAL also registers two scalar functions.

| Function | Metadata |
| --- | --- |
| `scandal.minute` | One byte. Zero extracts the minute and one truncates to it. |
| `scandal.decimal_math` | Three bytes for operation, precision and scale. Operations 0, 1 and 2 add, subtract and multiply. Zero precision selects checked signed 128-bit arithmetic. The scale is at most 127. |
