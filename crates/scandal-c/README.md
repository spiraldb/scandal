# ScanDAL from C

[scan.c](examples/scan.c) scans one seekable local Parquet file with the
[ScanDAL C ABI](scandal.h). The host opens the file and passes its size to
`scandal_open`. It projects two columns by exact UTF-8 name, in output order.
Keep the file unchanged until the scan ends.

## Run the example

From the repository root on Linux, with the debug shared library built in
`target/debug`, compile and run the POSIX C11 example with

```sh
cc -std=c11 -Wall -Wextra -Icrates/scandal-c crates/scandal-c/examples/scan.c \
  -Ltarget/debug -Wl,-rpath,"$PWD/target/debug" -lscandal_c -o /tmp/scan
/tmp/scan data.parquet id label
```

For a reproducible input, run this SQL in DuckDB before invoking the example.

```sql
COPY (SELECT * FROM (VALUES (1, 'cat'), (2, ''), (3, 'é')) AS t(id, label))
TO 'data.parquet' (FORMAT PARQUET);
```

Expect `rows=3 integer_bytes=24 text_bytes=5`. Each exported integer takes
eight bytes. The empty string contributes zero bytes and `é` takes two in
UTF-8. Text bytes exclude the offset array. The separate `read_bytes` value
counts all completed range lengths, including metadata and repeated reads.
It depends on the file layout and scan decisions.

## Driving a handle

Serialize calls on each handle. Pass monotonic nanoseconds to both
`scandal_step` and `scandal_complete`. On `MORE`, step again. On `READ`, seek
to the requested byte offset and supply exactly the requested length.
Completion copies the data, so the host can immediately free its buffer.
A short read or a null data pointer fails the scan.

On `BATCH`, the event length counts rows. Column views borrow storage until
`scandal_release` or close. Consume both views and release the batch before
stepping again. The example checks the integer buffer length and packed text
offsets. At `DONE` it checks observed rows, batches, reads and bytes against
`scandal_stats`. On error, inspect `scandal_error` before closing. Close each
handle once.

## Dictionary IDs

Call `scandal_request_dictionaries` before stepping. For a kind 3 column,
`scandal_codes` returns borrowed row indices and the dictionary size.
Build one table of host IDs in dictionary order. Pass it to
`scandal_translate_codes` with a row offset and count to write directly into
the host’s output buffer. Reuse the table for each slice of the same batch.
The output belongs to the host and remains valid after batch release.
Check the column kind on every batch because flat output is also possible.

## Constraints

Project flat columns by their physical names. Projected output must
contain no nulls. Choose a signed integer or an unsigned integer up to 32 bits
for the first column and UTF-8 text for the second. The example checks storage
kinds only. Timestamps also use the integer view, and binary data shares the
text view. Packed byte offsets are signed 32-bit values per batch.

The example uses the default session and ordinary batches. Hosts can share
a soft memory budget, allocator and clock through `scandal_session_new` and
`scandal_open_in`. The header specifies callback lifetimes and the optional
filter, dictionary, Top-N and totals protocols.

## Session regression test

Use the same fixture or another nonempty file with a signed integer column
containing no nulls. From the repository root, run

```sh
cc -std=c11 -Wall -Wextra -Icrates/scandal-c crates/scandal-c/tests/session.c \
  -Ltarget/debug -Wl,-rpath,"$PWD/target/debug" -lscandal_c -o /tmp/scandal-session
/tmp/scandal-session data.parquet id
```

The test frees the session before stepping three handles. It cancels a pending
read on one, supplies a short read on another and declines totals on the third.
It checks ordinary batch and read counters, clock calls and allocator balance
after the last handle closes. Success produces no output.
