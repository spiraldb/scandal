# Iceblood host prototype

This adapter targets a clean Iceblood 0.4.2 source tree on Linux. The patched CLI accepts `read_scandal(path)` and `read_scandal([path, ...])` for Parquet and Vortex files on local disk or simulated S3. The compatibility names `read_parquet` and `parquet_scan` use the same adapter. Use files with the same schema and default file options. Explicit schemas and physical row or group numbers are unsupported.

Iceblood’s query planner sees one opaque ScanDAL relation. The adapter expands globs and preserves each occurrence of a repeated path. At binding it asks ScanDAL for the first file’s schema and row count. It estimates the relation size by multiplying that count, with a minimum of one, by the number of file occurrences. This estimate can be inaccurate when files differ in size. The statement retains the first file’s plan. Each execution clones that plan and uses the same open local file or the known S3 object size. A late read that excludes the bound file submits all remaining files together. The statement releases its bindings on success or failure, so the next statement reads fresh metadata.

ScanDAL interprets the format and its metadata. Iceblood’s application pool owns one Vortex session and registers extensions once. Parallel scans in a run share one memory budget. Each execution has its own wakeups, cancellation state and transport. It uses local file reads or drives libcurl on the calling worker for simulated S3. It constructs ScanDAL C requests with Vortex expressions, including a live text cutoff. The Rust code in `scandal-iceblood` owns the protobufs and consumes wide scalar results. Iceblood retains the final sort, group merge and any residual checks.

For physical integer projections the adapter borrows decoded 8-, 16- and 32-bit pages until the last host slice. It widens signed and unsigned values directly into Iceblood’s 64-bit destination and slices validity separately. The public vector exporter supplies these integers as signed 64-bit values.

For text without nulls, the adapter retains Vortex views and offsets until Iceblood requests a copy. It writes each flat slice or the whole dictionary directly into Iceblood’s destination. Text with nulls uses packed bytes and a validity bitmap. The public vector exporter always supplies packed text.

The adapter matches expressions from the parent down. A host operation can consume a projected child, as in `ABS(STRLEN(s))`. A query that selects both `s` and `STRLEN(s)` needs the original text alongside its byte length. The host keeps operations whose semantics differ. For example, Iceblood returns `iσß` for `LOWER('İΣß')`, while full Unicode lowercase adds a combining dot after the first letter.

The matcher projects integer and Boolean results over flat columns. It handles comparisons, Boolean logic, null tests, literal `IN` lists, integer casts, and integer or Boolean `CASE` and `COALESCE`. Addition, subtraction and multiplication require operands whose ranges the adapter can bound to avoid overflow. Text operations include byte length and searches with a literal needle (`STRPOS`, contains, prefix and suffix). The matcher accepts simple `LIKE` patterns with optional leading and trailing percent signs. Character length, nested fields and computed text results stay in Iceblood.

When ScanDAL enforces every filter exactly, Iceblood accepts ungrouped totals for row counts, column counts and signed integer sums, minima and maxima. It also accepts minima and maxima for temporal columns represented in microseconds. The last worker returns the totals after all workers finish merging their partial results. For `SELECT SUM("SearchEngineID") FROM hits WHERE "SearchPhrase" <> ''`, ScanDAL filters the phrases without exporting them. Each scan contributes its qualifying row count and a non-NULL count for each measure. A sum with no non-NULL inputs remains NULL. Computed inputs such as `SUM(STRLEN(s))` can also supply totals. Scans shared by multiple consumers, joins, residual checks, per-row validation, scan limits, row selections and deletes rule out this path.

A listing can mix local files and simulated S3 objects. One Iceblood worker starts a single ScanDAL execution for the full listing. For local listings with interior files, ScanDAL uses the bound first plan and opens the last file to sample the endpoints. Later files may omit fields or use narrower types. A field that needs widening beyond the first file’s type fails binding. The sink accepts totals with an unknown count and receives the exact count after merging. Remote and mixed listings load the remaining footers concurrently within the connection limit and union their schemas before execution. Other Iceblood workers can join that execution and drain batches through their own ScanDAL worker handles. Scans requiring in-order delivery use one worker. S3 requests can overlap up to the host’s connection limit. The binding retains its local descriptor. Each scan holds one descriptor per local occurrence, including duplicates, until the scan closes. Large listings can exhaust the process descriptor limit. A malformed file fails the listing.

Set `SCANDAL_UNION_SCHEMA=1` to open every local footer before execution and union compatible types across files. This allows a later integer field to widen from INT16 to INT32. Iceblood still binds SQL names and types from the first file, so columns introduced later remain unavailable to SQL. Run `uv run --with duckdb python union_smoke.py "$IB_WORK/iceblood-scandal"` from this directory to check widening.

Each simulated S3 open requests the suffix length chosen by ScanDAL. The adapter requires HTTP 206, obtains the object size from `Content-Range`, checks the exact range and body length, and supplies the bytes to ScanDAL. This also handles objects shorter than the requested suffix. An unknown total size fails the open. No HEAD request is needed.

For direct integer and text grouping keys, Iceblood’s weighted sink accepts partial groups when it can merge them without checking individual rows. ScanDAL groups the complete projected tuple and appends its row count as a weight. For `SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase`, Iceblood adds the weights for each pair across batches and files. Every fetched column must supply a grouping key. A sum over a separate measure, a shared scan, a residual filter or a distinct aggregate rules out weighted tuple delivery.

ScanDAL applies `WHERE k <> 0` before grouping by integer `k`. Iceblood uses the weights for `COUNT(*)`, `COUNT(k)` and `SUM(k)`. Without the filter, the NULL group contributes to `COUNT(*)` alone. The trace reports qualifying rows in `weighted_rows` and partial keys in `rows`.

For a single text key, Iceblood can also use partial key counts when it needs only the keys. In a direct `COUNT(DISTINCT s)` with no grouping keys or remaining pipeline steps, Iceblood ignores the weights and merges keys across batches and files. NULL contributes nothing and the empty string counts once. Adding `WHERE s <> ''` excludes both before ScanDAL emits keys.

When the sink confirms that dropping identical input rows preserves the result, Iceblood can request partial DISTINCT over the complete tuple of projected values. For `SELECT RegionID, COUNT(DISTINCT UserID) FROM hits GROUP BY RegionID`, ScanDAL emits pairs of region and user IDs without weights. A pair can recur across batches or files. Iceblood finishes the grouping and counts each non-NULL user once per region, retaining regions with only NULL users. With `SCANDAL_TRACE=1`, `distinct_rows` reports the number of partial tuples emitted by each completed scan.

Shared sinks, position requests, scan ordering, limits and row subsets rule out partial DISTINCT. Adding `COUNT(*)` also requires preserving multiplicity. When no aggregate delivery applies, ScanDAL emits ordinary rows.

ScanDAL can prove counts from metadata. With `SCANDAL_TRACE=1`, each completed totals request reports qualifying rows in `total_rows`, including zero, with `batches=0` and `rows=0`. The CLI’s `--stats` output counts file occurrences in `scandal_files`, including those answered from metadata. A listing emits one totals trace for the whole relation.

## Build and verify

Set `IB_SOURCE` to the unmodified source directory, `IB_NATIVE` to its release binary, `IB_WORK` to a fresh absolute path and `HITS` to the directory containing `parquet/hits_0.parquet` through `parquet/hits_99.parquet`. Install the compatible Blood compiler on PATH. For simulated S3, install pkg-config and libcurl development files (7.84 or newer) before preparing the tree. The shim builds with local access only if libcurl is unavailable. From the ScanDAL workspace root run the following commands with the configured Rust toolchain.

```sh
cargo +ohm build --release --locked -p scandal-iceblood
adapter=crates/scandal-c/iceblood
"$adapter/prepare.sh" "$IB_SOURCE" "$IB_WORK" target/release/libscandal_iceblood.so
(cd "$IB_WORK" && blood pkg fetch && blood build iceblood.main --release --symbols -o iceblood-scandal)
export LD_LIBRARY_PATH="$IB_WORK/pkg/objstore/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
python3 -B "$adapter/check.py" "$IB_NATIVE" "$IB_WORK/iceblood-scandal" "$HITS" --workers 8 --full
```

For an S3-enabled build, run both loopback checks. The first checks range responses and transport errors. The second compares server GETs with ScanDAL read counts across two statements in one session. Each three-file count needs three GETs, including the binding read and a repeated path. It creates small Parquet files with native Iceblood and checks single executions over S3 and mixed local/S3 listings, repeated paths, sorted rows, totals, zero HEAD requests and failure on a malformed later file.

```sh
python3 -B "$adapter/remote_smoke.py" "$IB_WORK/pkg/objstore/lib/libibscan.so"
python3 -B "$adapter/listing_smoke.py" "$IB_NATIVE" "$IB_WORK/iceblood-scandal"
```

The correctness check compares CLI output byte for byte and inspects trace counters. With `SCANDAL_TRACE=1`, the check matches `project=` and `filter=` records against the requested expression trees. For example, C27 must request `project=bytes col 3:URL` once per scan and deliver one expression result per exported row, counted by `expression_rows`. Small Parquet fixtures check nullable Booleans and strings, multibyte text, long values, nested calls, shared inputs, aggregate arguments and equality in both the projection and the filter. The filter check also counts rows crossing into Iceblood.

C0 and C6 use `read_scandal` and require scan statistics for every file. C6 checks that the minimum and maximum of `EventDate` match native Iceblood and arrive as one totals result covering the C0 row count, with no exported batches.

The C integration test uses three distinct search phrases from a full scan. It projects the zero-based file row with `ibsc_place` between two physical columns and checks sparse reads against the original user IDs. Repeated `ibsc_member` calls on the phrase column form an exact IN list. An empty `ibsc_only` selection returns no rows.

For C23 the check requires one execution over the full input and an ascending Top-N request for ten rows. ScanDAL evaluates the literal substring predicate. Iceblood uses source position to break ties on event time. It supplies the full projection up front. Late materialization depends on ScanDAL, so payload columns may be read for more than the ten winners. The original unordered C17 runs separately from the ordered benchmark. Any ten distinct groups qualify, and native Iceblood recounts all phrases for the selected users across the input to verify each group's full count.

## ClickBench

The [C0 and C2 experiment](listing-experiment.md) measures suffix reads and multi-file listings on simulated S3.

Use Python 3.11 or newer. Set `HITS` to the full partitioned dataset. Alongside the Parquet files, provide `vortex-file-compressed/hits_0.vortex` through `hits_99.vortex` with the same rows. For simulated S3, create a fresh mirror on the same filesystem using hard links. Regular copies also work. The simulator rejects symlinks out of the bucket.

```sh
mirror="$HITS/iceblood-mirror"
mkdir -p "$mirror/bench"
cp -al "$HITS/parquet" "$HITS/vortex-file-compressed" "$mirror/bench/"
python3 -B "$adapter/check_clickbench.py" "$IB_WORK/iceblood-scandal" --data "$HITS" --mirror "$mirror"
```

The validator compares ordered CSV records with native answers in `benchmarks/iceblood.json`. It checks all 43 queries on Parquet and compressed Vortex, locally and on simulated S3. Each process must emit exactly one `scandal scan start objects=100` line with `SCANDAL_TRACE=1`. Use `--storage local` or `--storage s3` and `--arm parquet` or `--arm vortex` to run subsets independently. Add `--queries C23 C24` to retry selected queries.

Run timings separately with tracing disabled.

```sh
results=/tmp/iceblood-clickbench
python3 -B "$adapter/clickbench.py" "$IB_NATIVE" "$IB_WORK/iceblood-scandal" "$results" \
    --data "$HITS" --mirror "$mirror" --workers 8 --storage both
python3 -B "$adapter/clickbench.py" archive "$results" benchmarks/iceblood.json --date 2027-01-01 --revision 6be342816 --build-revision 0c53186b0
python3 -B "$adapter/clickbench.py" report benchmarks/iceblood.json > docs/reference/benchmarks/iceblood.md
```

The published run used Iceblood 0.4.2 with eight workers on eight cores on 2027-01-01. Supply the measurement date and both revisions for a new run. The archive keeps configuration and answer hashes, timings, scan counts and request counters. It omits local paths and reduces error messages to failure categories. Use `report "$results"` to inspect a run directly.

The driver starts the shared loopback simulator, sets `AWS_ENDPOINT_URL` and test credentials for native Iceblood, and sets `SCANDAL_S3_ENDPOINT` for the adapter. The shim supports this unsigned loopback service only. Each request incurs 30 ms latency and each transfer is limited to 100 MiB/s. The simulator records GETs, HEADs and requested bytes before sending data. This includes full ranges for requests that native Iceblood cancels early.

Each of C0 through C42 runs three times per reader and storage system in fresh processes. The driver rotates native Parquet, ScanDAL Parquet and ScanDAL Vortex, using explicit lists of 100 files with the shared `read_parquet` spelling. It uses the benchmark SQL ordering and translates `OCTET_LENGTH` to `STRLEN`. Both speedups use native Parquet as the baseline. Iceblood has no native Vortex reader, so the Vortex comparison changes both reader and format. The report gives median query wall time and process CPU time, including process startup in CPU. Ordered CSV data must match across all nine samples per query and storage system for inclusion in geometric means. Header or formatting differences appear separately. C24 can return different phrases tied on event time. Its output omits the timestamp, so unresolved differences remain excluded.

Use `--storage local` to skip the simulator or `--storage s3` to run it alone. Select individual samples with `--queries C0 C6 --arms parquet vortex`. The driver saves CSV output, stderr and JSON per run, continues after failures and exits with a failure list. Repeat the command to retry missing or failed runs. Add `--force` to replace selected successes. Use a fresh results directory when changing data, binaries, shared libraries, CPU affinity or worker count. The driver fingerprints executables and libraries but does not hash dataset contents.
