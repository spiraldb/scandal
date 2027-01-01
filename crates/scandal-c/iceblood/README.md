# Iceblood host prototype

This adapter targets a clean Iceblood 0.4.2 source tree and local Parquet files on Linux. The host supplies one synchronous reader per file and shares the session and memory budget across workers. It constructs ScanDAL C requests with Vortex expressions, including a live text cutoff. The Rust code in `scandal-iceblood` owns the protobufs and consumes wide scalar results. Iceblood retains the final sort, group merge and any residual checks.

For physical integer projections the adapter borrows decoded 8-, 16- and 32-bit pages until the last host slice. It widens signed and unsigned values directly into Iceblood’s 64-bit destination and slices validity separately. The public vector exporter supplies these integers as signed 64-bit values.

For text without nulls, the adapter retains Vortex views and offsets until Iceblood requests a copy. It writes each flat slice or the whole dictionary directly into Iceblood’s destination. Text with nulls uses packed bytes and a validity bitmap. The public vector exporter always supplies packed text.

The adapter matches expressions from the parent down. A host operation can consume a projected child, as in `ABS(STRLEN(s))`. A query that selects both `s` and `STRLEN(s)` needs the original text alongside its byte length. The host keeps operations whose semantics differ. For example, Iceblood returns `iσß` for `LOWER('İΣß')`, while full Unicode lowercase adds a combining dot after the first letter.

The matcher projects integer and Boolean results over flat columns. It handles comparisons, Boolean logic, null tests, literal `IN` lists, integer casts, and integer or Boolean `CASE` and `COALESCE`. Addition, subtraction and multiplication require operands whose ranges the adapter can bound to avoid overflow. Text operations include byte length and searches with a literal needle (`STRPOS`, contains, prefix and suffix). The matcher accepts simple `LIKE` patterns with optional leading and trailing percent signs. Character length, nested fields and computed text results stay in Iceblood.

Iceblood accepts per-file totals for ungrouped row counts, column counts and signed integer sums when ScanDAL enforces every filter exactly. For `SELECT SUM("SearchEngineID") FROM hits WHERE "SearchPhrase" <> ''`, ScanDAL filters the phrases without exporting them. Each file contributes its qualifying row count and a non-NULL count for each measure. A sum with no non-NULL inputs remains NULL. Computed inputs such as `SUM(STRLEN(s))` can also supply totals. Shared scans, joins, residual checks, per-row validation, scan limits, row selections and deletes rule out this path.

For direct integer and text grouping keys, Iceblood’s weighted sink accepts partial groups when it can merge them without checking individual rows. ScanDAL groups the complete projected tuple and appends its row count as a weight. For `SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase`, Iceblood adds the weights for each pair across batches and files. Every fetched column must supply a grouping key. A sum over a separate measure, a shared scan, a residual filter or a distinct aggregate rules out weighted tuple delivery.

ScanDAL applies `WHERE k <> 0` before grouping by integer `k`. Iceblood uses the weights for `COUNT(*)`, `COUNT(k)` and `SUM(k)`. Without the filter, the NULL group contributes to `COUNT(*)` alone. The trace reports qualifying rows in `weighted_rows` and partial keys in `rows`.

For a single text key, Iceblood can also use partial key counts when it needs only the keys. In a direct `COUNT(DISTINCT s)` with no grouping keys or remaining pipeline steps, Iceblood ignores the weights and merges keys across batches and files. NULL contributes nothing and the empty string counts once. Adding `WHERE s <> ''` excludes both before ScanDAL emits keys.

When the sink confirms that dropping identical input rows preserves the result, Iceblood can request partial DISTINCT over the complete tuple of projected values. For `SELECT RegionID, COUNT(DISTINCT UserID) FROM hits GROUP BY RegionID`, ScanDAL emits pairs of region and user IDs without weights. A pair can recur across batches or files. Iceblood finishes the grouping and counts each non-NULL user once per region, retaining regions with only NULL users. With `SCANDAL_TRACE=1`, `distinct_rows` reports the number of partial tuples emitted by each completed file scan.

Shared sinks, position requests, scan ordering, limits and row subsets rule out partial DISTINCT. Adding `COUNT(*)` also requires preserving multiplicity. When no aggregate delivery applies, ScanDAL emits ordinary rows.

Iceblood can combine counts proved by Parquet metadata with totals from scanned files. With `SCANDAL_TRACE=1`, each accepted scan reports qualifying rows in `total_rows`, including zero, with `batches=0` and `rows=0`. Files answered entirely by Iceblood from metadata produce no ScanDAL trace.

## Build and verify

Set `IB_SOURCE` to the unmodified source directory, `IB_NATIVE` to its release binary, `IB_WORK` to a fresh absolute path and `HITS` to the directory containing `parquet/hits_0.parquet` through `parquet/hits_99.parquet`. Install the compatible Blood compiler on PATH. From the ScanDAL workspace root run the following commands with the configured Rust toolchain.

```sh
cargo +ohm build --release --locked -p scandal-iceblood
adapter=crates/scandal-c/iceblood
"$adapter/prepare.sh" "$IB_SOURCE" "$IB_WORK" target/release/libscandal_iceblood.so
(cd "$IB_WORK" && blood pkg fetch && blood build iceblood.main --release --symbols -o iceblood-scandal)
export LD_LIBRARY_PATH="$IB_WORK/pkg/objstore/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
python3 -B "$adapter/check.py" "$IB_NATIVE" "$IB_WORK/iceblood-scandal" "$HITS" --workers 8 --full
python3 -B "$adapter/measure.py" "$IB_NATIVE" "$IB_WORK/iceblood-scandal" "$HITS" results.csv --workers 8
```

The correctness check compares CLI output byte for byte and inspects trace counters. With `SCANDAL_TRACE=1`, the check matches `project=` and `filter=` records against the requested expression trees. For example, C27 must request `project=bytes col 3:URL` once per scan and deliver one expression result per exported row, counted by `expression_rows`. Small Parquet fixtures check nullable Booleans and strings, multibyte text, long values, nested calls, shared inputs, aggregate arguments and equality in both the projection and the filter. The filter check also counts rows crossing into Iceblood.

Iceblood can finish C0 and C6 from metadata. Both commands use the same SQL translation for byte length. The timing command disables tracing, alternates which engine runs first, records engine time and process CPU time, and checks output digests. A first pair differing by more than 10% gets two further pairs. Use the median per engine per query. The compiler flag samples process names at each end of a run and can miss short builds.

The C integration test uses three distinct search phrases from a full scan. It projects the zero-based file row with `ibsc_place` between two physical columns and checks sparse reads against the original user IDs. Repeated `ibsc_member` calls on the phrase column form an exact IN list. An empty `ibsc_only` selection returns no rows.

For C23 the check counts each file once and includes both passes in the work totals. The second pass must fetch exactly ten winning rows across all files. The original unordered C17 runs separately from the ordered benchmark. Any ten distinct groups qualify, and native Iceblood recounts all phrases for the selected users across the input to verify each group's full count.
