# Arrow IPC diary

All five tests passed, including 500 random comparisons. The format names only selected payloads. The engine can still fetch an unselected column when coalescing. The two-column experiment below measured 128 extra bytes.

First pass. I expected the host token from D34 and a separate struct constructor for deletes from DESIGN. This checkout has take_reads/complete and one five-argument structure. I followed the public signatures. No other reader consulted. Path needs a FieldOrdinal from scandal even for a single output. The footer lacks row counts. I chose dense row numbers and one wave of message headers to get them. Step::More restarts the parser, so I must retain the ordering convention and revisit the footer.

Implementation pass. Each scalar consumes one field node but a variable number of buffers, including zero-length slots and unused all-valid bitmaps. I keep slots separately from the dense list of needs. Nested validity is another leaf. Dictionary IDs are local to the file, with one held cell per final dictionary. A valid key can point at null, so key counts alone are insufficient evidence. The first build stopped on custom-labels sharing. Retried without the two trust variables per RULES.

Verification setup. The trust-variable retry still hit custom-labels. The named registry-cache flag does not accept '=no'. Used cargo +ohm -Zohm-defaults=no. Two interrupted dependency builds, no reader diagnostics yet. I wrote a byte intersection check because a correct result and even zero overlapping bytes would miss reading the wrong columns. It uses a zero latency estimate to separate declared needs from gap bridging. The oracle reads whole files, evaluates predicates directly on Arrow values, then filters and compares columns in output order.

While building. Disabling defaults with the shared build directory requests an exclusive lock. I stopped my queued process before it took that lock and used the same worktree target with sharing disabled. I changed the initial Zone::default + from_zones approach to ZoneColumns so missing bounds stay absent, and shared one execution context over metadata conversion. That cost a mask dependency for a maximum that does not exist. No row failure motivated this change. Public signatures suffice for lowering. No Parquet, DuckDB, Lance or Vortex reader consulted.

First results. The compiler caught a missing ctx initializer and a build in progress used the manifest from before adding vortex-mask. Once built, the first four tests passed, including all 500 seeds. No panics or wrong rows. The nested byte check saw six reads per encoding. I will check an ordinary nonzero latency link separately because a format cannot control coalescing.

## What compiled and was wrong

My first two-column experiment set LOCAL_DISK but left the clock frozen at zero. It passed the strict check and gave false reassurance. Repeating with a synthetic clock advancing 100,000 ns per call failed the assertion on bytes_bridged, 128 versus 0. Two requested 8,192-byte buffers at offsets 576 and 8,896 arrived as one 16,512-byte read starting at 576. The gap is the whole unused boolean column. Total bytes went from 16,922 to 17,050. Both scans returned the selected columns. No reader change can forbid this using the public span interface. The permanent test checks exact reads with zero latency and checks the difference against the bridge counter with the synthetic clock. The strict physical requirement remains unmet on links that bridge gaps. This is deliberate policy in DESIGN §3, not a decoder panic. I did not change core or disguise offsets with separate object IDs.

Time lost, estimated active effort only. About a minute reconciling host and structure signatures, roughly two minutes sorting out the build retries, and another minute isolating the clock effect and adding the second comparison. Most delay was dependency compilation and a freeze. I have no CPU breakdown for those and draw no timing conclusion.

## Evidence and repetition

The format stays synchronous. It never sees a predicate. The scan owns pruning, selection and assembly of nullable parents. A single all-null field under IS NOT NULL produced no output and opened zero leaves. For dictionary keys I withheld the zone when null entries could make the logical count unknown. I did not offer dictionary values as additional evidence.

The following constraints live in prose or convention. I saw no wrong output from violating them.

- The node that shares a dictionary must hold the same cell allocation that each key column requests. I declare it at file scope, clone it into the column and erase it into needs. A second identical recipe would compile and could load twice (plan.rs 73–91, 247).
- The order in Column::needs must agree with Column::array. An empty IPC buffer consumes a descriptor but no input. After flattening I count back to the dictionary input. Inputs::bytes and value panic on the wrong kind or type (plan.rs 48–61). Two bytes slots swapped would still type check.
- The leaf states its type and rows separately from its codec. My codec wraps an ArrayRef in another Arc and recovers it by downcast. One codec allocation per leaf makes a singleton run, which I check. For each Piece the mask is relative to the slice, so I slice before filtering (plan.rs 176–202).
- A value retaining an input must keep the supplied Arc and exclude that input from its weight. I copy raw uncompressed buffers into Arrow and charge opened arrays by nbytes. I approximate plan weight by serialized metadata size. This misses allocation overhead, especially for wide schemas.

## Size and scope

Physical lines including imports and blanks in crates/scandal-next-arrow, excluding manifests.

| File and lines | Purpose | Lines |
|---|---|---:|
| src/lib.rs 1–99 | File cell, message framing, dictionary scope and dense batch concat | 99 |
| src/layout.rs 1–113 | Flattened node, buffer and view cursors, scalar and dictionary descriptions | 113 |
| src/layout.rs 114–161 | Struct validity, children, dictionary references and zones | 48 |
| src/codec.rs 1–64 | Needs, leaf and shared dictionary construction | 64 |
| src/codec.rs 65–96 | Arrow buffer assembly and key expansion | 32 |
| src/codec.rs 97–111 | Codec open and selection | 15 |
| src/codec.rs 112–129 | Buffer decompression | 18 |
| **Reader** | | **389** |
| tests/read.rs | Host, generators, oracle and read checks | 285 |

Dense row addresses cost all message headers and eager field plan construction, even for LIMIT. Payloads remain demand driven. Each nonempty record batch is one group. Empty groups contribute no rows. Only little-endian files and buffers fitting u32 spans are supported. Dictionary values must be scalar. The tests cover shared string dictionaries with null keys and null values, not deltas, ordered dictionaries, all primitive widths, corrupt files or large splits. No release benchmark, full workspace run, old engine generated_cases, or independent reviewer. No core edits.

## Verification

Ran the crate tests offline with four jobs after sourcing ohm-env.sh, unsetting the shared build directory and both trust variables, setting CARGO_TARGET_DIR to this worktree's target and invoking `cargo +ohm -Zohm-defaults=no test -p scandal-next-arrow -- --nocapture`.

Seeds 0 through 499 use 1–4 batches of 1–128 rows each, random validity including the extremes, random projection order and width including empty, and a choice of no filter, integer comparison, boolean equality, null checks, nested comparison and string equality. The oracle uses arrow-ipc FileReader, Arrow filtering and direct comparisons in order. String layouts and dictionary encodings are normalized for logical equality. There are 167 plain, 167 LZ4 and 166 ZSTD files.

For one nested child over 1,000 rows the test intersects each physical read with every message body. It allows only the parent's validity and the child's validity and data, including no dictionary body. The counts include metadata. The simulated clock is fixed at zero here.

| Encoding | Reads | Bytes read | File bytes |
|---|---:|---:|---:|
| Plain | 6 | 5,655 | 68,162 |
| LZ4 | 6 | 3,809 | 45,506 |
| ZSTD | 6 | 3,091 | 33,794 |

## Ranked API changes

1. Let a host forbid gap bridging while retaining adjacent coalescing. This would prevent the measured 128-byte extra read without making a format schedule I/O. A link estimate does not express a hard byte restriction.
2. Have declaring a need return a typed input handle. Reading by that handle would prevent treating the dictionary as bytes or counting a zero-length slot when finding it. Today the type disappears at erase and is independently restated at value.
3. Supply a leaf constructor for a synchronous function returning an array. Let core implement the downcast, slice and filter for it. This prevents applying a piece mask to the entire leaf and eliminates a private singleton-run assumption.
4. Offer a null-count-only evidence constructor taking the node's own rows and type. It would prevent inventing an exactness mask for an absent maximum or repeating the wrong row end. The format would still decide whether key counts describe logical nulls.
5. Re-export FieldOrdinal or accept ordinal paths directly. This would have avoided adding a direct dependency on the older crate just to name projected fields in a host test.
