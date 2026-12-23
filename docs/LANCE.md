# Lance decoding without a Tokio runtime

Scandal supports rectangular Lance v2 data files, both directly and through a table snapshot. A host can run the reader with a synchronous driver. The reader never creates a runtime, enters a runtime, or spawns decoder tasks. Lance and the fixture writers still have transitive Tokio dependencies. The file tests leave the writer's runtime before opening any data.

The futures here are resumable state machines. A poll can stage requests and return `Pending` until the host supplies bytes or a compute result. Lance 14.0.3 uses `tokio::task::yield_now` inside its request batcher. Outside a runtime that function wakes the caller's waker directly. It needs no Tokio executor.

## Who drives each step?

1. The [column adapter](../crates/scandal-lance-file/src/lib.rs) loads metadata only for projected fields. [Scandal](../crates/scandal/src/io/context/decode/mod.rs) divides the selected rows into windows using its batch estimate, worker count, available read slots, byte headroom and remaining decode lookahead. A window can always advance by one required batch.
2. For structural pages the adapter builds Lance's field schedulers and calls `initialize(Some(ranges), …)`. This preserves page selection, including nested coordinate mapping. For legacy pages the [v2.0 adapter](../crates/scandal-lance-file/src/legacy.rs) verifies the physical encodings before calling `DecodeBatchScheduler`.
3. Lance describes the required buffer ranges through [`EncodingsIo`](../crates/scandal-lance-file/src/io.rs). Scandal stages and coalesces the requests. The host performs physical reads. An indirect read can depend on previously decoded offsets or repetition levels.
4. Scandal drives the page futures and passes the resulting batch decode tasks to `IoContext::compute`. The scan host can execute these tasks or hand them to its compute pool. Standalone leaf calls execute compute inline. The adapter finishes the current window before admitting the next one.

Lance's borrowed scheduling job cannot survive a suspension in a `Send` future. The adapter rebuilds the field schedulers for each window, which can revisit page metadata or reread a compressed page that crosses a window boundary. The v2.0 constructor builds schedulers for all pages of a projected column, so validation covers even its unselected pages. Structural validation can use the selected leaf ranges.

The bound is on selected rows and estimated decoder output. A window can touch many pages, and a single row can depend on a large dictionary. Lance can initialize several pages together and do CPU work inside a page future. The leaf still collects all requested output batches. A cancelled operation may already have issued reads or handed compute to the host.

## Runtime-dependent encodings in Lance 14.0.3

| Path | Reader behavior | Required upstream change |
| --- | --- | --- |
| v2.0 primitive and ordinary struct columns | Use the root decoder from the first scheduler message. Validate nested physical streams, including validity buffers. | No change needed for supported encodings. |
| v2.0 indirect list, variable-width binary, dictionary and packed-struct schedulers | Reject unsupported projected encodings before scheduling. These schedulers start Tokio tasks internally. | Return owned, caller-polled futures for the dependent work in `array_encoding/logical/list.rs` and `array_encoding/physical/{binary,dictionary,packed_struct}.rs`. |
| v2.1+ structural pages | Use the range-aware field schedulers and drain batches directly. | No change needed for ordinary structural pages. |
| v2.3 sparse indexed dictionaries | Reject affected page loads before entering the index loader. | In `encodings/logical/primitive/sparse/dictionary.rs`, expose index and item decompression as caller-driven work and make the cache lookup and read future lazy. |

## Smaller adapter and finer admission upstream

The pinned `lance-encoding` convenience API combines initialization, scheduling and batch execution. Setting `inline_scheduling = Some(true)` only controls scheduling. The blocking iterator builds a runtime internally.

Two small public API additions in Lance's `decoder.rs` would remove most of the adapter orchestration.

- Expose a range-aware scheduler constructor equivalent to the private `try_new_with_ranges`. Public `try_new` initializes all structural pages. Preserve the ability to reject runtime-dependent encodings before initialization.
- Expose a `Send` cursor over the initialized scheduler that can advance one scheduling step and return owned page dependencies and `NextDecodeTask` values. The current borrowed scheduling jobs cannot be held across a suspension in a `Send` future. A cursor would allow Scandal to pause inside a window and reuse scheduler state across admissions. Keep the existing synchronous `DecodeArrayTask::decode` operation available to the host.

For finer control of optional FullZip index reads, expose index ranges separately from cache admission. Enabling Lance's full repetition-index cache can fetch the entire index even when a whole-page read needs no index. Scandal can still retain required initialization state through the scheduler's decoder cache.
