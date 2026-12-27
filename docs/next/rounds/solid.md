# Cursor ownership from 325ecfb03

The review in archrev.md is from e4c96b3bd. This base includes C23 and the shared host reader queue. Each of the seven probes failed before its change.

1. An unused hold cannot redirect a read. Scope binds object, revision and range before flattening. The same key reaches the join queue, even across local aliases. Gone are reverse pointer routing and the separate parsed-value cache. Cells, bytes and selected pages use slots. Whole arrays survive retries and list edges. Selection stays page-local.
2. Empty chunks keep their physical indices but never count on either side of an intersection. A scan partition replaces free stretch construction and external row credits. Planning splits ordinary work, rank splits prefixes. Replaying 0..4 cannot settle 4..8. Missing credit still reports Lost.
3. The queue and flights hold weak references. Rank revokes waits by page, proof or directory, including within one file. Earlier users keep shared demand. Removed file-wide cutoffs on individual wants, counted prefetch and fake landings. An unwanted failure no longer fails the scan.
4. A worker owns its registration through drop. Disarm and hand on a consumed wake before reuse. Removed leave and the host closure pool. The sleeping-seat test caught immediate reuse during startup. FIFO now lends unused seats first. Hosts still latch rings.
5. Load returns scan::Read. Only the origin gets completion or retry on drop. Removed land(span, result). A copied address has no completion right. Bind errors surface on step.
6. The first waiter queues the maker under the slot lock. Removed start callbacks, public value writes, the copied input vector and single-user gate slots. Only waiter-free slots parse synchronously. The device drains its work vectors.
7. more_reads invites up to N attempts. A sample cannot consume a wake. Only a pull returning None permits sleep on the latched reader wake. Deleted the watermark and decrement. Both hosts retain ReaderQueue for finite submissions.

## Merge with joined11

In lattice/device, reconcile mod.rs at seat checkout, front gates and rank, file.rs at planning and input handoff, decide.rs at page registration and prefix settlement, and evidence.rs at fetch and slot reads. In lattice/cursor/planning.rs keep the shared intersection iterator and slot getter. Memory still charges at planning. Feed, prices and stretch order are unchanged.

## Cost

Five alternating pairs per query, eight DataFusion workers on the cursor, Ohm release with LTO off and 16 codegen units on both sides. All answer hashes matched. Medians from one quiet session, 325ecfb03 to 39e953a99.

| Query | CPU ms | Change | Reads | Bytes |
| --- | --- | --- | --- | --- |
| V-T6 | 115.46 → 106.90 | −7.41% | 90 → 91 | 34,602,781 → 34,602,777 |
| P-T1 | 655.25 → 591.77 | −9.69% | 166 → 155 | 52,337,111 → 52,333,519 |
| V-C20 | 2520.22 → 2527.38 | +0.28% | 1504 → 1509 | 1,829,225,117 → 1,829,225,089 |

No regression over 3%. The first two deltas varied substantially across builds. Treat them as noise. The comparison includes recipe slot locking, list edge retention and prefix subscriptions. Seat checkout and bind state are outside the batch loop.

## Verification

Ohm passed the library (348), cursor integrations including addresses (72), cursor unit suite (48, all four generators at 2,000 each), core and list (24), cursor formats and tables with Vortex join-counts (189), DataFusion (45), serial DuckDB workspace (383), and all 36 Loom models with the three CI log checks. Counts overlap. The sleeping-seat test passed 100 repeats. The separate generated_execution check passed 2,000 cases with Ohm defaults disabled for custom-labels.

Existing ignores stayed in place (1 library, 9 integration, 8 format/table, 3 DuckDB). These include cross-group extrema, element pruning and stopping, ordered empty projections, external indexes, fixed lists, opt-in fixtures and the mixed 20k run.
