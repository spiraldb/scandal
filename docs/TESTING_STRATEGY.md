# Make mistakes harder to express and cheaper to find

A design proposal for the [architecture goal](ARCHITECTURE_GOAL.md). The [generated execution suite](SCAN_TESTING.md) already has a scalar oracle, schedule replay, reduction and negative controls. Extend that harness. Keep the tests that distinguish real file encodings, host lifetimes and races.

## Start with a deletion test

For each bug, identify who had enough information to prevent it. Move the invariant to that boundary. List the decisions a format or host no longer makes, delete the old branches, and test the invariant once. A useful review question is “Can I still implement the original bug using only the public API?”

| Failure | Design direction | Smallest remaining test |
| --- | --- | --- |
| A host wraps reusable metadata in an execution-bound node | Keep binding on the execution. Let only core publish validated metadata. Give snapshot insertion a reusable descriptor type if a runtime check still appears at several call sites. | Compile-fail example for the invalid operation once the types differ. Exercise one real PREPARE, replacement and EXECUTE through DuckDB. |
| A cached page from another file has the same column and page number | Hand the decoder a cache already scoped to its snapshot and physical field. Core supplies the budget. | Alternate two files with identical layouts and different sentinel values. Reuse a split, change the revision, then repeat in another scheduler with recycled IDs. |
| Probe reads list elements before all offset stages finish | A single core operation drives discovery until ready. Let the decoder consume the resolved inputs. Remove independent retry loops from operators. | Generate a chain of zero, one or several prerequisites. Run the same case as scan, probe and merge wherever legal. Reject a repeated unmet dependency after delivery. |
| A mask attaches to compacted rows | Preserve the coordinate domain through the operation or require an explicit mapping back to it. Give a positional caller only the preserving operation. | Select noncontiguous rows across a split with deletes. Check source addresses as well as values, including equal values at distinct addresses. |
| Retention fetches an optional index or a filter forces an unused dictionary | Represent retention separately from demand. Let formats describe conditional byte ranges. Core alone chooses whether to speculate. | Use a driver that fails if a forbidden range is requested. Permit passive coverage by an already required transfer. |

Avoid a new trait for each row of the table. Prefer a private constructor, narrower input or single existing method. A compile-fail test earns its place when an invalid call would otherwise compile after a plausible refactor.

## First extension to the generator

Generate a tiny dependency graph alongside a real logical table. Start with an offset range, two data pages and a conditional dictionary. Assign disjoint sentinel bytes to each physical input. The oracle knows which page uses the dictionary from fixture construction. It must never call the reader's discovery or pricing functions.

1. Run the existing plain reference. Run the staged case with optional work disabled, then enabled. Compare values, multiplicities, nulls, addresses and errors under the existing ordering rules.
2. Vary one fact per neighbor. Make one page plain, move a cut by one row, warm just the offsets, switch retention, delay the dictionary, or substitute an equal-length object with a different revision. Include empty projections and filters that eliminate the whole group.
3. Record logical demand separately from submitted and delivered byte intervals. Count interval unions per object revision, duplicate bytes, dependent rounds and peak retained credit. A coalesced gap costs bytes even though it creates no logical dependency.
4. Check progress when the host has no outstanding I/O, compute, permitted wait or pending wake. Fail a rediscovery that requests an already satisfied prerequisite with no state change. Bound repeated states in the test driver, without a production retry limit.
5. Shrink failures by removing unrelated fields, dependency edges and schedule events. Save the smallest reproducible case in the existing regression corpus. Keep a format fixture only if the defect relies on bytes the generator cannot represent.

Add a negative control for each new assertion. For example, deliberately omit a required dictionary, eagerly request an unreachable one, reuse a page under a different revision, or replay a ready dependency forever. Check that each fault produces the expected failure category. Remove redundant examples once a control proves the shared suite catches the original bug.

## Keep physical work and speed visible

- **Per change** run deterministic work checks on small fixtures. For example, with speculation disabled a plain sparse page requires zero dictionary bytes when the ranges cannot coalesce. A terminal filter that rejects the group requires zero projected payload demand. Assert exact wave counts only when the fixture fixes scheduling and coalescing.
- **For changes to admission or buffering** compare paired runs on the same machine and dataset. Alternate baseline and candidate order. Record cold sessions separately from warm iterations, along with the physical counters above. Investigate a faster run that reads more. A simulated delay tests scheduling, while a real device or object store tests throughput.
- **For concurrency changes** put the smallest ownership transition under Loom. Use the existing host harness for cancellation between delivery and acknowledgement, out-of-order completion, failed reads and worker handoff. Verify that all credit returns after the last alias drops.
- **For a new format** require a small set of differential files covering its actual encoding and coordinate boundaries. Compare with a native decoder and feed its declarations into the shared checks. Keep SQL integration cases for host translation, snapshot and threading behavior.

Prioritize the staged dependency generator and the forbidden-read control first. They target failures that can return the right rows on every existing correctness check while wasting a round trip or hanging under a different schedule.
