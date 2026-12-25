# Peak memory investigation

Restored 300,000-byte page padding and removed the table-size floor on group rows.
Ran seeds 0 through 19,999 on the simulator then threads, before and after the changes.

## Accounting paths

* Admission subtracts reserved slot weights, outstanding grants and finished ordered arrays. A normal grant fits before it is shared, even when the minimum need raises the worker share. A claim keeps its position in the ordered task map. Only the earliest position can ignore the cut budget for its first batch. This does not size the footer needed to reach that batch.
* A batch may hold compact decoded columns while waiting. Those arrays are outside the slot peak. Finished ordered arrays enter admission through state.finished. The peak measures logical input and opened-value weights. RSS, host buffers and decoded arrays have different lifetimes.
* The toy opens by copying values out of pages and dictionaries. Its declared weight equals the input page length, padding included. It does not wrap a buffer handle in a small value as in review-keys finding 7. Aliased buffers in other formats are outside this experiment.

## Before fixes

* The widened oracle reproduced seed 440 on the unmodified engine. Peak 4,967,707, memory 1, largest group 1,104,797. Zero device reads. The three footer weights were 3,074,891, 4,079,138 and 4,966,927.
* Temporary footer_alone test used one unopened file, one worker, memory 1, ordered ID projection with LIMIT 1, no lending, padding, evidence, deletes, dictionaries or filters. Each group had one row with only ID non-null, whole columns. Each footer entry is an 8-byte row end plus six 80-byte column descriptions. The fixed header and absent file evidence and deletes take 72 bytes. At 2,150 groups the peak was 1,049,360 and passed. At 2,151 it failed the old 1,049,553 allowance at 1,049,848. Just two reads, the 1,049,760-byte footer and 88-byte ID page. The footer alone violates the old bound.
* peak_includes_unparsed_cells failed with 100 expected 200. Both speculative reads had completed in sequence without a parse. As in review-corefix finding 5, the first slot's reservation survived but its contribution to the peak disappeared.

Seed 440 has one worker, all spans lent, and no dictionaries. Temporary tracing of slot settlement, discharge and peak updates showed 4,966,927 bytes for the parsed third file plan plus 780 for field 1 of group 0 in that file. Pending was zero and reserved was 5,068,767 (including another 101,060 bytes of leaves reserved but not opened). Each opened weight came from Step::Ready. No overlapping first-task exemptions or concurrent grants were involved.

The trace also showed the footer charge being removed before group 1. The temporary outer Arc returned by Slot::typed was gone while the visit retained the inner `Arc<Plan>`. The three-group test refined_plan_counts_while_exploring_its_children failed at 800 instead of 900 bytes. A 100-byte refinement was still needed for the last child while reading the 800-byte middle child.

## Changes

The breach is an oracle error. The extra 1 MiB cannot bound a required footer. The writer now measures file-wide bytes outside the groups, including external group-zone tables and file deletes, excluding the footer for already opened files. The assertion replaces the fixed cushion with the maximum of those sizes over files, keeping the existing two group terms for inputs and opened weights. The derivation is at the assertion. No worker multiplier or seed exceptions.

Both independent accounting errors made the measured peak too low. Replaced the opened counter with a live counter. A registered span enters it once on request and leaves on input release, irrespective of urgency, arrival or reuse. Settlement exchanges the inputs for the declared value weight in the same tally. The counter does not change pending, required or reservations. A refined Visit and its remainders now keep the source slot while using the plan. This gives trim a reference it can see without inspecting the types of cell values. No grant or head rule changed.

## Verification

Both debug baseline hosts reported 19,997 of 20,000. Seeds 440 and 10519 failed the memory assertion. Seed 4576 hit the harness watchdog, with the detached case also logging peak 6,703,291 on the simulator and 7,146,556 on threads against memory 4,096 and largest group 1,004,017.

The eight focused library tests passed (slots, refined plan, compressed pages, one byte of memory, shared values and unopened files). After the changes both debug hosts passed 19,999 cases, with only the watchdog on 4576. Kept the watchdog unchanged.

Optimized Ohm tests used LTO off and 16 codegen units. The isolated rerun of 4576 passed on both hosts. Its 4 KiB budget still has a cost. The simulator recorded 6,071,324,792 repeated bytes and 12,215 metadata reparses. Keeping the plan charged leaves less room for reuse. In the full debug simulator run the number of successful cases with reparsing went from 6,396 to 6,495, with two more cases passing. No change to caching policy.
