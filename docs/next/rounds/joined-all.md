# Integrating the planner, readers and gate

The base is ngates/sn-join at 6d24941b. Both local counts builds use
Ohm 1.100.0-18 with defaults disabled, LTO off and 16 codegen units.
The default build refused to share custom-labels. The lattice example
runs join-counts with eight workers on the hits Parquet directory and
SF30 lineitem Parquet. Each binary checks its own output against the
present engine. The comparison uses the joined side of each run.

The 14 base checks passed. The two Parquet filesets and seven queries
are the eight-worker subset of the 56 large local pairs in join3.
The first merge keeps both bound aggregate groups and the flag demands
in the scan-wide bindings. Concat checks cardinality even for a single
run. Hashing uses the base's bounds and cardinality with full equality.

The list merge passed the planner and list libraries. Enabling audit
also ran sparse_files_preserve_delete_coordinates_across_refinement.
Its out-of-group case failed because slicing a position set into flags
clips the bad position. Flags now checks the original set against the
declared count at open. The original audit assertion passes.

## Nested files

All six formerly failing Parquet tests pass. The real file's UNNEST
could wait forever on a finished slot. The release of a covered
projection had already decoded the struct validity while a sibling
description was pending. UNNEST now observes decode and narrowing
results when they are declared, before any one-shot notification.
The original failing case was listsreview_file::unnest_path.

IPC dictionary depth also passed. The dictionary decoder now supplies
the checked entries directly from headers and payloads through the
ordinary typed requests and Step. This removes a forwarding cell.
The reader suites keep their original depth, value and work assertions.

## Remote reads

Core, 549 planner tests and the Arrow, Lance and Parquet seam, nested
and list review targets passed. The same walk drives bounded offers and
selected placement, including validity under chunks. Wide packed
descriptions keep their shared wave. A winning proof precedes a cut.

## Step credit and borrowed prices

The finished credit report selected e53a0365. A running lease already
drew a grant. Test running plus waiting estimates against capacity and
waiting estimates against what remains. A shallow pack keeps the input
charges and pays only for its additional bytes. Record the actual peak
at a draw, including excess settled when the step ends. The shallow pack
test caught the initial reservation being reported as the peak.

The planner borrows one published view for the turn. Trailer widths,
page selections, dictionary work and empty results join the same fold
on close. Required, evidence and ahead spans retain their class through
admission, using that turn's bank sample.

## Head at issue

On the gate integration, seed 2002289 at 32 workers failed 6 times in
30. With the gate held, ticket 3 for revision 1, bytes 2..3, had head
0..4 and requesting region 0..4. At device receipt the judge used
0..1. Two turns can run between receipts. Read now records the first
open region at the grant. The judge still checks each byte's users
and dependencies against that region, including when no further cut
exists. The same seed passed 30 times after the change. The issue
policy did not change for this fault.

Core, the regression, 563 planner tests, the three readers' seam and
nested checks and DataFusion passed. The DuckDB adapter built.

## Switch and the concept inventory

The last merge uses 3acaf181. I kept switch's rule. A failed required
input decides the slot immediately. For a byte error all the slot's
inputs and bytes must first be present. Drop releases the slot's inputs.
Reap before looking at bytes on entry, and on exit for drops inside the
gate. This removes gate's partial-span error, search behind a pending
edge, special wake and special unsubscribe. The reference uses one
input check for failure propagation and execution. All six original
failure seeds pass. DataFusion shares the process bank. DuckDB shares
the query bank, whose submitter holds a weak reference to the pool.

[The inventory](lattice.md) counts 14 shared, 15 physical, 6 decision
and output, 11 execution, 8 lattice and 1 element domain. On the same
planner count there are 56 with [Walk](list-repair.md). It holds the
cursor while an element predicate waits. It uses the existing element
coordinates, Placed tree and slots. Validity is one demand per path,
and the nested readers declare the same list, struct and dictionary
plans. There is one slot owner for a shared value and its dependencies.

Within execution, a byte range carries required, evidence or ahead
priority to issue. An ahead price is attached to the offer. A ranked
recheck uses the same advice generation. A turn reads one published
price book and closes into the existing rates, including trailer widths.
The bank lends a grant per step and the original charges follow values.
The host bank groups scans on one core budget. The issue head is a
snapshot of an existing region for checking admission. These refine
priority, cost, credit and ownership without another planner or cache.

Core and the planner library passed. All 30 repeats on the final
merge passed, as did 3,000 parallel cases each starting at 712500000
(2 workers), 712560000 (8) and 712800000 (32). Generated execution
ran 6,250 variants from 2,000 seeds with none skipped.

The first fresh scan sweep exposed unclaimed bytes at 463719014.
After the cut at row 3, the child at 3..4 retained a required input
from 2..3. Its failure made the child runnable, but the ordered queue
already held an output behind the head. Treating the child as ordinary
exploration left revision 1 bytes 2..4 pinned at idle. When failures
are visible and no worker owns a turn, the first fresh child with an
inherited dependency outside its scope can finish that work before
waiting for output credit. Byte admission remains restricted to the
head for debt. The seed now runs on both implementations.

The repaired scan passed 100,000 fresh seeds starting at 463719008,
all three parallel sweeps again and the 30 single-seed repetitions.
The reference passed the same 100,000 seeds. The lattice interpreter
passed 20,000 mixed cases each with and without PAGES.

## Physical work against 6d24941b

[Counts by query](joined-all.csv) include every query in the eight-worker
Parquet slice. HP denotes hits, LP denotes lineitem, one is the 1% filter
and half is the 50% filter. The joined columns give the final run
on d3a943df. The first columns retain the initial run on 0116c121,
before the fix to deferred dictionary projections in the present engine.
All 14 row counts matched the base on both runs. The harness also checked
the answers against the present engine.

| Data | Revision | Reads | Bytes | Codec calls | Recipes |
| --- | --- | ---: | ---: | ---: | ---: |
| HP | Base | 7,714 | 16,871,398,199 | 101,268 | 269,745 |
| HP | First | 7,716 | 16,867,097,981 | 101,269 | 270,182 |
| HP | Joined | 7,695 | 16,857,223,380 | 101,266 | 270,143 |
| LP | Base | 8,303 | 6,217,975,010 | 32,991 | 314,787 |
| LP | First | 8,370 | 6,218,078,795 | 32,991 | 314,995 |
| LP | Joined | 8,470 | 6,218,211,771 | 32,999 | 315,236 |

The final run read 13,938,058 fewer bytes with 148 more reads, six
more codec calls and 847 more recipes than the base. Hits top saved
13,798,520 bytes. Lineitem sum used 188 more reads. Admission and
grouping depend on worker order. The initial comparison saved
4,196,433 bytes with 69 more reads, one more codec call and 645 more
recipes.

## Reader integration checks

Lance differential seed 17 returned UInt32 codes in some batches of
a timestamp projection. Once evidence settled the filter during descent,
the present engine could defer the codes after passing the dictionary.
Its resumed walk started below the dictionary. A deferred range now
keeps the enclosing dictionary plans around its codes. The original
timestamp comparison passed on replay.

The serial aggregate fixture assumed every name held a machine-word
index. The Lance table lists relative paths and Iceberg lists decimal
IDs. The fixture now resolves the name and revision in the supplied
snapshot. The renamed-column test with deletes passed. Iceberg case 3
also expected every object to be read when the manifest had already
excluded the files. The 300-case test now checks full name coverage
without the predicate and exact manifest pruning of files and their
deletes with it. Both paths passed.

The shared reader fixture also supplies the numbered in-memory files
in Config.objects. This lets the host route owner-engine reads by name.
With SCANDAL_NEXT_ENGINE=owner, Lance and Vortex differential seed 17
passed. The full format suites use each crate's usual configuration.

## Final verification

* Core with counts passed 143 tests. All seven Loom models passed
  with two preemptions, including the last-alias model. The log check
  covered credit, link and the five review models.
* Planner library passed 563 tests and lattice review passed six,
  plus the two explicit interpreter runs above. The self-describing
  chunk assertion passed.
* All 32 test binaries across the eight reader and list crates passed
  on the final tree. There were 165 passing tests including 20 Parquet
  differential cases. The doc-test targets contained no tests.
* DataFusion passed 26 tests. The DuckDB adapter built and its nine
  device tests passed.

Existing ignores left out of these results are two core measurements,
the planner's lookahead bound for empty projections, Arrow fixed lists
with implicit offsets, Parquet external indexes for output-only columns,
and five file-dependent or measurement checks in Parquet and Vortex.
No enabled test remains red. No timing comparisons were made.
