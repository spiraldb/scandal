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
