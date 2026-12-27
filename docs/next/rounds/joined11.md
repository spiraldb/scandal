# Joined 11

Part 1 is **325ecfb03**. Merged joined10 at e4c96b3bd and async at
b2d6f99a9. Kept measured read prices in the exact test ordering and the
C23 rule that proofs compete before a cold key is requested.

Part 1 passed cursor suites, four generators ×2,000, core/list,
DataFusion and the DuckDB workspace. Run DuckDB serially. Its three
slow tests count process-wide reads and open files and interfered in
parallel. Eight workers, median decimal MB on Vortex C23 / C24 were
350 / 76 DataFusion and 330 / 76 DuckDB.

In joined10 the 193 and 910 ms results are from 5ab8a297f. Both did
128 reads of 50.8 MB. Worker time asleep for reads went from 1.26 to
6.83 s. That host slept on blocking readers whose pool grew by sampled
throughput. I saw it ramp from one to 64 sleepers in fresh runs, but
could not reproduce the slow mode. The merged replay delays async GETs.
Fresh runs with identical read counts reached 32 or 64 concurrent
sleepers. Separately, the replay could claim tip i+1 and publish it
before i. 257c8198f serializes counting and publishing in the harness.

## Part 2 at 14c412625

For unordered candidates, Cursor walks the ready stretches with the
best possible leading key first. Stable order for ties, unknowns stay
put, and a common intersection leaves the order alone. Use catalog
zones, then zones in consecutive landed descriptions. Never wait for
a better choice or buy a map to sort. A Slot crossing a boundary keeps
its stretches together. Only the walk and the distance to the head
change. The window, coverage, physical row IDs and bank still apply.
Only a real test removes rows. The host resolves equal keys.

Without catalog evidence the bound cannot spare a file description.
Let measured read demand bring those within the host's read limit,
even with one worker. On P-top one worker had serialized two footer
trips for each of 19 files. Tying this lead to the stretch window
cost 726 vs 513 ms at 30 ms. Keep joined10's cap until the first
bound. Lifting it at eight workers raised 1 ms reads from 61 to 94 MB.

For a stable unary test, try the chunk's required dictionary before
its codes. Price the extra wait by observed exclusions. Unconditional
splitting took V-C22 from 2,500 to 5,416 reads for under 1 MB saved.
The small file now needs three one-byte inputs instead of four.
