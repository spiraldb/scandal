# Joined 11

Part 1 is **325ecfb03**. Merged joined10 at e4c96b3bd and async at
b2d6f99a9. Kept measured read prices in the exact test ordering and the
C23 rule that proofs compete before a cold key is requested.

Part 1 passed cursor suites, four generators ×2,000, core/list,
DataFusion and the DuckDB workspace. DuckDB passed serially. Three
slow tests interfered through process-wide counters in parallel. Eight workers, median decimal MB on Vortex C23 / C24 were
350 / 76 DataFusion and 330 / 76 DuckDB.

In joined10 the 193 and 910 ms results are from 5ab8a297f. Both did
128 reads of 50.8 MB. Worker time asleep for reads went from 1.26 to
6.83 s. That host slept on blocking readers whose pool grew by sampled
throughput across queries. Fresh processes reached either 32 or 64
simultaneous sleepers at the same read count. I could not reproduce
the 910 ms mode. The merged host delays async GETs. Separately,
two replay partitions could publish tip i+1 before i. 257c8198f serializes counting and publishing in the harness.

## Part 2 at 14c412625

For unordered Top-N, Cursor visits each ready Stretch with the
best possible leading key first. Ties keep their order. Unknowns stay
put and a common intersection leaves the order alone. Use catalog
zones, then zones in consecutive landed descriptions. Never wait for
a better choice or buy a map to sort. A Slot crossing a boundary keeps
its stretches together. Only the walk and the distance to the head
change. The window, coverage, physical row IDs and bank still apply.
Only a real test removes rows. The host resolves equal keys.

Without catalog evidence the bound cannot spare a file description.
Let measured read demand bring those within the host's read limit,
even with one worker. On P-top one worker had serialized two footer
trips for each of 19 files. Overlap alone cut 1,704 to 852 ms at
30 ms. Keep joined10's cap before the first bound. Replace missing
turns and risk one more read. Lifting it at eight workers raised 1 ms
reads from 61 to 94 MB.

For a stable unary test, try the chunk's required dictionary before
its codes. Price the extra wait by observed exclusions. Unconditional
splitting took V-C22 from 2,500 to 5,416 reads for under 1 MB saved.
The small file now needs three one-byte inputs instead of four.
Letting just one worker try saved 71 reads on DuckDB V-C23 but no
time and cost 6% on DataFusion V-C24. Left that change out.

## Part 1 → part 2

Ohm release. Three rotations under quiet.sh. All 17 SQL hashes matched
the first engine, including tie breaks. P-top matched its unbounded
top ten keys too. Raw CPU, reads and samples in
`/mnt/nvme/sn/bench/j11/paired{f,d,1,8}`.


DuckDB V-T9 was flat. DuckDB V-C22 and V-C23 took 12% and 7% longer.
DataFusion V-C23 used fewer bytes than first but still took 193 vs
151 ms. V-T18 at eight without delay has neither filter nor heap.
It went from 96 to 61 handoffs and 2,563 to 9,915 minor faults.

P-top ×8 at 30 ms ranged from 272 to 314 ms. Some variation remains.
In two diagnostic runs the last of 17 tips came after 45 vs 107 reads
had started. Those scans read 51 vs 87 MB. At one worker the first
bound took four serial trips in both runs, with six reads started.
