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

SQL at eight workers. Median ms / decimal MB.

| Query | DataFusion | DuckDB |
|---|---:|---:|
| VC23 | 184.8/349.0 → 192.7/317.8 | 106.7/329.0 → 114.0/326.8 |
| VC24 | 89.7/75.4 → 92.0/74.8 | 54.4/74.9 → 57.2/78.9 |
| VC22 | 407.4/2308.6 → 428.6/2310.7 | 369.0/2275.0 → 413.1/2275.0 |
| VC27 | 487.8/1830.1 → 466.4/1830.1 | 391.1/1830.0 → 401.3/1830.0 |
| PC23 | 619.0/399.4 → 583.8/350.2 | 249.8/358.5 → 241.9/311.7 |
| PC24 | 129.2/132.6 → 126.0/110.1 | 104.3/132.5 → 93.4/118.5 |
| PC22 | 1847.4/3149.4 → 1730.6/3149.3 | 1804.4/3149.1 → 1812.3/3148.7 |
| PC27 | 1226.0/2082.0 → 1258.7/2090.1 | 1243.0/2081.9 → 1248.3/2081.9 |
| VT9 | | 112.1/71.0 → 111.2/71.0 |

Replays by delay. Both arms used 257c8198f for the tips.

| Replay | One worker | Eight workers |
|---|---:|---:|
| P-top 0 ms | 168.2/46.1 → 171.8/46.1 | 40.1/62.3 → 39.8/59.0 |
| P-top 1 ms | 365.0/88.6 → 196.5/50.8 | 52.7/62.3 → 53.5/50.8 |
| P-top 30 ms | 1738.4/92.1 → 459.2/50.8 | 367.4/50.8 → 295.8/50.7 |
| V-T18 0 ms | 77.2/14.9 → 68.0/14.9 | 13.9/14.9 → 17.9/14.9 |
| V-T18 1 ms | 81.4/14.9 → 76.4/14.9 | 21.0/14.9 → 19.2/14.9 |
| V-T18 30 ms | 169.6/14.9 → 164.2/14.9 | 78.8/14.9 → 76.4/14.9 |

DuckDB V-T9 was flat. DuckDB V-C22 and V-C23 took 12% and 7% longer.
DataFusion V-C23 used fewer bytes than first but still took 193 vs
151 ms. V-T18 at eight without delay has neither filter nor heap.
It went from 96 to 61 handoffs and 2,563 to 9,915 minor faults.

P-top ×8 at 30 ms ranged from 272 to 314 ms. Some variation remains.
In two diagnostic runs the last of 17 tips came after 45 vs 107 reads
had started. Those scans read 51 vs 87 MB. At one worker the first
bound took four serial trips in both runs, with six reads started.
