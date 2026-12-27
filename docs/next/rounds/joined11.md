# Joined 11

Part 1 is **325ecfb03**. Merged joined10 at e4c96b3bd and async at
b2d6f99a9. Kept measured read prices in the exact test ordering and the
C23 rule that proofs compete before a cold key is requested.

Part 1 passed cursor suites, four generators ×2,000, core/list,
DataFusion and the DuckDB workspace. DuckDB passed serially. Three
slow tests interfered through process-wide counters in parallel.
Eight workers read 350 / 76 MB on Vortex C23 / C24 in DataFusion
and 330 / 76 MB in DuckDB.

In joined10 the 193 and 910 ms results are from 5ab8a297f. Both did
128 reads of 50.8 MB. Worker time asleep for reads went from 1.26 to
6.83 s. That host slept on blocking readers whose pool grew by sampled
throughput across queries. Fresh processes reached either 32 or 64
simultaneous sleepers at the same read count. I could not reproduce
the 910 ms mode. The merged host delays async GETs. Separately,
two replay partitions could publish tip i+1 before i. 257c8198f
serializes counting and publishing in the harness.

## Part 2 at 14c412625

For unordered Top-N, Cursor visits the ready Stretch with the best
possible leading key first. Ties keep their order. Unknowns stay put.
A common intersection leaves the order alone. Use catalog zones, then
group and page zones in consecutive files already described. Never wait
for a better choice or buy a map to sort. A Slot crossing a boundary
keeps its stretches together. Count the window in visit order. Never
hold back the head or its dependencies, even when memory runs out.
Coverage and row IDs stay physical.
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
In V-C23 object 0, part 1 read 831,524 bytes at 1,341,472. Part 2 and
first read only the 617,900-byte dictionary at 1,555,096.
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

DuckDB V-T9 was flat. DuckDB V-C22, V-C23 and V-C24 took 12%, 7%
and 5% longer. DataFusion V-C22 also took 5% longer.
DataFusion V-C23 used fewer bytes than first but still took 193 vs
151 ms. V-T18 at eight without delay has neither filter nor heap.
It went from 96 to 61 handoffs and 2,563 to 9,915 minor faults.

P-top ×8 at 30 ms ranged from 272 to 314 ms. Some variation remains.
In two diagnostic runs the last of 17 tips came after 45 vs 107 reads
had started. Those scans read 51 vs 87 MB. Getting the first bound
took three or four serial trips at eight workers (35–43 reads started)
and four trips at one (six reads started).

Passed 409 library and integration tests, the 45 cursor tests again,
four generators ×2,000, 20 core/list, 189 formats and tables including
Vortex join-counts, 46 DataFusion, 383 DuckDB workspace and 36 Loom
models with log checks. Existing ignores stayed in place. No opt-in
fixtures, mixed 20k or 2,000-file DuckDB sweep.
