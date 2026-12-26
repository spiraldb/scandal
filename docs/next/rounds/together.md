# Asking and sizing

## Predictions before measurement

For seven adjacent dictionary columns in one region with room for all inputs,
I predict one joined read for the covered pack, one for grouping, and one
for scalar sums. A rejecting dictionary should take one dictionary-only
read. A two-column exact comparison should read both columns together.
A list mapping decides the element pages. Two independent mappings should
share the first turn, then selected elements can share the next.

## Seven columns

A 128-row group has seven adjacent 64-byte dictionary pages each followed
by 960 bytes of packed codes. The core joins the actual device reads.
Before the change the direct pack already made one read. Both scalar sums
and grouping with a computed measure made seven reads in eight slot turns.
Letting every exact reduction use the covered projection walk gives all
three one read of 7168 bytes on turn one, then one turn without reads.
The dictionary-only control read 64 bytes.

| Case | Joined reads predicted | Observed before → after | Slot turns after |
|---|---:|---:|---:|
| Covered pack | 1 | 1 → 1 | 2 |
| Group and sums | 1 | 7 → 1 | 2 |
| Scalar sums | 1 | 7 → 1 | 2 |
| Dictionary rejects | 1 | 1 → 1 | 2 |
| Two-field comparison | 1 | 2 → 1 | 1 with reads |
| Two lists | 2 | 3 → 2 | 2 |

The comparison issues both columns in its first turn. Its test only counts turns with reads. Two lists issue
both offsets, then both element selections. A cold element proof stays
in element coordinates. Each joint evidence input can ask for More.
A sibling landing between Enter and Slots now keeps its wake. This race
stalled a concurrent DuckDB trial and failed a deterministic replay.

Two old pricing tests expected speculative code reads on a slow link.
D84 supersedes that expectation. The new assertions failed at 4,128 bytes
and now see 32. A mixed verdict releases the remaining 4,096 bytes.

## Files

One worker, SF1 lineitem, data reads after footer open. Seven adjacent
projected fields (quantity through shipdate) took 49 reads on indexed
Parquet in both engines. On Vortex the present engine took 139 reads
(39,801,776 B) and the lattice took 200 (39,801,532 B). The span trace
accounts for the difference with 61 four-byte gaps. Core engine/issue.rs
bridges positive gaps only when the holes outnumber free device slots
and the price and budget allow it. The column asks already travel together.
I left that policy alone.

The Q1 scan shape (shipdate <= day 10471, emit fields 4 through 9)
returned 5,916,591 rows in both engines. Present/lattice reads were
117/155 on Parquet (52,234,346/52,233,377 B) and 12/200 on Vortex
(39,802,284/39,801,532 B). Filter and projection can be distinct waves.
This scan omits the DuckDB SQL host and its aggregate pushdown.
The adapter in this checkout uses scan::Scan. I did not reproduce the original 936/146 run end to end.

## Sizing

Each cell gives **fixed / divide alone / final**. The three versions share
the asking and wake fixes. P is indexed Parquet (parquet-rs 60.2, Zstd,
offset and column indexes), V Vortex, D DuckDB. The suffix is workers.
Three alternating passes in one quiet.sh session on node 1, medians.
All returned 6,001,215 rows. This timing check compares counts only. A temporary join-study mode in the lattice
example drained the seven-field projection over the local files, with
128 slots and 1 GiB. All builds used Ohm 1.100.0-18, defaults disabled,
release, LTO off, 16 codegen units, join-counts and planner-work.

Regions are nonempty outputs on this full scan. Turns count Frontier::next.
Ir is millions of instructions under Lattice::next in a separate Callgrind
pass. Its scheduling changes divisions (P32 had 84/100/133 regions there).
CPU is process time. Peak is charged bank memory in decimal MB.

|Run|Regions|Turns|Ir M|Recipes|CPU ms|Wall ms|Peak MB|
|---|---:|---:|---:|---:|---:|---:|---:|
|P1|49/49/49|294/294/294|26.9/27.1/26.9|3479/3479/3479|277.4/281.6/276.1|248.0/250.8/246.2|19.6/19.6/19.6|
|P8|52/52/52|306/306/306|32.7/35.0/32.6|3503/3503/3503|443.9/411.1/444.2|52.6/50.1/53.6|103.9/122.7/117.0|
|P32|102/111/108|506/542/530|31.5/33.5/39.5|3903/3975/3951|627.9/613.9/626.4|45.4/44.7/46.5|267.3/227.2/235.8|
|V1|12/1/12|60/9/60|2.7/2.1/2.6|296/208/296|74.9/95.4/70.8|54.6/77.3/50.1|39.1/155.4/39.1|
|V8|26/22/25|153/151/169|3.4/3.5/3.5|408/376/400|107.2/111.0/104.3|21.1/19.3/20.0|105.9/106.8/88.5|
|V32|46/44/44|317/331/317|7.2/5.1/5.7|568/552/552|144.1/144.5/139.1|15.8/15.4/14.3|118.7/119.0/115.4|
|D1|49/49/49|554/554/554|26.0/26.0/25.9|2879/2879/2879|466.6/483.1/476.3|427.1/442.9/435.4|604.8/604.8/604.8|
|D8|49/49/49|487/489/486|33.7/32.1/29.8|2879/2879/2879|541.5/533.1/536.1|73.7/73.9/72.8|415.0/400.0/417.1|
|D32|49/49/49|483/474/495|34.3/37.8/37.7|2879/2879/2879|739.0/748.6/749.7|57.9/58.8/57.5|397.0/456.0/465.5|

The fixed target bought overlap on one-worker Vortex. One decode per
column across the whole file waited for the last pages and held four
times as much memory. The final rule releases a prefix at a shared end
when its outstanding transfer fills an exposed round trip. It applies
to unfiltered direct packs. A resident or cheap prefix stays together.
The filtered Vortex Q1 scan still held 156 MB. At 32 workers DuckDB
peak rose 17% in this sample with the same regions and recipes.
Parquet and DuckDB wall differences from fixed were under 5%.

Divide alone also broke two grouped kernel tests. The planner keeps a
key domain or measure chunk together if crossing peers can slice cheaply.
Parallel division prefers a common end, then fewer crossings, then distance.
The codec must permit the cut. Whole resident pages can share one decode.
The fixed 32 Ki starting target is gone. The minimum parallel grain and
explicit host batch cap remain. A four-page resident group now stays
whole and an explicit 32 Ki cap still delivers four batches.

## Checks

The planner library passed 534 tests including a_chunk_that_describes_itself.
One existing ordered admission test is ignored. lattice_review and ownreview
passed 6 and 2 tests. I also ran 2,000 paged cases of the ignored mixed
review (seeds 0–1,999). Core passed all 23 tests. generated_execution
passed generated_cases with SCANDAL_CASE_COUNT=2000.
Differential tests passed for Parquet (20), Vortex (16) and DuckDB (8).
The two file-specific exact_reads probes were ignored by default.
