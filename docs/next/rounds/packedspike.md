# D92.1 — Packed against Unopened, parent a8a6a774

Prediction recorded in a9919c2a. I expected a serial wait on the wide projection
and possibly different sparse reads without the coarse price. Neither happened.
The literal swap fails at construction on indexed Parquet and the toy.

## Paired controls

All ten reader sites changed (including nested Parquet, Lance and the copied toy).
P = parent with probes c4ad7088, U = literal 6c1a649d, D = derived 0c93a3d0.
Ohm 1.100.0-18 release, defaults off, 16 units, no LTO. One ordered worker,
32 MiB / 128 credits, immediate taken reads, zero clocks, default link.
Counts below apply to P and D and every completed U. Ordered row hashes agree
on files, Arrow oracle on mixed, exact toy value. Gap = sum/max Frontier::next
turns between consecutive Bank submissions within each scan. Ir = Callgrind
millions inside packed_replay, excluding hashes and fixture creation.

| Case | Rows | Reads | Bytes | Opens | Submits | Turns | Gap | Ir P/U/D |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| hits 1% |1005457|1800|879092239|1800|1800|9072|9060/9|6598.83/6598.94/6599.33|
| hits 105 |1000000|9|118012498|945|9|54|47/6|2730.61/2728.88/2730.68|
| Q6 SF1 |114160|707|48167015|1176|692|2758|2751/20|7128.59/7116.70/8176.96|
| hits_phrase |69354|20|1964804|18|20|145|138/9|72.59/72.47/72.34|
| hits_phrase paged |952934|91|30483079|969|88|482|475/7|1285.33/error/1285.24|
| mixed 100 seeds |35983|962|5973140|5078|895|4810|3398/8|521.15/error/521.37|
| DuckDB long |1|7|1585152|3|6|28|20/11|37.59/37.60/37.61|
| long, single block |1|5|1060864|3|5|25|17/11|37.47/37.52/37.48|
| DICT_FSST |1|3|536576|4|3|23|11/11|4.82/4.82/4.82|
| toy 1/37 |1|6|1282750|5|6|30|19/9|44.89/error/44.76|
| a_chunk_that_describes_itself |0|3|160000|20|3|7|3/2|13.83/13.83/13.80|

hits 1% uses all 100 partitions, WatchID to RegionID. Wide uses hits_0,
both prebound. Phrase uses hits_0 and hits_paged cold. All 235 lattice tests pass.
T12 file unavailable. fixtures.py recreates 40000 rows, 18000 bytes at id 23457.
Two overflow blocks plus validity reproduce T12’s 1.59 MB on both engines.
Present long P/D both opened 2 leaves, 6 submissions, 20 steps, gap 15/3, 23.28/23.25 M Ir.
Toy selective_reads fails on both (1184254 stream bytes, no index). Lance unbuilt.
Chunk passes (Present, 1 GiB / 64, host steps 0,1,3, whole-test Ir, zero projected bytes).

Five alternating quiet.sh pairs per comparison, P → D medians in ms.
Present mixed common::run 128 → 147. Q6 process 950 → 1053. Over a billion
extra Q6 instructions land in thread-local row-set counters (RUN_WORK).
With row-set-work and core counts off, Q6 took 7045.25 → 7053.21 M Ir
and 931 → 911 ms, within noise. The rows and work counts stayed identical.

## What the label bought

with_refine required a coarse alternative and refinement() hid the index under
Unopened. D keeps the existing finer cell distinct from the mandatory parse.
The joined ledger already sees both shapes' inputs. For a covered exact column
with one chosen route the first inputs are certain. D binds them together in
division.rs and asks for needed codes with entries. Even U's release path
already groups these requests. Nine groups, zero cuts, no extra wide turn.

Present still uses a stronger fact. On the same mixed seeds the original
encodings_and_types passes both (229 mixed chunks). Isolated common::run
(16 MiB / 8, host steps, 35983 rows) changes from P to D as follows.

| Version | Reads | Bytes | Opens | Submits | Turns | Gap | Ir M |
|---|---:|---:|---:|---:|---:|---:|---:|
| P |729|6015213|5089|640|2335|1761/13|402.74|
| D |1507|6028887|5083|1299|4447|3865/14|464.86|

explore.rs prices coarse_bytes and batches Packed as a leaf. Unopened waits
for structure during descent, fragmenting reads. Packed::expand
accepts only Concat/Dict/Leaf. An exact count and a fixed input cannot prove
that result shape. DuckDB overflow.rs returns another Unopened. If retaining
Present, declare “this parse yields pages” once, ideally by its result type.
After Present retires, the joined engine can merge the names without a new declaration.
