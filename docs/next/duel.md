# How a scan's work is divided

One question: **what is a piece of work, who makes it, when, and when may it change size?** Two designs are made apart,
attack each other, and are tried on a small experiment. Reviews, SQL and full benchmarks don't decide this; the cases below do.

"First engine" is `crates/scandal-next/src/scan.rs` with `explore.rs`. "New core" is `crates/scandal-next-core` with
`crates/scandal-next/src/lattice`. Code: branch `ngates/sn-joined5`. Neither is current Scandal (`crates/scandal`).

## What is known

New core: a scan is one region that is cut at plan ends and, later, when peers run dry (D83, D85, D91).
- Vortex TPC-H 6: 732 cuts, 733 partials, one worker with work; 12.6× and 14.2× slower. A repair on `ngates/sn-zonecut`
  brings it to 1.02× and 1.13×, but TPC-H 8, 2, 15 and 17 stay 1.7 to 5.4× in one host or both (`rounds/zonecut.md` there).
- DataFusion Vortex joins take 8% less CPU than the first engine and 13% more time: 4.0 cores busy against 4.9
  (`rounds/advice.md` on `ngates/sn-advice`).
- Parquet joins make twice the reads for the same bytes. Pieces of one chunk asked for by several regions is the suspect,
  not a finding (`ngates/sn-pqreads`).
- Cutting costs planning, crossing pages, groups per piece and partials; the price of it has been repaired many times
  (`rounds/{sizes,together,slice2,slice3,slicefix}.md` where present).

First engine: an explorer claims a stretch, makes fixed batches (about 128K rows, or bytes), workers take them.
- All goes through one lock, all bookkeeping of the scan behind it. It doesn't scale (`scale.md`, `core-owner.md`).
- A compressed page that crosses two batches is decoded twice or shared at a cost (BOARD.md B1); a batch knows nothing of
  where a column can be cut. Sizes are constants that no measurement chose.
- Evidence that arrives late, a limit or a bound that tightens finds batches already made. Wide scans hold much memory.
- Read the rest yourself: BOARD.md from B1 to D83, `rounds/units.md`, `rounds/stall.md`, `shape.md`.

Vortex V1 cuts at layout ends and at 100K rows. V2 cuts a fixed grid of 64K rows (128K with a filter) after pruning the
whole scan. Current Scandal steals and splits morsels.

## The experiment

Each case is one scan, replayed without SQL, through the real code of a host's side (workers sleep unless woken).

| Case | Why it's here |
|---|---|
| V-T6 scalar sum, zones answer part | one owner, partials |
| V-T8 lineitem with join bounds that arrive during the scan | idle cores |
| V-T2 small table | time to start all workers |
| V-C2 scalar over 100 files | 12,177 partials |
| V-T18 grouped by key | groups split over pieces |
| P-T12 five columns, two filters | reads twice |
| P-LIKE one dear column | decode dominates |
| P-hits full, 105 columns, ordered and not | memory, withheld output, crossing pages |
| V-hits full | columns whose chunks don't line up |
| P-top N and V-limit 10 | work made too early |
| P-T6 and V-T6 on a store of 30 ms | round trips |
| P-C2, P-C24, V-C24 over 100 files | 3 to 5 of 8 workers busy where hosts' own readers keep 6 to 9 busy |
| P-C23 over 100 files | 9.9 s against 1.75 s at equal CPU: one worker busy |
| V-C20, V-C21, V-C22, V-C27 over 100 files | 36 to 51% more wall at about equal CPU |
| one huge page, one huge row group, 1 row in 10⁴ | adversary; more come from the attacks |

Workers: 1, 8, 32, and 128 in the model. Reported for each: time over the ideal, where **ideal = the largest of necessary
CPU ÷ workers, the longest piece that can't be cut, and the device's time**; CPU over necessary CPU; time until all workers
have work; idle time by reason; reads, bytes; peak memory; partials; visits to shared state.

For the ClickBench cases the better of the two engines isn't enough as the bar: the host's own reader counts too.

1. **`duel`, the real thing.** All cases for both engines in under two minutes.
2. **The model.** The same cases recorded as data: for each finest legal piece its reads, open, decode and test times,
   selectivity, output size, what it shares with neighbours, when advice arrives. A policy is a few hundred lines against
   that data in virtual time. It is believed only once it gives the two engines' results of (1) in the right order, and
   within 20%. A case where it isn't is marked and doesn't count.

## The rules

1. Two proposals, neither author sees the other's. At most 150 lines. Each states: the answer to the question in five
   sentences; the types and who owns each; a walk through six of the cases; numbers predicted for every case; what it
   deletes; what would prove it wrong; every line of `owner.md` it touches.
2. Each author attacks the other's: concrete cases with numbers, not opinions. New cases join the experiment.
3. Both revise, or give up. What is left, three at most, and one control (fixed units done well) are built in the model.
4. The best one or two are built in the real core, as thin as it goes. The other author reviews the code.
5. Decided by the cases: no case over 1.10× of the better of the two engines, then the lowest sum of time over the ideal,
   then the fewest concepts. A tie goes to the simpler.
