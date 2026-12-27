# Pruning

The cursor estimates the ns to finish a stretch by exact tests, including
deletes. It orders independent tests by rejection per cost. Fallible tests
wait for the full earlier prefix, whose price includes what it unlocks.
Each offer competes with this exact continuation. A miss leaves its test
with rejection (e − rejecting share) / (1 − decided share), clipped to
[0,1]. Only the changed test moves unless a guard constrains the order.
Shared input slots pay once. The estimate samples the first installed
page and assumes subsequent direct inputs are similar. It does not walk
the pages or lock the scope. Correlated tests learn on the rows they see.

Transfer, exposed wait and measured CPU have the same units. Each stream
spreads one wait across its remaining visits. A map spreads its own cost
over visits still covered, in traversal order. Overlap buys the first
page even on a hit. Joining an outstanding read costs no second transfer
but can waste a chance to run a ready test. Offset indexes locate rows
and use the same link price on bytes they can avoid.

## Review checks

* At 30 ms and 1 GB/s over 100 visits, A and B cost 1.3 and 10.3 ms per
  visit. The 16 KB map costs 0.30016 ms. F is 6.45 ms, serial 5.45666 and
  overlap 5.46511. The review's 20 ms saving also used a whole wait for B.
* The shared-column case is 10.1 → 5.151 ms. An accepted map still leaves
  the column unpaid. The independent case is 310 → 308 without a tie-break.
* At gain 10 and cost 3, 1% hits lead to 31 retries in 1,000 trials.
  Four such results reverse 500 wins. The estimate starts at ½ and weights
  samples by the share of original rows reaching them. Losing runs replace
  prior observations when their net loss exceeds one expected hit.
* Advice can save the required continuation. Declines earn up to one credit
  per stretch from net potential saving divided by cost, including behind
  the first test. After k failed retries the next needs 2k+1 credits.
  The first profitable retry after losses restarts learning. Consecutive
  wins must accumulate or a threshold above ¾ can never be crossed.
* A real 16 KiB footer in 30.016 ms preserves a positive wait. The merged
  link no longer splits one byte of codes. The moving-bound fixture keeps
  its two independent arrivals beyond the gap the link now combines.
* A pending retry reserves one turn across files. Another 127 attempts
  leave the same history in place without allocating or swapping it.
  Cold starts remain independent.

## Merged comparison

DataFusion on cfdf6253d and 666cb1340 (includes harden at 9252eae4a).
The projection split is unchanged. Ohm release, local and simulated 30 ms
at 100 MiB/s, one and eight workers. Open through collection, including
footers. Count local reads or remote GETs. SQL and raw results live in
`/mnt/nvme/sn/bench/prune/paired`.

SF1 for TPC-H and the original 32 keys, 10M hits for ClickBench.
Ties use SearchPhrase on C21/C22 and WatchID on C23. Eight SF10 lineitem
files provide about 30M rows. The sorted list matches 123 rows on order
key, the unsorted list 516 on part key. First matches 17 rows in file zero
and none elsewhere, with keys inside every file's range.

## Losses traced

* One worker could not overlap inputs despite spare reader capacity.
  On the 32-key semi-join that cost a 295,076-byte key block. Removing
  the CPU cap recovered the bytes. Letting the inputs of already planned
  turns travel together before the first landing recovered the trip.
* A read in flight can hide the current wait. Only queued bytes left
  after one trip can hide the dependent wait. That wave covers at most
  the visits of its prerequisite. Otherwise several file opens can make
  a page index appear free and add a trip for its data.
* Serial admission of seven later file opens cost 210 ms on one worker.
  File descriptions now use measured reader demand. Their CPU counts
  with their reads. The slower of transfer and CPU bounds the refill.
* The eight-worker cold directory still has a dependency after schema
  discovery. The old host opened all objects at bind, even for a prefix.
  With sizes cached and 30 ms GETs, Sorted and First took 161 → 160
  and 123 → 120 ms on Vortex, 173 → 174 and 116 → 115 on Parquet.
* Unsorted Vortex at eight workers still split 202 MB into 386 GETs
  against 284 in five pairs. CPU was 658 → 681 ms. Local was slower
  at 76 → 85 ms. A separate control merging only joined15 and harden
  gave 398 → 363 GETs and local 84 → 86 ms against this branch.
  Local directory reads moved to the blocking pool in harden.
