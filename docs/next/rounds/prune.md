# Pruning

The cursor prices unfinished work in ns. A step costs its unread transfer,
exposed wait and measured CPU, plus expected work after it. For independent
tests F orders by rejection per cost. A fallible test waits for the entire
earlier prefix. When it would rank earlier, its cost and rejection count
with the guards it needs. Each term uses the cheaper of an exact test and
inspection followed by fallback. Advice outside that set competes against
this discounted F. Deletes are ordinary tests. The offset index locates
rows and uses the same link price on the bytes it could avoid.

A map spreads its change in cost across remaining covered visits. Overlap
buys the first page even on a hit. A joined purchase pays no more transfer,
but waiting can waste time available for resident work. A miss changes e
to (e − rejecting share) / (1 − decided share), clipped to [0,1].
Independent tests keep their order except for the changed term. Shared
input slots pay once in execution order. This is an estimate with shared
inputs and correlation. The first installed page samples sizes, direct
inputs repeat, and shared domains count once. No scope lock or page walk
in the picker. First CPU samples come from the host clock.

For each condition, generation, column and kind, p starts at ½. A trial
weighs the share of original rows reaching it, as do exact rejections and
empty batches. Declines at fallback earn up to one credit from net possible
saving divided by cost. After k failed retries the next costs 2k+1 credits.
Only retries reserve a turn across files. A successful retry starts fresh.
A run of misses costing more than one expected hit replaces prior evidence
with the misses. Workers update separate histories by compare and swap.

## Checks against neon-prune2

1. Reproduced the UNNEST panic. Keep the advice guard. Its b > 1 removes
   a zero divisor before 12 / value runs. Fixed separately in 612743846.
2. With A at 10.1 ms and p=.8, a .101 ms proof saves 7.979 ms. B still
   costs .01 × 500 ms in either plan. The review's 50 ms codes cannot
   be part of a 10 ms A. Membership gets no extra credit for B.
3. One miss gives p=.25. A one-row residual of 65,536 moves empty from
   .5 to .500008. Rust matched all 16 simulation totals. Worst relative
   to best fixed was 1.08 with restarts, 1.05 without, 1.16 for fixed
   trials. The initial 1.02 claim was corrected in the script.
4. A 16 KB proof replacing 10 MB saves 9.984 ms on a hit at 1 GB/s.
   Only misses add a trip. One byte of codes cannot justify a cold split.
5. One 16 KiB footer in 30.016 ms gave 546 KB/s and zero fitted wait.
   That was the old fit. The merged link retains the host wait/transfer ratio
   until different read sizes supply more information.
6. The 1,000-key test records judging time. Each new table adds its own
   facts unless a bound changed. Stopping OR at BOTH would miss the NULL
   outcome of a later SQL NULL. Under NOT, YES or NULL can reject a whole zone.
7. Three tests on 10 MB and one on 1 MB buy at most 11 MB. At .5 rejection
   on the cheaper column F is 6 MB. The resident 1 µs test also ranks first.
8. A bought map has no infinite priority. Concurrent cold starts at p=.5
   are intentional. Single flight covers retries. Shared dictionary verdicts
   persist for the file.
9. A 100 KB dictionary plus 100 B codes at 1% coverage can save at most
   99 B by refinement. One page gives no internal spacing sample.
10. Pull reserves room for the required input before adjoining speculative
    predecessors. The two contiguous one-byte spans now issue one GET.

## Cost and scope

Compared with 5c8056102, price.rs goes from 241 to 215 lines and 26 to
24 if/match sites. The implementation grows overall. finish.rs adds 155
production lines (10 ifs and a while), learn.rs 127 (8 ifs), and the
reusable Remaining price 28. A smaller alternative would hold order fixed
after a miss. It misses the 600 → 555.5 reversal in the continuation test.

Raw checks in /mnt/nvme/sn/bench/prune/review. The isolated release test
replays 20,000 picks for 20 conditions on a 1,000-page layout with five
declined maps, without I/O or decoding. Three alternating quiet runs give
median wall times of 976 → 113 ms and CPU of 976 → 113 ms.

## Merged comparison

DataFusion on cfdf6253d and 60ce17f29 (includes harden at 9252eae4a).
The projection split is unchanged. Ohm release, local and simulated 30 ms
at 100 MiB/s, one and eight workers. Open through collection, including
footers. Count local reads or remote GETs. SQL and raw results live in
`/mnt/nvme/sn/bench/prune/paired`.

SF1 for TPC-H and the original 32 keys, 10M hits for ClickBench.
Ties use SearchPhrase on C21/C22 and WatchID on C23. Eight SF10 lineitem
files provide about 30M rows. The sorted list matches 123 rows on order
key, the unsorted list 516 on part key. First matches 17 rows in file zero
and none elsewhere, with keys inside every file's range.
