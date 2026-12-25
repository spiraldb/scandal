# Dispatch: does it pay to separate noting reads from issuing them?

**Mostly no.** Holding reads back at dispatch changes nothing, and exploring further makes a tightening top k much worse. **Reserving memory at dispatch does pay: 2.1x on the case it was meant for.** Of the five, B and D are kept.

| | Effect, held-out seeds, correct link estimate | Verdict |
|---|---|---|
| A. Throttle at dispatch, explore 3x | Throttle alone: every median within 0.07, top k 1.27 / 0.98 / 1.09 to 1.29 / 0.98 / 1.08. With 3x exploring, top k on object 0.98 to 1.37 and on NVMe 1.27 to 1.56 | Drop. The disproof holds |
| B. Reserve at dispatch | Wide filter on object 582 to 274 ms, same bytes. Every other median within 0.03 | Keep |
| C. Late refinement, first half | hits_adv.p +28% bytes, the other two unchanged. Parquet-like: NVMe 3.4x the time and 3.3x the bytes, slow 1.9x and 2.4x, object 0.73x the time for 2.7x the bytes. Lance-like: no change | Drop as it is. It needs the other half |
| D. Likelihood given the rows left | Found by a point lookup on the slow link: 75.6 to 44.6 ms. Absent: 33.1 to 33.9 ms and 0.6 MB more. Else within 0.03 | Keep. It also removes code |
| E. Target for ready tasks | No cell moves by more than 0.03. The stock does not limit any cell | Drop |

## What was run

- `ngates/sn-dispatch` holds the study changes, B and D. Each variant is also alone on the study's commit, on `ngates/sn-dispatch-a` (throttle), `-a3` (explore 3x), `-a2` (both), `-b`, `-c`, `-d`, `-e`. None is pushed. (The table says A2 for `-a3` and A3 for `-a2`.)
- Tuning seeds 1 to 12 for choices, held-out seeds 1001 to 1024. The baseline ran on the held-out seeds twice, before and after the top-k check was added. The final form of each variant ran on them once.
- Two variants were changed after a look at the tuning seeds, before they saw the held-out ones. A with 3x exploring at first joined reads of up to 8 MB past its room, so a read now stops at the room. E at first let only one task per worker be ready until a batch had run, which cost 1.19 on small files on object. It now starts from the consumption prior.
- Debug build, simulator with a virtual clock.
- B and D together: 10,000 simulated and 10,000 threaded oracle cases pass (seeds 0 to 9999), the library tests pass except `a_chunk_that_describes_itself`, and on the tuning seeds the pair is what B and D are alone.

New in the study: `wide_filter_study`, `lookup_study`, `refined_study`, bytes and stocks in `STUDY_RAW`, and `STUDY_ADAPTIVE` for a short run without fixed windows.

**The top-k cells were not checked before.** The study now compares the final top 20 with the exact ones. All runs pass, and the baseline's numbers are the same with the check.

## Baseline after T11

Cells within 1.15 of the best fixed window, of 20, by median / worst seed:

| | T4 | T10 | Now |
|---|---|---|---|
| Correct estimate | 19 / 14 | 18 / 12 | 19 / 12 |
| Without a correct one | 16 / 10 | 16 / 8 | 16 / 13 |
| Changing link, correct estimate, of 25 | | 19 / 14 | 19 / 11 |
| Changing link, without, of 25 | | 16 / 7 | 19 / 11 |

"Without" was no estimate in T4 and T10 and is a preset for the kind of store now, so those rows are not the same test.

Correct estimate, cell by cell against T4: top k on NVMe 1.24 to 1.27, top k on slow 1.08 to 1.09, ordered limit on object 1.05 to 1.04, small files on object 1.01 to 1.01. **T11 caused no regression by median with a correct estimate.** Two things are worse:

- With a changing link and a correct estimate, 11 cells instead of 14 hold in the worst seed.
- **Top k on the slow link with the preset: 2.34, worst seed 5.53.** The preset says 1 GB/s and the link has 50 MB/s, so the first wave is 20 times too large, and bandwidth is only corrected once reads come back. Selective filter on slow is 1.37 for the same reason. T4 saw the same size of loss with bytes/s x10 (1.85). Nothing here fixes it.

The runs of T4 and T10 were not repeated on today's code, so differences of a few hundredths may come from the fixed windows.

## Held-out seeds, correct estimate

Median ratio to the baseline's best fixed window, worst seed in brackets, and `b` for bytes relative to the baseline if they differ by 0.5% or more.

| Cell | Baseline | A1 throttle | A2 explore 3x | A3 both | B | C | D | E |
|---|---|---|---|---|---|---|---|---|
| full scan, resident | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.02) | 
| full scan, nvme | 1.00 (1.01) | 1.00 (1.01) | 1.01 (1.02) | 1.01 (1.02) | 1.00 (1.01) | 1.00 (1.01) | 1.00 (1.01) | 1.00 (1.01) | 
| full scan, object | 1.01 (1.14) | 1.01 (1.22) | 1.00 (1.00) | 1.02 (1.49) | 1.01 (1.14) | 1.01 (1.14) | 1.01 (1.14) | 1.01 (1.14) | 
| full scan, slow | 1.00 (1.15) | 1.00 (1.13) | 1.00 (1.00) | 1.02 (1.12) | 1.00 (1.15) | 1.00 (1.15) | 1.00 (1.15) | 1.00 (1.15) | 
| selective filter, resident | 1.02 (1.10) | 1.02 (1.10) | 0.99 (1.10) | 0.99 (1.10) | 1.01 (1.10) | 1.02 (1.10) | 1.02 (1.10) | 1.02 (1.10) | 
| selective filter, nvme | 0.99 (1.03) | 1.00 (1.04) | 1.00 (1.03) | 0.99 (1.03) | 1.00 (1.03) | 0.99 (1.03) | 0.99 (1.03) | 0.99 (1.03) | 
| selective filter, object | 1.01 (1.11) | 1.04 (1.15) b1.02 | 1.00 (1.15) b1.30 | 1.02 (1.17) b1.30 | 1.01 (1.20) | 1.01 (1.11) | 1.01 (1.11) | 1.01 (1.11) | 
| selective filter, slow | 1.02 (1.18) | 1.04 (1.28) b1.01 | 1.20 (1.38) b1.18 | 1.01 (1.30) b0.99 | 1.01 (1.22) | 1.02 (1.18) | 1.02 (1.18) | 1.02 (1.18) | 
| ordered limit, resident | 0.99 (1.26) | 0.99 (1.26) | 0.99 (1.19) b1.01 | 0.99 (1.19) b1.01 | 1.01 (1.16) | 0.99 (1.26) | 0.99 (1.26) | 1.02 (1.15) b0.99 | 
| ordered limit, nvme | 1.10 (1.53) | 1.03 (1.21) b0.88 | 1.14 (1.31) b1.01 | 0.97 (1.03) b0.89 | 1.08 (1.19) | 1.10 (1.53) | 1.10 (1.53) | 1.10 (1.53) | 
| ordered limit, object | 1.04 (1.16) | 1.04 (1.16) | 1.08 (1.22) b1.14 | 1.09 (1.22) b1.14 | 1.04 (1.16) | 1.04 (1.16) | 1.04 (1.16) | 1.04 (1.16) | 
| ordered limit, slow | 1.00 (1.08) | 1.07 (1.30) b0.91 | 1.04 (1.19) b1.03 | 0.96 (1.24) b0.90 | 1.00 (1.08) | 1.00 (1.08) | 1.00 (1.08) | 1.00 (1.08) | 
| tightening top k, resident | 1.00 (1.00) | 1.00 (1.00) | 1.00 (1.06) b1.15 | 1.00 (1.05) b1.16 | 1.00 (1.00) | 1.00 (1.00) | 1.00 (1.00) | 1.00 (1.00) | 
| tightening top k, nvme | 1.27 (1.53) | 1.29 (1.62) | 2.46 (3.36) b1.88 | 1.56 (1.82) b1.20 | 1.27 (1.53) | 1.27 (1.53) | 1.27 (1.53) | 1.27 (1.53) | 
| tightening top k, object | 0.98 (1.11) | 0.98 (1.12) | 1.43 (1.71) b1.75 | 1.37 (1.59) b1.64 | 0.98 (1.11) | 0.98 (1.11) | 0.98 (1.11) | 0.98 (1.11) | 
| tightening top k, slow | 1.09 (1.29) | 1.08 (1.31) | 1.48 (2.29) b1.55 | 1.05 (1.46) b0.98 | 1.09 (1.29) | 1.09 (1.29) | 1.09 (1.29) | 1.09 (1.29) | 
| many small files, resident | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.03) | 
| many small files, nvme | 1.02 (1.03) | 1.01 (1.02) | 1.01 (1.01) | 1.00 (1.02) | 1.02 (1.03) | 1.02 (1.03) | 1.02 (1.03) | 1.02 (1.04) | 
| many small files, object | 1.01 (1.07) | 1.01 (1.09) | 1.01 (1.13) | 1.01 (1.13) | 1.01 (1.07) | 1.01 (1.07) | 1.01 (1.07) | 1.01 (1.07) | 
| many small files, slow | 1.05 (1.24) | 1.04 (1.47) | 1.00 (1.03) | 1.01 (1.68) | 1.05 (1.24) | 1.05 (1.24) | 1.05 (1.24) | 1.05 (1.24) | 
| wide filter, nvme | 1.00 (1.03) | 1.00 (1.03) | 1.00 (1.01) | 1.00 (1.02) | 1.01 (1.06) | 1.00 (1.03) | 1.00 (1.03) | 1.00 (1.03) | 
| wide filter, object | 1.07 (1.13) | 1.09 (1.29) b1.03 | 1.35 (5.50) b2.13 | 1.20 (1.33) b1.37 | 0.51 (0.56) | 1.07 (1.13) | 1.07 (1.13) | 1.07 (1.13) | 
| wide filter, slow | 1.00 (1.05) | 1.00 (1.05) | 1.00 (1.00) | 1.01 (1.07) | 1.00 (1.04) | 1.00 (1.05) | 1.00 (1.05) | 1.00 (1.05) | 
| parquet-like, nvme | 1.03 (1.07) | 1.02 (1.09) | 1.06 (1.11) b1.04 | 1.00 (1.04) b0.99 | 1.03 (1.07) | 3.46 (3.99) b3.25 | 1.03 (1.08) b1.02 | 1.03 (1.05) | 
| parquet-like, object | 1.18 (1.33) | 1.18 (1.33) | 1.07 (1.27) b0.88 | 1.07 (1.27) b0.88 | 1.18 (1.33) | 0.86 (0.94) b2.71 | 1.18 (1.33) | 1.18 (1.33) | 
| parquet-like, slow | 1.44 (1.81) | 1.45 (1.81) b1.02 | 1.29 (1.53) b1.06 | 1.21 (1.44) b0.95 | 1.41 (1.76) | 2.74 (3.38) b2.39 | 1.41 (1.75) b1.01 | 1.44 (1.81) | 
| lance-like, nvme | 1.00 (1.08) | 0.99 (1.09) | 1.00 (1.08) | 1.00 (1.07) | 0.99 (1.08) | 1.00 (1.08) | 1.00 (1.08) | 1.00 (1.08) | 
| lance-like, object | 1.25 (1.74) | 1.28 (1.96) | 1.65 (2.92) b1.36 | 1.47 (2.26) b1.21 | 1.25 (1.78) | 1.25 (1.74) | 1.25 (1.74) | 1.25 (1.74) | 
| lance-like, slow | 1.01 (1.03) | 1.07 (1.09) | 1.00 (1.00) | 1.07 (1.08) | 1.01 (1.03) | 1.01 (1.03) | 1.01 (1.03) | 1.01 (1.03) | 
| 20 cells within 1.15, median / worst seed | 19 / 12 | 19 / 10 | 16 / 11 | 18 / 10 | 19 / 11 | 19 / 12 | 19 / 12 | 19 / 13 |

Point lookups, where zones leave one page of 512. Median time and bytes. There is no fixed window to compare with.

| Cell | Baseline | A1 throttle | A2 explore 3x | A3 both | B | C | D | E |
|---|---|---|---|---|---|---|---|---|
| lookup found, nvme | 0.9 ms, 0.66 MB | 0.9 ms, 0.66 MB | 0.9 ms, 0.66 MB | 0.9 ms, 0.66 MB | 0.9 ms, 0.66 MB | 0.9 ms, 0.66 MB | 0.9 ms, 0.66 MB | 0.9 ms, 0.66 MB | 
| lookup found, object | 40.4 ms, 0.66 MB | 40.4 ms, 0.66 MB | 40.4 ms, 0.66 MB | 40.4 ms, 0.66 MB | 40.4 ms, 0.66 MB | 40.4 ms, 0.66 MB | 40.4 ms, 0.66 MB | 40.4 ms, 0.66 MB | 
| lookup found, slow | 75.6 ms, 0.66 MB | 75.6 ms, 0.66 MB | 75.6 ms, 0.66 MB | 75.6 ms, 0.66 MB | 75.6 ms, 0.66 MB | 75.6 ms, 0.66 MB | 44.6 ms, 0.66 MB | 75.6 ms, 0.66 MB | 
| lookup absent, nvme | 0.2 ms, 0.07 MB | 0.2 ms, 0.07 MB | 0.2 ms, 0.07 MB | 0.2 ms, 0.07 MB | 0.2 ms, 0.07 MB | 0.2 ms, 0.07 MB | 0.2 ms, 0.07 MB | 0.2 ms, 0.07 MB | 
| lookup absent, object | 31.9 ms, 0.66 MB | 31.9 ms, 0.66 MB | 31.9 ms, 0.66 MB | 31.9 ms, 0.66 MB | 31.9 ms, 0.66 MB | 31.9 ms, 0.66 MB | 31.9 ms, 0.66 MB | 31.9 ms, 0.66 MB | 
| lookup absent, slow | 33.1 ms, 0.07 MB | 33.1 ms, 0.07 MB | 33.1 ms, 0.07 MB | 33.1 ms, 0.07 MB | 33.1 ms, 0.07 MB | 33.1 ms, 0.07 MB | 33.9 ms, 0.66 MB | 33.1 ms, 0.07 MB | 

## Held-out seeds, preset

| Cell | Baseline | A1 throttle | A2 explore 3x | A3 both | B | C | D | E |
|---|---|---|---|---|---|---|---|---|
| full scan, resident | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.02) | 
| full scan, nvme | 1.00 (1.01) | 1.00 (1.01) | 1.01 (1.02) | 1.01 (1.02) | 1.00 (1.01) | 1.00 (1.01) | 1.00 (1.01) | 1.00 (1.01) | 
| full scan, object | 1.01 (1.14) | 1.01 (1.22) | 1.00 (1.00) | 1.02 (1.49) | 1.01 (1.14) | 1.01 (1.14) | 1.01 (1.14) | 1.01 (1.14) | 
| full scan, slow | 1.00 (1.05) | 1.00 (1.04) | 1.00 (1.00) | 1.00 (1.05) | 1.00 (1.05) | 1.00 (1.05) | 1.00 (1.05) | 1.00 (1.05) | 
| selective filter, resident | 1.02 (1.13) | 1.02 (1.13) | 1.00 (1.09) | 1.00 (1.09) | 1.02 (1.13) | 1.02 (1.13) | 1.02 (1.13) | 1.00 (1.09) | 
| selective filter, nvme | 0.99 (1.03) | 1.00 (1.04) | 1.00 (1.03) | 0.99 (1.03) | 1.00 (1.03) | 0.99 (1.03) | 0.99 (1.03) | 0.99 (1.03) | 
| selective filter, object | 1.01 (1.11) | 1.04 (1.15) b1.02 | 1.00 (1.15) b1.30 | 1.02 (1.17) b1.30 | 1.01 (1.20) | 1.01 (1.11) | 1.01 (1.11) | 1.01 (1.11) | 
| selective filter, slow | 1.37 (1.62) | 1.38 (1.60) | 1.88 (2.30) b1.41 | 1.80 (2.30) b1.36 | 1.37 (1.62) | 1.37 (1.62) | 1.37 (1.62) | 1.37 (1.62) | 
| ordered limit, resident | 1.00 (1.12) | 1.00 (1.12) | 1.01 (1.24) b1.01 | 1.01 (1.24) b1.01 | 1.01 (1.16) | 1.00 (1.12) | 1.00 (1.12) | 1.02 (1.15) b0.99 | 
| ordered limit, nvme | 1.10 (1.53) | 1.03 (1.21) b0.88 | 1.14 (1.31) b1.01 | 0.97 (1.03) b0.89 | 1.08 (1.19) | 1.10 (1.53) | 1.10 (1.53) | 1.10 (1.53) | 
| ordered limit, object | 1.04 (1.16) | 1.04 (1.16) | 1.08 (1.22) b1.14 | 1.09 (1.22) b1.14 | 1.04 (1.16) | 1.04 (1.16) | 1.04 (1.16) | 1.04 (1.16) | 
| ordered limit, slow | 1.15 (1.22) | 1.15 (1.22) | 1.30 (1.38) b1.14 | 1.30 (1.38) b1.14 | 1.15 (1.22) | 1.15 (1.22) | 1.15 (1.22) | 1.15 (1.22) | 
| tightening top k, resident | 1.00 (1.00) | 1.00 (1.00) | 1.01 (1.07) b1.15 | 1.01 (1.06) b1.16 | 1.00 (1.00) | 1.00 (1.00) | 1.00 (1.00) | 1.00 (1.00) | 
| tightening top k, nvme | 1.27 (1.53) | 1.29 (1.62) | 2.46 (3.36) b1.88 | 1.56 (1.82) b1.20 | 1.27 (1.53) | 1.27 (1.53) | 1.27 (1.53) | 1.27 (1.53) | 
| tightening top k, object | 0.98 (1.11) | 0.98 (1.12) | 1.43 (1.71) b1.75 | 1.37 (1.59) b1.64 | 0.98 (1.11) | 0.98 (1.11) | 0.98 (1.11) | 0.98 (1.11) | 
| tightening top k, slow | 2.34 (5.53) | 2.34 (5.53) | 3.90 (5.26) b1.38 | 4.09 (5.58) b1.49 | 2.34 (5.53) | 2.34 (5.53) | 2.34 (5.53) | 2.34 (5.53) | 
| many small files, resident | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.01) | 1.00 (1.01) | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.02) | 1.00 (1.03) | 
| many small files, nvme | 1.02 (1.03) | 1.01 (1.02) | 1.01 (1.01) | 1.00 (1.02) | 1.02 (1.03) | 1.02 (1.03) | 1.02 (1.03) | 1.02 (1.04) | 
| many small files, object | 1.01 (1.07) | 1.01 (1.09) | 1.01 (1.13) | 1.01 (1.13) | 1.01 (1.07) | 1.01 (1.07) | 1.01 (1.07) | 1.01 (1.07) | 
| many small files, slow | 1.00 (1.16) | 1.00 (1.29) | 1.00 (1.02) | 1.00 (1.40) | 1.00 (1.16) | 1.00 (1.16) | 1.00 (1.16) | 1.00 (1.16) | 
| 20 cells within 1.15, median / worst seed | 16 / 13 | 16 / 11 | 15 / 11 | 15 / 10 | 16 / 11 | 16 / 13 | 16 / 13 | 16 / 12 |


## A. Throttle at dispatch

- **It cannot deadlock.** The risk: a batch needs three reads that each fill the room, and nothing can be opened before all are here. What the first live task needs is always issued, and so is one read when nothing is on the way. `a_batch_wider_than_the_room_for_reads_finishes` (branch `-a`) covers one worker with one transport slot, with and without a reader thread, two slots, and two readers, on hosts that only look when woken. With both rules removed it hangs and fails.
- The two changes were varied separately. The throttle alone is neutral, because exploring already stops at the same target, so there is seldom anything to hold back. Exploring further alone is harmful: 16 of 20 cells hold instead of 19.
- Exploring further makes a top k read up to 64% more on object: more batches are cut under a loose bound, and the recheck before issuing takes back too little. Probably the throttle does not help there because the target, 60 MB and more, is as large as the useful part of the table. Not traced.
- What it does help: ordered limit on NVMe reads 11 to 12% less.
- It adds 72 to 87 lines, a counter, a flag and a wake.

## B. Reserve memory at dispatch

- The case: 1,024 batches, a filter page of 128 KB and 4 MB of output each, 1% survive, no zones help, 256 MB limit. The toy table has six columns, so the output is **five columns of 800 KB, not ten of 400 KB**.
- **2.1x on object, against 1.3 needed and about 3 expected.** It also beats every fixed window of the baseline, the best of which takes 544 ms. The transfer of the filter column alone takes 134 ms. NVMe and slow do not change, because there the link needs less than the memory holds.
- Most on the way or unopened rises from 86 to 166 MB, within the limit.
- 74 MB of the 250 MB are still wasted, on speculation before the filter has reported. B does not touch that.
- How: a cut counts only what its first stage needs. A leaf is reserved when it is asked for. A batch whose next stage needs more goes back as `Starved`, a named state. The earliest starved batch goes before any exploring, and no exploring is admitted while one waits. The first live task never waits, so batches cannot all hold a filter column and wait for each other.
- `one_byte_of_memory_still_finishes` passes, and a fifth of the oracle's cases have one byte of memory and another fifth 4 KB.
- Cost: 63 more lines net, one more scan lock section per stage that needs memory. That was not measured on resident data.
- `Slot` now has two flags, `claimed` (a batch may need it) and `reserved` (counted). The first replaces what `reserved` meant to exploring.

## C. Late refinement, first half

- Built: an output column with a coarse leaf is read whole if any required condition is still open for its rows.
- Reading whole is the wrong fallback where few rows survive: the chunk holds 16 pages and one is wanted. On object it is faster in spite of the bytes, because it saves a round trip.
- The Lance-like case does not move because refining was never chosen there: without zones all rows are kept, so refining seems to save nothing. The excess that T9 saw needs evidence first.

`hits_paged.parquet`, reads and bytes, local-disk estimate, debug build. Row hashes equal the current engine's in every run.

| Case | Current engine | Baseline, 1 / 8 workers | C, 1 / 8 workers | B and D, 1 / 8 workers |
|---|---|---|---|---|
| hits_like.p | 196, 92,677,686 | 76, 92,724,165 / 69, 92,872,195 | 69, 92,774,853 / 61, 92,892,929 | 76, 92,724,165 / 64, 92,913,216 |
| hits_phrase.p | 91, 30,856,698 | 75, 30,938,618 / 78, 30,938,618 | 75, 30,938,618 / 79, 30,938,618 | 75, 30,938,618 / 79, 30,938,618 |
| hits_adv.p | 164, 1,861,074 | 109, 1,974,528 / 118, 1,869,093 | 68, 2,535,428 / 78, 2,534,455 | 114, 1,965,984 / 113, 2,059,161 |

C does not remove the excess of any of them, and adds 28% to 36% to hits_adv.p for 40 fewer reads. One run each. With 8 workers bytes move by up to 10% between runs, because lookahead follows the clock.

### What `a_chunk_that_describes_itself` would take

C does not cover it. There the output column is `Plan::unopened`, so there is no leaf to fall back on: `Column::descend` returns `Blocked`, `Cursor::cut` returns no batch, and the exploring task waits for 160,000 bytes. Not built. In the current code it needs:

1. **A column that a batch holds as a node.** `ColumnLeaves` becomes either leaves or a late column. `descend` returns a new answer, `Late`, when the shape is unknown, no required condition open for those rows reads the field, and one is open. `cut` then takes no boundary, weight or bytes from that column. All of `leaf_at`, `is_free`, `agreed`, `least`, the filter over leaves and `Batch::append` assume that each column has a leaf at the row.
2. **One walk shared by the batches of a region.** `Slot::leaf` makes a private slot, and batches share it only because they clone the `LeafRef` of one `Column`. If each batch walked the node by itself, a page that two batches share would be read and opened twice. So the late column is an `Arc` of a locked `Column` that hands out `LeafRef`s by row range and drops those behind the last batch that holds it.
3. **A stage in `Batch::run`** after the last required condition. It walks each late column for the rows left, asks for the refinement, returns `Outcome::Wait` on it, and then has ordinary leaves. `descend` can be reused with no conditions. It wants `Ahead`, which must be replaced by the batch's rows. The refinement decision then uses the real survivors, which is the second half of C.
4. **Bounds.** Bytes of a late column are unknown at the cut, so the batch limits (4 MB, 32K rows, `SPLIT_ROWS`) cannot see them. A batch may meet output leaves far larger than it was cut for, or many small ones, and may have to be divided after the filter. This is the hard part. B is a prerequisite: with it, the late stage can ask for memory when the size is known, and `Starved` is the state it would wait in.
5. **Speculation.** `register` cannot weigh what it cannot name, so on a slow link a late column costs one or two more round trips for each batch that survives. The refinement cell's declared bytes can be offered as speculation. On a 30 ms link that will often be taken, so the test's zero bytes hold for a fast link only (its setup uses the local disk).
6. **Deletes.** A plan may name deletes of a column. Those above the unopened node are seen in time. Those only its refinement names would be found after conditions have run, and a deleted row may have made one fail. Either formats must not do that, or such columns cannot be late.
7. **Conditions that are not required.** They run only on columns that are here, so a late column has to count as not here.

I expect 150 to 250 lines (a guess), most of them in `explore.rs`. It would also give C the page-level decision after the filter, so C should be built only in this form.

## D. Likelihood given the rows left

- The prior is now one half, whatever evidence excluded. The learned share after it is unchanged.
- It matters only where the rule is near its threshold. On object a round trip is worth 30 MB, so both forms speculate, and on NVMe neither does. On the slow link the old form gave up a round trip that a point lookup needed.
- The price is reading an output page for a key that is absent.

## E. Target for ready tasks

- Built: one task per worker, plus what the workers run in the time of an exploring step and a round trip. What is being explored for counts as promised, so that all workers do not react to one shortage.
- **The premise does not hold in these cells.** A worker is idle only when nothing is ready, so the ready stock is empty 100% of the idle time by definition. What matters is which stock upstream was empty. Something was on the way nearly always, so workers waited for the link, not for exploring.
- The simulator does not charge exploring to its clock except through parsers, so it cannot show a shortage of exploring on resident data. `tests/scaling.rs` could. It was not run, because the machine was too busy.
- The stock is a little smaller with the same time: 9 instead of 17 tasks in resident filter and limit cells. That is the only effect.

Held-out seeds, correct estimate. "After" is E. All other columns are the baseline, and those of E are the same to within 1 MB and 1%.

| Cell | Idle, % of worker time | of that, nothing on the way | of that, nothing queued | Most queued, MB | Most on the way or unopened, MB | Most ready, before / after |
|---|---|---|---|---|---|---|
| full scan, resident | 0 | 0 | 0 | 7 | 6.9 | 8 / 8 |
| full scan, nvme | 34 | 0 | 100 | 10 | 24.0 | 9 / 9 |
| full scan, object | 85 | 0 | 69 | 115 | 168.1 | 10 / 10 |
| full scan, slow | 99 | 0 | 98 | 5 | 10.3 | 6 / 6 |
| selective filter, resident | 0 | 0 | 0 | 1 | 2.2 | 17 / 9 |
| selective filter, nvme | 63 | 0 | 98 | 1 | 12.8 | 10 / 10 |
| selective filter, object | 98 | 8 | 45 | 57 | 24.4 | 5 / 5 |
| selective filter, slow | 99 | 0 | 86 | 5 | 12.2 | 9 / 9 |
| ordered limit, resident | 0 | 0 | 0 | 1 | 2.2 | 17 / 9 |
| ordered limit, nvme | 67 | 1 | 99 | 5 | 14.8 | 13 / 13 |
| ordered limit, object | 92 | 0 | 100 | 18 | 18.4 | 10 / 10 |
| ordered limit, slow | 99 | 0 | 100 | 4 | 15.1 | 9 / 9 |
| tightening top k, resident | 0 | 0 | 0 | 5 | 4.7 | 8 / 8 |
| tightening top k, nvme | 60 | 0 | 100 | 5 | 15.4 | 9 / 9 |
| tightening top k, object | 95 | 0 | 65 | 66 | 87.3 | 8 / 8 |
| tightening top k, slow | 99 | 0 | 100 | 5 | 13.1 | 9 / 9 |
| many small files, resident | 0 | 0 | 0 | 1 | 2.0 | 15 / 8 |
| many small files, nvme | 60 | 0 | 100 | 2 | 5.2 | 6 / 6 |
| many small files, object | 93 | 0 | 32 | 4 | 36.7 | 2 / 2 |
| many small files, slow | 99 | 0 | 90 | 3 | 9.0 | 2 / 2 |
| wide filter, nvme | 55 | 0 | 87 | 4 | 21.3 | 20 / 18 |
| wide filter, object | 95 | 0 | 79 | 77 | 86.1 | 16 / 16 |
| wide filter, slow | 99 | 0 | 100 | 8 | 17.9 | 9 / 9 |

## Not run

- Loom for A or B. B adds no wake, but `Starved` changes which tasks an unlock wakes, and only the threaded oracle has tested that.
- Resident scaling, instructions, more than 8 workers.
- The changing-link study for the variants.
- Other values than three for exploring further, and a throttle on a store that charges for bytes.
- Lance files with C. That reader is in another worktree.
