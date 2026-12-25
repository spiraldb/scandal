# The last batch at 16 workers

The original comparison binary reproduces the loss on paged hits. For the same
722,688 output rows the new engine hands out about 20 batches, the largest
120,690 rows. The current engine hands out 50, the largest 17,728. That makes
the largest result 2.67 times an equal worker share in the new engine.
The imbalance is already visible without timing instrumentation.

## Repeat of overall

Original `bench/overall/scan`, copied to `bench/tail16`, absolute paths to
the same files, same allocator settings, alternating order and dedicated readers
as in `data/overall-scans.py`. Medians after discarding the first pair. All
times are local quiet-run indications in ms. Counts vary by schedule.

| case | workers / readers | pairs kept | current / new ms | reads | MB | batches | largest result |
|---|---:|---:|---:|---:|---:|---:|---:|
| hits_counter.p | 16 / 16 | 40 | 25.43 / 36.10 | 256.5 / 81.5 | 25.55 / 22.30 | 50 / 20 | 17728 / 120690 |
| hits_counter.p | 1 / 4 | 7 | 114.77 / 115.21 | 106 / 71 | 24.66 / 22.30 | 14 / 15 | 64963 / 120690 |
| hits_user.p | 1 / 4 | 30 | 8.73 / 9.73 | 24 / 24 | 5.67 / 5.67 | 1 / 1 | 3 / 3 |
| cb_full | 8 / 8 | 20 | 57.86 / 59.05 | 437 / 25.5 | 22.36 / 22.35 | 140 / 132 | 131072 / 120114 |

At 16 workers the middle halves were 23.84–27.92 and 35.15–38.87 ms.
At eight on cb_full they overlapped (54.93–62.64 and 53.72–61.33).

## What determines the finish

**A worker owns too much URL decoding after filtering.** In all 55 traced
16-worker scans of the new engine the last output had over 100,000 rows.
In the current engine none did. On the second set of 30 scans the new engine
spent **less** total thread CPU (199 vs 279 ms), but its busiest worker used
30.5 vs 17.2 ms. Cutting the same input more finely brought that down to
16.3 ms and removed the loss. These are separate medians after warmup.

Two actual runs from the first set of 25, each selected by median elapsed
time within its engine, illustrate the critical path. Times below are ms from
the start of `once` with the file handle open. The two schedules are independent.

| Event | Current | New |
|---|---:|---:|
| 512 KiB footer read | 0.08–0.27 | 0.01–0.22 |
| Open, including plan and filter, finished | 1.82 | 0.92 |
| First compute thread entered | 3.33 | 1.43 |
| First pool read began | 5.59 | 2.00 |
| First output entered sink | 10.86 | 7.49 |
| Last pool read completed | 26.64 | 14.84 |
| Last canonical output finished | 29.92 | 37.71 |
| Return including joins, cleanup and stats | 30.96 | 39.27 |
| Reads / MB including footer | 262 / 27.05 | 97 / 22.30 |

**New.** Worker 10 cut rows [737280, 860160) at 2.37, registered them at
2.38 and resumed at 2.47. It decoded IsRefresh for 122,880 rows and parked
with 120,690 survivors at 3.77. The 2,752,042-byte read starting at offset
23060862 ran from 3.75 to 5.24 and signalled this task at 5.21. Worker 6
resumed it at 5.28. It opened three dictionaries through 12.77 (7.47 elapsed,
3.30 CPU), decoded EventTime at 12.82–14.46, UserID at 14.50–15.72 and
**URL at 15.76–37.20 (21.43 CPU)**. The task ended at 37.42 and the sink
ran at 37.64–37.71. All reads had completed before that URL decode began.
The last four outputs had 120495, 120502, 120517 and 120690 rows.
The preceding worker finished its sink around 27.8. A single owner was
left for almost 10 ms. Other workers can take a ready batch, but cannot
take part of the loop over its projection (`scandal-next/src/batch.rs:177`).

**Current.** Worker 4 started the morsel [771776, 788160) at 11.78.
Compute resumed at 18.87. It queued a pending read continuation at 18.91
and worker 0 claimed it at 22.87. Worker 0 ran the filter and queued the
next continuation at 23.02. Worker 2 claimed it at 25.44. These intervals
include scheduling delay, as the claim records when a worker picks it up.
EventTime ran on worker 2 at 25.48–26.16 and UserID on worker 1 at
26.01–26.19. Worker 2 decoded URL at 26.17–29.71 (3.55 CPU), then
canonicalized 16,100 rows at 29.89–29.92. Ten sinks began after 27.5.
Across the 25 runs, median last-read-to-last-batch was 3.42 vs 22.87 ms.

## Worker accounting for those same runs

Start and end delimit each compute thread's loop, excluding pool creation
and joins. The next eight columns partition that interval in wall ms.
CPU is the thread clock for the interval and overlaps the other columns.
N counts outputs. Readers are separate. They used 33.36 / 15.35 CPU ms
in aggregate, the main thread 3.72 / 2.40 and workers 229.75 / 175.93.

- Explore covers exploration and batch registration in new, and polling for
  work (including planning and resumption) and format/metadata tasks in
  current. The boundaries differ. Eval covers predicate and dictionary
  evaluation. Decode includes Parquet opens, dictionary creation and column
  decoding, including nested calls subtracted from explore and eval. Sink
  includes canonicalization.
- Workers have no dedicated read of their own. Read is the portion of time
  in the host bell wait concurrent with at least one reader servicing a read
  through completion. Idle is the rest of that wait. This measures overlap,
  not causal attribution. It can include unrelated reads and misses time
  queued before issue. Task park and resume events above track dependencies.
- Lock is elapsed acquisition time after failed try-locks at instrumented
  parking_lot mutexes in scan, registry, I/O, sync and host code. It includes
  preemption. It excludes internal allocator, codec and other uninstrumented
  locks. Of 44.57 worker-ms in current, 37.85 were in the host bell. Of
  8.07 in new, 3.89 were scan state, 2.46 reads and 1.70 resolution.
  Other includes scheduling, output assembly, drops and unclassified time.
  The absolute lock totals varied considerably between runs.

### Current

| W | Start | End | Explore | Eval | Decode | Sink | Read | Lock | Idle | Other | CPU | N | Rows |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 3.33 | 26.64 | 2.99 | 0.08 | 17.27 | 0.07 | 1.40 | 0.26 | 0.01 | 1.24 | 16.97 | 3 | 48158 |
| 1 | 3.35 | 26.40 | 1.11 | 0.08 | 16.50 | 0.11 | 0.30 | 0.68 | 1.87 | 2.41 | 19.03 | 5 | 67068 |
| 2 | 3.42 | 30.03 | 0.95 | 0.00 | 10.34 | 0.06 | 5.37 | 4.99 | 2.15 | 2.77 | 10.77 | 2 | 32132 |
| 3 | 3.59 | 27.78 | 0.60 | 0.02 | 8.30 | 0.02 | 4.64 | 8.32 | 1.92 | 0.38 | 5.60 | 1 | 16089 |
| 4 | 3.59 | 28.37 | 1.02 | 0.00 | 13.85 | 0.08 | 0.42 | 6.78 | 1.54 | 1.08 | 15.66 | 3 | 50059 |
| 5 | 3.65 | 27.62 | 1.35 | 0.03 | 18.08 | 0.19 | 0.94 | 0.23 | 1.54 | 1.62 | 19.67 | 5 | 58086 |
| 6 | 3.69 | 27.60 | 1.38 | 0.00 | 12.28 | 0.16 | 4.64 | 2.10 | 1.91 | 1.45 | 15.27 | 5 | 71803 |
| 7 | 3.76 | 29.30 | 0.80 | 0.00 | 14.45 | 0.07 | 4.24 | 0.51 | 1.50 | 3.97 | 13.85 | 3 | 38298 |
| 8 | 3.81 | 26.41 | 1.00 | 0.00 | 5.21 | 0.06 | 5.12 | 4.21 | 1.29 | 5.70 | 7.34 | 2 | 24080 |
| 9 | 3.90 | 28.18 | 1.11 | 0.04 | 15.65 | 0.09 | 4.42 | 0.42 | 1.18 | 1.36 | 18.23 | 4 | 64252 |
| 10 | 3.93 | 28.73 | 0.62 | 0.08 | 18.80 | 0.07 | 0.39 | 2.32 | 1.10 | 1.42 | 14.87 | 3 | 48693 |
| 11 | 3.99 | 28.88 | 0.88 | 0.02 | 13.15 | 0.07 | 0.00 | 5.59 | 1.05 | 4.14 | 15.28 | 3 | 48848 |
| 12 | 4.04 | 28.96 | 1.25 | 0.04 | 15.14 | 0.05 | 4.80 | 1.71 | 1.01 | 0.92 | 15.70 | 2 | 32263 |
| 13 | 4.08 | 27.31 | 0.98 | 0.00 | 13.72 | 0.04 | 4.46 | 1.92 | 0.98 | 1.12 | 11.13 | 2 | 32159 |
| 14 | 4.14 | 29.15 | 1.08 | 0.02 | 15.15 | 0.03 | 4.98 | 1.57 | 0.89 | 1.28 | 12.42 | 2 | 24133 |
| 15 | 4.20 | 27.09 | 1.69 | 0.05 | 15.28 | 0.11 | 0.32 | 2.98 | 0.81 | 1.65 | 17.95 | 5 | 66567 |

### New

| W | Start | End | Explore | Eval | Decode | Sink | Read | Lock | Idle | Other | CPU | N | Rows |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 1.43 | 37.68 | 0.75 | 0.74 | 19.32 | 0.03 | 0.00 | 0.24 | 14.14 | 1.03 | 21.10 | 1 | 120495 |
| 1 | 1.47 | 37.59 | 0.63 | 1.90 | 9.78 | 0.01 | 0.00 | 0.42 | 22.85 | 0.52 | 5.58 | 1 | 16098 |
| 2 | 1.49 | 37.69 | 0.00 | 0.26 | 19.17 | 0.03 | 1.07 | 0.84 | 14.28 | 0.55 | 19.96 | 1 | 120502 |
| 3 | 1.54 | 37.59 | 0.57 | 0.68 | 4.23 | 0.00 | 6.28 | 0.25 | 23.21 | 0.82 | 6.23 | 0 | 0 |
| 4 | 1.60 | 37.54 | 0.04 | 0.09 | 8.17 | 0.04 | 0.90 | 0.31 | 25.01 | 1.38 | 8.80 | 2 | 32238 |
| 5 | 1.64 | 37.68 | 0.23 | 0.14 | 10.47 | 0.04 | 1.13 | 0.29 | 22.82 | 0.92 | 9.20 | 2 | 28962 |
| 6 | 1.70 | 37.71 | 0.57 | 0.24 | 31.96 | 0.07 | 1.53 | 0.36 | 0.31 | 0.98 | 29.73 | 1 | 120690 |
| 7 | 1.78 | 37.55 | 0.32 | 0.20 | 5.59 | 0.02 | 4.99 | 0.59 | 23.73 | 0.33 | 4.39 | 1 | 16098 |
| 8 | 1.79 | 37.59 | 0.41 | 0.12 | 10.03 | 0.10 | 0.42 | 0.33 | 23.86 | 0.54 | 10.65 | 2 | 22986 |
| 9 | 1.84 | 37.49 | 0.08 | 0.18 | 5.27 | 0.03 | 1.21 | 2.10 | 26.25 | 0.54 | 5.96 | 2 | 32061 |
| 10 | 1.92 | 37.55 | 0.38 | 0.84 | 7.05 | 0.02 | 4.00 | 0.08 | 22.88 | 0.38 | 5.67 | 1 | 16672 |
| 11 | 1.92 | 37.60 | 0.32 | 0.71 | 8.55 | 0.04 | 2.59 | 0.15 | 22.85 | 0.48 | 7.82 | 2 | 24112 |
| 12 | 2.07 | 37.54 | 0.08 | 0.48 | 5.65 | 0.02 | 1.56 | 0.30 | 26.12 | 1.27 | 6.94 | 1 | 16075 |
| 13 | 2.08 | 37.56 | 0.00 | 0.79 | 8.22 | 0.04 | 1.80 | 0.00 | 24.30 | 0.34 | 6.28 | 2 | 4578 |
| 14 | 2.21 | 37.77 | 0.07 | 0.38 | 22.51 | 0.03 | 1.12 | 0.82 | 10.24 | 0.40 | 20.17 | 1 | 120517 |
| 15 | 2.23 | 37.55 | 0.07 | 0.36 | 6.29 | 0.03 | 0.89 | 1.02 | 25.91 | 0.75 | 7.45 | 2 | 30604 |

## Why those four batches and what to change

Current chooses an expensive multi-page anchor and, when it needs
parallelism, targets surviving rows divided by four times the workers,
clamped to 16–128 Ki rows before fanout and alignment
(`scandal/src/kernel/morsel/pages.rs:100–156`). With 16 workers that
gives a 16 Ki target here.

New prices refinement mostly by bytes saved (`scandal-next/src/explore.rs:727–739`).
A dense group can stay coarse in every column. Group 6 opened whole EventTime,
UserID and URL chunks in the trace. At the first available boundary the
32 Ki target can be exceeded. With no earlier boundary, the number of
pieces is the larger of **floor** divisions by 64 Ki candidates and 4 MiB
of covered input (`explore.rs:508–525`, `policy.rs:10–23`).
122880 / 65536 gives one, and compressed bytes also failed to force a split.
The group survived nearly intact. In the one-worker traces both engines
decompressed 78.20 MB at the median and spent 102.59 / 101.86 worker-ms
in decode. There is no peer to benefit from dividing that work.

### Change one thing at a time

Same instrumentable binary with event collection **off**, four blocks,
discarding the first scan of each engine in each block. 48 samples per
variant. Only the divisor for the first interval changed. Ordinary boundary
selection still uses its own target.

| hits_counter.p 16 | batches | max output rows | reads | MB | median ms | middle half |
|---|---:|---:|---:|---:|---:|---:|
| Current | 50 | 17728 | 257.5 | 25.49 | 22.49 | 21.86–23.92 |
| New 64 Ki | 17 | 120690 | 80 | 22.30 | 34.94 | 32.86–37.68 |
| New 32 Ki | 25 | 40296 | 76.5 | 22.30 | 21.85 | 20.95–22.95 |
| New 16 Ki | 41 | 32203 | 80 | 22.30 | 21.36 | 20.36–22.33 |

Independent traced repeat, three blocks of ten measured samples per variant.
Times and CPU in ms. Idle sums worker time parked without a read in service.

| Variant | Elapsed | All thread CPU | Workers CPU | Max worker CPU | Longest URL decode CPU | Idle | Lock |
|---|---:|---:|---:|---:|---:|---:|---:|
| Current | 23.84 | 279.0 | 230.3 | 17.2 | 5.14 | 18.7 | 14.0 |
| New 64 Ki | 37.27 | 198.8 | 179.8 | 30.5 | 22.03 | 321.1 | 7.3 |
| New 32 Ki | 22.34 | 203.1 | 183.7 | 16.3 | 8.35 | 73.2 | 12.1 |

As a check, a simple offline simulation of the first trace set groups
compute CPU by batch start, treats each sink as a separate job, makes all
jobs available at zero and assigns longest first to the least loaded of
16 workers. It ignores I/O, exploration, contention and dependencies, and
serializes even parallel columns inside a current morsel. This isolates
granularity, not end-to-end performance. Median simulated makespan was
13.76 / 29.44 / 13.08 ms respectively, versus perfectly divisible work
of 12.62 / 10.76 / 11.59. The largest new job alone took 29.44.

There is a cost to cutting deeper. In the first traces, new 64 / 32 / 16 /
8 Ki used 180 / 195 / 216 / 235 worker CPU ms and decompressed 78.2 /
78.2 / 82.0 / 88.9 MB (sum of uncompressed sizes at the Parquet codec).
Forcing all available page refinements at the original divisor also removed
the large outputs, but cost 148 reads and 214 worker CPU ms for 24.13 ms
elapsed. Smaller cuts can make several workers decompress a crossing page
before one publishes it (`scandal-next-parquet/src/chunk.rs:251–258`).
The counters show extra work. They do not identify every repeated page.

**Recommendation.** When the surviving work supplies too few independent
batches to occupy the workers, use the existing batch target to subdivide
an oversized first interval, sharing crossing leaves before publication.
Prefer available boundaries. Keep coarse batches when there is already
ample work or only one worker. Test the cost on dense strings and on
cheap fixed-width columns. The 32 Ki experiment gives a useful starting
point without requiring more index reads.

D37 can choose among ready batches only. D38 reduces registration,
delivery and private leaf costs and makes sharing explicit for cuts.
Neither changes this cut rule or divides an executing projection. Even
eliminating all the measured registry waits leaves the URL decode intact.
D38 is a good place to preserve cheap cuts. Its planned change to targets
for lent bytes does not apply to this pread host.

## The other two losses

**hits_user.p, one worker, four readers.** The original +12% repeated
once, but its size varied. The two engines read identical ranges in the
physical trace. Twenty dictionary probes leave three rows in one batch.
The new scan opened just two data leaves. The only output arrived early,
with more groups still to exclude. In the first traced set the median
new sink ended at 4.03 ms and the final read at 12.63 ms.

New serializes much of that evidence I/O. An exploration parked on
evidence retains its grant (`scan.rs:415–424`). Admission counts that goal
as runway and divides a new goal and available memory by the worker count
(`scan.rs:658–686`). One worker can reserve the whole available share for
one exploration. The next group then waits. To test this, only the engine's
worker estimate changed. The host always ran one compute thread and four
readers. Three blocks of 20 measured scans each gave these medians.

| Configuration | ms | Worker CPU | Bell waits >20 µs | Read overlap in waits, ms | Last read end, ms |
|---|---:|---:|---:|---:|---:|
| Current | 12.29 | 10.37 | 1 | 0.045 | 11.45 |
| New estimate 1 | 12.92 | 9.46 | 18 | 1.832 | 12.28 |
| New estimate 2 | 10.57 | 9.03 | 0 | 0 | 8.88 |
| New estimate 4 | 9.72 | 8.56 | 0 | 0 | 7.63 |

At estimates 1 and 2 respectively, 3 and 20 of the 23 pool reads
overlapped dictionary, predicate or EventTime work. Every variant read
5,670,205 bytes in 24 reads. The estimate changes several policies together,
so this demonstrates the benefit of overlap without isolating one field.
Let a parked exploration leave room for the next independent evidence
request within memory and byte limits. D37 and D38 as written do not
change this admission rule. Avoiding the temporary vector of dictionary
codes alone was inconclusive with tracing off (12.06 vs 12.04 ms).

**cb_full, eight workers.** The original +8% was not stable. In the
collection-off comparison (28 samples each) current and new took 57.24
and 57.25 ms. In the first traces, worker CPU was 491 / 472 ms, including
385 / 383 ms of decompression, and the busiest worker used 62.7 / 61.6 ms.
New did have more idle time summed over workers (18.0 vs 2.8 ms), but
already had 132 batches for eight workers. The 32 Ki experiment raised
that to 273 and **slowed** the scan to 61.64 ms with effectively unchanged
bytes. No evidence here for a persistent 8% regression or a specific D37
or D38 fix.

## Scope and checks

Four quiet runs in `/mnt/nvme/sn/bench/tail16` (13, 17, 24, 12 seconds
including the wrapper, per freezes.log). First the original binary from
overall, then local probes at `3e29fcfd`, probes off, then the estimate
and cut repeat. The published baseline was at `59bb206c`. This checkout
includes intervening Parquet and engine changes. Compare within runs.
Local build used Ohm with defaults disabled after the custom-labels cache
failure, offline, four jobs, release with LTO off and 16 codegen units.
Per-thread buffered timestamps and Linux thread CPU clocks were flushed
after timing. Probes perturb scheduling, especially the current host’s
reader broadcasts. No perf or Valgrind. The simulation above uses recorded
CPU, not the repository's synthetic link simulator.

Separate untimed `--check` comparisons matched both row hashes and counts
for all three cases, including the 32 and 16 Ki counter experiments and
estimate 4 for user. Normal timings skip hashing. No correctness suite,
production changes or policy tuning. Temporary instrumentation removed.
