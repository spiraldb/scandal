# Link estimate and dispatch

All rows in the prior changing-link and lookahead tables are within 3%
of base or faster by median paired time. Top-k waste fell in 10 of 11
device/start combinations. The exception was object ×10 with a correct
initial estimate, up from 43.21 to 46.17 MB.

Full scans on object storage went from 27.1% slower than 6ec9f704 to 0.08%
slower. Small files on the slow device went from 17.0% slower to 2.91%
slower with the preset. These are medians of paired virtual elapsed times,
seeds 1–12. Dividing the two medians instead gives +3.44% for that last row.
The 3% goal does not hold for every individual seed.

Seed 1054099 finished at 50 MB/s and 32.49 ms. Final and peak targets were
3.27 MB against 1073.74 MB at base. Peak accounted memory fell from 83.51
to 78.91 MB, bytes read from 83.576 to 82.657 MB and waste from 927 KB to
7.6 KB. Reads rose from 78 to 100. Virtual elapsed rose from 1803.64 to
1826.84 ms, 1.98% above the best fixed window (64 MiB).

## What worked

The peak rate still uses the last delivery interval within a read, over the
current and previous blocks of four rounds. I tried three delay estimates.

1. The base mean of durations and queue sizes at low outstanding bytes,
   with the new rate, recovered full scans. Object top-k waste grew from
   68.73 to 85.83 MB. Small files on object storage lost 5.9%.
2. Little's law applied to reads with a gap before transfer gives rate times
   mean duration less mean read size. A gap means the read didn't queue.
   This cut top-k waste to 47.65 MB but favored early arrivals. On object
   seed 1 the first 50 full-scan deliveries left the delay at 15.29 ms.
   Object full scans lost 6.0% and small files lost 8.8%.
3. Use all deliveries, subtract the read's transfer and bound the residual
   before averaging. With jitter from half to 1.5 times the mean, a normal
   sample is at most three times the fastest delay, and the mean at most
   twice it. Treat excess as queueing or a straggler. The shortest read
   sets these bounds after repricing its transfer at the current rate.
   Each new sample gets 1/64 weight to limit the effect of a burst.

The third estimate cannot separate queueing inside those bounds from
jitter. On saturated constant links it can report twice the real delay.
A permanently increased delay can still hit the old bound. An isolated
read cannot separate delay and transfer. Tied or bunched callbacks can
distort the rate.

A second effect was visible on small files. The first 4617-byte read on
object seed 1 suggested 0.29 MB/s. Cutting the window then held up later
files. Measure immediately but use the preset for one region of minimum
batches (2 MiB). Shorter scans keep the preset. A zero delay takes effect
immediately, since there is no delay to hide. The target still includes
two round trips and a batch per worker the link can feed. One batch plus
one refill is the floor. Adding a full extra batch even when two trips
already cover it cost over 6% on the selective filter during object speedup.

## Measurements

The controlled study swept 52 links, full and small scans from LOCAL_DISK,
with seven fixed windows. All transferred the same bytes as base. Worst
elapsed regression was 2.43% at 100 us and 30 GB/s. The two-file scan
still took up to 2.80 times best fixed. Constant rates were within 0.32%.
At 30 MB/s final targets stayed below 1.21 MB. The 100-fold slowdown
ended at 0.398 MB and the reverse change at 2.43 MB.

The tuning studies compare adaptive to adaptive using the prior run's raw
base data (STUDY_ADAPTIVE=1, STUDY_RAW). The figures below are paired
median changes in virtual time. P uses the preset and C the correct start.
For a speedup C describes the initial device. The slowdown rows start with
the correct preset. All full scans and small-file runs read the same bytes.

| Link | Full | Small files | Tightening top k | Top-k median waste MB, base → now |
|---|---:|---:|---:|---:|
| NVMe | −0.1% | +0.02% | −21.3% | 20.13 → 5.33 |
| Object | +0.08% | −0.7% | −5.7% | 68.73 → 57.42 |
| Slow P | +1.4% | +2.91% | −31.5% | 66.29 → 25.16 |
| Slow C | +0.4% | +1.4% | −9.3% | 15.98 → 10.65 |
| NVMe /10 | +0.03% | +0.7% | −29.1% | 20.42 → 5.33 |
| Object /10 | +0.06% | −0.7% | −14.0% | 70.01 → 56.86 |
| Object /50 | +1.1% | −1.1% | −15.2% | 70.01 → 56.89 |
| NVMe ×10 P | −1.1% | +0.04% | −27.3% | 66.29 → 8.29 |
| NVMe ×10 C | −0.8% | −0.4% | −10.8% | 26.04 → 7.99 |
| Object ×10 P | −0.02% | +1.3% | −1.3% | 76.16 → 67.48 |
| Object ×10 C | −0.6% | −0.6% | +0.1% | 43.21 → 46.17 |

The largest paired median loss among selective filters and ordered limits
was 2.40% on the selective filter, object ×10 C. The largest individual
loss was 15.8% on tightening top k, object /50. Wide filter on object
storage was −0.1% paired but +3.74% dividing medians. Refined scans lost
at most 0.4% by paired time. Parquet-like waste on slow rose from 5.39
to 6.53 MB. Neither lookup lost time.

A separate policy replay used 32 waves of 64 simultaneous 1 MB reads,
15–45 ms delays, 1 GB/s serial transfer, eight workers consuming 2.4 GB/s.
Replacing two delays per wave by 150 and 300 ms left both the peak target
(60.87 MB) and the mean target (59.41 MB) unchanged. The replay measured the
window only. The last arrival still delayed completion of each wave.

## Regression tests

Before the fixes on ba381e16, alternating 50 and 150 ns delays gave 50 ns
at round 90. The test now also checks the bandwidth-delay product when
two stragglers return at 5 and 10 times the mean. Withdrawing the first
run returned zero flights instead of one. Reads::take now checks the task
of the first actual flight, so withdrawing task 15 lets task 36 proceed.
Threaded seed 4093 passed alone.

Keeping the preset for zero-delay reads initially failed
evidence_made_of_what_leaves_read_is_free (two data pages instead of one).
It passed after publishing zero delay immediately.

## Checks

Ohm, offline, jobs 4. The crate passed with 92 tests and 10 ignored
using `cargo +ohm test -p scandal-next -- --test-threads=1`. A parallel
run failed the growth threshold in deletes_of_a_large_file_cost_the_same_per_row.
The serial run passed without changing that test. D23 remains ignored.

With SIM_CASES=10000 and `--test sim -- --exact`, oracle::oracle passed
9999 and oracle::oracle_on_threads passed 9998. The harness timed out on
3762 for both hosts and 4524 on threads, without an overlapping freeze.
All three passed alone with SIM_SEED and SIM_CASES=1 on the same test
binary with the same timeout. Seed 3762 still reread 18,448 bytes and
reparsed metadata 391 times in simulation and 950 times on threads.

Ran the ignored lookahead, changing_link, wide_filter, refined, lookup
and link studies and oracle::slow_link_windows. No held-out seeds, real
devices, legacy engine tests or release builds. Production Rust shrank
by six lines from ba381e16. The two new regression tests add 31 lines.
