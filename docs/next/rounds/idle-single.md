# Where workers wait

Six of twelve configurations met both 5% limits in the
[final pairs](#paired-counts-and-times-after-the-changes). At eight workers
both hits full scans matched present on elapsed time and lineitem Vortex
finished 29% sooner. At 32 workers hits Vortex finished in half the time
with 7% more CPU and 47% more reads. Lineitem Vortex finished 41% sooner.
Both hits filters at 32 used the same CPU for identical bytes and codec
counts. At eight they still cost 12–15% more CPU and spent very little
time parked. The largest remaining elapsed gaps were lineitem Parquet
LIKE at both sizes and hits Parquet full at 32.
See the [remaining limits](#limits-after-the-changes).

## Prediction before tracing d8d7744d

On hits Parquet full I expect the 1 GiB bank to run out well before 128 slots.
Open and decoded values plus queued output should outweigh compressed bytes.
I expect the Vortex full scans to spend more worker time waiting for bytes,
with idle slots despite a suffix left to explore. A full device is unlikely
to explain either. On lineitem Parquet LIKE and hits Parquet 1% and 50%
I expect the two readers to be closer to saturation at 32 workers and gate
wait to rise. I expect the output drain estimate to stop fresh work even
when the bank has room. Count rows, reads, bytes and thread CPU first.
Compare alternating pairs within each quiet session only.

## Before changing the model

One instrumented pair per case after the counts pass, on node 1 through quiet.sh.
Same files, warm footers and queries as [join3](join3.md). Both sides use
Ohm 1.100.0-18 with defaults disabled because the shared registry refused
custom-labels even without trust, LTO off, 16 units, raised glibc thresholds.
These are diagnostics, separate from the three-pair comparison below.

Worker seconds in park, split at gate transitions. Credit is split by the
largest charge at refusal, including the ordered head restriction. Bytes
includes reservations and kept landings. Values includes opens and decoded
values. Output counts charges held solely for handoff, including ordered gaps.
Flight means outstanding reads without another gate refusal. Refill means a
full device and sufficient queued replacements. Host is the output drain mark.
Assigned means the available turns have wake permits, wake is the worker’s
own permit pending, empty means no queued work or flight. Bound, failed-read
serialization and ready cover contributed zero. Lock acquisition time on
workers includes uncontended calls and descheduling and is outside park.

| Case | W | Present park | Joined park | Flight | Bytes | Values | Output | Host | Refill | Assigned | Wake | Empty | Lock |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| HP full | 8 | 0.884 | 47.514 | 0.028 | 37.307 | 3.451 | 4.576 | 0.068 | 0.000 | 0.272 | 1.507 | 0.305 | 2.210 |
| HP full | 32 | 167.335 | 254.238 | 0.893 | 69.627 | 101.780 | 67.902 | 0.230 | 0.000 | 6.587 | 4.029 | 3.189 | 5.411 |
| HV full | 8 | 8.936 | 42.565 | 2.884 | 0.001 | 4.810 | 0.000 | 0.310 | 28.229 | 4.425 | 1.471 | 0.435 | 0.754 |
| HV full | 32 | 186.938 | 175.704 | 37.491 | 0.330 | 29.380 | 0.002 | 1.002 | 56.005 | 47.570 | 2.096 | 1.827 | 5.826 |
| LV full | 8 | 0.553 | 1.974 | 0.282 | 0.000 | 0.000 | 0.000 | 0.059 | 1.345 | 0.176 | 0.064 | 0.047 | 0.076 |
| LV full | 32 | 5.023 | 19.840 | 6.245 | 0.000 | 0.000 | 0.000 | 0.327 | 11.573 | 1.284 | 0.174 | 0.238 | 0.590 |
| LP LIKE | 8 | 0.023 | 0.066 | 0.011 | 0.000 | 0.000 | 0.000 | 0.006 | 0.000 | 0.013 | 0.019 | 0.017 | 0.318 |
| LP LIKE | 32 | 0.856 | 5.805 | 0.814 | 0.000 | 0.000 | 0.000 | 0.251 | 0.000 | 4.321 | 0.231 | 0.188 | 2.770 |
| HP 1% | 8 | 0.023 | 0.212 | 0.032 | 0.000 | 0.000 | 0.000 | 0.001 | 0.132 | 0.019 | 0.018 | 0.011 | 0.151 |
| HP 1% | 32 | 1.589 | 3.306 | 0.481 | 0.000 | 0.000 | 0.000 | 0.451 | 1.458 | 0.625 | 0.249 | 0.043 | 2.866 |
| HP 50% | 8 | 0.013 | 0.225 | 0.041 | 0.000 | 0.000 | 0.000 | 0.000 | 0.162 | 0.006 | 0.009 | 0.006 | 0.139 |
| HP 50% | 32 | 1.655 | 4.251 | 0.650 | 0.000 | 0.000 | 0.000 | 0.443 | 1.880 | 0.940 | 0.287 | 0.051 | 2.752 |

Reader utilization from per-thread schedstat deltas over each scan, percent
of one core, busier reader first. Flight counts, MB and empty slots are
weighted by parked worker time. Last column gives the fraction of parked time
with both an unclaimed fresh region and a free device slot.

| Case | W | Readers present | Readers joined | Batches P/J | Reads flying | MB flying | Free | Fresh and free |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| HP full | 8 | 30/29 | 30/26 | 3046/900 | 11.0 | 169.5 | 117.0 | 92 % |
| HP full | 32 | 28/27 | 36/34 | 3484/900 | 7.9 | 123.8 | 120.1 | 96 % |
| HV full | 8 | 75/74 | 45/44 | 3445/119 | 112.9 | 72.1 | 15.1 | 11 % |
| HV full | 32 | 37/36 | 52/47 | 4054/151 | 105.4 | 61.6 | 22.6 | 14 % |
| LV full | 8 | 98/98 | 97/97 | 1835/130 | 123.9 | 35.1 | 4.1 | 0 % |
| LV full | 32 | 83/81 | 56/55 | 1847/170 | 125.5 | 39.2 | 2.5 | 0 % |
| LP LIKE | 8 | 23/23 | 14/14 | 1465/1465 | 4.2 | 0.1 | 123.8 | 47 % |
| LP LIKE | 32 | 19/19 | 17/17 | 1465/1465 | 2.8 | 0.1 | 125.2 | 41 % |
| HP 1% | 8 | 91/91 | 82/81 | 900/900 | 106.7 | 52.2 | 21.3 | 4 % |
| HP 1% | 32 | 62/57 | 82/80 | 900/900 | 122.9 | 65.0 | 5.1 | 3 % |
| HP 50% | 8 | 88/88 | 69/69 | 900/900 | 111.4 | 85.4 | 16.6 | 3 % |
| HP 50% | 32 | 59/57 | 77/74 | 900/900 | 122.5 | 64.2 | 5.5 | 9 % |

Neither engine lends mapped bytes or performs pread on the scan workers.
Both submit owned ranges to the same LocalQueue implementation. One reader
takes a whole vector and reports it only after the last synchronous read.
Joined limits the bank to 128 global flights. Present passes 128 per step,
uses a byte window and grants, aims at 32K rows, and hands batches directly
to its workers. Joined has a separate host draining ordered output.

* HP full exceeded credit with a large ready queue. At eight workers during
  byte-dominated stalls, 31 regions were ready on average. Counting only
  ready work in the supply decision let compressed input spend the space
  needed for the next decode. A later completed result then restricted
  execution to the head until credit returned.
* HV full had a mostly full device, contrary to the prediction. A wave of
  128 reads can occupy one reader while the second sleeps. LV and the HP
  filters also waited at the full-device refill mark. A device slot is a
  reservation, not a reader.
* LP LIKE had just 2.8 reads outstanding at 32. The reader saturation
  prediction failed. In assigned intervals, 0.44 fresh and 0.94 ready
  regions competed with 14.46 sleeping workers on average. One suffix owner
  repeatedly has to uncover the next group. Waking for a turn and getting
  through the gate both cost time.

To replay, build the lattice example with join-counts, set JOIN_WARM=1 and
JOIN_IDLE to a file prefix for join-profile, and pass the .trace files to
examples/lattice/join/waits.py. The host supplies a monotonic clock. A worker
edge lasts to the next edge. Gate snapshots precede final slot refunds, so
a just-landed packet can count until the next transition. Present has step
and park intervals only. No lock timing is subtracted from CPU.

## Predictions for changes

1. Price queued regions at the measured weight of a completed turn. A worker
   should spend credit on decoding the ready queue before asking for more
   compressed input. I expect the HP full backlog and credit stalls to fall
   without another page decode. Short selective turns should see little effect.
2. A local read wave should be divisible between readers and available workers.
   I expect HV full to gain most, then LV full and the HP filters, with the same
   useful ranges. I expect little on LP LIKE unless exploration spreads too.
3. Give spare workers separate suffixes at legal concat boundaries, so that a
   worker in the middle of a slow planner call does not hide the whole frontier.
   I expect LP LIKE admission waits to fall at 32, at risk of more ordered gaps.

The first estimate left HP full at eight workers with 58.77 parked seconds,
48.42 attributed to input bytes. It should have prevented a full bank.
The assumption that every lease is a sample of decoding failed. Cheap
planning turns precede landings and a queue of unissued regions also has
claims on future memory. Learn from closing turns and count queued work.

With the sample taken on closure, HP full eight had 18.44 parked seconds
in a diagnostic pass. The count pass gave 912 reads of 14,484,014,772
bytes, 94,500 codec calls and 99,997,497 rows. The weight is a forecast
for admission only. The actual bank still charges each issued backing and
each made value and keeps the same head exception.

## Local reads

A LocalQueue packet can be split across the two readers and workers that
would park. A waiting worker tries one packet without blocking on the queue
and checks the core again. The original single-callback method stays for
hosts that require it. LV full parked 0.18 and 0.54 worker seconds with
sharing. HP 1% and 50% parked under 0.01 at eight and about one at 32.

HV full should have gained the most. Instead the workers traded park for
lock acquisition, 24.22 worker seconds at eight, 176.85 at 32. A completion
can run issue again, and each issue sorts every hole of every queued region
even when a single region fills the device. Split wide values at legal cuts
and bound what issue visits. An experiment returning immediately after a cut
to notify an explorer still parked 5.88 worker seconds on LP LIKE at 32.
The permit alone does not create another independent suffix. Dropped.

The bounded refill looks at whole regions through a slot and a possible
neighbour per free slot, continuing for a shared evidence range that a
later required user can upgrade. A cold 32-region backlog used to be
sorted in full for one returned slot. The gate now leaves the rest for
the next issue.

A covered pack estimates output by canonical fixed widths and a 16-byte
view for variable data. Above a worker's share of the bank it uses the
existing legal division and crossing declarations even without CPU pressure.
This is a target, subject to the existing minimum grain, hidden boundaries
and indivisible leaves. A crossing Vortex flat opens once, then its codec
slices the stored array for each output. That increases codec calls.
Parquet leaves with no known legal interior edge stay whole.
The test gives one worker four batches of three crossing columns and
checks all rows, three opens and complete refund. HV eight now recorded
800 batches and 0.22 parked worker seconds, 38,803 reads in the count pass.
The extra CPU and reads are costs of division. No format changes.

## Exploration

A subsequent ordinary group cut can expose a prefix of adjacent groups up
to the number of workers lacking turns. Both pieces can peel groups. The
first group and ranked cuts keep their order. LP LIKE 32 recorded 2.21
parked seconds, but 7.36 acquiring locks. Of those, 3.74 came from binding
and retirement, 2.29 from dispatch and 0.89 from recipe completion.
An instrumented worker enters a lock for every individual charge and refund
even when no read is involved. I predict separating the value balance from
the bank's device mutex will reduce lock counts, and will keep that change
only if it improves the paired CPU or elapsed result.

The atomic balance removed the two device lock trips in the failing
lifetime test. Worker lock entries in the LIKE 32 traces were 153,937
and 81,646. In a single quiet session reversing the order of the two
builds, process CPU moved by 3.5% and elapsed time by 3.2%. Both are
below the noise threshold. Dropped the extra synchronization mechanism.

With a whole wave of lookahead the HP full 32 trace spent 486.85 of
619.83 parked worker seconds waiting on output credit. Even if only a
few groups are in flight, a suffix can now get far ahead of the ordered
head. I predict that limiting the skipped prefix by projected bytes per
worker will reduce this tail while leaving room for narrow groups to
spread. It should preserve all HP full codec counts.

## Reading an individual wait

```sh
cargo +ohm -Zohm-defaults=no build --release -p scandal-next-vortex --example lattice --features join-counts
# From the bench directory, after the counts run. Use absolute paths to the built binary and input.
JOIN_WORKERS=32 JOIN_IDLE=sample JOIN_WARM=1 ../../quiet.sh timeout 110 "$binary" "$file" join-profile like
python3 "$join/waits.py" --intervals sample.like.32.joined.trace >intervals.csv
python3 "$join/waits.py" sample.like.32.*.trace
```

Here `join` is the directory containing `waits.py` under
`crates/scandal-next-vortex/examples/lattice`. Build with the Ohm environment
and release settings in RULES.md. The example assumes one subdirectory
under bench. The interval CSV gives half-open monotonic ns per worker.
Only parks have a gate reason and occupancy columns. A lock edge interrupts
the phase attempting the lock. Wake delay starts with the worker's own
permit. A synthetic landing halfway through a park splits the interval in
two. Replaying the LIKE trace checked contiguous intervals for all 32
workers and recovered 2,214,056,041 ns in park.

## Paired counts and times after the changes

Each cell is present / joined. HP and HV are the 100 hits files in
Parquet and Vortex. LP is SF30 lineitem Parquet and LV is SF10 lineitem
Vortex. All rows agreed. The count pass compares full totals to the file
row count and other cases by ordered values. MB are decimal. Codec calls
include slices of a shared open. Counts are from a separate build and
adaptive decisions vary between passes.

[Physical work and three raw pairs in ns](idle-paired.csv) include recipe
counts. Both executables used the Ohm settings above. Counts preceded
timings. The timing executable had counters off. Each case ran joined
first, present first, joined first on the 16 hardware threads of node 1
within one quiet.sh session, with a 110 second timeout. CPU and elapsed
seconds are medians. Cores divide process CPU by elapsed time, including
readers and host. Deltas are relative to present within a session.
Differences under 5% are inconclusive.

| Case | W | Rows | Reads | MB | Codecs | Batches | CPU s | Wall s | Cores | CPU Δ | Wall Δ |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| HP full | 8 | 99997497 | 2310/916 | 14484.01/14484.01 | 319410/94500 | 3042/900 | 83.950/70.220 | 9.935/9.563 | 8.45/7.34 | -16.4% | -3.7% |
| HP full | 32 | 99997497 | 2315/941 | 14484.01/14484.01 | 531825/94500 | 5065/900 | 123.872/81.729 | 8.679/10.386 | 14.27/7.87 | -34.0% | +19.7% |
| HV full | 8 | 99997497 | 29178/38292 | 11555.40/11482.46 | 364260/90762 | 3418/800 | 18.472/19.009 | 3.093/3.036 | 5.97/6.26 | +2.9% | -1.8% |
| HV full | 32 | 99997497 | 31772/46717 | 11555.67/11470.33 | 427425/209735 | 4024/1938 | 22.703/24.303 | 6.613/3.304 | 3.43/7.36 | +7.0% | -50.0% |
| LV full | 8 | 59986052 | 5379/3361 | 1595.43/1595.44 | 29360/2736 | 1835/171 | 2.141/1.880 | 0.286/0.204 | 7.48/9.24 | -12.2% | -28.9% |
| LV full | 32 | 59986052 | 5513/5081 | 1595.43/1595.63 | 29536/7312 | 1846/457 | 3.332/2.371 | 0.400/0.236 | 8.33/10.03 | -28.8% | -40.9% |
| LP LIKE | 8 | 51428430 | 3148/3063 | 101.24/101.23 | 2930/2930 | 1465/1465 | 2.125/2.550 | 0.256/0.339 | 8.31/7.52 | +20.0% | +32.5% |
| LP LIKE | 32 | 51428430 | 3316/3027 | 101.25/101.23 | 2930/2930 | 1465/1465 | 3.007/3.258 | 0.198/0.329 | 15.18/9.89 | +8.4% | +66.3% |
| HP 1% | 8 | 1005457 | 1800/1800 | 879.09/879.09 | 1800/1800 | 900/900 | 1.627/1.819 | 0.167/0.199 | 9.74/9.15 | +11.8% | +19.1% |
| HP 1% | 32 | 1005457 | 1800/1800 | 879.09/879.09 | 1800/1800 | 900/900 | 2.407/2.409 | 0.203/0.188 | 11.88/12.81 | +0.0% | -7.2% |
| HP 50% | 8 | 49964611 | 1800/1800 | 879.09/879.09 | 1800/1800 | 900/900 | 1.703/1.954 | 0.174/0.211 | 9.77/9.26 | +14.8% | +21.1% |
| HP 50% | 32 | 49964611 | 1800/1800 | 879.09/879.09 | 1800/1800 | 900/900 | 2.498/2.491 | 0.208/0.198 | 11.99/12.60 | -0.3% | -5.1% |

## Worker time after the changes

One separate diagnostic per configuration using the same units as the
first table. Input, values and output include refusal based on estimated
credit. The column names give the largest existing charge at refusal.
The estimate itself has no charge. Lock time includes instrumentation
inside critical sections and descheduling. The diagnostic runs explain
waits within a run and do not measure a speedup between runs.

| Case | W | Park | Flight | Input | Values | Output | Host | Refill | Assigned | Wake | Empty | Lock | Free | Fresh and free |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| HP full | 8 | 11.567 | 0.005 | 2.047 | 5.494 | 1.439 | 0.106 | 0.000 | 1.301 | 0.783 | 0.393 | 0.424 | 126.9 | 97% |
| HP full | 32 | 268.941 | 0.050 | 15.235 | 96.265 | 106.732 | 0.646 | 0.000 | 42.308 | 4.896 | 2.811 | 2.646 | 127.1 | 99% |
| HV full | 8 | 0.116 | 0.017 | 0.000 | 0.027 | 0.000 | 0.001 | 0.006 | 0.027 | 0.005 | 0.034 | 10.309 | 73.4 | 13% |
| HV full | 32 | 13.457 | 0.086 | 0.109 | 7.502 | 0.099 | 2.634 | 0.013 | 2.209 | 0.577 | 0.227 | 80.594 | 103.2 | 84% |
| LV full | 8 | 0.045 | 0.001 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 | 0.003 | 0.001 | 0.040 | 0.102 | 121.9 | 3% |
| LV full | 32 | 0.443 | 0.020 | 0.009 | 0.000 | 0.000 | 0.157 | 0.062 | 0.112 | 0.006 | 0.078 | 5.351 | 84.8 | 44% |
| LP LIKE | 8 | 0.047 | 0.006 | 0.000 | 0.000 | 0.000 | 0.004 | 0.000 | 0.006 | 0.012 | 0.019 | 0.311 | 125.3 | 39% |
| LP LIKE | 32 | 2.304 | 0.029 | 0.000 | 0.000 | 0.000 | 0.473 | 0.000 | 1.648 | 0.070 | 0.084 | 7.563 | 125.4 | 88% |
| HP 1% | 8 | 0.012 | 0.001 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 | 0.004 | 0.002 | 0.005 | 0.120 | 127.7 | 43% |
| HP 1% | 32 | 0.800 | 0.015 | 0.000 | 0.000 | 0.000 | 0.185 | 0.000 | 0.486 | 0.076 | 0.037 | 4.438 | 123.7 | 85% |
| HP 50% | 8 | 0.011 | 0.001 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 | 0.003 | 0.001 | 0.005 | 0.107 | 127.6 | 33% |
| HP 50% | 32 | 0.826 | 0.023 | 0.000 | 0.000 | 0.000 | 0.233 | 0.000 | 0.485 | 0.041 | 0.043 | 4.564 | 124.9 | 87% |

## Limits after the changes

The explorer distance test used 128 groups of 32,768 i64 rows and a
262,144-byte worker share. The second cursor landed at row 1,048,576.
After bounding the gap it lands at 65,536. At least one group must always
be legal. With unconstrained memory the test still requires more than one
group under pressure.

* HP full at 32 still has a memory problem. In the last diagnostic, averaged
  over gate intervals, there were 300 MB of raw input, 457 MB of values and
  438 MB of waiting output. The bank was above its 1 GiB target for 70% of
  those intervals by duration. The ordered head and recipes already in
  progress can exceed the target. A mean of 7.27 workers owned a region.
  Every one of the 900 groups still makes exactly 105 codec calls. The
  Parquet codecs here do not promise sliceable opens. An arbitrary midpoint
  would risk doing page work twice. The limit on explorer distance cannot
  bound what a single such group holds.
* LP LIKE at 32 spent 7.56 instrumented worker seconds entering locks.
  Binding accounted for 3.87, dispatch 2.33 and continuing a recipe 0.96.
  The gate averaged 4.50 fresh and 4.31 ready turns, 7.56 reads outstanding
  and just 25 MB charged. More read capacity does little for a gate that
  serializes this much work. There were also 41,186 joined recipes against
  36,995 present in the count run. Further changes to binding and recipe
  production overlap the other worktrees.
* The sharing policy is in the blocking local host. Workers try the device
  after running out of turns. The engine continues to own admission,
  issuance, range identity and wake permits. Hosts using single-packet
  submission or a remote device get the core changes only. A worker can
  still be asleep with both a free slot and a fresh region when another
  worker has a permit, when memory is committed or at the host drain mark.
  The last column in the diagnostics includes these intervals.

## Verification

Core and its counts build passed. Six Loom checks passed with the link and
model log checks. The judge passed 20,000 scan and 20,000 reference cases,
2,000 parallel cases each at 2, 8 and 32 workers and 2,000 with generated
worker counts. Generated execution passed 2,000 cases. The planner library
passed 488 tests including `a_chunk_that_describes_itself`, with four List
tests and zero-column lookahead still ignored. Parquet differential passed
18 with the external exact-read fixture ignored. Tokio device passed 16.
Measurement-only tests stayed ignored. No independent architectural review
or remote performance replay was done.
