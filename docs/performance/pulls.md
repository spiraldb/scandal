# Metered parking and replay

An unordered parked worker can claim any eligible payload from the scan.
The first pull registers that set once. Other workers can join it until
publication, handoff or a change in denial watermark. Only the batches
own the group. The scan caches a weak reference. The cache serializes
the first registration pass with deque publication and detachment.
Completed removals cannot expose a new pending dependency. A completed
batch awaiting claim can briefly allow an unnecessary driver notification.

The individual one-shot wait still authorizes each refusal. Waking or
pausing that consumer revokes it. Each batch takes its own snapshot of
prior denials. Advancing any snapshot seals the group to later joiners.
The driver still rechecks the exact individual pull after pricing. Ordered
eligibility can change without publication. Ordered payloads and private
format operations continue to register directly.

A hit scans the group's waits once, independent of payload count. A miss
walks registered workers and outstanding batches. With multiple generations
still active it can inspect several previous groups per batch. An expired
prefix is removed once per group. Simultaneous parks share a cold pass,
but competing publications can still force repeated passes. The last
pre-sleep readiness check still visits peers, including those outside
the bounded steal window. Empty peers now bypass the locked check at
the call site. No replacement readiness index or wake suppression.

## Paired controls

On scandal-gcp compare the engine at 3c6c3fb plus the two test controls
with 90542ce. The baseline binary predates a lint-only change to parsing
the two repetition counts. Both use the [dispatch build](dispatch.md)
and the worker_matrix target. Independent randomized ABBA or BAAB blocks
follow two warmups per binary. The CSVs give medians and sign-test
intervals for paired absolute differences. Timing columns are nanoseconds.
Peak RSS is KiB. Node-local artifacts are under
`target/performance/070d211/raw/{park,cycle,issue}-c6` with executable
hashes, stdout and per-process samples. The simulated host never touches
remote storage.

| Control | Baseline | Shared |
| --- | ---: | ---: |
| Park, metered, 8 parked peers, 32 batches on one owner | 6.16 µs | 1.04 µs |
| Park, metered, 8 parked peers, 8 batches on 8 owners | 3.33 µs | 1.24 µs |
| Park, unmetered, 64 inactive, 8 parked, 8 batches on one owner | 670 ns | 514 ns |
| Concurrent metered, fixed threads, 8 workers | 5.20 ms | 4.84 ms |
| Concurrent metered, fixed threads, 16 workers | 8.82 ms | 6.80 ms |
| Concurrent metered, Tokio, 8 workers | 5.13 ms | 4.34 ms |
| Concurrent metered, Tokio, 16 workers | 7.76 ms | 5.15 ms |

[Park](pulls-park.csv) times synchronous poll and pause against unchanged
queues, 4,096 times, with host drain after timing. First completion
advanced every live wait on both builds. This counts waiter observations. OS
wakeups can differ. Issued counts, row IDs and final zero charges
were checked. The host accountant allowed every reservation. The
32-batch case held 4 MiB including rounded credit. Separate pressure tests
cover refusal during handoff, simultaneous waits before denial and exact
replay. The original per-deque prototype regressed distributed parking by
11–16%. Allowing several first parks to build competing scan-wide groups
also left fixed-thread gains inconclusive. Both versions were discarded.

[Concurrent](pulls-cycle.csv) measures the entire 64-page diagnostic
including runtime creation, worker polling, interval logging, result
validation and teardown. Each worker is a thread on the fixed host or a
task on a two-thread Tokio runtime. Every trial required eight waves of
eight disjoint 64 KiB reads at 30 ms plus transfer time, 4 MiB total.
The harness advances logical time only after all live workers park.
The mixed matrix took 1.370 → 1.094 CPU seconds and 663 → 591 ms wall
per process. Peak RSS was 20,788 → 20,904 KiB. Single-worker changes
and the unmetered concurrent results were inconclusive. The unmetered
Tokio 8-worker interval includes a slowdown of 8%. These measurements
do not establish a change in SQL throughput.

[Issue](pulls-issue.csv) times take_reads after a single timed park.
The first six blocks showed slower admission across the matrix including
unmetered trials. With eight peers, no inactive workers and 32 metered
batches, the paired change was +1.07 µs on 29.74 µs. A separate
[ten-block repeat](pulls-issue-repeat.csv) in `raw/issue-repeat6` gave
29.93 → 30.19 µs in that case. Small admission costs persist in some
metered cases. Each wave now locks the group to find its live sponsor.
The repeat took 1.121 → 1.107 CPU seconds per process including setup
and drain. Both builds peaked at 21,192 KiB. A single park followed by
immediate issue has little opportunity to reuse registrations.

## Profiles and reproduction

Software CPU samples at 499 Hz with frame pointers attributed 36% of
baseline park samples to repeatedly retaining per-batch waits. Shared
join accounted for 6.4% afterward. Steal probes and waiter registration
were each about 9%. The principal thread had 3,448 and 1,772 samples.
Median gaps were 2.00 and 2.13 ms, maxima 7.81 and 5.21 ms. Neither
recording reported lost samples. Perf missed five short-lived thread
opens in the candidate. Thread coverage during untimed drain is incomplete.
Median runnable delay for the 32-batch timed loops was zero. These traces
do not identify off-CPU causes. See `traces/c0f-park` and `traces/c6-park`
with perf data and samply imports. The profile control predates adding
the separate concurrent test.

Use scripts/paired.py with the saved worker_matrix binaries and these
case arguments. The issue control repeats the short variant to expose
time shifted to the driver.

```sh
--prefix park --keys metered,inactive,parked,batches,owners --metric ns \
  -- --ignored --exact coordination::park_matrix --nocapture
--prefix cycle --keys host,metered,workers --metric ns --blocks 10 \
  -- --ignored --exact coordination::concurrent_pulls --nocapture
--prefix park --keys metered,inactive,parked,batches,owners --metric admit_ns \
  --env SCANDAL_PARKS=1 --env SCANDAL_REPEATS=12 \
  -- --ignored --exact coordination::park_matrix --nocapture
```
