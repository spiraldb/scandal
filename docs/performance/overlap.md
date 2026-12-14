# Independent payload overlap

The scheduler already prices a worker's share of the physical byte
window and reclaimable input memory. It now uses that check for all
storage profiles. The separate byte target derived from the first
object's maximum merged extent is gone. So are its completion and
stall callbacks. Polling without progress can no longer grow a target.

A worker may overlap work on several subtrees after observing payload I/O. The local count
includes ready work and pending morsel continuations, since a private
probe can become a read without another claim. Metadata opens use the existing
discovery allowance. There is a 128-subtree bound on ordinary lookahead,
and an unobserved adaptive filter starts with at most two subtrees.
LIMIT suppresses payload lookahead. The earliest required input and
the first ready region behind pending opens keep their progress paths.
Cold-filter and LIMIT decisions do not grant permission to reorder a
checked reduction.

Physical slots and byte reservations still belong to the I/O scheduler.
The worker checks estimated bytes before a claim, so a single subtree can
overshoot its advisory share. Unlimited I/O has a 16 MiB fallback.
Explicit limits with a budget can provide more. A subtree may need several
requests and a request can satisfy several subtrees. In particular, a
single transport slot can still merge four adjacent pages. The experiment
holds the latency profile fixed. Where an adapter supplies no profile,
merge distance can still affect inferred latency and therefore fusion or
fair sharing.

## Simulated transport

The baseline is [the dispatch change](dispatch.md) at `e8771e4`. The
candidate is `63b2d3c`. Run the ignored `overlap::disjoint_reads` in the
optimized worker matrix. Each of 64 partitions has one row and a 64 KiB
payload. The driver issues only when all live workers are parked. CPU is
instantaneous in model time. Each read takes 30 ms plus its own transfer
time at 100 MiB/s. Limits are eight physical reads and 8 MiB.
The test checks all row IDs, page ownership, useful bytes, physical bytes
and the final drain. The Tokio pool has two OS threads.

| One logical worker | Baseline waves | New waves | Baseline ms | New ms | New GETs |
|---|---:|---:|---:|---:|---:|
| 32 MiB stride, merging disabled | 64 | 8 | 1,960 | 245 | 64 |
| 32 MiB stride, 64 KiB maximum | 11 | 8 | 337 | 245 | 64 |
| 32 MiB stride, 1 MiB maximum | 8 | 8 | 245 | 245 | 64 |
| Adjacent, 256 KiB maximum | 6 | 2 | 162.5 | 65 | 16 |
| Adjacent, 1 MiB maximum | 3 | 1 | 120 | 40 | 4 |
| Adjacent, 8 MiB maximum | 1 | 1 | 70 | 70 | 1 |

For disjoint reads with merging off, both hosts delivered the first row
at 30.625 simulated ms. Previously each interval left seven usable slots
idle and no requests queued despite independent unread partitions.
One worker now matches the eight-worker result. Physical credit peaks at
512 KiB versus 64 KiB before. The larger queue is intentional. All 4 MiB
are required here. This trace says nothing about cancellation waste on a
selective scan.

| Start ms | Workers parked | CPU work ready | Queued reads | In flight | Free slots | Free MiB |
|---|---:|---:|---:|---:|---:|---:|
| 0.0 | 1 | 0 | 56 | 8 | 0 | 7.5 |
| 30.625 | 1 | 0 | 48 | 8 | 0 | 7.5 |
| 61.25 | 1 | 0 | 40 | 8 | 0 | 7.5 |
| 91.875 | 1 | 0 | 32 | 8 | 0 | 7.5 |
| 122.5 | 1 | 0 | 24 | 8 | 0 | 7.5 |
| 153.125 | 1 | 0 | 16 | 8 | 0 | 7.5 |
| 183.75 | 1 | 0 | 8 | 8 | 0 | 7.5 |
| 214.375 | 1 | 0 | 0 | 8 | 0 | 7.5 |

Swapping the merge settings on alternating remote and 50 µs local
objects gave the same eight waves and 122.78 simulated ms. A first
prototype capped pending subtrees by physical concurrency and prevented merging
with a single slot. A second, fixed 1 MiB target took 160 ms instead of
70 ms on the largest adjacent case. Both were discarded. The [transport
matrix](overlap.csv) includes that second prototype and both host models.

## DataFusion controls

The SQL benchmark now uses 30 ms for simulated S3, 100 MiB/s shared
bandwidth and a 3 MiB token bucket. Each trial starts with a fresh
bucket and simulated HEAD operations. The CLI accepts `--store s3` or
`--store s3_30ms`. Older results labeled `s3_50ms` are historical.
This changes only the benchmark. The paired builds used an identical
benchmark source with those constants on both revisions. The runs used
the profile, fixture hashes, rule settings, and randomized blocks from
[the dispatch experiment](dispatch.md).

The four-query warm local suite took 2.022 → 2.065 process wall seconds,
8.786 → 8.809 CPU seconds and 259,452 → 259,614 KiB peak RSS. The
process includes the native controls. Q6 with Parquet rules was 39.44 →
39.51 ms. With Vortex rules it was 12.64 → 13.26 ms, with a paired
interval crossing zero. CB-Q2 with Parquet rules warranted a repeat.

Twelve additional CB-Q2 blocks with four warm iterations per process
and seed 221 gave 14.47 → 14.24 ms for rule-enabled Parquet. The interval
still spans −6.4% to +4.5%. The first slowdown did not reproduce.
For Vortex with rules the repeat was 7.05 → 6.68 ms.

Q6 on the shared 30 ms simulator used one warm iteration after the
fresh session per process, six blocks. Medians can be fractional.
All measured results were checked.

| Reader | Baseline ms | Candidate ms | GETs before / after | MiB before / after | Peak reads before / after |
|---|---:|---:|---:|---:|---:|
| Native Parquet | 991 | 989 | 196 / 196 | 45.83 / 45.83 | 8 / 8 |
| Scandal Parquet with rules | 510 | 514 | 51.5 / 52 | 50.04 / 50.35 | 26 / 26 |
| Native Vortex | 496 | 490 | 27.5 / 29 | 34.82 / 34.25 | 10 / 11.5 |
| Scandal Vortex with rules | 385 | 381 | 107.5 / 106.5 | 37.08 / 36.31 | 43.5 / 40.5 |

The two Scandal intervals include zero. Q6 already issued many
concurrent reads, so the single-worker disjoint improvement does not
predict a similar SQL gain. Shared throughput, returned bytes and
HEAD behavior all matter. Native readers issued one HEAD, while
Scandal issued none during measured execution. The Scandal readers
both returned more physical bytes than their native counterparts.
Use per-range attribution before adjusting gap limits. The full
six-reader process took 7.049 → 7.010 seconds wall and 3.504 → 3.531
seconds CPU. Peak RSS was 284,610 → 285,952 KiB.

[Paired statistics](overlap-sql.csv) include first output, final results,
process CPU and memory, and the simulator counters. The local archive
under `target/performance/070d211/raw` contains `s3-o3`, `nvme-o3` and
`nvme-o3-repeat`. Use the same paired command as [dispatch](dispatch.md),
applying the benchmark model to both builds, with `--store s3 --query Q6
--iters 1` for the simulator. No real network operations are modeled by
the logical transport test. Neither control measures an actual S3 service.
