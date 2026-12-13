# Dispatch with many independent objects

A global driver often wants a single read. Previously each attempt scanned
every seeded stripe, copied the active ones and sorted by pass, age and key.
The directory now keeps that order as eligibility changes. An ordinary hit
examines at most eight ranks, plus the tree descent. A saturated driver can
return before taking the lock. The one-member transfer stores its key inline.

## What the driver owns

A drain owns no queue positions. It observes the current membership number,
copies a page, unlocks the directory and checks each identity under the
stripe lock. Only then can an offer take a ticket. A reprice moves a live
membership forward. A newly eligible pass gets a fresh number, even if its
object and stripe match an earlier page. Once the driver needs another page
it records visited identities and checks for repeats on reordered ranks.
There is no pop-and-republish step that could hide a stripe from another
session.

Active index space scales with eligible passes. A parked stripe retains
both ages in demand. A drain may remember as many IDs as initially active
passes. The page size bounds returned candidates. A refill may still scan
many new or moved entries under the lock. A scoped miss can visit every
active stripe and search unrelated tickets. Adversarial concurrent repricing
can move visited ranks past successive cursors and cause repeated scans.

The byte window still permits eight bypasses of a blocked head in one
stripe. Once the large request fits, the existing single-stripe test issues
it on the next drain. There is no cross-object wait bound. For example,
staggered 64-byte requests can keep a 128-byte window from ever emptying.
The next fairness experiment should compare reservation for an aged
cross-object head with the useful throughput lost while draining credit.

## Paired controls

The engine baseline is develop `070d2115816e49d1b6ba4d0c3db293e5efae12a0`.
Commit `c424950` adds just the controls. The candidate is `af8fafa`.
The Linux KVM host exposes two sockets with eight physical cores each,
two threads per core, 32 logical CPUs and two NUMA nodes. Both sides used
Ohm 1.100.0-16, the locked workspace dependencies, frame pointers and the
samply profile with 16 codegen units, line tables and incremental compilation
disabled. Runs used two warmups per executable followed by six randomized
ABBA or BAAB blocks, seed 9721. Each process contributes one median per case.
The paired interval in the CSV inverts a sign test on block differences.
With six independent blocks the full observed range gives 96.875% coverage.
Short intervals across repeated runs on one VM do not establish tail latency.

| Operation | Baseline | Candidate |
|---|---:|---:|
| Global issue one of 1 | 495 ns | 483 ns |
| Global issue eight of 16 | 3.34 µs | 2.87 µs |
| Global issue one of 256 | 6.60 µs | 0.77 µs |
| Scoped issue last of 256 | 36.38 µs | 33.62 µs |
| Scoped miss across 256 | 36.06 µs | 33.26 µs |
| Global issue one of 4,096 | 131.73 µs | 2.37 µs |
| Global issue 64 of 4,096 | 241.33 µs | 88.20 µs |
| Eight byte-blocked ahead of one, 4,096 objects | 132.21 µs | 2.71 µs |
| Globally saturated, 4,096 objects | 26.39 µs | 40 ns |
| Scoped miss across 4,096 | 1.61 ms | 1.32 ms |

The last comparison is noisy and its paired interval includes zero. A
scoped index would have to follow subscription transfer and withdrawal.
Measure scoped misses in live hosts before adding one. In a separate
saturation-only experiment, checking global credit first took the 4,096
case from 25.09 µs to 35 ns. The first ordered prototype moved an issued
stripe twice and regressed the eight-of-16 case by 9%. Combining age and
eligibility at the existing reconciliation point removed that extra move.

The entire dispatch matrix used 1.99 → 1.70 process CPU seconds with
38,496 → 37,798 KiB peak RSS. The subscription matrix used 862 → 846
CPU ms. Checked wall time per unshared read increased from 2.058 to
2.091 µs at width one. At width 512 it fell from 1.413 to 1.320 µs.
Pre-issue withdrawal kept one GET per wave, post-issue withdrawal kept the
original width and all reservations drained. The isolated inline-storage
experiment reduced total subscription CPU by 1.5%, with the clearest
improvement at widths 64 and 512. The one-read case alone was inconclusive.

## SQL and profiles

Warm file-backed DataFusion, 8 partitions, SF1 and 10 million ClickBench
rows. The six engines consume the same query result. The harness checks
the results of the measured executions. Each warm sample is the median of
three iterations after the fresh session. These are milliseconds to the
final result with rule-enabled Scandal. The native columns are the
corresponding parquet-rs and Vortex integrations.

| Query | Native Parquet | Scandal Parquet | Native Vortex | Scandal Vortex |
|---|---:|---:|---:|---:|
| Q6 | 80.19 | 39.88 | 16.68 | 13.30 |
| CB-Q2 | 12.82 | 14.23 | 11.11 | 7.14 |
| CB-SUM | 5.25 | 4.98 | 5.46 | 2.88 |
| CB-AVG | 10.45 | 12.06 | 6.53 | 5.18 |

The entire process went from 2.084 to 2.105 seconds wall, 9.12 to 9.05
seconds CPU and 261,858 to 258,590 KiB peak RSS. This includes all six
readers. There is no evidence here for a general SQL speedup. The Parquet
gaps on CB-Q2 and CB-AVG need filter and aggregate profiles.

A further 12 blocks of Q6 and CB-SUM with seed 734 did not reproduce a
CB-SUM slowdown. Q6 did show a possible regression. The Vortex paired
delta with rules was +0.53 ms [0.09, 0.74] on 12.43 ms. The Parquet delta
was +3.14 ms [−0.32, 4.65] on 37.03 ms. Neither interval resolves the
3% threshold. Native Vortex also varied. Compare single-worker and
eight-worker admission, physical reads and decode CPU when testing the
payload window, keeping the same inputs. Treat local file timings as
warm page-cache measurements.

The dispatch CPU profile used perf at 499 Hz with cpu-clock:u and frame
pointers. Samples cover the entire global one-read wave on 4,096 objects
including settlement and replacement. On the starting engine 71% of
samples were in sorting. The candidate eliminated sorting, with dispatch
at 9.8%, completion at 9.5% and offer commit at 7.4% self time. The two
recordings used different loop lengths to collect 1,268 and 1,361 samples.
Both reported zero lost samples, 2.004 ms median gaps and at most 4.04 ms
between successive samples. No prolonged gap appears in this single-thread
CPU control. Perf warned about the first addr2line record, so these are
symbol-level observations. Both traces also imported into Samply.

| Next experiment | Evidence | Prediction |
|---|---|---|
| Independent payload overlap | One worker needed 64 simulated waves without merging and 8 with a 1 MiB merge maximum on disjoint reads | An independent logical window should keep eight reads outstanding in either case |
| Packed resident filter | 256 filtered batches produced 512 compute tickets on a single packed leaf per batch | Reusing a legal single decode should remove the second ticket |
| Scoped search | The 4,096-object miss still takes over 1 ms | An index is useful only if many unrelated subscriptions share the same live driver |

The transport model issues on global quiescence and gives each read its
own 100 MiB/s plus 30 ms latency. The disjoint control transferred exactly
4 MiB in 64 requests either way, in 1,960 or 245 simulated ms. Fixed
threads and a two-thread Tokio pool both reproduced the difference with
one logical worker. This measures the opportunity for overlap. A real
shared bandwidth bottleneck can reduce the gain.

## Reproduction

[All summary measurements](dispatch.csv) include dispersion and paired
intervals. The node-local archive is `target/performance/070d211` on
scandal-gcp. It contains `manifest.txt`, `fixtures.sha256`, `traces/`
and `raw/{directory-d8,wave-d8,sql-d8,sql-d8-repeat}` with binary hashes,
per-process stdout and stderr, order and wait4 measurements. The checked
wave timer includes verification. Dispatch issue time excludes it.
Contended waves include the competing scoped driver through its join.

Build both revisions in sequence with the same target and save the
executables between builds. Use the following targets with the profile
overrides above and the repository's local toolchain setup.

```sh
cargo +ohm build --locked --profile samply -p scandal -p scandal-bench -p scandal-datafusion \
  --features scandal-bench/taxi-s3,scandal/tokio,scandal-datafusion/probe,scandal-datafusion/iceberg \
  --test subscription_cost --test worker_matrix --bench datafusion_tpch_clickbench
python3 scripts/paired.py --base "$A/subscription_cost" --candidate "$B/subscription_cost" \
  --output directory --prefix dispatch --keys drain,objects,parked,width,rounds,issued --metric issue_ns \
  -- --ignored --exact sparse_dispatch --nocapture
python3 scripts/paired.py --base "$A/subscription_cost" --candidate "$B/subscription_cost" \
  --output waves --prefix wave --keys columns,mode,waves,issued --metric total_ns \
  -- --ignored --exact subscription_lifetimes --nocapture
"$B/worker_matrix" --ignored --exact overlap::disjoint_reads --nocapture
"$B/worker_matrix" --ignored --exact perf::resident::resident_matrix --nocapture
python3 scripts/paired.py --base "$A/datafusion_tpch_clickbench" --candidate "$B/datafusion_tpch_clickbench" \
  --output sql -- --sf 1 --cb-rows 10000000 --df-pushdown-filters true --first-batch \
  --store nvme --partitions 8 --iters 3 --query Q6,CB-Q2,CB-SUM,CB-AVG
```
