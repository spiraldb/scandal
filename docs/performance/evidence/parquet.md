# Parquet scheduling boundaries with delayed transfers

Each scan uses a fresh memory-backed file with overlapping 30 ms waits and
one FIFO link capped at 16 MiB/s. The pump admits up to 16 physical reads,
serializes their transfer time after RTT and wakes on new demand. Each
run checks that the final completion respects the link limit. This is a
controlled delayed store. It does not measure NVMe or cloud performance.

[700 timing runs](parquet.csv) cover ten shuffled repetitions of 70
configurations on a shared node. Pair on trial ID and vary one factor.
A separate build recorded [66 decoder samples](parquet-decodes.csv) and
[ten startup traces](parquet-startup.csv). All scans verified the complete
sorted row-ID multiset against scalar evaluation, including validity,
projection width, no reads of unused column data, completion of issued
transfers, zero scheduler credit and zero reservations at teardown.

## How much does worker count help?

Default means no explicit row target. The worker count changes while the
format's worker hint stays fixed. Each worker executes its own handed-off
compute tasks. Wall time starts at a barrier after footer open, scan
construction and worker registration. It ends at the last Done before
sorting. First output includes materialization. CPU sums worker and pump
thread CPU. Rate uses emitted rows. Median reads, CPU and rate accompany
p50 / p95 latencies in ms. With ten trials, the interpolated p95 is
descriptive and sensitive to a single slow observation.

| Case | Target | Workers | Reads | First ms | Wall ms | CPU ms | Rows/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Aligned | default | 4 | 6 | 47.1 / 50.7 | 60.8 / 61.2 | 3.7 | 457,823 |
| Aligned | 256 | 4 | 180 | 31.6 / 235.6 | 365.6 / 373.9 | 42.8 | 76,146 |
| AlignedA | default | 4 | 6 | 47.5 / 51.4 | 61.0 / 62.2 | 3.9 | 456,042 |
| AlignedA | 256 | 4 | 180 | 31.8 / 32.0 | 365.9 / 368.7 | 45.7 | 76,082 |
| Dictionary | default | 4 | 7 | 46.4 / 47.1 | 53.9 / 54.5 | 4.1 | 516,558 |
| Dictionary | 256 | 4 | 181 | 32.0 / 85.7 | 366.3 / 371.8 | 41.9 | 76,006 |
| Misaligned | default | 1 | 6 | 47.2 / 47.4 | 61.0 / 61.1 | 3.1 | 456,395 |
| Misaligned | default | 2 | 6 | 48.3 / 50.7 | 61.1 / 61.4 | 3.4 | 455,819 |
| Misaligned | default | 4 | 6 | 49.9 / 50.9 | 61.1 / 61.4 | 3.7 | 455,459 |
| Misaligned | default | 8 | 6 | 49.3 / 51.3 | 61.3 / 61.6 | 4.5 | 454,330 |
| Misaligned | 256 | 1 | 180 | 31.7 / 32.0 | 366.7 / 368.6 | 28.8 | 75,922 |
| Misaligned | 256 | 2 | 180 | 31.8 / 152.7 | 365.9 / 371.3 | 35.1 | 76,091 |
| Misaligned | 1024 | 4 | 90 | 33.0 / 85.2 | 188.4 / 190.8 | 25.9 | 147,753 |
| Misaligned | 256 | 4 | 180 | 32.2 / 150.1 | 366.3 / 368.8 | 47.5 | 75,997 |
| Misaligned | 4096 | 4 | 24 | 37.5 / 38.4 | 73.3 / 74.2 | 10.0 | 379,568 |
| Misaligned | 256 | 8 | 180 | 224.1 / 246.3 | 368.4 / 382.2 | 68.3 | 75,571 |
| Satisfied | default | 4 | 40 | 31.4 / 31.5 | 95.2 / 95.3 | 12.5 | 161,419 |
| Satisfied | 256 | 4 | 60 | 31.5 / 31.7 | 125.2 / 125.7 | 16.7 | 122,640 |
| Wide | default | 1 | 6 | 230.0 / 230.3 | 260.7 / 261.3 | 6.1 | 921 |
| Wide | default | 2 | 6 | 230.0 / 230.4 | 261.2 / 262.3 | 6.7 | 919 |
| Wide | default | 4 | 6 | 229.7 / 230.2 | 261.9 / 262.4 | 7.1 | 916 |
| Wide | default | 8 | 6 | 229.3 / 230.4 | 262.1 / 263.4 | 7.5 | 916 |
| Wide | 256 | 1 | 300 | 32.9 / 33.2 | 602.8 / 603.4 | 54.0 | 398 |
| Wide | 256 | 2 | 300 | 33.1 / 33.5 | 602.9 / 604.9 | 77.6 | 398 |
| Wide | 256 | 4 | 300 | 33.3 / 493.8 | 602.8 / 612.0 | 103.8 | 398 |
| Wide | 256 | 8 | 300 | 486.0 / 497.7 | 605.7 / 612.4 | 152.7 | 396 |

At four workers the 256-row target added a median 305.2 ms to Misaligned
completion and 341.1 ms to Wide compared with default. The ten paired
differences ranged from 304.6 to 308.7 ms and 339.3 to 355.5 ms respectively.
First output favored 256 by median 17.6 and 195.9 ms, but the worst pairs
lost 199.1 and 267.4 ms. In 40 unchanged-binary pairs (Repeat vs Base,
four workers), the median absolute difference was 0.67 ms for completion
and 0.96 ms for first output. Startup differed by as much as 464.1 ms.
The first-output tail is too unstable to claim a general startup win.

## Why can a busy pump still deliver output late?

At 256 and four workers, the median average number of pending reads was
15.0 for Misaligned and 15.6 for Wide. Median wall time with **no** pending
read was just 1.1 ms for each. Workers spent 97.5% and 96.5% of the
available worker time parked on waiters. More workers mostly added CPU.

The Wide startup trace at eight workers localized one gap. All ten scans
issued 300 reads and decoded 400 pages. In trial 2 the pump issued 120 A
reads and 120 B reads before the first projected row-ID read. The first
payload request went out at 469.84 ms and completed at 500.18 ms. The
first output followed at 500.34 ms. Through that first output the mean
pending count was 15.82 and 96.3% of worker time was parked. In the other
nine traces only 3–12 reads preceded the first payload request. It went
out by 1.53 ms and output arrived by 34.72 ms. This identifies transfer
order as a startup constraint. It does not establish when each request
became ready or why the scheduler chose that order. No tuning was applied.

Pending count integrates issue-to-completion intervals divided by time
to last completion. Busy time uses their union through last Done. Park
intervals can include wakeup delay and spurious wakes. These host events
do not separate lock contention from run queue latency.

## Change one factor

* **Physical cuts.** AlignedA changes only A from 384 to 512 rows per
  page relative to Misaligned. At 256 and four workers, repeats fell from
  40 to zero and bytes from 558,960 to 496,320. Reads stayed at 180 and
  completion moved by under 1 ms. Satisfied keeps disjoint 384-row runs
  in alternating pages. Its 60 transferred data pages required 40 default
  reads and 60 at 256. Both transferred 246,960 bytes.
* **Worker locality.** The four-worker traces at 256 had 34 extra
  (worker, page) pairs on Misaligned and 119 on Wide. There were also
  6 and 21 repeats within a worker. One worker still repeated all 40
  and 140 respectively, as in the [ordered attribution](repeats.md).
  At default these layouts repeated just one A page each. Dictionary
  made 61 codec calls at default and 62 at 256, including one repeat.
  These are individual diagnostic observations.
* **Index residency.** A 64 KiB footer padding field keeps page indexes
  outside the footer prefetch on both files. Cold opens the footer only.
  Every cold scan made five additional index reads, adding 5,486 bytes
  for Misaligned or 20,462 bytes for Wide. Across 160 pairs the median
  completion penalty was 31.1 ms.
* **Host output.** Chunk slices output before materializing at most
  128 rows at a time. At four workers, Misaligned produced 218 chunks
  instead of 2 at default, and 240 instead of 60 at 256. Across all 80
  pairs the median wall change was +0.15 ms, below the unchanged-pair
  noise. The scan target and projection stayed fixed.
* **Segment pressure.** Tight sets a 256 KiB soft target in place of
  64 MiB. At four workers default Misaligned peak read concurrency fell
  from 6 to 3 and median completion rose from 61.1 to 151.9 ms. At 256,
  Wide's mean outstanding count fell from 15.6 to 10.4 and median wall
  rose from 602.8 to 949.4 ms. The slowest trial was Tight Wide, 256,
  eight workers, 343 reads and 1,017.4 ms.

The segment target allows demand to exceed capacity to guarantee progress.
Pump samples exceeded it on 81 of 160 Tight scans, reaching 3,447,636 bytes.
A sample can miss shorter peaks. The independent accountant peaked at
4 MiB across all scans. It records reservations without imposing a hard
cap. Peak process RSS including file generation ranged from 29,428 to
47,580 KiB. Minimum system MemAvailable before a trial was 125,332,696
KiB. No transfer completed after the last worker in these runs. Full scans
do not exercise cancellation waste. This experiment does not evaluate
a policy change, native-reader parity, rollout or rollback.

## Hard limits and engine output chunking

[Two invariant tests](../../../crates/scandal-parquet/tests/predicate_work/delayed/limits.rs)
use the same delayed pump with one ordered worker and no host slicing.
These checks are separate from the timing samples above. Both passed
17 consecutive CI-profile runs.

* **Hard host limit.** The Misaligned scan kept the 64 MiB segment
  target. With a 512 KiB host cap, the accountant rejected rounded
  requests, then admitted the exact sizes. Peak charges reached 498,276
  bytes and all 27,840 matching row IDs arrived in order. A 192 KiB cap
  let some reads through, peaked at 192,852 bytes and returned the
  accountant's error. In both cases the pump drained every issued read
  and the scan released all active, resident and host charges. The cap
  covers grants through the external accountant. Process RSS includes
  additional allocations.
* **Engine chunking.** The scan binds `ScanOptions::with_chunking` to
  [UNNEST output](../../../crates/scandal/src/scan/driver/shared_scan.rs).
  The flat projection in the timing matrix uses host slicing. A separate
  Parquet file contains lists of 257 and 43 values separated by an empty
  list and a null list. With `Chunking::Aligned`, a 1,024-row maximum gave
  one engine batch of 300 values. A 128-row maximum gave three batches,
  the largest containing 128 values. Both read identical physical ranges,
  dropped the empty and null parents, and produced exactly 0 through 299
  in order. This checks the delivery contract on nested data only.

Run the focused checks in the trusted Ohm shell.

```sh
cargo +ohm test --profile ci --locked -p scandal-parquet --test predicate_work \
  -- delayed::limits --nocapture --test-threads 1
```

## Reproduce

Use the trusted Ohm shell. Save each executable path printed by Cargo.
Run the timing and diagnostic binaries separately. The diagnostic CPU
set uses four physical cores and their siblings. The timing CPU set uses
nine physical cores. The host was shared, including during the diagnostics.

```sh
cargo +ohm --config profile.samply.codegen-units=16 --config profile.samply.debug=false \
  test --profile samply --locked -p scandal-parquet --test predicate_work --no-run
taskset -c 0-2,4-9 python3 scripts/evidence_parquet.py "$timing" > parquet.csv
cargo +ohm --config profile.samply.codegen-units=16 --config profile.samply.debug=false \
  test --profile samply --locked -p scandal-parquet --test predicate_work --features page-trace --no-run
taskset -c 10,12-13,15,26,28-29,31 python3 scripts/evidence_parquet.py "$diagnostic" --diagnostic > parquet-decodes.csv
taskset -c 10,12-13,15,26,28-29,31 python3 scripts/evidence_parquet.py "$diagnostic" --timeline > parquet-startup.csv
```
