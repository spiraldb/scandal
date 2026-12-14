# Physical Vortex qualification

[Raw scans](vortex-samples.csv) and [paired summaries](vortex-summary.csv)
cover an 82,311-row Vortex file. The filter keeps `a >= 21017 AND
(b < 19001 OR b >= 35000)`, projecting the unique row number `a`.
The two separated regions have irregular edges. Each run sorts all 45,295
output values after timing and requires exact equality with the scalar
oracle, including multiplicity. The harness verifies the footer's data
segment lengths, zone cuts and final partial chunks.

## Delayed reads with the native default

Removing the explicit native split cap changed the conclusion at low worker
counts. With one worker and cold zones, the tight Scandal scan beat capped
native (300.67 vs 423.74 ms) and lost to default native (132.65 ms).
Across **all 48 normal-budget comparisons** Scandal finished earlier than
default native. Default native finished earlier in **all 48 tight-budget
comparisons**. Only Scandal had a host reservation budget.

The [follow-up samples](vortex-splits.csv) repeat the three readers in all
six possible orders at each worker count, zone state and budget. All 288
scans passed answer and cleanup checks. The table gives median completion
in milliseconds with cold zones. The [summary](vortex-splits-summary.csv)
also gives first output, p95, throughput, reads and paired Scandal/native
time ratios. `native` means the worker-count cap. `uncapped` means native
v1's default of four splits per CPU reported by available parallelism, with
no explicit global split cap. The same 16-read transport limit applies to all.

| Workers | Normal Scandal | Native default | Native capped | Tight Scandal | Native default control | Native capped control |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 75.82 | 132.83 | 423.83 | 300.67 | 132.65 | 423.74 |
| 2 | 76.33 | 133.74 | 260.99 | 241.86 | 132.87 | 261.07 |
| 4 | 77.10 | 132.08 | 194.62 | 412.89 | 132.59 | 194.64 |
| 8 | 73.86 | 132.59 | 132.73 | 361.36 | 132.48 | 132.90 |

At one worker in the normal cold case, removing the native cap raised
median peak reads from two to six and eliminated three repeated segment
transfers. At eight workers the two native settings had the same median
read count, bytes and peak concurrency. At four workers with warm zones,
Scandal took 45.06 ms against 69.96 ms for native default. Tight Scandal
took 299.49 ms against 70.07 ms. Compare readers within this follow-up
because its CPU set and binary differed from the original sweep.

## Baseline with capped native splits

All 396 pairs passed the answer checks and returned all tracked reservations.
Reader order reversed on alternate trials. The table reports cold zone maps
and normal budgets, with each cell showing **Scandal / capped native**. The
[summary](vortex-summary.csv) includes first output, throughput in millions
of input rows per second and the range of paired completion ratios.
With six trials the nearest-rank p95 is the largest observation.

| Storage | Workers | p50 ms | p95 ms | Million input rows/s |
| --- | ---: | ---: | ---: | ---: |
| Resident | 4 | 1.74 / 0.93 | 2.33 / 1.16 | 47.45 / 88.10 |
| Buffered NVMe | 4 | 1.86 / 1.34 | 2.08 / 1.49 | 44.25 / 61.63 |
| Delayed | 1 | 75.22 / 422.57 | 76.66 / 423.69 | 1.09 / 0.19 |
| Delayed | 2 | 75.39 / 259.37 | 76.78 / 261.93 | 1.09 / 0.32 |
| Delayed | 4 | 76.71 / 191.73 | 77.22 / 194.09 | 1.07 / 0.43 |
| Delayed | 8 | 75.49 / 131.73 | 78.44 / 132.86 | 1.09 / 0.62 |

At four workers with cold zone maps, Scandal used more CPU on the resident
scan (5.53 vs 2.43 ms median) despite reading fewer bytes (1.06 vs 1.22 MB).
On delayed storage it finished earlier despite reading more (1.32 vs
1.06 MB). Median peak concurrency was ten vs four. Scandal kept at least one
read outstanding for 97.8% of elapsed time and native for 99.4%. The split
cap is important here. A read in flight includes latency and does not imply
the link was busy transferring bytes.

Budget pressure reversed the delayed result at four workers. Scandal's median
peak concurrency fell from ten to four and repeated data segment transfers
rose from zero to nine. First output moved from 69.23 to 166.83 ms and
completion from 76.71 to 428.94 ms (native control 194.55 ms). The slowest
trial took 523.11 ms, with reads outstanding for 520.22 ms, ten repeats and
0.102 ms maximum reported pump wake-to-dispatch lag. The largest tight
reservation in any trial was 1,023,408 bytes.

With four workers, warm zones and resident data, Target256 still transferred
the same median 1,055,552 bytes. Median completion rose from 1.57 to
15.60 ms. On buffered NVMe the same change raised median repeats from
zero to seven. The largest cancelled request volume was 1,639,120 bytes
in one cold-zone Target256 local scan. On cold-zone resident data,
Unbatched increased median batches from five to eight and ZoneCut retained
the same median twelve requests.

These small diagnostic runs on a shared Xeon VM show tradeoffs under fixed
conditions. The local and pressure results give no basis for promotion.
The experiment kept the existing ordering policy. It did not exercise a
policy rollback.

## Replaying the hard ceiling

With cold zone maps, one worker, 30 ms delay and **512 KiB for both
limits**, six of six optimized runs and five of six CI-profile runs returned
`host reservation exceeded (426896 + 98376)`. This requested 525,272 bytes,
984 over the hard ceiling. One run completed and returned the correct
45,295 rows. All twelve passed cleanup checks, including the rejected runs.
A denial is a scan error, so the 512 KiB hard configuration does not meet
the qualification gate. The measured Tight runs use more host headroom.

## Controls

* Both readers start with the same footer. Cold means no cached zone maps.
  Warm supplies the same two raw maps and checks that no transfer touches
  either. Each scan starts with fresh payload state. Data segments span
  12,288 and 20,480 rows, with zones of 8,192 and 12,288 rows. ZoneCut
  changes only the first zone size to 16,384.
* The baseline native reader uses Vortex v1 at
  `f76cabae2ba99fb8d7291ffa7b9dd59b1b2e712f` with unordered splits
  capped at the worker count and one result stream. Scandal runs
  `VortexLazyTableFile` with one `ScanArrayStream` per worker on a shared
  Tokio pump. Both use 1, 2, 4 or 8 Tokio runtime threads, plus the runtime's
  blocking pool for files. The native split cap affects read-ahead.
* The default Scandal scan uses natural scheduling and the host's default
  8,192-row batch target. Target256 caps scheduling windows at 256 rows.
  Unbatched changes only the host target to one row, allowing each input
  batch to pass through. Each variant runs at four workers. The native
  baseline is repeated unchanged for these Scandal controls.
* Normal uses 64 MiB for both the segment target and hard host ceiling.
  Tight uses a 512 KiB soft target with a 1 MiB hard ceiling. The global
  pioneer can exceed the soft target for progress. A preliminary 512 KiB
  **hard** ceiling rejected a cold delayed scan with one worker. The host
  accountant returned `host reservation exceeded`. The initial harness
  propagated that error before checking cleanup. The replay below waits for
  all stream tasks, drops the scan, waits for pump settlement and requires
  zero active partitions, in-flight transfers, segment bytes and host charges
  before accepting a rejection. The lower ceiling remains unqualified.
  Reservation accounting includes rounded host grants (4 MiB for the normal pool).
  It excludes decoded cache and process memory. Native has no matching
  memory accountant. Zeroes for native budget, reservations and dispatch
  lag mean unavailable.
* Each reader uses the same instrumented `VortexReadAt` with a concurrency
  limit of 16 and no gap coalescing. Resident slices a byte buffer. Local
  uses buffered `FileReadAt` on a newly written and synced temporary file
  on the NVMe RAID at `/mnt/nvme`. OS cache persists. Delayed uses real
  asynchronous deadlines on memory, with a 30 ms latency per request and
  a shared 100 MiB/s FIFO link after latency. Each completion checks its
  deadline. No live bucket was accessed.

## Measurement boundaries

Timing starts after binding expressions and before scan construction. First
output includes conversion and copying the first nonempty batch. Completion
ends when the last stream is exhausted, excluding answer verification and
pump settlement. CPU estimates sum per-thread Linux schedstat deltas through
worker joins. Exited threads are omitted and scheduler updates can lag.
Busy time is the union of intervals with at least one active read through
settlement. Bytes count completed ranges. Cancelled bytes count the lengths
of started, dropped read futures, including requests withdrawn before
delivery. These are upper bounds on wasted bytes. Repeats count additional
completed overlaps with a data segment. They cannot establish decode counts.

## Reproduction

The original binary used Ohm 1.100.0-16 on the in-progress predicate
evidence stack (SHA-256
`6734fab8d8e9752a2713070f678c36aaa1921455226f51fcdd3f4522755491fd`).
The optimized split and hard-ceiling follow-ups used the same profile and
toolchain after the test extension (SHA-256
`6aa1fffefd40a1c076b7792409423d2a43e16074f1f0e78f8648c62f62fe9f99`).
Use the local Ohm environment from AGENTS.md. Choose a local temporary
directory on the device under test and an appropriate CPU set.

```sh
cargo +ohm --config profile.samply.codegen-units=16 --config profile.samply.debug=false \
  test --profile samply --features vortex-io/tokio --locked -p scandal-vortex \
  --test column_zones --no-run --message-format=json > target/vortex-build.jsonl
bin=$(jq -r 'select(.target.name == "column_zones" and .executable) | .executable' target/vortex-build.jsonl)
TMPDIR=/mnt/nvme SCANDAL_TRIALS=6 taskset -c 0-2,4-8 timeout 180s "$bin" \
  --ignored --nocapture --exact qualify::physical > target/vortex-run.log
grep '^vortex,' target/vortex-run.log > target/vortex-samples.csv
python3 docs/performance/evidence/vortex.py < target/vortex-samples.csv > target/vortex-summary.csv

SCANDAL_TRIALS=6 taskset -c 9-16 timeout 180s "$bin" \
  --ignored --nocapture --exact qualify::native_splits > target/vortex-splits.log
grep '^vortex,' target/vortex-splits.log > target/vortex-splits.csv
python3 docs/performance/evidence/vortex.py --native-splits \
  < target/vortex-splits.csv > target/vortex-splits-summary.csv
SCANDAL_TRIALS=6 taskset -c 9-16 timeout 30s "$bin" \
  --ignored --nocapture --exact qualify::hard_ceiling

SCANDAL_TRIALS=6 taskset -c 9-16 cargo +ohm test --profile ci --locked \
  -p scandal-vortex --features vortex-io/tokio --test column_zones \
  -- --ignored --nocapture --exact qualify::hard_ceiling
```
