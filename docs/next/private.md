# Keep a region's work on its worker

D73's trigger has fired. Keep one order for a scan and one lease per running region.
Count transfers of ownership separately from activity inside the lease.

## Parquet at 855658f7

One region here means one closed row group. Divide scan totals including ancestor work
by 1,465 on SF30 lineitem LIKE and 900 on ClickBench hits 1% (100 files).
Warm plans, ordered output, two local readers plus idle helpers, 128 slots, 1 GiB.
All eight `lattice` example `join-counts` comparisons passed ordered value equality.
LIKE returned 51,428,430 rows with 2,930 codec calls, hits 1,005,457 with 1,800.

| Workers | LIKE reads | Bytes | Recipes | Planner µs | Hits reads | Bytes | Recipes | Planner µs |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|1|3030|101234175|33876|195|1800|879092239|7236|95|
|2|3062|101234175|33876|198|1800|879092239|7236|98|
|8|3060|101233811|33870|257|1800|879092239|7236|126|
|32|3070|101236371|33912|332|1800|879092239|7245|177|

Ohm 1.100.0-18, defaults disabled, release, LTO off, 16 units, `join-counts` feature.
Counts first, then median of three `JOIN_WARM=1` `join-profile` pairs in one
`quiet.sh` session (108 s cap, node 1, raised glibc thresholds, no idle observer).
Planner is column 16, summed worker thread CPU in the joined planner, per group.
Adaptive trials vary. More CPU at nearly fixed work warrants investigation.
Instruction counts from a serial replay cannot tell us cycles at eight workers.

The [idle trace](rounds/idle.md) measured worker time entering **both** mutexes.
`engine::lock` wraps gate and bank, and `timeline::snapshot` adds a bank visit.
Its 7.56 worker seconds include descheduling. They cannot be booked as gate CPU.

## What writes where

One separate untimed `join-counts` per cell with atomic LLVM source coverage on
scandal-next-core, scandal-next and scandal-next-vortex (`-Cinstrument-coverage`,
`-Cllvm-args=-instrprof-atomic-counter-update-all`, per-package profile flags).
Count the taken arm, including idle attempts, reader and host. In every column the
sites sum exactly before rounding to `Gate::enter` and `engine::lock − Gate::enter`.
Use only the `Ledger<Goal>` instantiations. LLVM 18 read Ohm's v11 raw counters
via text conversion. Local data and extraction are in `/mnt/nvme/sn/bench/private-gate`.
Instrumentation changes scheduling. Counts locate calls, CPU comes from the first build.

| Acquisitions / region | LIKE 1 | 2 | 8 | 32 | Hits 1 | 2 | 8 | 32 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
|**Gate**|18.39|16.69|14.33|13.60|17.62|15.37|13.13|14.39|
|schedule work incl. issue, idle, end|5.31|4.37|3.66|3.59|5.78|4.09|3.44|4.97|
|drive attach, shared or immediate pin|4.07|4.09|4.08|4.09|3.04|3.04|3.04|3.04|
|lease cut|1|1|1|1|1|1|1|1|
|lease commit, park or close|3.08|3.07|3.06|3.05|3|3|3|3|
|prices capture|.10|.12|.22|.23|.04|.04|.04|.06|
|route land|2.08|1.52|.76|.44|2|1.66|.85|1.08|
|route ask on refill|0|0|0|0|.12|.24|.24|.22|
|host take incl. pending|2.76|2.53|1.54|1.20|2.64|2.30|1.52|1.02|
|**Bank**|59.32|66.79|73.62|75.27|29.09|43.35|49.47|55.65|
|charge value|23.12|23.12|23.12|23.14|8.04|8.04|8.04|8.04|
|last charge drop incl. grouped bytes|24.12|24.00|23.46|23.26|9.04|8.86|8.49|8.20|
|turns output credit|.85|4.42|11.03|12.16|.94|5.33|9.87|15.33|
|room future weight|2|3.54|3.61|3.93|1.46|6.02|7.09|5.56|
|room unsent and refill|1.03|2.51|3.15|3.78|1.16|4.39|6.58|6.10|
|exit offer|0|4.34|7|7.68|.19|4.74|6.57|9.01|
|issue wave|2.04|1.12|.47|.23|2.15|1.52|.70|.68|
|land release slots|2.08|1.52|.76|.44|2|1.66|.85|1.08|
|submit take device|2.04|1.12|.47|.23|2|1.27|.51|.46|
|submit drain or restore|2.04|1.12|.46|.23|2|1.27|.51|.45|
|refill pop|0|0|0|0|.12|.24|.24|.23|
|prices worker_bytes|0|0|.09|.21|0|0|.02|.53|
|**Ledger**|15|15.05|15.37|16.02|7.85|7.87|8.01|10.36|
|quote|9.88|9.92|10.16|10.69|5.77|5.79|5.92|8.26|
|filter|2.06|2.07|2.15|2.27|.04|.04|.04|.06|
|filtered|2|2|2|2|2|2|2|2|
|observed|1.06|1.06|1.06|1.07|.04|.04|.04|.04|

Gate totals include one cancel on scan drop per scan. Zero visits via single-block pin,
peer claim/publish, More, next_job, expose, image, ended and queues. No packet-full,
resident, observer or ledger recipe lock. Issue and exit already hold the gate.
LIKE 32 took 19,926 gate and 110,269 bank locks. Removing value trips alone leaves
27.55 bank probes inside scheduling per group. The [atomic balance trial](rounds/idle.md)
left the other traffic in place. Its sub-5% result rules out assuming proportional speedup.

### Other writes per group, LIKE 32 / hits 8

Counts below are operations at source sites. One Arc clone means a strong increment
and eventually a decrement. An atomic operation need not transfer a cache line.
These are averages, with no hardware coherence trace or identity for every derived clone.

* Dispatch writes idle/notified on 3.59/3.44 calls. Owners, service and recipes change
  per lease (3.05/3), transfers, watch/unwatch and ready moves per park (2.05/2),
  migrations 1.95/1.73, move cost .65/.54. Open splits once, closes once, advances
  ordered output once. Pressure stores 9.06/9.52, selected ORs .18/.06, host stores
  2.27/2.35 plus one terminal broadcast per scan. The host swaps **each** wake word
  5.23/5.82 times, sets and clears helper availability .29/.15 times each.
* Issue writes flights, ticket, bank and one Gate Arc per read (2.08/2).
  Refusal clones and downgrades the route 0/2.78 times, upgrades 0/.24.
  Per completion packet (.44/.85) one route clone, host scan lock and clone,
  landing wake add and drain sample. Per read one Link increment and sample store.
  Every successful read and nonzero value clones the bank (25.22/10.04 total).
  Diagnostic peak max runs as often. Phase, turn and lock counts are thread-local.
* Bind pins 4.08/2 missing spans in the extent table. Joined backings clone on
  settle 2/0 and resolve 3.99/0 times. Whole buffers clone on resolve and use
  .09/2 each. Close clones the emitted Value and charge once. Attach inserts
  15.14/5.04 keys, cloning the selection into key and slot, installing one shared
  handle and setting one result per insertion. **Zero peer maker claims.**
  Splitting clones 4/2.05 public blocks and inherits the file map twice.
* Planner turns 12.18/10.08. A live cut clones Slots, path, sources, tables,
  generations and expression IDs once each. No LIMIT debit. The per-ask selection
  clone also happens for private work (23.14/8.04 total).

To separate paths common to both engines, a final untimed pass omitted the reference
arm in a temporary benchmark copy and covered Parquet and Tokio too. Same row totals.
These counts include setup where stated. They exclude allocator and dependency internals.

* Scan-wide session clones 21.28/16.23 across advance (7.09/6.04), Program creation
  (8.08/6.15), decode (2/2), pack and residual (1/1 each), entry setup and evaluation
  (1/0 each) and facts. Each Program also clones the source slice.
  Pack copies names at layout and emit. LIKE clones the cached dictionary program
  twice and its ID map once, hits the fixed test once. One dictionary split cache fill per LIKE scan.
* Condition proof lock and Arc 1.04/.04, dictionary masks 1.06/0, run decisions
  .04/.04. The latter two follow the value. Candidate copies 11.97/5.90 carry
  dependency handles. Copy-on-write probes on Slots, path and offers respectively
  60.80/42.51, 13.13/9.26 and 14.16/4.26. Most can touch unique allocations.
* Parquet File clones twice for group fields and zones, footer once for group
  evidence and twice for chunks. Group schema once. Plan clones in advance
  8.08/6.15, column visit 18.21/0, resident children 12/.11, opened descriptions
  2/2 and program pages 12.02/2. Only ancestors and crossing nodes can be common.
  Frame declaration increments 81.08/19.70 including three per new placement,
  only .09/.26 via late declare. Cell erasure clones 62.60/20.15 including setup,
  ready inputs 25.08/5.08, typed arguments 14.08/2.04, retained results 9.14/4.04.
  The local device shares a buffer per read and locks its receiver .38/1.14
  times plus .35/.12 helper attempts. These counts include neither a new gate nor a reason to share private pages.
