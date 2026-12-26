# Home delay on the quota gate

**Publish immediately.** Waiting for the owner fails one-poller progress. Even driving all workers,
it costs 12% / 13% on full hits at 8 / 32 (median paired wall ratios). At 32 it saves 7% on LIKE
despite 4× median landing delay. The extra preference saves few moves and loses 12% on full at 32.
**The gate misses 10% in every forecast.** At 32 workers, LIKE / hits 1% held shares are
40.3 / 26.0% today, (a) private reads out 23.3 / 15.3%, (b) private slots out 37.1 / 24.2%,
(c) both 20.0 / 13.5%, (d) both plus atomic supply 17.6 / 11.6%. For b, pinning dominates.
For a, c and d, issue including refill costs 5.0 / 3.1 points. Even removing it after d leaves
12.7 / 8.5%. LIKE still spends 5 points setting up parks, settling grants and deciding wakes.

A (1q) publishes at once. D (1qd) publishes at the owner's next dispatch. H (1qh) publishes at once
but prefers another steal or claim over taking a free or emitting owner's last job unless under pressure.
On two workers and one slot, worker 0 parks the head and stops. Worker 1 issues and sleeps.
A and H wake 1 on landing and deliver before 0 returns. D leaves 1 idle until 0 returns.
Delay needn't add to wall. LIKE has 1,465 groups to overlap waits and D cuts moves by two thirds.
Full has 36. Its p99 at 32 rises from 322 to 553 ms and sleep rises by 7,071 worker-ms.

Medians of three alternating rounds. Wall, process CPU, summed worker sleeps and first nonempty
batch in ms. Device packet's last completion to lease start in µs (per-scan percentiles).
Moves count changed worker on those resumes. [Raw scans](homedelay.csv) include all moves.

|Scan|Mode|Wall|CPU|Idle|First|p50|p99|Moves|
|---|---|---:|---:|---:|---:|---:|---:|---:|
|LIKE 8|A|302|2346|35|5.1|142|1772|1964|
||D|288|2232|72|4.8|417|2537|782|
||H|303|2341|35|4.7|158|1339|1792|
|LIKE 32|A|270|3107|2566|5.3|136|2095|2559|
||D|244|3022|2950|5.4|534|3759|816|
||H|259|3073|2405|5.3|164|2756|2401|
|1% 8|A|289|1828|863|9.4|37|6987|838|
||D|264|1886|668|8.1|64|6908|346|
||H|293|1888|849|9.0|42|8212|846|
|1% 32|A|257|2155|5595|11.9|57|1428|1225|
||D|254|2172|5642|24.6|162|2466|345|
||H|254|2113|5634|15.7|60|1226|1167|
|Full 8|A|678|3379|2460|69|213396|462684|27|
||D|759|3268|3303|57|342893|547088|23|
||H|721|3286|2892|59|217295|459769|27|
|Full 32|A|550|3796|14044|72|172442|321550|26|
||D|769|3993|21115|60|199766|553082|19|
||H|630|3747|16667|72|149753|414531|23|

## Gate at 32, separate five-round session (HOME_GATE=1, POLICY=0,1q,1qb)
[Site and phase sums](homedelay-gate.csv) each reconcile to total held. Use the middle 1q share
(round 4 LIKE, 0 hits). Acquired to just before unlock gives 115.84 / 287.14 and 72.56 / 279.20 ms.
Request through release covers 97 / 52% of wall. Hold includes nested bank work and probe cost.
LIKE had 20,079 visits. Each entry below gives visits per group × mean µs held per visit.

|Site|Calls × µs|Site|Calls × µs|Site|Calls × µs|
|---|---|---|---|---|---|
|Park|2.06 × 12.32|Land|2.05 × 7.45|Resume|2.06 × 3.21|
|Claim|1.01 × 2.60|Split|1.00 × 2.92|Issue|2.03 × 4.79|
|Idle|1.78 × 1.42|Close|1.00 × 12.34|Drain|0.69 × 2.36|
|End|.022 × .30|Setup|.0014 × 4.15|Export|.0007 × 4.80|

Keep event counts and wall fixed. Subtract slot phases for b (binding already outside, zero bind visits).
For c remove readyPick, close unpin, park except setup and exit, landing except bank and wake.
a restores slot phases. d also removes freshPick and split. Free handoffs and unchanged batching
are optimistic. Quota verify found zero shared pieces. Weighting park/resume, issue, landing and
idle by its resumes, waves, returns and sleeps gives d 17.0 / 11.2%. All other counts fixed.
The 69-line b trial (1qb) prepares private dependencies and evidence class before parking.
Median slot time falls 9.9→6.2 / 4.7→3.4 ms. Edge lookup still visits slots. Held shares reach
40.2 / 26.2%, missing b. Paired wall changes −0.4 / −3.2%, below resolution.

Ohm 1.100.0-18 defaults off, release LTO off, 16 units, lattice join-policy with join-counts,
quota settings, quiet.sh capped at 108 s each. 102 scans including D77 controls, equal ordered Arrow values.
SF30 Parquet LIKE, 100 hits files at 1%, first four full. Core 31, generated_cases 2000 passed.
D, H and 1qb each passed 2000 generated_scan and 128 generated_parallel (32 workers). No Loom.
