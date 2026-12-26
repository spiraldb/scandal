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
