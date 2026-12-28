# Cost of grouping in the scan

RegionID, count of rows, sum of IsRefresh, average ResolutionWidth.
99,997,497 input rows and 9,040 groups. The first two measurements
below are separate profiling sessions on 1d89b8244. Times are ns per
input row. Total is process CPU. DuckDB operator timings include waits
and overlap across workers, so their sum is not process CPU. Raw scan
feeds bit_xor(hash(the three columns)) to force delivery of every row,
with the checksum outside TABLE_SCAN.

| File | Workers | Path | Total | Scan incl local groups | Host hash | Raw scan | Partial rows |
|---|---:|---|---:|---:|---:|---:|---:|
| Vortex | 1 | cursor | 26.06 | 25.41 | 0.42 | 764.50 | 314,909 |
| Vortex | 1 | reader | 22.01 | 9.78 | 11.07 | 9.19 | |
| Vortex | 8 | cursor | 39.22 | 42.97 | 2.59 | 1047.41 | 7,475,979 |
| Vortex | 8 | reader | 25.51 | 14.54 | 13.38 | 16.95 | |
| Parquet | 1 | cursor | 38.94 | 32.43 | 6.09 | 22.63 | 17,500,151 |
| Parquet | 1 | reader | 32.11 | 11.05 | 15.39 | 11.78 | |
| Parquet | 8 | cursor | 48.29 | 42.55 | 7.71 | 41.95 | 17,493,598 |
| Parquet | 8 | reader | 38.87 | 19.85 | 21.71 | 23.52 | |

Process CPU timer samples, percent of sampled PCs. Decode includes
unpacking, takes and run expansion. Lookup includes group discovery,
dictionary translation and host hash merge. Updates include host scatter.
Inlined loops can land in their callers. Other includes allocation, output
construction, scheduling and unclassified symbols. Signal coalescing
leaves only 518–761 samples at eight workers. Use these as attribution,
not precise independent counters.

| File | Workers | Path | Decode | Lookup | Updates | Export | libc | Other |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| Vortex | 1 | cursor | 22 | 30 | 23 | 0 | 8 | 17 |
| Vortex | 1 | reader | 14 | 23 | 16 | 8 | 8 | 31 |
| Vortex | 8 | cursor | 23 | 22 | 22 | 1 | 12 | 20 |
| Vortex | 8 | reader | 7 | 15 | 14 | 7 | 18 | 40 |
| Parquet | 1 | cursor | 29 | 26 | 8 | 0 | 10 | 28 |
| Parquet | 1 | reader | 29 | 34 | 11 | 0 | 6 | 20 |
| Parquet | 8 | cursor | 28 | 24 | 6 | 0 | 13 | 29 |
| Parquet | 8 | reader | 24 | 22 | 8 | 0 | 19 | 28 |

DuckDB uses HASH_GROUP_BY on both, with TryAddDictionaryGroups on
Vortex and vector hash and integer matches on Parquet. No perfect hash.
At one worker its count, SUM and AVG scatter take 3.8%, 4.2%, 7.8%
of Vortex samples and 2.8%, 3.2%, 5.1% of Parquet samples. Both sums
load short inputs. Final order and result collection take under 0.03
ns per row. On the cursor Vortex path sum_dict alone takes 15–16%.
The checked partial stored count and overflow as well as sum. For valid
signed inputs up to 32 bits and u32 batch lengths, use a single i64 and
reuse the slot population.

The seat owns scratch, but row IDs, representatives and dictionary codes
refer to the current batch. Scalar states alone have an end-of-worker
drain. A retained group table would need owned logical keys, stable
merge semantics and a flush on pressure that survives output retries.
On Parquet, the millions of partials persist at one worker. Many are
separate runs *within* one batch. Reuse slots when sampled keys return
after intervening runs. This avoids a second grouping pass on partials.

The raw Vortex control paid for full piecewise index expansion per
DuckDB vector (over 90% of samples). A shared run-end page now expands
its index once, preserving shared dictionary values for expressions.
Grouped integers can share the decoded values directly. The raw control
includes export, so it cannot be subtracted from grouped scan time.

## After the single-key changes

Three alternating pairs isolating the dictionary sum change took
Vortex process CPU from 2.521 to 2.177 s at one and 3.899 to 3.105 s
at eight. Parquet was within 1%. The release dictionary_group_cost
benchmark uses 262,144 rows, 32 timed reductions and the same keys.
At 64 / 8,192 / 65,536 groups COUNT plus SUM took 4.84 / 5.50 / 14.90
ns per row with dictionary values and 5.87 / 5.73 / 15.58 with flat
values. Counts alone took 2.26 / 2.34 / 4.03 on the dictionary arm.

Separate column controls in ns per input row, cursor / reader. R, I,
W and RIW are TABLE_SCAN for raw RegionID, IsRefresh, ResolutionWidth
and all three. Count, +Sum and +Avg are whole-query process CPU with
measures added successively. Off is the same last query with grouping
disabled inside the cursor. Separate queries include fixed costs each.

| File | Workers | R | I | W | RIW | Count | +Sum | +Avg | Off |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Vortex | 1 | 12.3/4.1 | 8.2/2.2 | 14.1/4.2 | 29.7/8.1 | 6.4/11.1 | 11.4/14.0 | 13.9/18.9 | 42.3 |
| Vortex | 8 | 19.6/8.0 | 14.4/4.1 | 23.2/7.6 | 51.4/14.8 | 7.6/12.4 | 12.2/16.3 | 16.4/21.6 | 61.7 |
| Parquet | 1 | 9.6/4.3 | 8.5/3.9 | 10.8/4.2 | 21.5/10.2 | 14.8/17.7 | 21.3/24.6 | 27.8/30.6 | 38.3 |
| Parquet | 8 | 17.2/10.0 | 13.7/8.8 | 15.7/8.0 | 33.8/19.3 | 20.5/20.1 | 26.9/29.3 | 33.5/34.3 | 57.5 |

Three further eight-worker pairs gave Vortex 1.585/2.149 s CPU and
Parquet 3.135/3.156. Median cursor outputs were 1.51M and 0.97M rows.
In the column controls, host merge now took 0.09 and 0.16 s. Even
eliminating it entirely would save little on this query. I kept batch
ownership. The cursor still pays vector slicing and export costs on
raw reads. Parquet also pays for mapped conversion and extra copies.

## Remaining costs

The DataFusion Parquet profile put 15% of cursor samples in the SUM
kernel, including the floating lanes for AVG. Signed integer inputs
whose largest possible absolute subtotal fits 53 bits can widen once
per slot instead. Three eight-worker rounds before / after / reader
gave 3.433 / 3.144 / 2.748 CPU seconds on Parquet and 2.095 / 1.616 /
2.161 on Vortex. The Parquet gap remains. In the pre-change profile
stream discovery, map entries and the generic hash path took about
35% together vs 26% for DataFusion primitive grouping and hashing.
Mapped page conversion took another 4%. Samples cannot assign the
residual precisely.

Adding OS or ResolutionWidth to RegionID still emitted 21–24M partials.
Packing all-valid integer tuples for run reuse saved 12–21% on Parquet
but cost 8–14% on Vortex, so I discarded it. Vortex avoided only about
2M partials, against 15–16M on Parquet. A future test should sample
recurrence before paying to pack or translate encoded keys.

[group-cost.csv](group-cost.csv) gives process CPU at eight, quiet.sh,
one pair per query except the RegionID medians above. Both arms matched
the stored hashes in all 100 standard comparisons. RegionID was checked
against the reader in each host. The last widening change applies to
DataFusion's integer casts. I repeated T1, C9, C27 and C30–32 there
on both formats. The remaining rows are from the preceding sweep.

84 of 104 cursor timings were at or below reader CPU, 87 within 5%
or faster. The biggest misses include C28 (host regexp, 81M rows
exported), C29 (scalar expressions, no group table), C32 (100M
singletons) and C39 (filtered composite string keys). Short filtered
Parquet C40–42 in DataFusion also lost. The matrix identifies where
work remains, without separating scheduling noise from small differences.
