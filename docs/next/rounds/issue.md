# Parked issue records on joined3

Forecast before measurements against 14a4bd86. LIKE at 32 has about 2.06 parks
and 2.03 issue visits per group. I expect 12.3 → 11 µs per park from moving
classification and ordering out, 4.8 → 4.7 µs per issue from cached payload state.
That saves about 4 ms over 1,465 groups. Expect under 5% change in wall and CPU
on both scans. Interval edits, wake checks and wave construction still run under the gate.

A lease prepares the class, source, span and pin owner at suspension. Park
owns the box, payload flag and issue cursor together. Only the parked queue
can issue. Taking the box removes its cursor before refill, even if the same
position parks again. The gate still checks enabled, registers extent users,
orders missing pieces and refreshes shared waits. It rebuilds for out-of-scope
inputs or shared More because the maker can retire inputs or append edges.
The touches nearest sn-local are flush around bind_wait, resolving a deferred
first index, pinning ahead through hold and unsubscribing through remaining.
Binding, retries, drops, wake criteria and settlement are unchanged. Rust −2 lines.
A tree queue cost more gate time in a preliminary trial. Kept sorted vectors.

## Equal schedules
Using a whole logical span as the first price changed two submissions. Keeping
missing-piece boundaries restored all 94,399 ordered submissions on Scan
seeds 0–19,999, including revision, range, wanted bytes and wave boundaries.
For Parquet, round-robin turns advance 1 µs, then one FIFO wave lands at
+100 µs. Both builds matched on every wave, ordered Arrow values against
present, recipes and peak draw. Physical equals wanted throughout, zero padding.

| Input | Workers | Waves | Reads | Bytes | Recipes | Peak bytes |
|---|---:|---:|---:|---:|---:|---:|
| SF30 LIKE | 8 | 638 | 3058 | 101237087 | 33943 | 7741846 |
| SF30 LIKE | 32 | 147 | 3194 | 101249799 | 34218 | 39356430 |
| Hits 1%, 100 files | 8 | 385 | 1800 | 879092239 | 7257 | 53901970 |
| Hits 1%, 100 files | 32 | 88 | 1800 | 879092239 | 7335 | 249762671 |
| Hits full, 4 files | 8 | 17 | 21 | 709408349 | 9612 | 453181661 |
| Hits full, 4 files | 32 | 15 | 25 | 709408349 | 9612 | 478740044 |

## Timings
Ohm 1.100.0-18, defaults off, release without LTO, 16 units, join-profile.
Five alternating pairs in one quiet.sh session. Medians in ms, parent → b6fac8da,
with median within-pair changes calculated separately. Both sides include the temporary gate probes.

| Query | Workers | Wall | Process CPU |
|---|---:|---:|---:|
| LIKE | 8 | 299 → 315 (−0.2%) | 2274 → 2395 (−0.8%) |
| LIKE | 32 | 283 → 295 (+4.4%) | 3120 → 3162 (+0.6%) |
| Hits 1% | 8 | 291 → 273 (−2.8%) | 2245 → 2046 (−4.2%) |
| Hits 1% | 32 | 293 → 296 (+2.3%) | 2347 → 2297 (−2.5%) |

Held ms at 32 including preemption. The probe samples just inside the lock.
A dispatch counts under its winning role. Sub-0.01 ms sites round to zero.

| Query | Park | Issue | Refill | Landing | Pin | Close | Resume | Split | Drain | Claim | Idle | Export | Total |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| LIKE | 31.31→31.45 | 8.40→7.52 | 0→0 | 12.44→14.80 | 40.31→40.56 | 19.54→19.04 | 4.42→4.31 | 3.76→3.65 | 1.35→1.38 | 2.05→2.00 | .81→.75 | 0→0 | 124.49→123.55 |
| Hits 1% | 13.29→13.26 | .84→.94 | 4.76→4.55 | 10.83→11.91 | 13.57→14.67 | 9.89→9.71 | 3.44→3.33 | 2.46→2.39 | 1.24→1.16 | 1.57→1.57 | 3.59→3.47 | .11→.12 | 64.59→68.53 |

No clear gain. Paired total holds changed +0.9% and +3.1%, occupancy
43.8→42.7% and 22.0→22.8%. LIKE park averaged 10.37→10.02 µs per visit
at the median. Issue batched into 411→387 visits at 20.28→18.91 µs.
The forecast overstated the savings. Adaptive LIKE reads varied within builds,
including one 3719-read trial. Median reads and bytes at 8 were 3060→3074
and 101237269→101238543, at 32 were 3138→3128 and 101244535→101243595.
Hits 1% held at 1800 reads and 879092239 bytes in every trial.

Core 158 passed, two timings ignored. All eight together tests passed including
covered_pack. Loom log checks passed on 8 core, 17 planner and 8 scandal models.
generated_cases ran 6250/6250 variants. Parallel passed 1000 seeds per width.
At 2, 8 and 32, Scan, Stepped and parallel passed 180 seeds including the
recorded cases found in tests, history, reports and logs. All 2878 Scan waves matched.
