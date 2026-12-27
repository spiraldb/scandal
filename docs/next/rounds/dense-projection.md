# DuckDB projection after joined22

Vortex CPU relative to read_vortex. Ohm release, ab.py -w 8, SF1 and
all 100 files for C28 except where marked. All three complete answers
matched the stored hashes on both mergefn and the combined build.

|Query|joined22|mergefn 3d774d35b|joined22 + bcd94a4a1 + dense sharing|
|---|---:|---:|---:|
|T20|2.51|1.16|1.21|
|T9|2.24|1.13|1.11|
|C28|1.91 (integration pairs)|0.93|0.98|

Three cold pairs for TPC-H, one full pair per new C28 build. On Parquet
the combined build was 1.15 for T9 and 1.00 for C28 (hits_0 only).

Keep bcd94a4a1 from mergefn when integrating. It moves the vector cut
after export preparation. Joined22 alone lacks it. No join order change.

* T20 spent 347 vs 37 operator ms scanning 800k partsupp rows. About
  half the one-worker samples were in piecewise sequence expansion.
  XOR of its three columns went from 231 to 9 ms at identical 12 reads
  and 2,827,452 bytes. Page handoff alone took T20 to 0.48× joined22.
* T9 lineitem returned 5,999,997 rows on both sides, 1,271 vs 352
  operator ms. The six columns arrived in 2,931 handoffs, then 87.
  XOR of the six columns with part key 3 through 199962 took 0.54×
  after page handoff, then 0.75× with dense sharing. T9 took 0.61×
  then 0.86×. Both joins still returned 319,404 rows.
* C28 on hits_0 sent 921,225 rows to the host. Dictionary rows at
  export were 0, 374,851 and 921,225 in three instrumented runs.
  Initial regexp projection was 2,023 vs 874 operator ms. XOR of
  filtered Referer lengths took 0.17× then 0.92×, C28 on that file
  0.73× then 0.58×. These are separate paired ratios, not cumulative.
  We counted exported dictionaries, not calls into RE2.

Loops used ab.py with one worker and the same SQL in both arms.
Operator timings are separate DuckDB JSON profiles. The remaining
TPC-H excess is unresolved. No filter pricing or ordering changes.

The scheduler compares rows to copy with rows released before batch
cuts. This approximates byte savings for variable-width fields, so a
dense result may retain large rejected values. Sparse results, explicit
positions and ranked delivery still check each field's backing.

As a diagnostic only, SET disabled_optimizers='join_filter_pushdown'
on the combined build cost 0.753× CPU for T20 (1,710,800 → 1,721,583
scan rows, ~101 → 72 reads) and 0.945× for T9 (7,563,342 → 8,321,904
rows, ~268 → 42 reads). Both hashes matched. Lineitem alone returned
908,260 → 909,455 and 5,999,997 → 6,001,215. This removes all join
filters, so it does not isolate one conjunct or its price.
