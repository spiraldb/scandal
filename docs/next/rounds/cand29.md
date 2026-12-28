# Candidate 29

Measured ngates/sn-moves at f2ef05c54. Eight workers, Ohm release
without LTO. Scripts and raw results live in /mnt/nvme/sn/bench/moves.
From seam run `bash ../bench/moves/build`, source `../bench/moves/env`
and change to the directory in `$j`. The initial raw.jsonl contains
the 520 non-cursor records from joined26. Run `bash sweep`, then
`python3 -B inventory.py` and `python3 -B stats.py`.

Each cursor query starts a new process. Check its hash against the
stored answers from macro/out.jsonl. Compare with current Scandal and
the host reader separately. Reuse the joined26 binaries for those
arms throughout. Pair any CPU or wall ratio above 1.10 with three
alternating rounds of `ab.py -w 8`. Count a loss if either paired
median exceeds 1.10. The earlier run had 32 such losses in 520 comparisons.

Independently, screen cursor CPU against the corresponding joined26
sample. Above 1.05, pair directly with the cursor executable from the
69539eb09 results directory. The joined26 report identifies the actual
builds as 459dea175 for DataFusion and 45d324bfe for DuckDB.

## Results at eight workers

**260/260 cursor answers matched** the stored hashes. The 520 reused
baseline answers also matched. Of 520 comparisons, 310 triggered pairs,
231 on wall alone. **25 remained above 1.10×**, down from 32 in joined26.
That covers 24 distinct query, host and format combinations. There were
18 losses against current Scandal and 7 against the host reader. CPU
exceeded the threshold in 20, wall in 12 and both in 7.

These tables describe f2ef05c54 before the repairs below. Each mean
is geometric over 65 queries, substituting paired medians where measured.
The rest use single runs at different times. The screen selects losses,
so these means can overstate gains. Wall includes ab.py process pauses
and is particularly noisy on short queries.

|Host|Format|Scandal CPU / wall|Reader CPU / wall|CPU losses|Wall losses|Either|
|---|---|---:|---:|---:|---:|---:|
|DataFusion|Parquet|0.829 / 0.650|0.805 / 0.808|1|0|1|
|DataFusion|Vortex|0.807 / 0.719|0.713 / 0.717|1|1|2|
|DuckDB|Parquet|0.921 / 0.930|0.830 / 0.846|13|6|15|
|DuckDB|Vortex|0.794 / 0.762|0.823 / 0.763|5|5|7|

### Losses sorted by paired CPU

The first ten rows are the ten worst. Reads and byte changes are from
the initial pass. ¹ marks a single-run joined26 ratio where there was
no pair. All other ratios are paired.

|Host|Format|Query|Against|CPU ×|Wall ×|Joined26 CPU / wall ×|Reads candidate/base|Bytes Δ %|
|---|---|---|---|---:|---:|---:|---:|---:|
|DuckDB|Vortex|C6|current Scandal|1.359|0.986|1.056 / 0.685¹|109/109|-9.1|
|DuckDB|Parquet|C42|current Scandal|1.331|0.953|1.432 / 0.999|230/229|-30.1|
|DuckDB|Vortex|C0|current Scandal|1.325|1.186|1.135 / 0.549|109/109|-9.1|
|DuckDB|Parquet|C6|current Scandal|1.237|0.935|1.485 / 2.281|220/198|-38.4|
|DuckDB|Parquet|C37|current Scandal|1.219|2.196|1.324 / 1.099|229/229|-31.1|
|DuckDB|Parquet|T12|reader|1.218|1.576|1.223 / 1.141|329/144|-9.3|
|DuckDB|Parquet|C41|current Scandal|1.202|1.002|1.365 / 1.169|238/238|-30.0|
|DuckDB|Parquet|C20|reader|1.198|1.109|0.999 / 1.038|1098/1002|-0.6|
|DuckDB|Vortex|C39|reader|1.178|1.153|1.359 / 1.228|145/179|-24.3|
|DuckDB|Parquet|C38|current Scandal|1.173|1.043|1.117 / 0.869|236/229|-14.5|
|DuckDB|Vortex|T9|reader|1.171|1.057|1.113 / 0.887|263/42|-0.6|
|DuckDB|Parquet|C40|current Scandal|1.158|1.091|1.154 / 0.879|236/246|-28.5|
|DuckDB|Parquet|C22|current Scandal|1.152|1.066|1.041 / 0.903¹|3187/3148|+1.8|
|DuckDB|Parquet|C21|current Scandal|1.145|1.111|0.970 / 0.959|1998/1954|-0.1|
|DuckDB|Parquet|C36|current Scandal|1.141|0.986|1.091 / 0.977|229/229|-14.6|
|DuckDB|Parquet|C25|current Scandal|1.135|1.065|1.077 / 1.027|1098/1098|-1.8|
|DataFusion|Vortex|T5|current Scandal|1.121|0.992|1.100 / 1.007|220/225|+0.0|
|DuckDB|Vortex|C42|current Scandal|1.116|2.305|1.192 / 1.079|134/135|-5.7|
|DuckDB|Parquet|C20|current Scandal|1.112|1.097|1.000 / 0.998¹|1098/1098|-0.3|
|DataFusion|Parquet|C5|current Scandal|1.107|0.895|1.000 / 0.751¹|1129/1024|-15.3|
|DuckDB|Parquet|C0|current Scandal|1.078|1.858|1.195 / 0.992|198/198|-44.9|
|DuckDB|Parquet|T16|reader|1.053|1.123|1.061 / 0.983|24/16|-3.1|
|DuckDB|Vortex|C40|reader|0.980|2.421|0.891 / 0.736¹|137/132|-4.0|
|DuckDB|Vortex|T14|reader|0.894|1.234|0.969 / 1.060¹|55/44|-4.3|
|DataFusion|Vortex|T12|current Scandal|0.872|1.108|0.927 / 1.079|115/146|+0.0|

## Direct CPU comparisons with joined26

104 cases crossed the initial 5% CPU threshold. Fourteen remained above
it in pairs. The middle column repeats the pair against joined28 at
5e213e6f9 to isolate the picker changes. The final column compares the
ordering repair at f958fb307 with joined26 on the affected queries and
two short controls. A dash means no rerun.

|Host|Format|Query|Candidate / 26|Candidate / 28|Repair / 26|
|---|---|---|---:|---:|---:|
|DataFusion|Vortex|T20|1.446|1.442|0.994|
|DuckDB|Parquet|C20|1.194|1.005|—|
|DuckDB|Parquet|C21|1.185|0.995|—|
|DuckDB|Parquet|C27|1.172|1.008|—|
|DataFusion|Parquet|T20|1.169|1.002|0.966|
|DuckDB|Parquet|C22|1.167|1.002|—|
|DataFusion|Vortex|T3|1.162|1.184|0.948|
|DataFusion|Vortex|T19|1.131|1.118|0.973|
|DataFusion|Vortex|C6|1.088|1.059|1.062|
|DataFusion|Parquet|C21|1.079|1.013|—|
|DataFusion|Parquet|C5|1.076|1.006|—|
|DataFusion|Parquet|C27|1.076|1.011|—|
|DataFusion|Parquet|C1|1.065|1.098|1.055|
|DuckDB|Parquet|C25|1.054|1.004|—|

The picker compared buying an advisory test first with dropping it.
It missed buying it **after** a cheaper required cut. On DataFusion
Vortex the counts of rows tested by hash lookups show why that matters.
These are separate instrumented runs, one per build.

|Lookup|Joined28|Candidate|After allowing the required cut first|Final repair|
|---|---:|---:|---:|---:|
|T20 lineitem supplier|907,951|3,696,729|278,306|908,222|
|T20 lineitem part and supplier|37,139|231,256|640,982|37,139|
|T3 lineitem|3,241,716|4,916,506|3,241,776|3,241,716|
|T19 lineitem|128,080|1,896,307|128,305|128,120|

On T20 the first repair put the date predicate first on all 23
stretches but often ran the expensive composite lookup before the
supplier lookup. Once only advice remains, the picker now also prices
the tests that individually pay for themselves together. It can choose
the cheaper first cut and reconsider the rest on the survivors.
On Parquet T20 one paired round returned 4,669 rows instead of 3,339.
The separate CPU profiles gave hash lookup and hashing 113 samples
against one in joined26. The direct comparison with joined28 was flat.

All twelve repair checks matched the stored answers. Additional CPU
ratios to joined26 were DuckDB Vortex T20 0.822, T3 0.938, T5 0.929,
T9 0.872 and DataFusion Parquet T3 0.937, T9 0.872. The enumeration
failed before the change. 117 targeted tests and 2,000 cases of
generated_cases_on_workers passed. One picker timing test was ignored.

### Parquet dictionaries

The DuckDB Parquet string regressions predate the picker. C20 read
2,073,445,515 bytes in 1,098 requests in both binaries. Per-thread
SIGPROF samples in Snappy rose from 6,462 to 8,328 on C20, 7,999 to
10,251 on C21, 10,740 to 13,781 on C22 and 6,943 to 8,744 on C27.
Allocation stacks on C20 showed 180 → 820 allocations of at least
64 KiB in decode_parsed_page, 2.623 → 3.189 GB. Retained page buffers
cannot go back into the decompression pool.

59d208a19 gave an embedded dictionary the same store key as a
separate read. In a temporary build of the repair, removing the key
only for embedded dictionaries cut C20 malloc volume from 3.977 to
3.393 GB and C21 from 4.752 to 4.115 GB. CPU ratios were 0.845 and
0.842 with the same answers. This first-scan experiment gives no
price for reuse on a subsequent scan. Left shared store policy alone.

### Smaller differences

* DataFusion Parquet C27 Snappy samples rose from 6,834 to 7,430.
  C21 did not reproduce under profiling (14,706 → 14,465 total samples).
  C5 read 347.16 MB on both arms, with 1,971 → 2,197 libc samples
  and 265 → 444 in foldhash. On DuckDB C25, filling code buffers
  rose from 175 to 248 samples and Snappy from 1,476 to 1,523.
  All four CPU ratios against joined28 were within 1.3% of parity.
* DataFusion Parquet C1 had one required predicate and 685 decoded
  pages on both builds. Vortex row comparison and bitmap packing rose
  from 387 to 435 samples. Vortex C6 had no predicate and zero decoded
  pages. libc rose from 48 to 79 samples, malloc calls from 227,421 to
  229,064. Neither uses the advisory decision. The short profiles
  locate the differences but do not establish a source-level cause.

Commands in moves include direct.py, isolate.py, profiles.py,
profiles2.py, allocations.py, large.py, embedded.py and tail.py.
The first two record direct.jsonl and isolate.jsonl. The repair
results are in tail.jsonl and the temporary control in embedded.log.

As a cross-check, extra.py directly paired four further cases where the
two paired CPU ratios suggested a regression above 5%. DataFusion Vortex
T11 was 1.042, DuckDB Vortex T9 0.884 and DuckDB Parquet C38 0.971.
DuckDB Vortex C0 was 1.202 across three rounds but 1.041 over nine,
1.002 against joined28. Both read 6,545,632 bytes in 109 requests.
C6 on the same path gave 1.064 and 1.029 over nine rounds. Both
queries use metadata only. The C6 allocation counts were 478,542 and
479,066. Neither shows a reproducible picker loss in short.log.
