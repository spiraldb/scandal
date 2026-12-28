# DuckDB Parquet, eight workers

TPC-DS on local files after 355f018dd. Three ab.py pairs each.
CPU and wall are Next / control. R is the DuckDB reader, S current
Scandal. Compared join trees from EXPLAIN JSON, including build side.
A matching tree still permits different scan projections and filters.

|SF|Query|Control|CPU|Wall|Join tree or changed estimate (control → Next)|
|---:|---:|---|---:|---:|---|
|1|15|R|1.583|1.486|date joins sales last in Next despite equal base row counts|
|1|45|R|1.389|1.259|item 18000 → 3600, address joins customer first|
|1|41|R|1.063|1.093|outer item 3600 → 737, different delim join|
|1|21|R|1.138|1.026|date 14609 → 61, item 3600 → 92, item first|
|1|93|R|1.218|1.148|same|
|1|2|R|1.211|1.053|same|
|1|64|R|1.113|0.958|item 3600 → 1620, date 14609 → 727|
|1|62|R|1.245|1.124|same|
|1|40|R|0.929|0.943|returns after warehouse in Next|
|1|59|R|1.118|1.071|date 14609 → 366, stores join after calendars|
|10|64|R|1.299|1.246|item 20400 → 9175, date 14609 → 727|
|10|99|R|1.127|1.013|same|
|10|93|R|1.090|1.028|same|
|10|33|S|1.064|1.000|same|
|10|98|S|1.121|1.020|same|
|10|54|S|1.059|0.979|same|
|10|69|S|1.087|0.950|same|
|10|15|S|0.987|0.888|same|
|10|21|S|1.328|1.049|same|
|10|8|S|1.098|0.907|same|

## CPU on matching joins

Exclusive samples from per-thread CPU timers scaled to paired median
CPU ms. Each cell is control / Next. Z includes entropy decoding.
PQ includes column and dictionary decoders. Selection includes mask
kernels. Engine includes remaining named Scandal and Vortex work.
Host includes DuckDB and C++. libc includes copies and waits. Stripped
symbols and short queries limit precision. Residual symbols omitted.

|SF.Query|CPU|Z|PQ|Export|Selection|Engine|Host|libc|
|---|---:|---:|---:|---:|---:|---:|---:|---:|
|1.93|178/217|23.7/13.4|27.7/38.0|0.0/29.7|0.0/10.3|0.2/16.1|92.5/68.2|33.2/27.2|
|1.2|179/217|14.9/13.8|8.5/27.4|0.0/2.3|0.0/5.7|0.1/24.4|124.7/112.7|27.1/23.2|
|1.62|59/73|2.0/1.6|4.7/8.6|0.0/0.8|0.0/6.6|0.1/6.5|36.2/27.8|15.5/18.7|
|10.99|424/470|11.5/12.1|55.0/62.5|0.0/28.0|0.0/19.0|0.9/24.8|298.9/233.5|53.8/72.5|
|10.93|2088/2279|618.7/543.6|313.7/308.7|0.0/304.1|0.0/22.3|1.7/138.4|911.4/672.1|239.0/182.0|
|10.33|1314/1433|726.8/693.9|163.4/148.4|0.3/0.5|9.3/102.2|92.4/140.5|125.9/111.3|145.3/176.3|
|10.98|971/1097|492.5/497.7|100.0/97.1|1.3/1.0|6.9/81.8|55.0/90.2|138.0/125.8|139.9/156.3|
|10.54|1032/1078|370.8/304.0|180.0/164.1|1.9/1.1|19.0/109.7|100.4/140.5|189.9/156.4|114.2/134.1|
|10.69|693/745|140.0/108.1|185.3/140.2|0.5/1.7|27.3/112.4|84.8/119.2|112.7/90.7|75.0/104.2|
|10.21|251/332|39.7/32.4|12.9/6.1|0.6/1.1|6.7/8.7|20.8/45.7|109.0/138.3|43.3/88.4|
|10.8|646/697|163.9/152.3|142.9/131.5|1.5/3.8|13.1/72.0|67.2/98.9|121.8/95.4|97.2/93.6|

## What changed

* Q2 samples landed in the nullable PLAIN selection closure and bitmap
  count_range. Each output row counted its preceding gap. PLAIN now
  uses the same word ranks as dictionary codes.
* On Q93 the dictionary exporter alone took about 30 ms scaled to the
  CPU pair. Check and copy codes in bulk, then patch just the nulls.
  An invalid code under a null is legal, so repeat the bounds check
  on valid codes only if the bulk check failed.
* Q62, Q93 and Q99 sampled the same scalar rank loop. On AVX-512F
  with BMI2, expand physical codes using definition levels, compress
  selected rows and extract validity bits. Validate only selected codes.
* At SF10 Q33, Q54, Q69, Q98 and Q8 spent 70–110 ms in selection,
  mostly turning 32-bit dictionary codes into mask bits. AVX-512F
  gathers sixteen bounded words into one output mask. Both vector
  kernels retain portable fallbacks. Current Scandal also uses the
  shared kernels. The measurements here use a machine with both features.

## Checks

Final CPU / wall relative to the control in the first table.
These are fresh pairs so divide times within a pair only.

|SF|Query|Control|CPU|Wall|
|---:|---:|---|---:|---:|
|1|2|R|1.086|.975|
|1|62|R|1.150|.961|
|1|93|R|1.046|.898|
|10|99|R|1.086|1.064|
|10|33|S|1.051|.988|
|10|98|S|1.082|.992|
|10|21|S|1.498|1.107|

Direct final / merged pairs on SF10 gave Q69 .839/.888, Q93
.884/.947 and Q21 1.045/1.030 (CPU range .916–1.075).
Q21 parked about 3,500 times for 127 reads. Stack samples inside
libc led to DuckDB task rescheduling, unlike current Scandal.
Combining adjacent excluded stretches left over 3,400 parks and was
discarded. Further work needs a trace of which publications wake
a seat without supplying work. No scheduling changes.

Parquet controls against merged, T3 .970/.940, T6 .993/1.010,
C6 .976/.964, C21 .989/1.001. These four answers matched, as did
the stored hashes of the nine TPC-DS checks. The 99-query means
belong to integration. The selected pairs do not establish either goal.
