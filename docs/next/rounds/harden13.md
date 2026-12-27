# Projection and scaling after 00a3eec65

The earlier 139 MB was live allocation, including recycled Parquet scratch
buffers. The new merge still reproduced it. One DataFusion partition,
original SF1 lineitem Parquet, part keys 100001 through 100020, projecting
order key, extended price and comment, 562 rows. A temporary tagged allocator
recorded outstanding bytes allocated during page creation. In the same
instrumented binary, disabling recycling only at PageBuffer drop isolated
the owners. Counts vary with the schedule and pool reuse.

|Page allocations in bytes|After collect|After dropping results|
|---|---:|---:|
|Shared views, pool enabled|142691184|88105174|
|New projection, pool enabled|72378350|72378350|
|Shared views, recycling disabled|49431557|0|
|New projection, recycling disabled|0|0|

Ordinary projection was exporting dictionaries and string views after
filtering. Gather already detached them. At projection, keep the encoding
when its backing is cheaper than the materialized values. Otherwise use
the shared recursive gather copy and keep it only if smaller. Buffer
capacity is visible to Vortex, but repeated aliases may count more than
once and foreign owners may conceal capacity. Dense batch cuts still share.

The two-row contiguous regression first held 65,792 bytes for two integers.
It checks values and backing for primitives, strings, dictionaries and lists.
Both hosts checked filtered strings and lists against native results. The
allocator measurement is DataFusion only. The worker generator ran at 2,000
cases for the merge and projection. No full suites or clippy.
