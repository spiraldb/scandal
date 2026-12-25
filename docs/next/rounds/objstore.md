# Local object-store comparison

The new engine took over 10% longer in 17 of 42 comparisons, transferred more
bytes in five and made more GETs in 31. Neither engine was changed.
The comparison uses disk-backed range GETs through
`object_store`, including file open. The old host uses `scandal_tokio::ObjectStoreDriver`
and the object-storage scheduler and coalescing presets. The new host seeds the link
with the simulated aggregate bandwidth and 30 ms latency. Both use plain worker
threads and a four-thread Tokio runtime for I/O.

The default experiment uses 2,000 decimal MB/s, 90 MB/s per request and 128
concurrent GETs. Active transfers share the link equally up to the per-request
cap. Each GET draws 30, 150 or 500 ms with probabilities 98.9%, 1% and 0.1%.
Paired scans use the same seed and draw by GET ordinal. Disk service overlaps
simulated transfer after the wait. Local scheduling and timer overhead remain.

Peak held counts the original response buffers from delivery to last drop,
including slices, once per allocation. It excludes transfers in progress, copies,
decoded arrays and other heap use. Wall time includes opening the file format,
scanning, canonicalizing all output and draining issued requests. It excludes
runtime construction and teardown. CPU includes the simulator. Each change
in the set of active transfers wakes the others to recalculate their rates.
A burst can therefore cost CPU and actual service can fall below the cap.
This models an upper bound on throughput, not dedicated hardware.

## Five-pair medians

Each cell gives **current / new**. Bytes and peak held are exact byte counts.
Wall and CPU are milliseconds. Δ is the change in median wall time. The primary
run uses the D13 glibc thresholds. Default wall is a second set of five pairs with the default allocator.
The machine was shared throughout. Neither run overlapped a logged freeze.
Many small scans spent most of their time waiting, so they are less sensitive
to CPU contention. Treat wall times as indications. In particular the
`q1` comparison reverses at 16 with default allocation, and the `q6`
loss moves between worker counts. The allocator runs were sequential,
so load and allocator effects cannot be separated.

| Case | Workers | GETs | Bytes | Wall | CPU | Peak held | Δ | Default wall |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| one | 8 | 82 / 128 | 52,181,665 / 41,410,551 | 263.2 / 310.2 | 430.6 / 446.6 | 26,248,544 / 15,404,049 | +17.8% | 370.2 / 430.4 |
| one | 16 | 92 / 128 | 47,365,961 / 41,410,551 | 262.5 / 304.5 | 434.3 / 467.9 | 35,423,186 / 15,059,353 | +16.0% | 341.5 / 392.1 |
| q6 | 8 | 104 / 223 | 56,900,021 / 48,582,384 | 473.2 / 570.2 | 477.0 / 529.8 | 28,728,602 / 13,132,621 | +20.5% | 636.6 / 647.5 |
| q6 | 16 | 143 / 228 | 57,148,404 / 48,583,170 | 559.9 / 473.7 | 507.8 / 560.8 | 34,619,688 / 19,335,445 | -15.4% | 595.5 / 676.9 |
| q1 | 8 | 67 / 106 | 52,756,993 / 52,789,701 | 597.5 / 608.7 | 741.0 / 763.2 | 30,469,777 / 21,530,187 | +1.9% | 766.6 / 614.5 |
| q1 | 16 | 83 / 101 | 52,756,993 / 52,806,093 | 399.0 / 523.0 | 824.0 / 862.2 | 42,254,764 / 35,716,160 | +31.1% | 656.4 / 545.9 |
| li_full | 8 | 148 / 148 | 43,981,998 / 43,981,998 | 418.2 / 483.5 | 488.6 / 534.3 | 21,538,845 / 38,442,994 | +15.6% | 537.2 / 579.5 |
| li_full | 16 | 148 / 148 | 43,981,998 / 43,981,998 | 330.4 / 374.2 | 542.4 / 575.9 | 27,711,531 / 34,743,945 | +13.2% | 557.3 / 586.5 |
| li_point | 8 | 4 / 7 | 2,004,081 / 1,538,478 | 140.1 / 141.3 | 31.6 / 29.7 | 1,826,825 / 1,487,512 | +0.9% | 139.3 / 151.0 |
| li_point | 16 | 4 / 7 | 2,004,081 / 1,538,478 | 145.1 / 132.8 | 34.5 / 32.7 | 1,826,825 / 1,487,512 | -8.4% | 142.2 / 151.1 |
| cb_range | 8 | 8 / 9 | 830,788 / 685,965 | 136.8 / 196.6 | 31.2 / 29.3 | 656,725 / 636,164 | +43.7% | 164.0 / 309.9 |
| cb_range | 16 | 8 / 9 | 830,788 / 685,965 | 142.4 / 196.5 | 33.1 / 31.8 | 656,725 / 636,164 | +37.9% | 157.6 / 247.3 |
| cb_user | 8 | 21 / 241 | 26,219,951 / 9,994,749 | 213.4 / 312.4 | 250.9 / 285.0 | 16,822,948 / 6,125,926 | +46.4% | 262.7 / 390.5 |
| cb_user | 16 | 22 / 241 | 26,127,521 / 9,994,749 | 214.9 / 315.9 | 261.6 / 281.1 | 16,247,204 / 6,190,498 | +47.0% | 276.7 / 344.8 |
| cb_like | 8 | 322 / 11 | 18,917,158 / 17,297,468 | 1030.8 / 506.7 | 1251.2 / 1148.7 | 1,306,823 / 17,297,468 | -50.8% | 1116.2 / 711.0 |
| cb_like | 16 | 325 / 11 | 18,917,158 / 17,297,468 | 662.2 / 372.7 | 1354.8 / 1206.4 | 1,322,486 / 17,297,468 | -43.7% | 857.9 / 571.1 |
| cb_full | 8 | 30 / 31 | 38,893,033 / 22,349,127 | 692.8 / 347.4 | 727.0 / 634.1 | 8,664,231 / 22,349,127 | -49.9% | 758.5 / 464.9 |
| cb_full | 16 | 36 / 31 | 47,032,534 / 22,349,127 | 504.4 / 377.9 | 764.0 / 649.5 | 12,409,495 / 21,316,972 | -25.1% | 568.3 / 568.3 |
| hits_counter | 8 | 11 / 19 | 20,956,932 / 19,198,104 | 296.1 / 245.4 | 190.4 / 189.6 | 19,761,077 / 18,404,765 | -17.1% | 372.8 / 305.5 |
| hits_counter | 16 | 11 / 19 | 20,956,932 / 19,198,104 | 296.0 / 252.3 | 203.1 / 199.3 | 19,761,077 / 18,404,765 | -14.8% | 338.0 / 306.3 |
| hits_counter.p | 8 | 20 / 134 | 23,489,637 / 22,518,016 | 342.5 / 383.6 | 289.0 / 316.5 | 21,619,624 / 14,905,764 | +12.0% | 399.6 / 446.1 |
| hits_counter.p | 16 | 20 / 128 | 23,489,637 / 22,633,186 | 328.4 / 353.8 | 304.0 / 340.8 | 20,620,684 / 15,722,884 | +7.7% | 345.8 / 405.4 |
| hits_user | 8 | 5 / 9 | 3,774,959 / 3,670,498 | 104.5 / 96.5 | 38.8 / 35.3 | 3,648,184 / 1,376,385 | -7.6% | 105.6 / 100.5 |
| hits_user | 16 | 5 / 9 | 3,547,241 / 3,670,498 | 112.1 / 97.9 | 40.5 / 39.5 | 3,376,797 / 1,849,368 | -12.7% | 106.6 / 97.8 |
| hits_user.p | 8 | 21 / 24 | 13,910,589 / 5,670,205 | 213.1 / 239.9 | 76.7 / 53.8 | 5,841,312 / 2,096,878 | +12.6% | 212.3 / 241.1 |
| hits_user.p | 16 | 21 / 24 | 14,788,889 / 5,670,205 | 210.2 / 243.6 | 81.2 / 59.4 | 6,208,969 / 2,037,090 | +15.9% | 212.2 / 207.0 |
| hits_like | 8 | 10 / 18 | 20,946,382 / 20,117,352 | 209.0 / 242.5 | 214.7 / 216.5 | 16,895,064 / 15,275,038 | +16.0% | 231.3 / 234.5 |
| hits_like | 16 | 10 / 18 | 20,946,382 / 20,117,352 | 228.0 / 218.0 | 223.7 / 214.8 | 15,714,427 / 15,275,038 | -4.4% | 220.4 / 249.2 |
| hits_like.p | 8 | 39 / 36 | 92,829,563 / 92,892,929 | 609.0 / 516.6 | 1106.1 / 1142.1 | 35,704,926 / 90,812,728 | -15.2% | 681.3 / 718.1 |
| hits_like.p | 16 | 43 / 36 | 92,675,605 / 92,892,929 | 513.8 / 469.6 | 1201.3 / 1217.4 | 55,217,882 / 90,970,414 | -8.6% | 673.8 / 727.8 |
| hits_phrase | 8 | 19 / 19 | 2,407,308 / 2,407,308 | 115.4 / 126.2 | 60.4 / 51.8 | 1,268,607 / 1,731,702 | +9.4% | 114.8 / 113.1 |
| hits_phrase | 16 | 19 / 19 | 2,407,308 / 2,407,308 | 119.9 / 112.1 | 60.3 / 53.0 | 1,290,620 / 1,798,599 | -6.5% | 122.4 / 115.5 |
| hits_phrase.p | 8 | 66 / 83 | 31,459,958 / 30,938,618 | 328.9 / 423.2 | 416.6 / 394.3 | 12,403,169 / 21,458,566 | +28.7% | 470.7 / 454.9 |
| hits_phrase.p | 16 | 68 / 84 | 32,204,206 / 30,938,618 | 323.5 / 325.3 | 443.2 / 421.3 | 17,356,165 / 24,499,878 | +0.6% | 429.2 / 635.7 |
| hits_adv | 8 | 19 / 19 | 1,140,558 / 1,140,558 | 110.6 / 103.8 | 50.0 / 45.3 | 742,285 / 927,944 | -6.1% | 143.0 / 148.1 |
| hits_adv | 16 | 19 / 19 | 1,140,558 / 1,140,558 | 107.6 / 101.8 | 53.7 / 49.2 | 750,165 / 956,873 | -5.4% | 129.7 / 167.4 |
| hits_adv.p | 8 | 59 / 84 | 2,421,118 / 2,126,460 | 219.7 / 293.7 | 92.4 / 95.5 | 815,794 / 1,028,273 | +33.7% | 213.3 / 287.7 |
| hits_adv.p | 16 | 60 / 93 | 2,421,722 / 2,126,056 | 214.3 / 273.3 | 98.5 / 106.6 | 857,500 / 1,124,455 | +27.6% | 216.3 / 289.5 |
| hits_full | 8 | 18 / 36 | 30,440,945 / 27,634,018 | 216.8 / 225.1 | 229.7 / 233.5 | 20,661,105 / 18,885,677 | +3.8% | 283.2 / 277.6 |
| hits_full | 16 | 18 / 36 | 30,440,945 / 27,634,018 | 221.1 / 231.5 | 233.3 / 232.2 | 20,661,105 / 19,986,908 | +4.7% | 266.3 / 257.4 |
| hits_full.p | 8 | 35 / 101 | 154,548,707 / 122,717,703 | 595.1 / 499.6 | 1076.9 / 1119.3 | 43,758,307 / 111,691,627 | -16.0% | 748.9 / 777.5 |
| hits_full.p | 16 | 40 / 100 | 152,187,325 / 122,717,703 | 436.5 / 435.0 | 1169.2 / 1183.1 | 82,308,864 / 109,215,584 | -0.4% | 810.3 / 591.3 |

## Where time goes, ranked

Ranked by the sum of positive median gaps for the affected workloads across
both worker counts, rounded to ms. These are observed gaps, not promised
savings. The two worker counts are alternatives. Some gaps change sign with
load or request order. The emphasis is on recurring dependencies visible in
the traces. A GET can span several columns, so I intersected byte ranges
with the footer's chunk and dictionary offsets. All times below are ms from
the start of a separate scan unless marked as medians.

1. **Separate dictionary tests before reading data, about 520 ms across
   `q1`, `q6`, `one`, `hits_adv.p` and `hits_counter.p`.** In
   `one` at 8, after the 524,288-byte tail, the new host got a 5,461-byte
   ship-date dictionary at 43.8, issued it at 43.9 and finished at 76.4.
   Only at 77.4 did it get the following 184,770 bytes and the price
   column. It fetched 25 stand-alone ship-date dictionaries in that trace.
   The old engine started with larger reads. The new engine saved bytes but
   exposed another latency before decoding. For `q1`, the later combined
   GET can also cross the dictionary just fetched. The entire excess in the
   two traces was ship-date dictionaries, 103,739 and 54,578 bytes, exactly
   the reported bridged bytes. At 16, all-worker idle time including the new
   footer was 101 ms versus 53 plus the old 39 ms footer. The last GET
   finished at 354 versus 311. CPU and scheduling also matter here, with
   over 800 CPU ms per scan. The trace does not explain all 124 ms of the
   median gap as I/O.

   At 8, `q6` split off 24 dictionaries each for quantity, discount and
   ship date. The price GET at ordinal 205 was asked for at 386.7, issued
   immediately and finished at 546.1 after a 150 ms draw. All workers waited
   from 461.3. The old trace ended its GETs at 349 after 99 requests.
   In the timed fifth pair only new reached the 150 ms draw at ordinal 202.
   At 16 the median reversed. Both engines encountered 500 ms draws in
   two of the five pairs.

   The clearest dependency is `hits_adv.p`. GET 9 at offset 30,394,632
   fetched **31 bytes** at 98.1/98.3/251.3. GET 79 at the very next byte
   fetched 905 bytes at 252.0/253.9/289.3. The old host had already requested
   both AdvEngineID and RegionID by 122. Even the no-tail pair took 206
   versus 150 at 8 and 197 versus 134 at 16. In `hits_counter.p` at 8,
   four CounterID and eight IsRefresh dictionary GETs of 36 and 31 bytes
   preceded data, then EventTime, UserID and URL reads continued to 232.
   The old trace had only 20 GETs and finished them by 190. New hit 150 ms
   draws on GETs 80 and 116. The largest opportunity here is to avoid
   making a dictionary a prerequisite when rejecting the group is unlikely.

2. **Fragmented page requests in `cb_user`, 200 ms.** At 8 the new scan
   asked for essentially all the data by 55 ms, including 100 EventTime
   ranges and 80 predominantly UserID ranges. The old scan had ten large
   ranges of each. The 128-request cap put part of the new scan in a second
   wave. GET 228 was asked for at 55.3, issued at 109.9 and finished at
   264.6, with all workers waiting from 209.5. At 16 the corresponding
   figures were 58.2/136.5/289.4 and 209.1. Every timed new scan reached a
   150 ms draw, versus one of five old scans. The new engine's 64 KiB gap
   cap and 8 MiB combined-read cap are smaller than the old preset's 1 MiB
   and 16 MiB. Combining nearby pages could trade back some of the 16 MB
   saved to avoid a second wave and reduce exposure to tails.

3. **Selective lookups in serial stages, 175 ms across `cb_range` and
   `hits_user.p`.** In `cb_range` at 8 the 72-byte SearchPhrase
   dictionary finished at 81.2, its 304-byte data at 123.8. EventTime
   and the first output ranges followed at 125.5, with more UserID and
   URL at 161–163, ending at 199. Old got the 376 bytes together alongside
   EventTime and UserID, ending at 135. The extra two waits persist at 16.
   In `hits_user.p` the first 71,120-byte UserID dictionary was the only
   post-footer GET until 84.8 at 8 or 93.7 at 16. Then came the other
   dictionaries and finally selected pages and EventTime. Old fetched
   UserID and EventTime together much earlier. New saved 8–9 MB and CPU,
   but paid one more round trip even in pairs without tail draws.

4. **Later projected columns in `hits_phrase.p` and `hits_like`,
   129 ms combined, almost entirely at 8.** In `hits_phrase.p` at 8,
   new started with dictionary reads, began SearchPhrase data and UserID
   at 84, and kept asking for UserID until 316. Old started both at 69
   and made its final request at 287. The second timed new scan also
   reached tail ordinal 69. CPU was lower for new. At 16 the median gap
   disappeared. In `hits_like`, old combined URL and UserID across gaps
   into nine data reads. New split them and the last 17,699-byte UserID
   GET at 8 followed at 118.2, finishing at 160.0. Old finished at 156.
   Only new hit ordinal 11's 150 ms delay in the second pair. The trace
   supports extra tail exposure but only a small difference without a
   tail. The 8-worker loss reversed at 16.

5. **Burst delivery and CPU in `li_full`, 109 ms.** Both engines got
   exactly the same three chunks per group plus the footer. New submitted
   all 147 data GETs between 43 and 50 at 8, with up to 70 ms waiting for
   a permit, versus old spreading submissions to 309. At 16 the maximum
   queue wait was 96 ms. Both drew 500 ms on GET 13 in the first pair.
   New actually finished the last GET slightly earlier at 8, and held
   more responses at once. A second trace without tails
   (seed 17) at 8 showed the last response at 321 of 555 ms for new,
   versus 392 of 413 for old. This left 234 versus 21 ms to finish work
   after I/O, consistent with less overlap. At 16 the last new GET instead
   finished later (354 versus 308).
   CPU time rose by 46 and 34 ms and the timing of work relative to
   arrivals changed. This is a weaker target than removing a serial GET.

### Byte and request differences without a large time loss

- **`hits_like.p`**. The extra 63,366 / 217,324 bytes were entirely UserID
  data pages. At 8 the differences were 48,886, 8,047 and 6,433 bytes in
  groups 13, 17 and 30. At 16 four further groups contributed, including
  128,291 bytes from group 27. New recorded 168,764 unused bytes and zero
  bridged bytes at both counts. It fetched projected data that the filter
  did not end up using. Old also varied in how much it fetched early.
  New retained about 91 MB of responses and used over 1,100 CPU ms, so
  the faster primary medians should not be read as a pure link effect.
- **`hits_user`**. At 16 new always read 3,670,498 bytes, old ranged from
  2,804,875 to 3,774,959. New issued four EventTime and four UserID
  ranges together before filtering. Its stats show 1,811,069 unused
  bytes. In the first trace it fetched the 545,942-byte EventTime chunk
  in group 0 which old skipped. Old crossed gaps containing ClientIP,
  RegionID, EventDate and CounterID, so even the sign depends on which
  projected ranges it issued. The first traced old scan was at the high
  end of the byte range. A second old trace with exactly the median
  3,547,241 bytes (8 workers, seed 59) skipped the 720,036-byte EventTime
  chunk in group 4, saving 123,257 bytes net after crossing other gaps.
- **`li_point`**. In group 24 new asked for 25,454 bytes at 62 then five
  ranges at 99 after that read finished at 95. Old used three wider data
  ranges. New avoided skipped parts of order key, part key and comment.
- **`cb_full`**. New got the three requested columns per group in 30 data
  GETs. Old merged across unrequested URL bytes and could fetch overlapping
  ranges. At 8 the extra median request for new saved 16.5 MB.
- **`hits_counter`, `hits_full` and `hits_full.p`**. These splits
  preserve bandwidth. Old included unrelated chunks between projected
  columns. In the unpaged full scan these included UserID, ClientIP,
  UserAgent and OS. In the paged full scan EventTime and UserID alone
  account for over 30 MB of the traced difference at 8. New issued the
  paged full scan's last data request near 56 ms versus 605 for old,
  retaining over 110 MB at peak. For counter at 8 the old trace also
  crossed Referer, ClientIP and RegionID, while the new data requests
  were already out by 48. More requests did not mean more round trips.

The default-allocator pass also flagged unpaged `hits_adv` at 16.
Both traces fetched the same nine AdvEngineID and nine RegionID chunks
after the footer, all requested by 59 ms. The same 150 ms draw ended
at 215 old and 204 new. There is no trace evidence of extra reads or
a longer dependency chain. The default wall difference was not reproduced
in that trace or in the primary run.

## Last GET in each primary trace

The trace line `get id offset length asked issued finished delay` records
microseconds from a common host clock, except the injected delay in ms.
Asked is the handoff from an engine to the host, issued is admission through
the store semaphore and finished is response availability. Internal registration
and first decoder use are private to the engines. The observable **need**
signal here is when all scan workers are idle waiting for progress. It is
a stall indicator, not a claim that a particular decoder first accessed
a range then. An idle interval may depend on multiple reads. The old
footer is polled synchronously and has no worker idle event.

Each cell below shows the largest overlapping column and zero-based row
group, GET length, then **asked / issued / finished / waiting since** in
ms and the latency draw in parentheses. D before a name means dictionary.
A dash means there was no all-worker stall longer than 1 ms spanning that
completion and starting after handoff. Earlier reads can be on the critical
path too. Tracing and changing load can move these examples away from
the medians.

| Case | Workers | Current | New |
|---|---:|---|---|
| one | 8 | Dl_extendedprice[42] 646678 298.1/298.2/338.6/298.9 (30) | Dl_extendedprice[38] 646977 257.2/259.8/304.8/– (30) |
| one | 16 | Dl_extendedprice[10] 646574 252.0/261.1/314.1/310.7 (30) | Dl_extendedprice[32] 647404 251.6/252.6/293.1/– (30) |
| q6 | 8 | Dl_extendedprice[35] 646894 304.4/304.5/348.9/342.6 (30) | Dl_extendedprice[1] 646609 386.7/386.7/546.1/461.3 (150) |
| q6 | 16 | Dl_extendedprice[32] 647404 231.6/232.0/392.5/333.7 (150) | Dl_extendedprice[19] 646830 428.1/428.2/467.3/432.3 (30) |
| q1 | 8 | Dl_extendedprice[18] 793430 363.2/365.2/413.1/– (30) | Dl_extendedprice[48] 897728 365.6/366.4/434.6/– (30) |
| q1 | 16 | Dl_extendedprice[22] 1068771 264.3/264.4/310.9/305.2 (30) | Dl_extendedprice[43] 879239 306.5/309.7/353.8/– (30) |
| li_full | 8 | l_orderkey[26] 197382 48.2/50.4/554.5/366.0 (500) | l_orderkey[4] 195051 42.8/42.9/546.5/220.9 (500) |
| li_full | 16 | l_orderkey[13] 195873 44.4/44.5/550.3/304.8 (500) | l_orderkey[4] 195051 48.6/49.3/552.8/237.6 (500) |
| li_point | 8 | l_comment[24] 714642 56.4/65.0/105.4/78.0 (30) | Dl_partkey[24] 274388 99.0/99.1/136.1/133.7 (30) |
| li_point | 16 | Dl_partkey[24] 587895 52.1/52.2/93.0/57.6 (30) | l_comment[24] 354031 107.3/107.4/148.2/147.3 (30) |
| cb_range | 8 | UserID[4] 91153 102.0/102.1/134.7/– (30) | UserID[4] 41728 162.7/163.1/198.8/– (30) |
| cb_range | 16 | URL[4] 40908 87.0/87.0/120.6/– (30) | URL[4] 13287 148.3/148.7/181.4/151.9 (30) |
| cb_user | 8 | UserID[6] 1054122 58.1/58.2/124.4/– (30) | URL[4] 129502 55.3/109.9/264.6/209.5 (150) |
| cb_user | 16 | UserID[1] 1629866 54.0/54.2/148.5/– (30) | UserID[5] 33716 58.2/136.5/289.4/209.1 (150) |
| cb_like | 8 | URL[4] 47452 900.7/900.9/947.5/– (30) | UserID[9] 1677318 56.6/56.7/125.8/– (30) |
| cb_like | 16 | UserID[7] 79716 646.4/647.4/802.1/790.0 (150) | UserID[3] 1677318 49.2/58.1/179.4/– (30) |
| cb_full | 8 | UserID[4] 1681114 888.9/889.0/940.4/915.0 (30) | UserID[2] 1146552 56.4/56.6/221.7/– (150) |
| cb_full | 16 | UserID[1] 1681114 511.0/513.9/690.8/610.5 (150) | SearchPhrase[9] 3796 42.7/46.2/228.8/– (150) |
| hits_counter | 8 | DURL[5] 4825129 108.9/113.6/209.2/– (30) | DURL[8] 664955 43.1/47.6/213.0/– (30) |
| hits_counter | 16 | DURL[7] 4631273 205.4/210.1/320.5/– (30) | DURL[7] 3390765 72.4/72.4/154.2/– (30) |
| hits_counter.p | 8 | URL[6] 3396708 114.4/115.3/189.9/– (30) | URL[25] 135372 177.8/178.2/333.3/– (150) |
| hits_counter.p | 16 | URL[5] 3433258 128.8/129.0/208.5/– (30) | UserID[9] 15851 217.6/262.4/421.1/– (150) |
| hits_user | 8 | EventTime[4] 1140528 71.8/71.9/124.8/112.2 (30) | EventTime[1] 545091 54.1/54.2/112.7/– (30) |
| hits_user | 16 | EventTime[6] 1123369 74.0/74.1/125.6/– (30) | EventTime[1] 545091 49.2/49.2/107.7/– (30) |
| hits_user.p | 8 | DUserID[30] 1577796 108.7/110.7/166.8/157.3 (30) | DUserID[28] 416233 137.5/137.7/180.5/175.4 (30) |
| hits_user.p | 16 | DUserID[13] 571835 58.0/58.3/121.8/– (30) | DEventTime[6] 380527 186.4/189.4/227.7/222.5 (30) |
| hits_like | 8 | DURL[5] 3836396 57.5/61.9/155.9/– (30) | UserID[8] 17699 118.2/118.7/160.0/– (30) |
| hits_like | 16 | DURL[4] 3937470 52.4/56.0/139.1/– (30) | DURL[5] 3593979 43.9/44.0/120.8/– (30) |
| hits_like.p | 8 | URL[20] 4658472 471.1/473.8/567.8/562.7 (30) | DUserID[26] 227158 640.6/640.6/680.2/677.6 (30) |
| hits_like.p | 16 | DUserID[17] 645192 404.6/404.7/443.8/– (30) | DUserID[20] 652218 616.5/617.0/656.2/650.2 (30) |
| hits_phrase | 8 | UserID[8] 17699 52.4/57.1/90.6/– (30) | UserID[3] 121199 51.1/51.1/96.4/– (30) |
| hits_phrase | 16 | UserID[1] 122222 68.2/68.3/110.1/– (30) | UserID[6] 135711 49.0/52.0/125.0/– (30) |
| hits_phrase.p | 8 | SearchPhrase[21] 1161736 287.3/287.3/334.8/– (30) | DUserID[27] 595494 315.7/318.0/358.9/355.2 (30) |
| hits_phrase.p | 16 | DUserID[29] 664605 241.9/242.0/289.4/286.2 (30) | DUserID[30] 794983 374.1/375.4/417.4/410.7 (30) |
| hits_adv | 8 | RegionID[5] 52057 64.1/70.6/229.8/127.6 (150) | AdvEngineID[5] 23281 55.5/62.4/219.4/115.5 (150) |
| hits_adv | 16 | AdvEngineID[0] 29352 54.5/54.6/211.4/111.7 (150) | AdvEngineID[7] 23273 48.8/54.9/213.0/118.0 (150) |
| hits_adv.p | 8 | RegionID[8] 27457 48.9/50.3/202.5/161.2 (150) | AdvEngineID[7] 905 252.0/253.9/289.3/272.4 (30) |
| hits_adv.p | 16 | AdvEngineID[25] 1320 60.7/63.4/220.3/205.3 (150) | AdvEngineID[6] 930 239.2/240.5/395.5/243.1 (150) |
| hits_full | 8 | DURL[7] 3804755 50.2/50.8/167.2/– (30) | RegionID[4] 63520 52.8/53.0/209.8/– (150) |
| hits_full | 16 | DURL[6] 3939377 57.9/67.2/150.5/– (30) | RegionID[4] 63520 51.8/52.5/208.8/– (150) |
| hits_full.p | 8 | DWatchID[27] 3726315 604.5/607.3/724.4/– (30) | URL[22] 3971506 50.4/50.6/256.9/– (30) |
| hits_full.p | 16 | URL[12] 4119423 437.3/437.4/517.6/– (30) | DWatchID[26] 1216117 45.0/46.8/243.5/– (150) |

## Verification

Each allocator run completed 420 timed scans with matching row counts for
every pair. Separate `--check` runs at 8 workers, seed 0, matched both
order-independent row hashes in all 21 cases. The two store tests passed
using `rustc +ohm --test` on the module with the release dependencies.
The Cargo test invocation was stopped while queued on the shared build
lock. No engine tests or workspace suite were run.

## Reproduce

Build in this worktree. Unsetting the two trust opt-ins did not resolve the
`custom-labels` opaque linker argument error, so these runs disable Ohm defaults.

```sh
(
  . /mnt/nvme/sn/ohm-env.sh
  unset CARGO_UNSTABLE_OHM_PROC_MACRO_TRUST CARGO_UNSTABLE_OHM_NATIVE_TOOL_TRUST
  export CARGO_BUILD_JOBS=4 CARGO_TARGET_DIR="$PWD/target"
  export CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
  cargo +ohm -Zohm-defaults=no build --release -p scandal-next-compare
)
root=$PWD
(
  cd /mnt/nvme/scandal-next-parquet
  export MALLOC_MMAP_THRESHOLD_=1000000000 MALLOC_TRIM_THRESHOLD_=100000000000
  python3 "$root/crates/scandal-next-compare/objstore.py" "$root/target/release/compare" "$root/target/objdata"
)
```

Use a fresh output directory for a new run. The script resumes at missing
case/worker pairs. It strips the list's `.p` suffix for the query and keeps it
in the results to distinguish the paged file. For one pair use
`compare FILE CASE --store 2000 --requests 128 --workers 8 --seed 0 --trace`.
The range for `--store` is 1000 to 3000 MB/s. No network or credentials.

Each timed sample runs in its own process. Pair order flips every repetition
and starting order alternates by case and worker count. Seeds are five times
the zero-based list position plus 0 through 4. CPU is process user plus system
ms from child resource usage, including startup. Each column has its own
median of five, so a row need not describe a single run. The traces use a
separate pair with the first seed. They do not contribute to the medians.
