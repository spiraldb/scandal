# Host reads, parent e22ce0a6 and change 9b7f337e

The example's two readers and 128 slots do not describe either SQL host.
DataFusion opens footers on spawn_blocking. The owner scan feeds Desk, a process-wide
bank of eight slots with eight persistent threads doing positional reads. Present uses
spawn_blocking per read and counts eight slots per scan.
DuckDB binds synchronously. Its first owner scan sets the query bank's slot count
to max_threads locally and starts that many threads, sharing a positional handle.
Present reads locally on the issuing DuckDB task. Remote VFS access has separate cursors.
Neither SQL host calls scandal-tokio's LocalQueue. Both queue individual reads.

## Before changing dispatch

One separate instrumented pass, mean enqueue-to-take / take-to-result µs per packet.
Depth is total queue time divided by first enqueue to last result. Park intervals
run from Idle through resumption. Bind, footer and post-transfer settlement excluded.

| Query | Duck 8 | Duck 32 | DF 8 | DF 32 |
|---|---:|---:|---:|---:|
| C2 | 43/152 | 115/498 | 40/17 | 43/37 |
| C3 | 32/45 | 22/58 | 26/21 | 25/22 |
| C20 | 45/315 | 151/2470 | 37/180 | 71/375 |
| Hits 1% | 39/256 | 172/1194 | 34/224 | 47/454 |
| LIKE | 43/25 | 113/30 | 38/15 | 38/22 |
| Q1 | 56/239 | 135/5473 | 44/189 | 141/1356 |
| Q6 | 41/57 | 32/74 | 28/30 | 28/30 |
| Q6 +5 ms | 33/5172 | 29/5210 | 30/5146 | 31/5136 |

Hits depth was 0.32/1.17 Duck and 0.26/0.33 DF. Only 7/5% of Duck's queue time
overlapped parked tasks, against 32/52% on DF. At 32 the issue-to-enqueue delay
alone averaged 580/148 µs. Both hosts do pay handoffs while workers sleep.
On C3 and Q6 nearly all queue time overlapped a park, with only one or two
packets queued at peak. Even removing that wait leaves most idle time intact.

## Dispatch and comparison

scandal-next-io starts readers on demand. They drain the queue and park until reuse or shutdown.
Recruit for packets beyond one service interval at Link's measured drain, up to the slot
limit. Always arrange a blocking drain, even if the notified host never returns.
A DuckDB task may take one proven local read before parking. A slow local read can hold
that task. Opens, pinned objects and remote cursors stay on blocking threads.
DF compares latency to transfer time and their sum to a smoothed productive step.
Unknown or slow links wait off runtime. Only Linux polls try one RWF_NOWAIT copy then
yield. A miss or short read retries the original range off runtime. No live store test.

Wall ms / process CPU ms / read calls (syscr), warm-cache medians of three rotating orders
in quiet.sh on node 1 (16 hardware threads). Compare within each host and row only.
Ohm 1.100.0-18 defaults off, release LTO off, 16 units, raised glibc thresholds.
Temporary compare and duckdb_native_suites drivers. Parquet C2, C3, C20 (one-based),
RegionID where WatchID < 4658028103342584113 on all 100 files. SF30 l_linenumber
where l_shipmode LIKE '%AIR%'. TPC-H SF1 after SF30 Q6 exceeded 45 s in warm-up.
+5 ms delays pread and pread64. DF includes open and plan, Duck times the view query.

| Query | n | Duck parent | Duck change | Duck present | DF parent | DF change | DF present |
|---|---:|---:|---:|---:|---:|---:|---:|
| C2 | 8 | 238/1077/869 | 220/1016/869 | 173/692/869 | 249/899/926 | 259/897/926 | 219/755/926 |
| C2 | 32 | 260/1441/869 | 245/1418/869 | 173/1081/869 | 256/1228/925 | 262/1346/925 | 199/1017/925 |
| C3 | 8 | 1439/2404/1782 | 1384/2302/1782 | 225/1103/1768 | 1400/1544/1839 | 1332/1477/1839 | 276/1267/1826 |
| C3 | 32 | 1610/4824/1782 | 1532/4526/1782 | 214/1473/1768 | 1505/2333/1838 | 1447/2365/1838 | 243/1508/1825 |
| C20 | 8 | 219/1012/731 | 215/989/731 | 179/779/731 | 247/970/788 | 234/939/788 | 232/962/788 |
| C20 | 32 | 208/1307/731 | 210/1331/731 | 190/1103/731 | 240/1318/787 | 242/1227/787 | 212/1193/787 |
| Hits 1% | 8 | 347/2261/1984 | 343/2246/1984 | 285/1563/1984 | 390/2149/2041 | 362/2093/2041 | 336/2121/2041 |
| Hits 1% | 32 | 390/3062/1984 | 401/3071/1984 | 272/2339/1984 | 379/2844/2040 | 365/2661/2040 | 322/2504/2040 |
| LIKE | 8 | 449/3161/3357 | 447/3148/3308 | 296/2228/3134 | 504/2946/3353 | 484/2971/3349 | 346/2536/3176 |
| LIKE | 32 | 565/4213/4065 | 573/4284/4093 | 270/3327/3151 | 620/3904/4509 | 582/3884/4407 | 283/3343/3307 |
| Q1 | 8 | 179/1300/480 | 186/1380/466 | 85/568/140 | 238/1660/543 | 235/1627/541 | 97/638/200 |
| Q1 | 32 | 207/2014/109 | 193/1971/107 | 132/1004/143 | 241/2463/622 | 238/2455/602 | 102/890/199 |
| Q6 | 8 | 1914/2283/698 | 1890/2240/692 | 56/358/299 | 1795/1839/735 | 1872/1925/741 | 58/366/329 |
| Q6 | 32 | 2058/3550/696 | 1991/3348/696 | 90/559/330 | 1831/2060/740 | 1892/2136/740 | 79/578/390 |
| Q6 +5 ms | 8 | 2212/669/352 | 2190/643/352 | 224/303/257 | 2180/438/393 | 2170/431/393 | 296/350/480 |
| Q6 +5 ms | 32 | 2267/1578/352 | 2259/1580/352 | 109/643/399 | 2192/520/392 | 2179/517/392 | 251/448/372 |

Median paired wall changes vs parent above 5% were Duck C2 −7/−6%, Q1 at 32 −8%,
DF hits −7/−6%, LIKE at 32 −7%, Q6 at 8 +6%. DF C2 CPU at 32 rose 9%.
Neither host closed the gap to present on C3 or Q6. Adding 5 ms gave no clear gain.
A separate strace at 8 saw 23/42/0/0 DF NOWAIT calls on hits/LIKE/C3/delayed Q6.
Duck dedicated readers made only 561 C3 preads for about 1,600 scan packets.
Answers matched within host, counts only on hits (1,005,457) and LIKE (51,428,430).
Passed 9 Duck device tests, 26 DF tests, 2 queue tests, Loom (16/27 schedules), 2,000 generated cases.
