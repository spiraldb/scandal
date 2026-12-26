# DataFusion SQL through the cursor

Merged joined6 at 37b0dffa (merge c1b559e8). A directory's addresses are upper bounds, so the host uses
its batch floor until it has an exact size. The schema file is the first
ready cell. Other footers belong to the scan.

A footer may request several waves. Each wave uses the ordinary wants,
slots, issuer and landing. The first row stretch waits for both the
description and its predecessor. The last decision covers the address gap
unless a finished prefix already covers it. The one-poller regression
reverses waves across empty files and checks both full and limited scans.
Both generated suites passed at 2,000 cases.

The DataFusion slot uses the compare executable. Unnest, nested fields,
a separate validity node and fallible tests report a fallback on stderr
and in fallbacks.log. Inline page validity works. No fallback was needed
on the requested SQL. The probe's second scan intersects requested
addresses before fetching footers. A single selected address in the
reversed-wave test pays for two footer waves and one payload only.

The first C23 comparison found 15,911 narrow rows handed over and no
decode after a bound. The new local sort had a live filter while the scan
subscribed to the removed sort, which still showed an empty filter.

C23 now runs DataFusion's existing post-optimization filter pass on the
replacement subtree. This is shared by the engines. The live hint cut
URL decode from 99,997,497 to 11,990,301 rows in a plan trace. The paired
recheck handed over 175 rows (median) and used 429 MB including hydration,
1.087 times the faster control. All nine answer hashes agree.

Vortex C20 used 2,393 pages, 3,151 slices and 1,165 concatenations.
A single-column stable predicate now keeps one result on its decoded
page. It releases with the page. That removes every slice and concat in
this scan. CPU was 2,370 vs 2,390 ms on the first engine, with 4,276 vs
2,343 reads. Wall ratio 1.41. A trace shows adjacent codes and dictionary,
e.g. 55,716 bytes, a four-byte gap and 709,084 bytes. The cap treated
each span as a page even when neither can decode alone.

Using the indivisible page as the floor on a slot's share brought C20
reads to 2,628 vs 2,348 in the same session. CPU 2,343 vs 2,374 ms,
wall 1.408. A worker admitted a planning turn, then put it behind all
the CPU work. Each file boundary needed this twice.

Giving admitted work a direct take instead of a landing grew the implementation
by 33 lines. The paired Vortex C20 and C24 ratios were still 1.35 and 1.55
and Parquet C22 and C27 still 1.11 and 1.13. Removed in c9faecb3.

### Regret

The generation reset is gone. A newer hint that erases a speculative
handoff halves the window. A paid delivery doubles it even after a bound
change. An empty result of a required test also did useful work. The
existing head dependencies stay outside the window. The two 2,000-case
runs passed. The first paired run after removing resets put Parquet C23
and C24 at 1.00 and 1.04 times first and Vortex C24 at 1.38.

### The three replay cases at eight

The inherited DataFusion pool imposed another ceiling on recruitment
after the bank had approved a flight. Above the poll cache's 64 KiB
boundary, only the blocking readers can help. The first measurement
gave V-sparse 35 worker-ms of read sleep against 2 for first. Using
the existing queue-driven Readers constructor on the shared device
gave 1 vs 3, with 320 reads (first 147), and ratios 1.21 on V-sparse,
1.03 on V-hits and 0.78 on P-hits-ord. V-hits used 18,555 minor faults
against first's 8,397. The device change applies to core too.

Count all the bytes of a flight for the slot share, including requests
already at the device. While a flight covers planning and wanted bytes
are below their low mark, let neighbouring offers accumulate. The
recheck gave 240 reads for V-sparse against first's 157, 98.7 MB vs
95.4 MB. The ratio 11.7 / 10.6 is 1.104, just above the bar. V-hits
was 1.096 and P-hits-ord 0.831.

The planning take now collects adjacent stretches into one offer up to
the free slots. Each stretch still needs its own admission, funding and
page counts. In the targeted qd session V-sparse used 116 reads for
95.7 MB, at the threshold to the printed precision. V-hits and ordered
P-hits took 22 and 48 reads.

A single planning turn spanning multiple speculative offers sometimes
finished V-T8 before the replay sent its halfway bound. Returning to the
marks between bets preserved late decoding in nine trials at 1, 8 and
32. Neither the replay assertion nor the window's initial size changed.
Fable is reviewing the start of the window separately.

### Grouping

Parquet C27 had 1,700 grouped calls, 8,510 partial rows and 2,287
slices on URL. Splitting the survivors evenly, using the existing split
size as a minimum, left 900 calls, 7,710 rows and 1,421 slices. First
handed over 7,709 rows. The paired time ratios to the preceding build
were 0.962 for C27 and 0.966 for C21, both within the noise rule.
The C27 trace still spent about 8.1 CPU seconds decoding URL across
900 pages, far more than the 1.46 seconds grouping. V-T18 now uses
91 calls and exports the same 1,500,076 partial rows.

A ready file used to put its successor on the queue after exposing
its last stretch. An unopened one did so when it first asked for the
footer. Removed the distinction and the stored directory bit. Both
expose the next description on the same turn. Admission still measures
the lead from the current row planner. A trial also counted unlimited
queued takes as read cover. It put the second read behind the first
delivery even with room for both in the one-slot test. Kept the cap.

### SQL at eight workers

The harness slot is `--cursor DIR` with an absolute
path to the directory of the DataFusion compare executable. For these
targeted sessions I called `benchmarks/arms/run.py`'s `invoke` with its
ClickBench SQL and tie breaks. All arms used the same Ohm release build.
Each query rotated its readers over three rounds in one quiet.sh
session with a 112-second timeout. The four logs in
`/mnt/nvme/sn/bench/cursor-sql/k1` through `k4` cover Vortex, Parquet
C22/27, C23/24/2 and C20/21 respectively. Each cell is a median.
Wall time is in ms. Reads and MB are process totals including footers.
The ratio uses the best other reader for that query in that session.
All 99 answer hashes matched their query controls. No fallback in any
of those samples. DF denotes DataFusion's own Parquet reader.

| SQL at 8 | First | DF or V1 | V2 | Cursor | × best other | CPU ms¹ | Reads¹ | MB¹ | Rows handed over¹ |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| P-C2 | 185.6 | 171.3 | — | 201.0 | **1.173** | 1359 | 2061 | 96.4 | 8 |
| P-C20 | 1227.2 | 1735.0 | — | 1327.9 | 1.082 | 10570 | 1161 | 2073.5 | 8 |
| P-C21 | 1331.4 | 1840.6 | — | 1471.2 | **1.105** | 12018 | 2061 | 2412.6 | 927 |
| P-C22 | 1732.6 | 2462.9 | — | 2029.1 | **1.171** | 16309 | 3162 | 3212.5 | 6880 |
| P-C23 | 581.4 | 606.6 | — | 568.4 | 0.978 | 1849 | 629 | 434.3 | 181 |
| P-C24 | 144.7 | 161.0 | — | 149.3 | 1.031 | 939 | 459 | 131.5 | 36072 |
| P-C27 | 1243.9 | 1650.9 | — | 1369.8 | **1.101** | 11211 | 1787 | 2224.4 | 7710 |
| V-C2 | 116.7 | 131.7 | 155.4 | 90.9 | 0.779 | 528 | 476 | 67.5 | 8 |
| V-C20 | 298.8 | 361.8 | 778.8 | 346.5 | **1.160** | 2808 | 2039 | 1830.0 | 8 |
| V-C24 | 106.4 | 149.5 | 150.9 | 158.8 | **1.492** | 641 | 488 | 77.1 | 103942 |

¹ Cursor. Geometric mean against the fastest other reader 1.094×.

Six misses remain. Counts below compare cursor to first unless specified.
Plan and system call traces were taken separately from timing.

- Vortex C24 has 488 vs 398 reads despite 77 vs 101 MB and 104k vs
  281k rows handed over. A pread trace shows 208 vs 100 requests under
  8 KB and 100 initial 64 KiB tails for each. The cursor asks for
  cold zones for both conditions. The 40 ms CPU difference explains
  only part of the wall gap. Small reads and the serial stages before
  each file can produce rows remain suspects.
- Parquet C2 lost to DF, at 1,359 vs 1,247 CPU ms. The cursor hands
  over only eight partials but opens all 1,800 leaves. First opens
  1,585 in a plan trace, with 215 fewer data reads.
- Parquet C22 used 16.31 vs 14.70 CPU seconds. One trace spent
  6.24 seconds opening URL and 4.79 on Title, with 118.54M decoded
  field rows overall. The 532 group calls took only 35 ms. Neither
  19 extra reads nor the four extra partials explain the CPU gap.
- Vortex C20 used 2,808 vs 2,515 CPU ms for almost identical byte
  totals, with fewer reads. The page test removed reassembly, but
  the remaining CPU difference has not been isolated.
- Parquet C21 tied first on reads and bytes, took 12.02 vs 11.26
  CPU seconds and exported 927 vs 786 partials. URL and SearchPhrase
  decode dominated the trace. The 194 grouped calls took 19 ms.
- Parquet C27 used 11.21 vs 10.33 CPU seconds. Joining reduced reads
  to 1,787 vs 2,061 at the cost of 132 MB more input. The group
  output is now within one row of first. Both C21 and C27 are just
  over the cutoff, within the measurement noise of that line.

### Targeted replay and checks

The three requested replays at eight ran together under
`bench/duel/run.sh`, three rounds, log directory `results-cursor-qh`.
Triples are first / core / cursor. Times are ms. Visits still cover
different operations across arms and cannot be compared.

| Case | Wall 8 | × best | Over ideal | CPU 8 (kernel) | All at work | Sleep (read, peer) | Reads | MB | Peak MB | Handed | Minor faults |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| P-hits-ord | 274.8 / 237.0 / 212.7 | 0.90 | 2.28 / 1.97 / 1.77 | 1754 (159) / 1486 (216) / 1560 (154) | 5.3 / 3.5 / 4.9 | 9, 42 / 2, 62 / 20, 20 | 48 / 20 / 56 | 288.7 / 288.7 / 288.7 | 722 / 724 / 534 | 61 / 18 / 34 | 17980 / 49167 / 18690 |
| V-hits | 151.4 / 629.6 / 143.0 | 0.94 | 2.29 / 9.54 / 2.17 | 1250 (103) / 1038 (396) / 950 (105) | 2.4 / 22 / 5.3 | 5, 10 / 134, 226 / 28, 18 | 345 / 16 / 27 | 229.9 / 227.8 / 227.8 | 319 / 1923 / 571 | 72 / 2 / 32 | 5168 / 167344 / 1899 |
| V-sparse | 9.9 / 15.3 / 11.1 | **1.12** | 1.38 / 2.12 / 1.53 | 97 (40) / 106 (42) / 97 (45) | 1.7 / 1.3 / 2.1 | 3, 7 / 0, 3 / 5, 8 | 159 / 185 / 114 | 95.4 / 95.7 / 95.7 | 31 / 26 / 78 | 46 / 46 / 46 | 0 / 0 / 0 |

V-sparse has fewer reads than first, at the same CPU time, with 45
concatenations to assemble 46 handoffs. Read and peer sleep total
13 vs 10 worker-ms. Peak memory is 78 vs 31 MB. The 1.2 ms wall gap
remains. A read already sent still cannot take a later neighbour.
V-hits cleared the bar in this session, although it varied across
the trials above. Ordered Parquet hits cleared it as well.

The window regression drives one worker with a stalled second page.
Moving the bound and keeping page zero admits pages two and three.
Erasing page two with the next bound prevents a replacement. It
checks the actual issued reads in both directions.

The implementation count uses the same files as the preceding
round, the core cursor and both lattice cursor and device directories
excluding tests. It grew from 1,668 to 1,817 lines. The bound reset,
a separate turn for advancing from a ready file, the host's second
reader ceiling and the small final group table came out. The direct
admission experiment also came out. The SQL harness, shared optimizer
and host glue are outside that count.

All 19 replays passed their three-arm row checks at 1, 8 and 32,
untimed outside the three above. Both generated suites ran with
SCANDAL_CASE_COUNT=2000. All 21 lattice cursor tests, four native
core cursor tests, the five unbounded cursor Loom models with log
verification, DataFusion end_to_end (14) and lifetime (9), and both
arms harness tests passed. The full timing matrix belongs to the
orchestrator.

Joined6 advanced to 7b736253 after the merge. The measurements here
use the original merge base throughout. They exclude the subsequent
core credit and resolver changes. The extra reader CPU cost raised in
that later round remains a concern for C22 and C27.
