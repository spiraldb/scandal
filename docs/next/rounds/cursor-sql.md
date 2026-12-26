# DataFusion SQL through the cursor

Merged joined6. A directory's addresses are upper bounds, so the host uses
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
