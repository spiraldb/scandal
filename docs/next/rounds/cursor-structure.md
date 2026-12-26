# Cursor after the third review

Merged 7b736253. The starting width and floor now equal the worker count.
A delivery doubles the width for useful work or halves it for a wasted
bet. Removed the shared generation. The SQL round had already removed
the reset. A planner still checks the versions of the proofs it uses.

## P-top, eight workers

I recorded the EventTime expression once per planning admission, with
the same pinned tips in both replays (first tip at row 15,824). The table
is the run-length encoding of all 180 stretches in file and stretch order.
The end is exclusive. Times are UTC in July 2013. The logging and the
experimental width switch came out after the check.

| Start and floor | Stretches | Planned under |
|---|---|---|
| 1 | 0–4 | no bound |
| 1 | 4–7 | 14th 20:00:36 |
| 1 | 7–21 | 14th 20:00:09 |
| 1 | 21–28 | 3rd 02:52:08 |
| 1 | 28–32 | 2nd 20:00:08 |
| 1 | 32–180 | 1st 20:00:14 |
| 8 | 0–10 | no bound |
| 8 | 10–180 | 1st 20:00:14 |

The first bound actually arrived later in planning order at eight.
Fable's explanation holds for the tight bound. Eight reached it after
10 stretches instead of 32. It opened 92 pages for 51,663,684 bytes
against 128 for 80,191,738 bytes. Both returned the same ten winners.
This is one trace pair. Which deliveries cross several tips at once
depends on the schedule.

## Memory

A real core read held credit in a 65-byte bank with two slots. Before
the fix the other scan issued nothing. Its first handoff and its next
head now both finish before the core read lands. The test checks the
balance at admission, after both handoffs and at the end. An oversized
handoff still excludes later work of that scan. The former two-cursor
test expected a second head to wait and now checks the second handoff
of the same scan instead.

Starting at 32 exposed a separate limit regression in the crossing-page
test. The planner now checks expected survivors against the remaining
prefix using the same test prices. The head still bypasses that check.
All 22 tests including both 2,000-case suites passed.

## Device split

Device polls, admits work and issues. File owns its pages, proofs, users
and handoffs. Strip owns the mutable decision for one stretch. These
are concrete owners of the existing state. No new scheduling primitive.
Grouped work releases on the cursor's last prefix. One keyed input pays
once, including dictionary inputs and retries. The memory gate applies
at planning. Ready work that can free memory still runs. Unopened files
still start with Describe and resolve through the bank.

Removed the zone cursor, the file tuple, a duplicate reduction countdown,
the second way to publish output, the example's dummy bank, two unused
core entry points and record counters from the scheduler. Both hosts
consume Progress. The image helper now returns those drivers directly.
The counts build keeps page and fold samples in records.rs. Tests
also enable them. Outside those builds a read still needs a unique ID.

The file device/mod.rs had 732 lines at entry, 736 after the two fixes and 255 after the split. Counting the three
core cursor files and lattice cursor and device excluding tests by wc -l,
1,817 became 1,813. The two generated suites, four native cursor tests,
five Loom models and the image example check passed.

### Paired replay of the split

Milliseconds at eight workers. The baseline includes both fixes above.
Ohm release, LTO off, 16 codegen units, counts, quiet.sh. Three alternated
pairs per case. For the limit and delay group the repeated setup exceeded
the session cap. Discarded that group and used one launch per binary
with three rotated rounds inside each. The other engines are controls
from the split launches. Visits have different instrumentation across
engines and are omitted. The split binary precedes final cleanup of the
image API, empty layout, imports and equivalent helper extractions.

| Replay at 8 | First | Core | Before split | Split | Δ | × best other |
|---|---:|---:|---:|---:|---:|---:|
| V-T6 | 13.7 | 12.9 | 12.4 | 11.7 | -5.6% | 0.907 |
| V-T8 | 25.4 | 261.3 | 32.4 | 28.2 | -13.0% | 1.110 |
| V-T2 | 5.4 | 5 | 4.2 | 4.3 | +2.4% | 0.860 |
| V-C2 | 91.9 | 79.8 | 53.2 | 64.8 | +21.8% | 0.812 |
| V-T18 | 11.9 | 18.6 | 17 | 16.2 | -4.7% | 1.361 |
| P-T12 | 35.2 | 47.3 | 24.1 | 25.7 | +6.6% | 0.730 |
| P-LIKE | 183.7 | 198.4 | 194.6 | 193.7 | -0.5% | 1.054 |
| P-top | 34.2 | 51.7 | 39.3 | 30.1 | -23.4% | 0.880 |
| P-T6 | 41.5 | 56.6 | 32.6 | 32.2 | -1.2% | 0.776 |
| P-page | 40.6 | 37 | 34.2 | 28.4 | -17.0% | 0.768 |
| P-group | 132.1 | 164.8 | 113.6 | 106.6 | -6.2% | 0.807 |
| P-sparse | 86.5 | 117.2 | 88 | 88.6 | +0.7% | 1.024 |
| V-sparse | 10.6 | 15.2 | 11.4 | 11.3 | -0.9% | 1.066 |
| P-hits | 278 | 268 | 216.1 | 207.7 | -3.9% | 0.775 |
| P-hits-ord | 274.9 | 232.5 | 218.4 | 215.9 | -1.1% | 0.929 |
| V-hits | 147.9 | 652 | 175.7 | 156.7 | -10.8% | 1.059 |
| V-limit | 48.2 | 3744.6 | 14.9 | 16.1 | +8.1% | 0.334 |
| P-T6-30ms | 1493.7 | 565.1 | 378.9 | 379.7 | +0.2% | 0.672 |
| V-T6-30ms | 249.3 | 223.2 | 192.5 | 193.1 | +0.3% | 0.865 |

The geometric mean of split / before was 0.970. The individual rows did
not all stay within 5%. The two largest slowdowns in the alternating
runs did not repeat in a focused pair. V-C2 went from 63.5 to 61.7
(412 reads and 67.4 MB in the initial split median), P-T12 from 27.0 to
26.7. V-limit varied by 1.2 ms in the separate three-round comparison.
V-T18 spent 95.6 worker-ms grouping 1,500,076 partial rows in 91 calls
in a checked run. The timed medians were 123.3 CPU ms against 90.6
for first with 91 handoffs and 14.9 MB each. The extra CPU is larger
than the difference in wait. This is still a miss.

## First sentence for the joint text

A device cursor usually offers one operation, and workers take prefixes when a grouped handoff offers several row pieces.

For example, V-T18 has twelve stretches and 91 row pieces. A planning
operation can offer several neighbours together. This does not divide the
planning operation itself. The joint document lives in the author's
checkout, so this wording is here and on the implementation.

## V-T8 after the hint

One trace of the split at eight showed 21 late calls to the most
selective of the six conditions. Five calls on the same stretch and
version rechecked 654,677 rows. Across three traces these repeats
ranged from one to five calls on that condition. The condition kept
19,379 of 2,649,302 row evaluations in that first trace.

The survivors, pending tests and per-test versions now change together
under the lock of one stretch. The late taker uses the existing price
book and the same seat samples as the original test. The separate atomic
version vector and the stale-result intersection came out. No waiting
for missing columns. The between-decodes test checks that a later
handoff never retests the twelve rows. The directory test also covers
a predicate on unopened files with zero rows.

| V-T8 at 8 | First | Core | Split cursor | Revised cursor | × best other | CPU split → revised |
|---|---:|---:|---:|---:|---:|---:|
| Initial pair | 25.6 | 237.9 | 35.9 | 29.9 | 1.168 | 221.7 → 192.2 |
| Final pair with recheck counts | 27.1 | 259.2 | 31.5 | 34.1 | 1.258 | 217.6 → 211.6 |

Each row is a separate quiet session with three pairs. The initial
speedup did not reproduce. Use the second row for the final replay.
The new record counts late test rows across conditions and sums the
elapsed time of those calls. These worker times include descheduling.

| Checked run | Settled rows removed | Late row evaluations | Late worker-ms |
|---|---:|---:|---:|
| 1 | 784,664 | 1,722,337 | 21.38 |
| 2 | 1,307,774 | 2,646,483 | 30.74 |
| 3 | 1,176,928 | 2,948,552 | 34.70 |

The update arrives at row 3,000,607. Its cost depends on how far
decoding ran ahead before that row reached the host. Even with one
evaluation per version, over a million settled rows can still require
filtering. In the timed runs all arms read 55.4 MB. Cursor and first
made 215 and 217 reads. Wake and peer waits were 11.7 and 28.1
worker-ms against 2.5 and 11.0. The residual gap includes both the
late work and the wait for other workers. The counts cannot assign an
exact share of elapsed time to either.

The last change also puts rank, enqueue, window resizing, file advance
and removal on Device. Final device/mod.rs is 276 lines. The same
implementation count is 1,816, one line below the start. The count
excludes the host stats schema, examples, tests and SQL harness.
