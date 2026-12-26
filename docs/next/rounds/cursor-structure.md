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
