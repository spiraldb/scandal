# The 49 numbers in the cursor

By the rows of `numbers.md`. 42 of them are assumptions that would persist (class d), 7 are first guesses. Of the 42, 11 are left: 4, 10, 18, 19, 24, 27, 28, 34, 35, 45, 46. Rows 1, 26 and 40 belong to the reader pool.

| Row | Now | How |
|---:|---|---|
| 1 | measured | The pool's search in `depth.rs`. The slots are the host's limit. |
| 2 | measured | `Link` sums over the time that reads are under way. All sums halve when a whole wave has landed. |
| 3 | measured | The first landing replaces the prior. A test runs it at 0.1, 1 and 10 times. |
| 4 | stays | The speculation window starts at one stretch for each worker and doubles or halves. Growing only on bets never grew at one worker. |
| 5 | measured | A page is charged its bytes and what its column has grown by, decoded over read. |
| 6 | gone | Stretches are the pages of the column with the fewest, a tested one if any is. |
| 7 | gone | High is low plus one measured move. |
| 8 | gone | Planning looks at what the workers would wait for, not at slots. Footers run ahead by one file for each worker. |
| 9 | measured | A joined read ends at one share for each worker or at the measured gap, whichever is more. |
| 10 | stays | A whole offer needs tests that never emptied a stretch. The cost of needless bytes isn't compared yet. |
| 11 | measured | Mean wait, or the mean age of what is out if that is more. |
| 12 | measured | One `Work` meter for copies too. Nothing is copied by a worker before the first price. |
| 13 | gone | |
| 14 | gone | Any spread in size gives a fit. Without one nothing counts as setup. |
| 15 | measured | Runnable units and wanted bytes at their measured cost, divided among the workers, against the wait. |
| 16 | measured | The last moves of each worker. Planning at its ledger price. |
| 17 | host | `target_partitions`. |
| 18 | stays | See below. |
| 19 | stays | 64 Ki rows or the host's batch, if larger. The share of exact rows is gone. Whole stretches doubled P-hits' peak and cost 15% at 32. |
| 20 | gone | |
| 21 | the 2 | Half of what is left, shared. No grain. |
| 22 | measured | A gap is bridged when it costs less than another read. No ceiling. |
| 23 | gone | |
| 24 | stays | 64 KiB of trailer. A second read follows if it is too short. The host has no size before it. |
| 25 | gone | |
| 26 | measured | In `depth.rs`. |
| 27 | stays | The optimizer asks before anything is read. |
| 28 | stays | Survivors as a product. The rows passed so far, tried in its place, took V-limit at 32 from 13 to 25 ms. |
| 29 | stays | 0.5, for one untested condition only. Weight one row, so the first published test replaces it. |
| 30 | gone | A test nobody has measured counts nothing beside its reads. |
| 31 | measured | Missing bytes at the link's price. |
| 32 | measured | Least squares over all units. |
| 33 | host | The memory pool's limit. Without one there is none. |
| 34 | stays | The winners of a top-k are a few rows. Their reads run together already. |
| 35 | stays | Positions of 64 Ki rows, made in memory and cut by the stretch. Not tried otherwise. |
| 36 | host | Tokio's budget. |
| 37 | gone | Before the first unit one read or offer for each worker is out. It costs at most a round trip. |
| 38 | gone | The host's interval counts from its second take. |
| 39 | measured | Starts at the first turn. |
| 40 | measured | In `depth.rs`. |
| 41 | host | Its slots. |
| 42 | host | Its budget. |
| 43 | measured | The image device reports the time of its copies. |
| 44 | definition | The alignment that Vortex states. |
| 45 | stays | Inline room for two needs. Three allocate, nothing else differs. |
| 46 | stays | The first hint that fits a column. No price is known for a hint. |
| 47 | measured | A publish wakes one sleeper for each piece. |
| 48 | host | A cursor without a stated number of workers is an error. |
| 49 | gone | |

## What the result still depends on

**Row 18.** Pieces of a grouped stretch as many as sleepers, with the measured cost of beginning one: V-T18 13 to 18 ms at 8, 10 to 17 at 32.
One for each worker: 13 at 8, 13 at 32 with 25% more CPU. Large pieces cost page faults, small ones the host's merge, and the meter has neither.

Wall ms at 8 with the number a tenth, as it is and ten times, two runs:

| Row | Case | 0.1 | 1 | 10 | |
|---:|---|---|---|---|---|
| 18 | V-T18 | 19, 19 | 13, 13 | 20, 21 | depends |
| 4 | P-top | 50, 49 | 37, 40 | 43, 39 | a tenth, one stretch, reads less and takes longer. V-limit is alike |
| 19 | P-hits | 216, 208 | 214, 188 | 204, 195 | |
| 24 | V-T6 | 12, 13 | 13, 13 | 12, 14 | P-T12 and V-T2 alike. P-T6-30ms varies too much from run to run to tell. Rows 10, 27, 28, 29, 35 and 46 weren't tried. |
