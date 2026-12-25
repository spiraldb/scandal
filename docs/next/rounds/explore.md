# Exploring side by side, and the form a condition sees

Follows core problems 1 and 2 of T13 in [BOARD.md](../BOARD.md).

## 1. One explorer

**Confirmed.** `Stats.explorers` counts the most tasks that explored at once. With 8 and 32 workers it was 1 in all of seven runs of each case. After the change, over seven runs:

| Case | 8 workers | 32 workers | Nodes visited, before / after |
|---|---|---|---|
| cb_full | 3 to 6 | 4 to 15 | 178 / 178 |
| cb_user | 2 to 5 | 7 to 26 | 256 / 190 to 239 |
| vx_full | 1 to 7 | 2 to 10 | 145 / 145 |

Bytes needed are the same. Reads vary by a factor of three between runs in both versions, because neighbours are joined when a reader happens to ask. That this makes 32 workers faster was not measured: the machine was too loaded for wall times.

**How.** A task that has explored enough of a struct cuts the rest into as many parts as there are workers, outside the scan lock.

- The cut is where the column with the largest leaves has a boundary. Columns that end elsewhere share the leaf the cut goes through, so it is read and opened once.
- Each part continues from the nodes that are open already. A child that may have several leaves, or evidence, is never cut before it has been opened, so nobody applies its evidence twice.
- What is known of the rows is shared, not copied.
- No format knowledge: only `row_ends` and whether a child is a plain leaf. Not with one worker, nor under a limit.
- The first task still explores alone until it has filled its goal.

**Cost by doubling** (test `dividing_a_struct_costs_the_same_per_leaf`, columns whose leaves rarely end together, 8 workers):

| Rows, columns | Nodes visited | Children built | Leaves |
|---|---|---|---|
| 512K, 4 | 821 | 840 | 816 |
| 1M, 4 | 1,636 | 1,658 | 1,631 |
| 2M, 4 | 3,266 | 3,300 | 3,261 |
| 512K, 16 | 4,093 | 4,286 | 4,076 |
| 512K, 32 | 8,312 | 8,971 | 8,279 |

## 2. Whole columns or survivors

As in `design.md` section 4: `Form::{Survivors, Whole}`, chosen for each condition and batch by measured time per row times rows. A condition that can fail always gets survivors. Differences from the design:

- **No "one row in eight".** The other form is tried when the excess it is expected to cost, added to that of earlier trials, is below 1/32 of the time the condition has taken. Until a form has been measured for a condition, the rate of all conditions on whole columns stands in.
- **The rate is the lower of the last two runs**, and one run does not count. With sums, one cold first run fixed the wrong choice for the whole scan: cb_user 63.1M and Q6 73.1M.
- **A column decoded whole is reused**, by later conditions and for output, and is filtered when somebody needs it filtered. Otherwise Parquet would decode pages twice. It is filtered before a batch waits for a read.

Callgrind, millions of instructions, one worker. Reads vary with thread timing. Bytes differ only by gaps that a read bridges.

| Case | Before | After | Reads | Bytes |
|---|---|---|---|---|
| Vortex q6 | 81.6 | 54.5 | 13 / 13 | 3,396,200 / same |
| Vortex cb_user | 52.7 | 53.2 | 166 / 167 | 33,013,212 / 33,013,208 |
| Vortex cb_range | 9.1 | 9.1 | 6 / 6 | same |
| Vortex vx_point | 6.1 | 6.1 | 6 / 6 | same |
| Parquet q6 | 1159.1 | 1155.6 | 214 / 212 | 48,581,950 / 48,581,953 |
| Parquet hits_user.p | 41.6 | 41.5 | 24 / 24 | same |
| Parquet cb_user | 811.5 | 811.7 | 317 / 310 | same |

The choice follows the clock, so instructions differ from run to run, and one run of each was made.

**Dynamic row filters** are now given up on with the same doubling gaps as evidence, and start afresh when the bound tightens (test `a_dynamic_row_filter_gets_another_chance`).

## Verification

- Rows are equal by hash to those of the old code for all seven cases, with 1 and 8 workers.
- Crate tests: only `a_chunk_that_describes_itself` fails, as before.
- Oracle, first change: 10,000 simulated and 10,000 threaded cases pass (43,100 and 41,574 cuts through structs), and 10,000 more simulated ones with parts 2,000 times smaller (163,908 cuts). Reads done twice are the same with and without cuts (1,000 seeds).
- Oracle, second change: 10,000 simulated cases pass. 10,000 threaded cases pass.
- How often each form was chosen in the oracle was not counted. The simulator charges the clock by its own cost model, and the threaded host uses a real clock.
- The random differential tests of the Vortex and Parquet readers pass at their default counts.

Not run: wall times, the remaining cases of T13 and T7 under callgrind, the lookahead study, Loom. The new dynamic filter test was not run against the old code.
