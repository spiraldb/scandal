# Local ownership on e650e7e4

The joined gate was expected to retire failed reads before a later bind.
With f92b2e3a, 872317984 failed 8/200 parallel replays at 32 workers.
A live handle can outlast demand, so removal at last drop is too late.
872392007 passed, including its original width. Both seeds passed 200 scan
replays each at 32 and 872392007 passed 200 parallel replays there.

The sealed two-flight witness first woke neither waiter. The one-slot
test also failed when required to withdraw and pass capacity to a peer.

## Failure and ownership

A pin carries its own answer through every split. On failure the landing
sets those answers and removes the flight's pieces from the range index
under the gate. Retry can reuse even the same slab index. Release of a
failed pin matches its identity on surviving pieces, so it cannot remove
a retry. An issued peer keeps its flight. The failing region leaves the
issue queue before refill, withdrawing unissued work. A missing piece
cannot mask a required error. Optional inputs can report absence.

The key directory points to live entries by stable index. A failed entry
loses its key at landing. Its old handles keep the answer. Required errors
propagate through bound inputs, including across cuts, even when the job
is fresh, ready or leased. This costs a scan of shared entries per pass
until no further result changes on a failed landing. No entry or exit
reaper, failed byte count or packet restriction remains. Stepped also
detaches a failed flight. The judge tracks exactly who asked for it.

Each cuttable local slot owns its pins, including More and optional offers.
Export moves them once. Both declarations must allow aliasing. Input-free
recipes have no input mutex. The core uses immutable price ranges, bank renewal,
one link fit and the listener shortcut only after complete local success.
Offers alone confer no paid coverage. No second input lookup, readiness
prediction or early return on Cut. The ordered prefix already stayed
leased on the joined line. The stronger full-window check passed here.
Automatic approval review blocked a temporary early-return mutation,
so there is no new failing run for that existing rule.

## Checks

The interior retry, sealed wake, peer refill, local ownership and late
alias tests failed first. The reference judge compared after rejection
even though Stepped consumes the drop next turn. It now checks before submit.
In the first parallel sweep 872316101 exposed an ask between recording
and delivering a landing. The judge now locks across both in a racing
turn. Its 200 replays passed. A focused offer test caught the local path
losing a neighbour after the pin move. It now issues the joint range.
A queued offer overlapping a failed flight crashed at refill in CI and
release. It now checks its own answer before following its slab index.
The byte oracle checks 2,048 edits across two revisions and 158 old views.

Final 32-worker scan and parallel replays passed 200/200 each for both
review seeds. Original 872392007 passed too. CI core with counts
passed 157, with two timings ignored. All eight core Loom models passed
with target-scoped flags and CI log checks, including interior pin vs
landing. Slot locks and handle reference counts still use std. Generated
execution passed 6,250 variants from 2,000 seeds, zero skipped.
All 17 planner and eight scandal Loom models passed their CI log checks.
Planner library passed 563, with the existing empty projection lookahead
case ignored. Parquet differential passed 20, with exact_reads ignored
because it requires an external file, field and midpoint.
Both the default CI run and a release run with 2,000 files and 2,000
directories passed. I stopped a superseded pre-fix CI run after both.

Seeds 872316029 through 872416028 passed scan and reference (100,000
each), including 872371012, 872380173, 872400055 and 872412025.
At 2, 8 and 32 workers, two runs of the first 5,000 seeds each passed
parallel, slow and both shared bank modes (4,394 healthy pairs per mode).
At one slot the next 1,300 from 872416029 gave 1,145 more healthy pairs
per mode and width. Parallel races up to two workers with a landing or
cancel. Shared bank interleaves the scans and clears faults.

## Paired trials

P is present, B is e650e7e4, L is 79cf3cf0. Ohm 1.100.0-18 with defaults
disabled, release, LTO off, 16 codegen units. One quiet.sh session on node
1 with 16 hardware threads. Warm SF30 lineitem and partitioned hits,
two readers, 128 slots. Each binary alternated with P for three pairs.
Medians below pool the six P observations. Process CPU and wall exclude
instrumentation. Separately, three alternating count runs per version
measured time from gate acquisition to just before unlock, divided by
emitted regions (including splits). P has no such gate. Disposable
instrumented copies only. Neither clock reads nor timers ship in core.

| Query | Workers | Gate µs B/L | Wall ms P/B/L | CPU ms P/B/L |
|---|---:|---:|---:|---:|
| LIKE | 8 | 101.5/63.8 | 291/364/334 | 2404/2611/2530 |
| LIKE | 32 | 143.3/87.9 | 207/368/285 | 2959/3110/3070 |
| Sum | 8 | 66.7/43.0 | 396/476/489 | 3221/3715/3879 |
| Sum | 32 | 94.7/60.7 | 335/428/402 | 5018/5224/5251 |
| Hits 1% | 8 | 91.7/68.6 | 185/229/231 | 1786/1970/1903 |
| Hits 1% | 32 | 113.0/77.7 | 207/289/264 | 2362/2281/2192 |

Ordered values matched for LIKE (51,428,430 rows) and hits (1,005,457).
The three grouped sums matched after merging partials.

| Query | Workers | Reads B/L | Bytes B/L | Codec calls B/L |
|---|---:|---:|---:|---:|
| LIKE | 8 | 3056/3064 | 101236905/101237633 | 2930/2930 |
| LIKE | 32 | 3104/3134 | 101241417/101244159 | 2930/2930 |
| Sum | 8 | 3038/3044 | 65118180/65118618 | 2932/2932 |
| Sum | 32 | 3126/3146 | 65124760/65126280 | 2946/2934 |
| Hits 1% | 8 | 1800/1800 | 879092239/879092239 | 1800/1800 |
| Hits 1% | 32 | 1800/1800 | 879092239/879092239 | 1800/1800 |

Gate holds fell 25–39%. LIKE at 32 still misses 20 µs per region.
At 32 wall fell 23%, 6% and 9% respectively against B. At 8 LIKE
fell 8%, with sum and hits within 5%. CPU changed by less than 5%
throughout. Present won every wall comparison. This retains the scan
gate. No independent review of this revision was run.

## Local review repairs on 83d70334

The four review tests in tests/local.rs failed first and pass now.

1. A shared slot is an Arc held by its askers, its unmade readers and the
   directory. Failure is read from its own result, bytes and required inputs,
   not from an asker. It becomes the result of all that needs it in the same
   visit to the gate. The directory's lookup returns no failed slot.
2. A slot is bound by handle, so there is no shared number to be missing. A
   crossing reader widens the rows in which its inputs can have waiters.
3. What leaves the state goes to Live::retired. The gate's guard drops it
   after unlocking, on every path. Asserts in the drop of slots, scopes and
   device answers were silent over the scan and parallel seeds (disposable copy).
4. Stepped is right. By D87 a failure stays with those that asked for it, so
   a failed key is free and the next ask is new work. One frontier and one
   list of replies drive both cores in a_new_scope_retries_the_failed_local_key.
5. The generator draws page chains and late crossing asks. On 83d70334, one
   seed at a time, finding 2 panics at seed 0 and in 438 of 20,000. Finding 1
   appears first at seed 3589. Equal work read its maker's inputs at two more.

Passed: 20,000 scan and 20,000 reference seeds, 1,000 parallel at 2, 8 and 32
workers, recorded seeds, core with and without counts, Loom 8+17+8, planner,
Parquet, 2,000 generated_cases. Not run: performance, other formats, joined3.
