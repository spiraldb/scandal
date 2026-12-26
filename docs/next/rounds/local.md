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
recipes have no input mutex. Keep immutable price ranges, bank renewal,
one link fit and the listener shortcut only after complete local success.
Offers alone confer no paid coverage. No second input lookup, readiness
prediction or early return on Cut. The ordered prefix already stayed
leased on the joined line. The stronger full-window check passed there.
Automatic approval review blocked a temporary early-return mutation,
so there is no new failing run for that existing rule.

## Checks

The interior retry, sealed wake, peer refill, local ownership and late
alias tests failed first. The reference judge compared after rejection
even though Stepped consumes the drop next turn. Compare before submit.
In the first parallel sweep 872316101 exposed an ask between recording
and delivering a landing. Keep the judge lock across both in a racing
turn. Its 200 replays passed. A focused offer test caught the local path
losing a neighbour after the pin move. It now issues the joint range.

Final 32-worker scan and parallel replays passed 200/200 each for both
review seeds. Original 872392007 passed too. Release core with counts
passed 156, with two timings ignored. All eight core Loom models passed
with target-scoped flags and CI log checks, including interior pin vs
landing. Slot locks and handle reference counts still use std. Generated
execution passed 6,250 variants from 2,000 seeds, zero skipped.

Seeds 872316029 through 872416028 passed scan and reference (100,000
each), including 872371012, 872380173, 872400055 and 872412025.
At 2, 8 and 32 workers, two runs of the first 5,000 seeds each passed
parallel, slow and both shared bank modes (4,394 healthy pairs per mode).
At one slot the next 1,300 from 872416029 gave 1,145 more healthy pairs
per mode and width. Parallel races up to two workers with a landing or
cancel. Shared bank interleaves the scans and clears faults.

## Paired trials

P is present, B is e650e7e4, L is bc993cd3. Ohm 1.100.0-18 with defaults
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
| LIKE | 8 | 95.7/62.3 | 267/340/328 | 2210/2468/2500 |
| LIKE | 32 | 138.9/91.5 | 204/361/260 | 2978/3085/3047 |
| Sum | 8 | 66.4/42.3 | 371/436/473 | 3021/3417/3746 |
| Sum | 32 | 91.4/60.2 | 321/409/365 | 4862/5285/4870 |
| Hits 1% | 8 | 84.1/65.9 | 181/254/252 | 1755/1997/2125 |
| Hits 1% | 32 | 113.5/77.4 | 204/296/268 | 2335/2285/2178 |

Ordered values matched for LIKE (51,428,430 rows) and hits (1,005,457).
The three grouped sums matched after merging partials.

| Query | Workers | Reads B/L | Bytes B/L | Codec calls B/L |
|---|---:|---:|---:|---:|
| LIKE | 8 | 3056/3062 | 101236905/101237451 | 2930/2930 |
| LIKE | 32 | 3106/3155 | 101241539/101245851 | 2930/2930 |
| Sum | 8 | 3048/3044 | 65118910/65118618 | 2932/2932 |
| Sum | 32 | 3118/3164 | 65124152/65127648 | 2938/2934 |
| Hits 1% | both | 1800/1800 | 879092239/879092239 | 1800/1800 |

Gate holds fell 22–36%. LIKE at 32 still misses 20 µs per region.
At 32 wall fell 28%, 11% and 9% respectively against B. At 8 LIKE
and hits were within 5%, while sum cost 8% more wall and 10% more CPU.
Present won every wall comparison. This retains the scan gate. No
independent review of this revision was run.
