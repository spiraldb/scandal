# Cursor on the DataFusion device

Merged ngates/sn-duel at bf78e6ec. The build uses Ohm with defaults off,
six jobs, release with LTO off and 16 codegen units. All arms share the
executable. Cursor registers its blocked work on byte slots from a take.
An issued Read carries the exact slots back, so delivery needs no scan
directory lock. Device submission uses the process bank. For now the
flight window is local to one scan. Concurrent scans can oversubscribe it.

## Fable prerequisites

The scheduler issues exclusive Worker handles. A terminal Failure carries
the first cause. Each delivered stretch must be decided and counts its
input once, including rejected rows. No live work with input outstanding
returns Lost(0..remaining). Settlement and late installation alone may
cover pages, with one arrival bit per late node crossing. An existing
bank Charge follows a funded handoff through drop or unwind.

Four native core tests passed including the failure broadcast to 129
handles and refund on unwind. Unbounded Loom with target-scoped flags
and scripts/check-loom-log.sh passed 158974 two-taker, 1024 sleep,
1435 cancel, 13 two-node late-end and 8136 landing schedules.

Image driver tests including SCANDAL_CASE_COUNT=2000 passed. Device test:
one polling worker of 128, two adjacent spans joined, wake on landing,
payload error and read error each seen on a second worker. Use duel
--rounds 0 for checks only. It prints the three answers and read counts.

V-T6 first pass matched decimal revenue 123141078.2283 on all three
arms at 1/8/32. Cursor 131/103/90 reads, first 107/97/92, core 15/54/53.
One poller exposed one strip at a time, starving the issuer of neighbours.

V-T2 matched the 642 triples after join recheck. Cursor 22/13/11 reads.
The inherited replay initially installs even zero-row tips on first output.

P-T6 matched decimal revenue on all three arms. Cursor fetched
48,057,547 bytes in 196/198/206 reads. Each packed leaf and its adjacent
dictionary can use one device request.

P-T12 needs two input columns per comparison. Last arrival publishes
the test. Matched 30,988 rows. Cursor 200/197/200 reads. Give one
caller a share of the available device slots even with no peers.

P-LIKE matched count 1,278 in 180 reads of 285,948,747 bytes on every
arm. With the larger window V-T6 fell to 24/52/61 reads and V-T2 to
4/11/11. Both still matched the three-way oracle.

P-hits unordered matched 2,000,000 rows of 105 columns. The first
version split a dense handoff across issue turns (84/18/36 reads).
Queue all the new wants of a take as one list.

P-hits-ord and P-hits both matched 2,000,000 rows at 1/8/32. The ordered
path counts the previous delivery among each interval's dependencies.
Reverse completions on two unequal columns handed off the five intervals
in sequence and in file order. The duel itself compares row multisets.

V-hits matched 2,000,000 rows at 1/8/32 after visiting nested chunks,
including codes of a dictionary, in the demand walk. The landing uses
the visited descriptions. P-hits used 2/8/7 reads and ordered 2/5/3
with all wants of a take advertised together.

V-T8 replays the captured hints halfway through rows handed over. V-T2
now posts zero-row tips before the scan. V-T8 matched the recheck at
1/8/32, but the first run submitted all rows for decode before the
hint at 1 and 8. Refill an advice-sensitive window on delivery and
recheck decoded inputs on a later take. Count selected rows supplied
to page decoders, including pages decoded only for tests.

V-C2 visited 100 files on their Describe turns, with 1/8/30 partials
for 99,997,497 rows. Only the root file offsets are indexed at open.
The one-worker replay finalizes AVG in the host. At 8 and 32 the
checked states include the exact sum 151,345,005,230 and count 99,997,497.

Moving-window V-T8 before/after rows for 1/8/32 workers were
15,728,640/3,319,223, 15,728,640/5,763,465 and 16,777,216/4,160,322.
The check after settlement cut 262,017/0/523,091 rows. The join capture
itself depends on worker count. Compare answers only within a replay.

V-T18 matched key-weighted sums on 46 row claims from 46 and 12 pages,
1,500,037 partial rows against an upper bound of 1,500,045. Each worker
has its own GroupScratch.

V-limit gave ten rows on all three paths at 1/8/32. Cursor stopped
in file one with 141 pages, at most five per field and 30.7 MB.
It retired the unplanned suffix without pushing its work. The unequal
page test with enough hits in page one passed, including the one-page
bound. The real scan misses that bound. See [holes](../duel/holes.md).
The seven lattice cursor tests passed with SCANDAL_CASE_COUNT=2000.

The resident bound regression posts the hint between opening two
projected columns. The second sees 3 of 12 rows and the nine removals
are counted after settlement. All four device regressions passed,
as did the release check of scandal-next-vortex --example cursor.

An additional 2,000 generated cases on the device matched a direct
row oracle with out-of-order completions, unequal ends, two-column
tests, limits, one to four device slots and up to 128 seats. Half
the seeds polled just one seat.

The terminal check now preserves a device failure if the host later
cancels and checks the first cause before handing off waiting output.
All four native core tests, all five unbounded Loom models and the log
check passed again. The nine lattice tests passed with 2,000 cases per
generator. The device slot accounting test counts issued reads through
completion even when only one of 128 seats ever polls.

## Measurement protocol

The replay at 253e427f used the same release binary for all three arms.
The subsequent error checks affect cancellation and validation. The
benchmark runs on the 16 hardware threads of node 1, including at 32
workers. Compare arms only within one row at a single worker count.
Each case has a warm-up, three rounds with rotating first arm, a heap
run and a separate answer check. With the release example built here,
run from /mnt/nvme/sn/bench/duel with the following environment.

```sh
export DUEL=/mnt/nvme/sn/queries/target/release/examples/duel
export DUEL_RESULTS=/mnt/nvme/sn/bench/duel/results-cursor-host
./run.sh --workers 8 --rounds 3 --only V-T6,V-T2,P-T6,P-T12,P-LIKE,V-T8,V-C2,V-T18
```

The results directory contains the complete records by worker count,
with the command's case list in each session log name. Raw clock samples
are summarized by the harness. Heap MB measures the whole process above
its baseline. Visits are instrumented gate acquisitions. Cursor's page,
stretch and seat mutexes are local and do not increment that counter.
The wait-reason labels from the core are thread-local and can be stale on
the cursor path. The read and peer columns come from host timestamps.
