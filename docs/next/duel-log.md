# The contest, round by round

## Round 1: the proposals (Dec 26)

- `ngates/sn-duel-fable` eeb20a1b: a decode piece is one column between two of its own ends. All pieces of a stretch of rows
  are stated at once with a fixed size, workers steal whole pieces.
- `ngates/sn-duel-astra` d47f1321: work is the next operation that's ready, published as a cursor before the first dear call.
  Workers take prefixes that shrink with what is left. Only unclaimed work changes size.
- Both: decode by column, work visible to all workers before it starts, nothing cut after it has started, one partial for each worker.
- Open: fixed pieces or shrinking claims; which test runs when; who holds masks and facts; what admits memory.
- Astra counted P-T12's extra reads: page indexes 26 → 379, separate dictionaries 15 → 159, pieces of chunks 0 → 1.
  So duel.md's suspect (cut chunks) is wrong there, and the repair is independent of this contest.

Round 2: each attacks the other's, `docs/next/duel/attack-{fable,astra}.md` on their branches.

## Round 2: the attacks

`duel/attack-fable.md` (1b24e707) and `duel/attack-astra.md`. Astra broke test orders fixed at the claim, outputs stated at the
claim, admission by stretch, and zones folded by one explorer. Fable broke claim sizes that follow the number of cursors, one shared
index of settled rows, and tests read one round trip at a time. Fable gave up runs stated in advance and its cause for P-T12's reads.
Astra gave up intermediate slots for a test with one consumer. What is left is one design with four switches: `duel-joint.md`.

## Round 3: the joint design

`duel/round3-{fable,astra}.md`. Both accept its frame. Repaired: one test at a time left seven of eight workers idle (3×); output funded
page by page let 32 groups fill the bank with none finished; a test's page shared by two stretches hung; tests always fused cost 8×.
Settled without a trial because both bet the same way: shrinking takes, and a count for each page in place of the index.
Two switches stay. The prototype starts beside the model: `ngates/sn-cursor`.

## The prototype and its review

`ngates/sn-cursor` 1cd8d23c, 798 lines, by Astra: V-T6, V-T2, V-LIKE, P-T6 and P-hits with the control's rows at 1, 2, 8 and 32 workers, reads
from memory. At eight it wins four of five against the region design and loses P-hits (247 against 194 ms); at one V-T6 takes 1.5×.
Fable's review (`duel/review-fable.md`, 7a4445dd): carry on. No wrong rows, but a scan can end with rows missing and not say so if a cover is lost.
Five changes before tuning: the end counts rows; a read in flight holds the scan open; stretches come from a planning cursor and aren't
finer than pages; a seat is a handle and an error a value; values go with their last user. It stops if the first two need a fourth type.
The real experiment is `ngates/sn-duel` (`duel/real.md`). `ngates/sn-cursor-host` puts the prototype into it as the third arm.

## The model is dropped

`ngates/sn-model` (`duel/model.md`): within 20% on 68 of 114 calibration points and the right order of the engines on 48 of 57. `duel.md` asks for all,
so its times decide nothing. The real replay takes 75 s for all cases, so candidates are tried there. Its hints are questions for the prototype:
is opening a second test before sleeping worth its CPU; is a floor of thirty handoffs better than ten at many workers; reads for tests together.
