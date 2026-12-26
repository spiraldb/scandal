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

## Real reads, and the rule that was missing

`ngates/sn-cursor-host` 4bd2dcda runs all 19 cases with both engines' rows. Time against the first engine 0.90 / 0.99 / 1.00 at 1 / 8 / 32, against
the region design 0.61 / 0.61 / 0.58 (geometric means), before the CPU repairs of `ngates/sn-cursor`. Over 1.10× the better engine at 8: 8 of 19.
Fable's second review (`duel/review2-fable.md`, c3dd14aa): the joint page had no rule for how far ahead work is exposed, and the misses sit in the
code that stands in for it. The rule is the owner's (10 to 12) and is written down now. A cursor for each interval between ends is given up for
equal steps. It would say no if V-sparse or V-hits stays over 1.10× at one worker, if the window needs a branch for each case, if memory
under tests needs a fourth type, or if the lines grow with each case.

## The rule for exposure, first correction

After the merge (9c3d8d78) the prototype is at 0.86 / 1.01 / 1.03 of the better engine at 1 / 8 / 32 (`ngates/sn-cursor-host` 5fb11b9e, 1,524 lines).
A window that opens at deliveries hangs with a limit when the first output page needs a test of the next stretch (test 5cf45ce2). So the head
and all it needs is outside every bound: window, memory, slots. That was three rules before.

## The rule for exposure, second correction

"The window goes back to one when the bound moves" starves the workers under a bound that tightens all the time (`ngates/sn-c23`, `rounds/c23.md`),
though what ran ahead was needed. The window now follows regret: twice as wide after needed work, half as wide after needless work.
C23 itself was another fault, in the new core only: finished stretches ranked behind unfinished ones and kept their memory (5.15 GB charged of 1).

## The rule for exposure, third correction (Fable's third review, 9e7fe7e0)

Measured with a patch on 905a33ef, times the first engine at 8: the window starts at the number of workers and isn't reset when a bound moves.
V-T2 1.32 -> 0.80 to 0.86, V-T8 1.9 to 2.2 -> 1.2 to 1.4, P-top 2.2 to 2.3 -> 1.05 to 1.27 with 49 to 59 MB instead of 78 to 79, V-limit stays at 0.3.
Holding work back while workers are idle cost time and, on P-top, bytes too: a bound comes from rows handed over, so it came late (likely, not proven).
Verdict: it's the design, on conditions: the window rule; V-T8 under 1.10 or accepted by the owner; V-sparse fixed in the issuer; a second scan's
first handoff treated as its head by the bank; the 636-line driver closure split before features; the first sentence of the joint text rewritten.

## Real SQL, and the choice

At 97de0dc2 the prototype runs ClickBench through DataFusion with no fallback; 99 answers equal. At 8 workers against the best of the first engine, DataFusion's
reader, V1 and V2: 1.094 over ten queries. Over 1.10: V-C24 1.49, P-C2 1.17, P-C22 1.17, V-C20 1.16, P-C21 1.105, P-C27 1.101. 1,817 lines.
The design is chosen on the conditions of the third review. Rule 5's bar isn't met yet. Order from here: structure of the driver, then the misses, then features.

## After the split (f2372288)

Replays at 8: 0.860 of the better engine, two over 1.10 (V-T18 1.36, V-T8 1.26). SQL at 8 against the best other reader: 1.076 over 13 queries, before the
repairs of reads and page ends are merged. Driver 732 to 276 lines, whole 1,816. Fable's explanation of P-top holds: a tight bound after 10 stretches
instead of 32, 51.7 MB instead of 80.2. 42 numbers in the prototype are assumptions nothing replaces (`rounds/numbers.md` on ngates/sn-numbers).

## The fitted numbers

Fable: three stamps and three rules for 49 numbers. Astra's attack stands on: occupancy confuses the split of trip and bytes; joins and depth tried
together swing (1,200 ms for 960); two workers swap roles 1,999 times in 100 ms unless claims count; two scans take each other's share for a gain;
shared stamps cost too much at 128 seats. All taken. Not taken: a ramp from one for uncertain work. In the simulation (128 seats, a limit met
in the first stretch, a store already known) it saves 128 MiB and costs 62 ms on seven stretches; in the real cases starting from one lost.

## Both hosts (bfc1a0b38)

Replays at 8: 0.830 of the better engine, over 1.10 only V-sparse 1.117 and P-top 1.112. DataFusion SQL, 13 ClickBench queries at 8: 1.009 of the best other reader,
over 1.10: V-C27 1.21, P-C22 1.17, P-C21 1.11. DuckDB SQL, 11 queries on both formats: 1.063, over 1.10: V-C23 1.31, V-C24 1.29, P-C24 1.22, V-T6 1.21, P-T18 1.20, P-C23 1.14.
Reader threads aren't bounded yet in these. The contest is decided: the joint design. What's left before it replaces both engines is features.
