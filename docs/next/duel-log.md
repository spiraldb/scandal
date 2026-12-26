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
