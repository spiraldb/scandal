# The joint design, and what is still open

Drawn from both proposals after round 2 (`duel/{fable,astra,attack-*}.md` on `ngates/sn-duel-{fable,astra}`). Each author accepts
a line or breaks it with a case. What nobody breaks is built once. What is open is a switch in the model.

## In five sentences

1. Work of one kind is published as a **cursor** over a range, before anybody starts on it, and workers take prefixes of it.
2. Every kind has its own legal ends: planning takes rows, proofs take zones, decoding takes one column's pages, and work on
   decoded values takes rows anywhere. No take of encoded work is wider than one column.
3. Rows are explored a **stretch** at a time. A stretch holds the evidence for its rows and chooses its next test when the
   last one is done, by what it saves for what it costs.
4. A page of an output column is ready when no row in it is undecided, reads its selection when it is taken, and is stated,
   funded and decoded only then.
5. What was taken doesn't change. Only what nobody has taken can shrink, vanish or be taken in other sizes.

## Types

| Type | Holds | Written by |
|---|---|---|
| `Cursor` | operation, range, `next`, how many are not finished | any worker, one atomic step for each take and each finish |
| `Stretch` | rows, facts, the charge for its tests | whoever finishes its current test. One test at a time is open for rows still undecided |
| `Slot` | a keyed value, one maker, written once (as today) | its maker |

Planning is a cursor over the scan's rows. There is no owner of rows beyond a stretch, no region, no cut, no request to divide.

## Settled, with the reason

| Point | Settled as | Because |
|---|---|---|
| Order of tests | chosen live, never edges laid down at the claim | `owner.md` 13 (reorder conjuncts, skip a dear index when few rows remain); Astra's case Choice |
| Outputs | bound when covered, not stated at the claim | 14; Choice builds 106 cells for nothing; Cross stalls when tests and outputs are admitted as one |
| Memory | tests are charged to the stretch, outputs when they're bound, earliest first when output is withheld | Cross; the head rule of D94 is kept |
| Answers from zones | a cursor too, one partial for each worker seat | Zones: 16,388 against 2,110 ticks |
| A take's size | never depends on how many cursors there are | N1: one worker takes 1,000 pages |
| A test with one consumer | fused into that column's decode | Fable; two values fewer to publish |
| A page two stretches share | belongs to the one it starts in, decoded once, and is ready when both have decided its rows | both |
| Dear columns first, wakes double | yes | Astra's footer walk and its 3.25× |
| Cold indexes | one trial for a key, others go on without it; a request costs something even when CPU covers its delay | P-T12: indexes 32 → 264 reads, lone dictionaries 12 → 98 |

## Open: four switches

| Switch | Choices | Cases that decide |
|---|---|---|
| Size of a take | what's left ÷ (2 × workers) with a floor of ten handoffs; or equal runs with that floor; or two waves | V-T2, Tail both ways, N1, N2 at 8, 32, 128 |
| How a page learns that it's covered | an index of settled rows with subscribers; or a count of undecided rows for each page, lowered by whoever settles rows | V-LIKE on one file at 128, N3 |
| Reads for tests | only the chosen test's; or all likely tests of a stretch in one wave when reads are about to run dry (`owner.md` 15) | P-T6 at 30 ms, P-T12 local |
| Candidates while a bound moves | one for each worker; or one, then doubling while the bound stands still | P-top N at 128 |

New cases, as their authors wrote them: Cross, Choice, Zones, Tail (Astra), N1 to N4 (Fable).

## What it must not become

Three types and the rules above. A repair that needs a fourth type, or a rule with a constant nobody measured, goes back to both authors.
