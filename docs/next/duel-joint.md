# The joint design

Drawn from both proposals, both attacks and both answers to its first form (`duel/*.md` on `ngates/sn-duel-{fable,astra}`).
`owner.md` 27 says regions start big and split their tails. Here a column's page is as big as the format's own run and only what
nobody has taken is taken in smaller pieces; nothing that started is split. Whether that is what the line asks for is the owner's to say.

## In six sentences

1. Work of one kind is published as a **cursor** before anybody starts on it. Usually it offers one operation; workers take prefixes when a
   grouped handoff offers several row pieces.
2. Every kind has its own legal ends: planning takes rows, proofs take zones, decoding takes one column's pages, and work on
   decoded values takes rows anywhere. No take of encoded work is wider than one column.
3. Rows are explored a **stretch** at a time. A stretch holds the evidence for its rows and chooses its next test when the last
   one is done, by what it saves for what it costs. While workers would otherwise sleep it opens the next best one too; a mask that
   comes second is intersected, never waited for.
4. An output page is ready when none of its rows is undecided. It is stated then, and reads its selection when it's taken.
5. Memory is reserved for what is released together: a stretch's tests, or one whole handoff. The earliest unfinished goes first.
6. What was taken doesn't change. Only what nobody has taken can shrink, vanish or be taken in other sizes.

## Types

| Type | Holds | Written by |
|---|---|---|
| `Cursor` | operation, range, `next`; for tests also how many units aren't finished | takers, one atomic step for a take and one for a finish |
| `Stretch` | rows, facts, `decided` | whoever finishes the last unit of a test |
| `Slot` | a keyed value, one maker, written once. The slot that states a column's ends also holds a count of undecided rows for each page | its maker |

There is no region, no owner of a tail, no cut, no request to divide.

## How far ahead

`owner.md` 10 to 12 is the rule: "we explore just enough to keep I/O fed, and I/O is just enough work so we never stall waiting for I/O",
"keep queue sizes small but always populated", by queue lengths and drain speeds. It is one rule, with no case for a kind of scan:

- **Three queues**, each measured in time to drain at the rate it drains now: bytes wanted and not taken; reads in flight and landed work;
  finished work the host hasn't taken. A worker takes the role whose queue is furthest below its mark (`Marks`, `Role::choose`, as they are).
- **A stretch is exposed** when the wanted bytes would run out before the next exposure could refill them: the mark is the device's delay
  plus the time to plan one stretch, at the measured drain rate. On a local disk that is a few stretches, at 30 ms many.
- **Idle workers always get work; only regret narrows what runs ahead.** While something can still make rows needless (a bound that moves, a
  limit), a window counts the stretches ahead of the head. It starts at one for each worker and never goes below that. It doubles at a delivery
  whose work was needed and halves when a stretch that ran ahead was made needless. A bound that moves changes nothing by itself. With a
  limit the expected survivors hold it back as well. With neither it's open.
- **What is wanted is recorded as a whole**: everything a stretch wants, over all its columns, before a host can take any of it, so neighbours are
  joined in physical order.
- **The head is never held back.** The earliest unfinished handoff and everything it still needs (tests of later stretches that decide its
  pages, their reads, their memory) isn't counted by the window and isn't refused by the bank. The window counts only what
  runs ahead of it. So one poller can always finish, and a page over two stretches can't wait for a window that waits for the page.
- **Reads run ahead, decoding doesn't.** A read needs a host that asks, and memory. Decoding needs the page count (`owner.md` 14, 15).
- **Memory** is charged when a host takes a read, not when a stretch is planned: a want costs nothing. A read is charged once, gaps included, and
  the charge goes with its bytes until the last user lets go. A page is charged for what decoding adds, just before it is decoded. When memory is
  short, neighbours are left out first. Only what the earliest unfinished delivery depends on may go over, and what it borrows shows until it is
  released. A refusal is parked and the next release wakes it, whichever scan made it.

A file is not special: its stretches follow those of the file before, and its footer is a read like any other, wanted as far ahead.

## Numbers are measured

From `duel/numbers-fable.md` (8bd80f7e) and the attack on it, `duel/numbers-attack-astra.md` (5e3279db). No number in the engine is chosen for a machine,
a format or a query. What is left as a number is a definition, a limit the host states, and the 2 in doubling and halving.

- **Measured**, for the device and for runnable work: what is done over the time the queue was busy (not over time spent waiting), with size and
  occupancy, from the first unit on, and the age of what is outstanding, so one straggler shows. Seats count for themselves and add up at the
  handoffs they make anyway. Approximate sums steer; memory, completion and wakes stay exact.
- **Feed.** Follow need back from the host. Make work for a queue when it would run dry before new work arrives, counting what others have already
  claimed to make. A worker keeps its role unless it is idle or what it would save is more than the move costs.
- **Hosts pull reads.** A host asks for the next read when it can start one. Only then does Scandal drop what nobody wants, choose the most urgent,
  join neighbours, charge memory and hand over one read, or answer that nothing is worth reading and wake the host when that may change. Until
  then a want is only a want: not joined, not charged, in no queue of requests. A read dropped unfinished is wanted again.
  Scandal still controls how many are outstanding: it holds the number down by handing out nothing, and raises it by telling the host how many
  more it would hand out now. That is a count, not a list of reads.
- **One more while it pays.** Scandal has no readers, only reads a host has taken (`owner.md`: the host drives them, with its own means). How many are
  outstanding follows from the feed rule and is limited by what a host states, never by threads or cores. A joined read ends where the first of
  its bytes would come late; a unit of work is split where that saves more time than the handoff costs.
- **Yield.** A seat that would sleep may work ahead, less often the more of such work was needless. A limit also stops at the rows expected.
  This may waste up to one page for each sleeping seat once. Starting from one instead cost V-T2 and P-top time, and P-top bytes, when measured.

## Settled

| Point | Settled as | Because |
|---|---|---|
| Order of tests | chosen live | `owner.md` 13; case Choice |
| Size of a take | what's left ÷ (2 × workers), at least ten handoffs. Both numbers are swept in the model before they stay | both bet on it. Sum over 18 trials 21.8, against 22.5, 28.6 and 40.5 for the others |
| How a page learns it's covered | the count for each page. Who settles rows subtracts them once; zero publishes the page | both bet on it; no shared index (D102) |
| Ends that appear late | settler stores `decided`, then looks for ends; installer stores ends, then looks for `decided`; one bit for each stretch and column makes the subtraction happen once. A stretch never ends inside a node whose ends are unknown | Fable's race |
| Ready pages | one cursor for each contiguous run that a landing or a settle makes ready | they aren't a prefix |
| A test's page that two stretches share | taken at the first want, the undecided neighbour's rows all selected, decoded once | waiting for both hangs |
| Fusing a test into the decode | only where splitting the test over workers would lose | one dear test: 8,197 against 1,033 ticks |
| Columns with unequal ends, needed side by side | stretches are equal steps of rows, not finer than the pages that decide them; what the host gets is filled up to its size | a cursor for each interval between ends made 171 batches for 46 on V-sparse and 237 for 72 on V-hits |
| A bound that comes after a stretch was decided | the column it reads is offered first; a taker applies the bound to its decoded rows if they are there | V-T8 |
| Answers from zones | a cursor too, one partial for each worker seat if the measure may be reordered | case Zones |
| A page over two stretches, dear columns first, wakes that double, one trial for a cold index | as before | |
| Candidates while a bound moves | one, then doubling (see above) | P-top opened 20 files before its first bound: 60 ms against 26 |
| An error in a required test | ends the scan at once, not at the last finish. Under a limit it waits for the prefix that needs it | |

## Open

| Switch | Choices | Cases |
|---|---|---|
| Reads for tests | only the chosen test's; or all likely ones together when reads are about to run dry (both bet on this) | P-T6 at 30 ms, P-T12 local; count bytes unused |

Not solved by either: at 128 workers a scan of 20 ms of CPU takes 1.4 × the ideal, whatever the rule. Waking costs that much.

## Mistakes the types have to make unwritable

`Cursor::run_one(f)` owns the take, the finish, what it enqueues and the wake, on every way out, a panic included. No raw claim
escapes. A take counts as unfinished from the start, so there is one last finisher. A caller says it sleeps, looks again, then sleeps.

## What it must not become

Three types and the rules above. A repair that needs a fourth type, or a constant nobody measured, goes back to both authors.
