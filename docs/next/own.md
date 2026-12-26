# The core without a global lock

D86, D91, D93, D94 and D96, after [the review](reviews/own.md). The base is `ngates/sn-joined3`. Nothing
here was built. A number marked † is today's or a forecast; the trial on `ngates/sn-homedelay` replaces it.
Generic parameters are left out of the sketches. Kept as they are: the seam's scopes, slots and recipes,
the device (`Read`, `Taken`), `Link`, `Charge` and `Grant`, D78, D80, and the slot types of `region.rs`.

## The end state

No lock is taken by every worker for every region. Each question has one owner.

| Question | Owner | Touched by |
|---|---|---|
| Which rows has nobody started? | `Tail`: parts in claim order and a cursor | a claim: `fetch_add`, then `Frontier::part` |
| Where is a region? | one place: a worker's turn, a `Park`, or a ready deque | a move; `Job` has no `Clone` |
| What does a region wait for? | `Cell`s: the bytes of an extent, a shared slot that another region makes | `subscribe`, and its one finisher |
| Which reads are wanted and not sent? | `Wants`, by class and position, over disjoint intervals | issuers and landings, a wave at a time |
| What can several regions name? | the directory on stripes, held through its declared reach | insert or get under one stripe |
| What may leave, and in which order? | `Order` | `publish`, the host's one take at a time |
| How much memory, how many reads? | `Bank`: two counters and D78's list; a turn's `Grant` | reserve and return |
| Who does what next? | each worker's `Role`, from `Marks` | nobody else |
| Is it over? | the count of rows not yet closed, and one terminal value | a compare-and-swap; each queue seals itself |

**Roles** (`stage.rs`, unchanged). A worker keeps its role, Explore, Io or Cpu, while the queue it feeds is
below its high mark, and otherwise takes the role with the largest deficit below low (`Role::choose`). The
queues are the parts that may be claimed, the wants with the flights, the ready regions and the output.
Each has a length in a counter and a drain interval in `Rates`. How many workers plan, issue and decode
follows from those and from nothing else. An Io worker sends any region's wants.

**Home is a preference.** A ready region goes to the deque of the worker that ran it last. A Cpu worker
takes from its own deque, then the earliest elsewhere. Any driven worker may take any role, so one poller
finishes a scan. With withheld output the earliest ready region comes first, whose deque it is in (D94).

**Cuts** (D91). `Frontier::cuts(region, facts)` lists the legal ends and what a cut at each adds in time.
The worker that holds the region cuts, on D83's triggers: peers run dry, the output exceeds its share, a
limit, a zone that proves a part. `Frontier::cut(region, facts, at)`, today's `split`, serves a region that
started: its asks, its `through`, its quota and a made prefix go on in the two halves. `Frontier::part(&facts,
rows)` serves only rows of a tail that nobody started. `Ask::Cut` and `Ask::Divide` go.

## Counted

| Counted the same way | Today | End |
|---|---:|---:|
| structs and enums in `engine/` without tests and `timeline`, `bank.rs`, `stage.rs` | 48 | 41 |
| places of a region | 6: fresh, parked for issue, blocked, ready, running, closed | 5: in a tail, running, parked, ready, closed |
| states of an extent | 4: missing, flying, known, failed | 2: unfinished with one finisher, finished |
| signals | 2: a worker, the host | 2, and no kinds of message |

Out: `Gate`, `State`, `Live`, `Regions`, `Exchange`, `Available`, `Io`, `Extent`, `Status`, `Extents`,
`Ranges`, `Entry`, `Divisible`. In: `Cell`, `Park`, `Want`, `Wants`, `Tail`, `Order`. The 41 assumes that
`region.rs` keeps its other 11 types; that file was read by its outline only.

## Stage 1: what is private to a region leaves the lock

Bytes, slots, parking, resuming and binding. Behind the one lock stay, unchanged: supply (`fresh`, `open`),
the ready set with the idle masks and `Role::choose`, the wants with the bank (issue, refusals, grants),
the directory (`keys`, `shared`), order (`closed`, `output`, `next`) and the end. So this stage adds no
wait without a known receiver, and its two races are each ordered by one small lock.

```rust
struct Cell   { out: OnceLock<Result<Out, Failure>>, subs: Mutex<Option<Vec<(Arc<Park>, u32)>>> }  // None: finished
struct Park   { state: Mutex<(Option<Box<Job>>, SmallVec<[u32; 4]>)> }  // the box; for each slot, cells still missing
struct Want   { at: Position, class: Class, span: Span, cell: Arc<Cell> }
```

- **A cell has one finisher**: a `Want` that is not sent, a `Read` in flight, or the maker of a shared
  slot. `finish` sets `out`, takes `subs` under the cell's lock and signals each. A finisher that is dropped
  finishes its cell with a failure, as `Read` does today. Nobody subscribes to a cell without a finisher.
- **Ask.** A slot holds an `Arc<Cell>` for each span it names, from its first ask until it is made (D80). A
  span whose slot reaches beyond the region comes from the directory, as today. Every other one is made by
  the region, with its `Want`.
- **Park**, by the driver, which holds the box. For each asked slot that is not made, count its cells
  that are not finished. Make the park without the box. `subscribe` each cell under the cell's lock; one
  that is finished lowers its count at once. Then, under the park's lock: with a count at zero go on
  running and drop the park; otherwise put the box in. A signal before that lowers a count and finds no
  box, and the driver sees the zero. One visit to the lock hands over the new wants.
- **Issue** stays where it is. The lock keeps the wants in today's interval index, so two wants that
  intersect fly once and each cell gets its slice of one `Backing`. An interval leaves the index when it
  lands. Both the slot and the credit are held before a read is minted. Padding has no cell.
- **Landing**, on the device's thread. Without the lock: slice the reply into its cells and `finish` each.
  A signal lowers its slot's count under the park's lock, and the one that reaches zero takes the box.
  A failure is a finished cell too: its region runs, and `Slot::make` fails required users and gives an
  optional one nothing, as today. Then one visit to the lock: return the slots, mint the next wave from
  the wants without any worker, put the taken boxes into `ready`, choose the wakes.
- **Resume.** A worker with the Cpu role pops `ready` as today. The region reads its cells without a lock.
  A slot that runs with some of its region's cells missing runs; the region parks again with a new park.
- **Cut**, by the driver, between recipes, as today. The halves hold the same cells by `Arc`, so nothing
  is promoted and no landing is addressed to a parent. Tests: `cut_while_a_projection_is_outstanding`,
  `Shorter(true)` and `Shorter(false)` in `contracts/policy.rs`, `whole_sum_survives_another_columns_shorter_zones`.
- **Close.** The region drops its cells; bytes go with their last holder and a `Charge` refunds itself. One
  visit to the lock: `open`, `closed`, the directory's reach, the end.
- **End**, in the lock. It drops the wants and the directory, and each fails its cells; flights settle when
  they complete or are dropped. A box taken after the end is dropped at the visit that would insert it.

Why the two races are closed. *A landing against parking*: the cell's lock orders `subscribe` and `finish`,
so a subscriber either is signalled or sees `out`; the park's lock orders the signal and the arming, so the
zero is seen by one of them. *Two landings*: the box is an `Option` under the park's lock, taken once. A
signal for an old park finds no box and cannot reach the new one, which is another `Arc`.

Goes in this stage, by the outlines: `Io`, `Extent`, `Status`, `settle`, `Job::enabled`, `watch`,
`bind_wait`, `Job.pins`, `local`, `reads`, `Entry.waiters`, `Entry.pins`, `Live.parked`, `blocked`,
`resume`, `refresh`, `Lease.parked`, `released`. `Extents` shrinks to wanted and flying intervals.

Tests it adds. Loom: a landing against arming takes the box exactly once; two landings; a dropped want
wakes its park. In the judge: the worker that parked the head never turns again, its read lands, a peer
goes on with the head; a guard that decides arrives while an obsolete read is still out (`late` in
`tests/review.rs`, seed 3 of stall.md); `Scan::released()` after a cancel at every step of every
scenario. Kept green: `pair.rs`, `direct_refill_needs_no_issuer_wake`,
`a_device_rejecting_a_wave_does_not_reenter_itself`, `late_crossing_page_survives_until_unentered_sibling_closes`.

Measured against the base, in one session, at 8 and 32 on LIKE and hits 1%: the share of the wall during
which the lock is held, and by which visit; reads and bytes, which must not change; zero wanted bytes
read twice on the 65 queries. Forecast: the visits stay at 12.8† for each row group of LIKE and their
hold falls from 97 ms† of 246† at 32 by what `park` (27†), `landing` (10†) and `close` (13†) do to
intervals today (holds.md). Wrong if the hold falls by less than a quarter†, or either query loses 5% of wall.

## Later pieces

Each leaves the lock alone, the largest remaining holder first†. For each: its owner, how it ends, and
the wait that needs a proof of its own before it moves. The end of the last one deletes the lock.

| Piece | Owner in the end | The wait, and what its proof must cover |
|---|---|---|
| Ready set and roles | a deque for each worker; lengths in counters; the set of sleepers' numbers | *A sleeper against a push.* A sleeper publishes its number, then looks at every length. A push writes, then reads the set and marks one sleeper in `wakes`, which lasts until a turn takes it. Two sleepers, two pushes, a worker that never turns again |
| Wants and slots | `Wants` under its own lock; `taken` in the bank | *A refusal against a return* (D78). A return goes on while a slot is free: next scan, next fundable want, no worker needed. Slot and credit before a read is minted; both undone at once if either fails. Classes keep their order across workers |
| Memory | the bank's balance; the turn's `Grant`; one borrower for each scan | *A refused draw against a refund*, and *the borrower's successor*: a move of the head, a released token and a close with nothing each post to it. A refund serves every waiter that fits. A grant settles when its turn ends, so no worker that stops holds credit |
| Supply | `Tail`s; the worker's choice among `cuts` | *A claimer against admission*: the first close of a scan that can end early, a cursor that moves, a new tail. The cutter claims its own part through the cursor. `Facts` in a tail must be `Sync` or frozen |
| Directory | stripes; a strong hold from the first ask to the close of the last region in reach | none without a receiver. Get or replace under one stripe; retire by identity, failures too |
| Order | stripes by first row, the head, one take at a time | *The host against a close*: the stripe's lock orders the insert and the look, the head is stored before the look. Output that nobody takes stops new work at a wave, also at no weight |
| End | the count of rows not closed; one terminal value | *A cancel against a claim, a publish and a landing*: each queue seals under its own lock and drops what arrives later. The last close and the drain end the scan, not an empty supply |

The pressure of D94 enters and leaves at marks of the bank (a half and a quarter in quota.md†), in the
piece that holds the ready set. The tests of the supply piece: LIMIT 10 reads once, a cold top 100 reads at
most two parts, `ranked_packed_payloads`, the reservation of a limit by prefix only, and the three cut
tests of stage 1 with `part` used for unstarted rows alone.

## Why each family cannot be written

| Family | Why not |
|---|---|
| Lost wake | A parked region is reached only through cells, and a cell without a finisher has no subscriber. Finishing and subscribing share a lock; arming and signalling share a lock. Each later piece has exactly one wait in the table above, with its model. |
| Double owner | The box is in one `Option`; `take` is under its lock. A deque holds boxes. A cursor gives each part once. |
| Released input | Bytes and shared values are `Arc<Cell>`s held by every slot that names them; a cut copies the `Arc`. Nothing is looked up by number after binding. |
| Inherited failure | A failure is the `out` of a cell. Only what holds the cell reads it, and an interval leaves the index when it lands, so a later ask flies anew. |
| Head without credit | A read is minted with slot and credit together. One borrower for each scan, told when it becomes one. A grant cannot outlive its turn. |

## The review's findings

| Section | Finding | Answer |
|---|---|---|
| 1 | no wake for the permission to borrow | later: Memory names the successor's wait; until then the lock holds it, with `retry_when_head_moves_or_subscribes_and_charge_shared_emit_once` |
| 1 | a part becomes admissible and no worker knows | later: Supply |
| 2 | sleepers that both miss a tail | later: Ready set, by published numbers and a mark that lasts |
| 2 | a free slot and a scan nobody drives; memory for one waiter | later: Wants and slots, Memory |
| 2 | delivery | later: Order, as the review states it |
| 4 | work after the end; a late reply in an inbox | impossible: there is no inbox, and a finisher (`Want`, `Read`) fails its cell when dropped |
| 4 | end of file with work running; a cutter beside its own tail | later: End counts rows; Supply |
| 4 | a device that rejects a wave re-enters itself | stage 1 keeps today's refill; later: Wants and slots |
| 5 | one edge at a time; a failed input | impossible: a park counts all missing cells of every slot, and a failure finishes a cell |
| 5 | `Step::More` | impossible: a slot is no cell; `More` and `Block` stay in `region.rs` |
| 5 | a slot without credit | impossible in stage 1: both are held under the lock; later: Wants and slots |
| 6 | a weak entry loses reach; a failure that a live alias retries | later: Directory. Stage 1 keeps `keys` and its test |
| 6 | intersecting spans of two regions | impossible: a read is minted from disjoint intervals of `Wants` only |
| 8 | spare credit with a worker that stops | impossible: credit is a `Grant`, which settles when its turn ends. There is no allowance |
| 8 | two debtors; a refund of what a batch still holds | later: Memory, one borrower for each scan; `credit.rs` settles before publication, unchanged |
| 9 | `ahead` | dropped. D94 as a mark on the bank and the earliest ready region |
| 10 | output that nobody takes; a limit of one; top N before feedback | later: Order; Supply, twice |

## Not in this design

Reads joined across workers when wants become their own piece. Help by columns for a region that cannot
be cut. Groups by node, and any budget in time at 512 workers: counts are designed here, times are not.
