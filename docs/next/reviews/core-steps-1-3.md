# Review of the built core (steps 1 to 3)

Read with `git show`: `ngates/sn-core` at ad5407a1, `crates/scandal-next-core/src` and `tests/scenarios/contracts/present*`.
Nothing was built or run. Of `bank.rs` only `draw` was read. Guesses are marked.

**The waiting is sound and the reads are as designed. What is built above them is not the design: the core's `Plan` is a
schedule that its author fixes in advance, a key is the address of an allocation, and sharing needs a call nobody
checks. Step 6 does not fit until the first of these changes. No lost wake and no deadlock found.** Order to fix in:
1, then 2 and 3 together (they decide the frontier's shape), 5 and 6 before step 6 builds on them, 4 with step 4.

## Findings, worst first
1. **`Plan` is a fixed schedule, and it is public** (`region.rs:122-164`, `lib.rs:15`, `token.rs:31-37, 53, 89-90`).
   `Kind::After(Cell, Box<Plan>)` holds the plan that follows a prerequisite before its value exists, `Cut` holds
   both halves, and all `offers` are bound when the token starts. So whoever writes a `Plan` chooses cuts, order and
   what is asked. Case: a Parquet file. The plan under the footer is the footer's value, so `After(footer, ?)`
   cannot be written; and a zone map that does not pay is still read (`token.rs:53`). Step 6 needs one hook where
   `token.rs:86-92` finds the root made: the frontier is handed region, facts and value and returns what comes next.
   With it `After`, `Cut` and `offers` are one thing, and `Plan` stops being something a format could write.
2. **A key is the address of the cell's allocation, and of the selection's** (`region.rs:117-119`). It holds for
   `clone` and `under`: both keep the `Arc<Decl>`. It fails silently when one declaration is built twice: a lazy
   child called for each visit, a plan opened twice, a frontier that calls `Cell::new` for each region. Bytes are
   still read once (extents), but the page is opened and decoded once for each copy, and no trial sees it, since
   the bridge only clones (`present/values.rs:38-59`). `Collision` passes because no caller can name a key at all.
   Two equal selections built separately are different keys (`region.rs:118`): two orders of conjuncts that leave the
   same rows share nothing. So the real table of keys is a memo by node, index, expression and selection that step 6
   must own outside the core, with a lifetime nobody has designed. The design's `Decl { node, index }` is that table.
3. **Sharing across blocks needs `.holding(cell)` on an ancestor, and nothing checks it** (`token.rs:30, 58`,
   `block.rs:62`). Case: `Plan::batch(1, consumer(a)).after(consumer(a))` without `.holding(a)` runs `a` twice with
   no error (`values.rs:41-42` has the call). `After` does not even hand its own prerequisite to its child. This is
   a protocol that needs a comment. Derive it: a cell named in two parts of a plan is held at their nearest common
   node, worked out in `Token::new`.
4. **Two global locks are on every round of a token** (guess on the size; not measured). `Scan::output` is taken by
   `head()` and `wanted()` at `scan.rs:180, 183`, at every push (`scan.rs:153`), in `publish` (`token.rs:122, 132`)
   and for every request and every user of every pending extent (`reads.rs:188, 201`): four to five times a round.
   The bank is taken by every draw (`token.rs:133`) and every dropped value (`reads.rs:28`). The design has the
   output lock once a packet. At 32 workers this is the scan lock of T10 again, and roles cannot hide it.
5. **Rows are closed by a map, not by consuming the region** (`region.rs:166-176`, `scan.rs:130, 200`). `Region` is
   plain data, a `Token` can be dropped anywhere, and a block that stays in `Output.live` keeps `head()` at `Some`:
   every worker gets `Idle` for good. Today each drop is of a dead block (`scan.rs:183`, `token.rs:64, 122`), but
   only by reading. Case for step 6: `next` answers "nothing" with nothing in flight, the token is seated, and no
   event takes the seat (`block.rs:140-142`). `Turn` encodes its phase in three `Option`s (`token.rs:18-25`) with
   three `unwrap`s (`token.rs:45, 74, 88`); an enum of root, cut and holder removes them.
6. **Debt is a flag the host passes** (`scan.rs:170`, `token.rs:132`, `reads.rs:222`; called by the bridge at
   `present/events.rs:141`), where the design derives it from who holds the watermark. Case: memory of 64 MiB and one
   batch of 100 MiB: with `turn` the scan is idle for good; the host has to know to call `turn_on_debt`. And a
   delivered `Batch` keeps its charge (`region.rs:11-16`): a host that buffers output (a sort over Arrow buffers)
   holds the scan's budget while it waits for the scan (guess: depends on the host).
7. **A block cannot grow** (`block.rs:77-82`), so each round of `Lattice::next` is a new block through
   `scan.replace` (`token.rs:66`): output lock, allocation, handles. A region with evidence, three conjuncts and
   output is five blocks chained by `above`, and `Layout::add` searches `above` for each cell (`block.rs:62`). The
   floor measured one block for a region; this is not that.
8. **`Query::rows` reaches regions, not pages.** `tighten` drops whole regions and `finish` clips the batch
   (`scan.rs:202, 215-224`), but a recipe sees only its cell's selection (`block.rs:161`). Case: 100 rows to fetch
   in a region of 1M rows: every page is read and decoded. Rule 16 fails unless the frontier puts the bound into
   each cell's selection, which makes a new key (correct, and then it works).
9. **A revision and an error are numbers by convention.** `Span.object: u32` "stands for one revision of one file"
   (`ids.rs:9`): a changed file under the same number gives stale bytes. `Error = u32`, with `u32::MAX` for a short or
   dropped read and an empty `More` (`region.rs:22`, `block.rs:165`, `reads.rs:61, 77`): a format's error cannot travel.
10. **Nested locks, no cycle found.** `token.rs:149` into `block.rs:206`: `let _ = made.set(result)` drops a charged
    value under `Block::wait` when the slot failed while it ran, and `Charge::drop` takes the bank (`reads.rs:28`).
    `scan.rs:209` returns with `old` dropped under the output lock (latent: the token still holds the block).
11. **`Selection` is a list of ranges** (`region.rs:36`). 1% scattered over 1M rows is 10,000 ranges a batch; the
    engine has `RowSet`. The core needs only count, first n, clip and "meets these rows": make it opaque.
12. **No time enters** (`_now_ns` at `scan.rs:166, 170`, `reads.rs:144`): `Read` has no time of issue and `Block::run`
    no measure, so `Link` and `Prices` have no source. Expected with step 4.
13. **Wakes: none depends on order.** Seating and readiness are one section (`token.rs:78-94`, `block.rs:139-152`),
    and an ask across blocks checks "made" under the input's lock (`block.rs:105-113`). Cost only: a token is queued
    again after every publish (`token.rs:155`) and seats on the next pop: three sections and two ring trips a round.
    `EventCount` is bumped by every `Did` (`scan.rs:193`), so nobody sleeps while anybody works (called temporary).
14. **Counts as protocol** (`reads.rs:115, 207`): `Arc::strong_count == 1` and `== 2` decide eviction and removal; any
    further clone changes behaviour. A shared cell's reads carry its parent's first row (`block.rs:118`): always "head".

## Against `owner.md`
| Requirement | In the code |
| --- | --- |
| Everything has a key | Reads: yes, by extent of an object across all blocks (`reads.rs:84-104`), cut at edges, one slice borrowed, crossing copied. Work: a key is an address (finding 2) |
| Formats work out keys and scopes, engine drops by scope | A scope is a block; values leave with it, and only unheld extents are evicted (`reads.rs:113`). The scope is named by hand with `holding` (3). A child's handle keeps the whole parent block, not the one slot |
| Fully declarative | A recipe sees rows, a selection, values and bytes, and no query, bank, worker or time (`region.rs:27-32`). The public `Plan` is not a description (1) |
| Explore and I/O just enough; adaptive; steady roles | Not built: a fixed order of landing, work, issue, retry (`scan.rs:176-195`). Step 4 |
| Lattice; eligible output; `Dict`; split expressions; `Emit` | Not built. Optional inputs read "unknown" (`block.rs:184, 208`), which the lattice needs |
| Explicit states, no futures | Yes: `Option<State>`, counts, `OnceLock`. Running is implicit and safe. `Turn`'s phase is not explicit (5) |
| Mistakes impossible to write | Not yet: 2, 3, 5, 6 and 14 can be written today |
| Common paths first | The steady path takes global locks (4) |

## What could go
- `Kind::After`, `Kind::Cut` and `Plan::offers` once the hook of finding 1 exists; `Plan::holding` once it is derived.
- `turn_on_debt` and the `debt` argument through `drive`, `run`, `publish` and `issue`, once debt is derived.
- `Scan::new`, `with_bank`, `limited` beside `open` (`scan.rs:97-105`); `Scan::refused` (`scan.rs:156`, tests only);
  `Scan::land` (`reads.rs:144`, does not use the scan) beside dropping a `Read`: one `Read::land(self, bytes, now)`.
- `Who`, `Worker(pub usize)` and the bank's lists of whom to wake: every caller passes `Who(0)` or `&mut vec![]`
  (`token.rs:133`, `reads.rs:28, 67`, `scan.rs:244, 258`). Guess on how much of `bank.rs` that is.
- One of the three places a refused thing waits (`Scan::blocked`, `Scan::refused`, `Turn::ran`); `Request.row`
  (the block's first row); `State.lacks` of an inherited slot (`block.rs:177`, never used).

## What carries step 6, and what does not
- Carries: counted inputs, optional inputs, extents, landings, ordered output with a limit, `Batch.rows`, failures.
- Does not: 1 (no `next`), 2 (no table of keys: output parts keyed by expression and D62's ranges of entries become
  cells in a memo), 7 (a block for each ask), 8 (rows to fetch inside a region), 11 and 12 (selections, time).
- `Dict` with values as a plan of its own: shared only through `holding` on a common ancestor (the row group in
  Parquet). A cell has no rows of its own (`block.rs:161`), so a range of entries is one cell each, found by the memo.
