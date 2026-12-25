# Critique of the keyed-item, three-frontier proposal

Reviewed: `primitives.md` against `/mnt/nvme/sn/merge` at 61b3cb95. Nothing was built or run. Each number is marked **M** (measured, in BOARD.md), **R** (read in the code) or **G** (my arithmetic or estimate).

## Verdict

Three ideas earn their place: a key supplied by the format, a lifetime that knows about users who have not asked yet, and committing memory when bytes are dispatched rather than when a batch is cut. The rest either exists already under other names or costs more than it saves. As written, the proposal breaks on two of the eight scenarios and needs a stated change on the other six.

| # | Scenario | Result | What has to change |
|---|---|---|---|
| 1 | Parquet point lookup | Works with a change | Likelihood must be about the rows that are left. Coarse and refined reads must be alternatives |
| 2 | Selective filter, ten wide columns | Works with a change, and is the best case for it | One interest per column and batch, never per page. Later stages get memory first |
| 3 | Ordered limit, tightening TopK | Works with a change | Compute likelihood at dispatch. Dead bytes in flight still count. Bound exploring |
| 4 | Vortex, 1M small leaves in memory | **Breaks** | Lent bytes skip interest and dispatch. Exploring must split a struct root |
| 5 | Dictionary over the memory limit | Works with a change | The limit is soft by what the first batch needs. Never evict what is held |
| 6 | Shared DuckDB blocks | Works with a change | "Shared" is declared by the format, not derived from scope. Bridged bytes need containment, not equality |
| 7 | Lists, deletes from another file | Works with a change | Scope is an enclosing node, not a row range. Derived values need their own key |
| 8 | Two scans, replaced file | **Breaks** | The key needs the file's version. Reads in flight are not shared between scans |

## What is not new

- **The three frontiers exist (R).** `State.frontier` holds unexplored work, `Reads.queue` holds registered reads, `State.ready` holds CPU work. `take_reads` already chooses at the last moment and joins neighbours. What is missing is one state between "known" and "queued": today, registered means it will be issued as soon as the host has room.
- **Private leaves already avoid the shared table (R).** `Slot::leaf` creates a slot in no table. Batches share it by cloning a `LeafRef`. Scope as a rule for where an entry lives gives leaves nothing.
- **Cells and leaves are already one thing inside the engine (R).** Both are a `Slot` with a `Source`.
- **"14 to 45 times slower" is the number from before T10.** Now it is 3.3 to 5.9x when the host answers reads from memory and 1.3 to 2.1x when it lends (M). The registry was not the whole cause either: with 64 registries, 1K groups went only from 807 to 767 ms, because 689 of 776 ms was idle behind one exploring task (M).
- `Cell::meta` and `Cell::data` are not in this tree (R). `Cell::with_likely` is, and no reader calls it, so that half of `likely` can go today.

## Three flaws in the primitives themselves

**1. Rows are the wrong measure of when a value is dead.**

- *Too long.* Filter pages are dead once the filter has run, though their rows live on. A page of output column 1 is dead once decoded, while its rows wait for nine more columns or for their turn in ordered output. Today `Batch::column` releases each column's slots right after decoding it (R). Under "dead when all rows are delivered or excluded", a batch with ten columns holds all ten opened, and ordered output holds the pages of every finished batch.
- *Too short.* An exported Vortex dictionary array still points into the dictionary after its rows are delivered (R: `flat.rs` returns `values.clone()`), so memory is not freed when scope says so.
- *A reference count is exact for users who have asked.* The one thing it cannot see is a user who has not asked yet. That is the useful part of scope, and it needs no row range: **the exploring task holds a handle to the shared values of the node it is walking.** When it leaves the node, it drops the handle. A value with no handle and no user is dead.
- This also answers "all rows in scope are done needs a cheap test". Batches may finish in any order, exclusions need no bookkeeping, and the test is a count reaching zero. `Column.counted` in `explore.rs` already keeps the ids of exactly these cells (R). It would keep handles instead.

**2. "A span of bytes is its own key" covers only plain reads.**

- *One span, several values.* The offset index feeds both page statistics and the refined plan. A DuckDB metadata stream feeds segments, zones and the refined plan.
- *Values without one span.* A Vortex dictionary may come from several segments. File statistics sit inside the footer. Rows deleted from one data file are part of a delete file.
- *Equality does not find overlap.* A page inside a chunk that was already read, or inside a bridged gap, has a different span. Equal keys do not stop those rereads.
- The key has to be `(object, version, kind, place)`, supplied by the format.

**3. Bridging and speculating are different questions.** They share a price per byte but buy different things.

- Speculation saves a *dependent* round trip, and only if nothing else hides it.
- Bridging merges two reads that would have gone out *in parallel*. It saves a request, not a round trip.
- Bytes nobody wants have a chance of zero. By the proposed question they are never worth it, so bridging stops, and with it most of the drop from 164 to 73 reads on `hits_adv.p` and from 96 to 61 on `hits_counter.p` (M). If the gap is instead priced at a round trip, a 30 ms link at 1 GB/s bridges gaps of up to 30 MB.
- A correct formula has a term for the cost of a request. That is `MAX_GAP` in bytes. It can become a property of the store, but it does not go away.

## Links used below

NVMe: 0.1 ms and 3 GB/s, so a round trip is worth 0.3 MB. Object store: 30 ms and 1 GB/s, so 30 MB. The engine aims for two round trips on the way (R: `GAIN`).

## 1. Point lookup, Parquet, page index and dictionary

100 row groups of 1M rows. The index is within the 4 MiB tail. The filter page and the output page are 100 KB, each dictionary 200 KB, and both columns are fully dictionary-coded.

| Step | Now (R) | Proposal at its best (G) |
|---|---|---|
| 1 | Tail, 4 MiB | Tail |
| 2 | Filter dictionary, as evidence. The visit waits for it | Both pages and both dictionaries, 600 KB |
| 3 | Filter page | |
| 4 | Output page and dictionary | |
| Dependent waits | 4 | 2 |
| Object store, without transfer | 120 ms | 60 ms |
| NVMe, without transfer | 0.4 ms | 0.2 ms |
| Bytes after the tail, key absent | 200 KB | 600 KB |

`li_point` measures 6 reads, 1.07 MB and 5.7 ms on both engines (M). On NVMe there is nothing to win. Locks and live memory (about 5 MB) do not matter.

**The likelihood is the hard part, and today's is wrong here (R).** `Ledger::useful` multiplies its prior by the share of rows that evidence kept. When 99% are excluded, the prior falls from 0.5 to about 0.005, and the output read is declined even at 30 ms: 0.005 x 30 MB is 150 KB, less than its 300 KB. But the excluded rows are gone. The question is whether the page that is *left* has a match. The proposal says "how likely" and does not say of what, so it would inherit this.

**Missing concept: alternatives.** Before the index arrives, only the whole chunk can be named. Afterwards its pages can. If both are registered, dispatch may widen into a chunk that is about to be replaced. Interest has to be able to say "this or that", or exploring must keep that choice, as it does now.

**Works with a change:** likelihood given the surviving rows, and coarse or refined but never both.

## 2. Selective filter, ten wide output columns

1,000 batches of 32K rows. Filter 128 KB a batch, output 10 x 400 KB, 1% of batches survive. In all 128 MB of filter, 4 GB of output, 40 MB of it needed.

| | Now (R, G) | Proposal, interest per page | Proposal, interest per run |
|---|---|---|---|
| Bytes needed | 168 MB | 168 MB | 168 MB |
| Wasted before the filter is known, object store | Up to 60 MB, once | Same prior, same waste | Same |
| Wasted, NVMe | 0 | 0 | 0 |
| Memory reserved per live batch | 4.1 MB from when it is cut | 128 KB, then 4 MB if it survives | Same |
| Live batches in 256 MB | 62 | Limited by lookahead | Same |
| Filter bytes on the way | 8 MB of a 30 MB pipe | 60 MB | 60 MB |
| Time for the filter reads, object store | about 16 round trips, 480 ms | about 160 ms | about 160 ms |
| Extra registry entries, 1K-row pages | 0 | 320,000, 99% withdrawn | 10,000 |

**This is where the proposal wins.** `Cursor::cut` reserves every leaf of every column when the batch is cut (R), although 99% of the output is never read. With a tight limit the memory is full of promises and the link runs at a quarter. Committing at dispatch fixes that. It is found by reading and needs a measurement.

**Per page it loses.** At about 1 us per entry under one lock (M: 1 us uncontended, 3 to 4 with 8 threads), registering and withdrawing 320,000 pages takes about 0.6 s, four times the reads. One entry per column and batch takes about 20 ms. Pages should be listed only when dispatch picks the run.

**It adds a way to deadlock.** Today a batch never waits for memory after it is cut. If memory is granted per stage, every batch can hold its filter column and wait for output memory. Rules needed: later stages before earlier ones, earliest first, and the first batch may exceed the limit.

**Exploring further ahead makes some decisions worse.** Refining a chunk is already weighed before the filter has run, and this wastes 46 to 103 KB on three cases (M). A longer frontier takes more decisions with less knowledge.

**Works with a change:** runs instead of pages, and a memory order.

## 3. Ordered LIMIT 10 over 1,000 files, and a tightening TopK

**Limit.** The ideal without a filter is one footer and one wave of pages: 60 ms at 30 ms latency. By reading, today's engine opens some tens of footers first. An unopened file counts as zero candidate rows in `expects_enough`, so only the byte goals of parked explorers stop it: about 32 with 32 workers and no estimate, more with one (G). A 64 KB tail each is about 2 MB. That costs little time but many requests.

In the proposal, exploring "costs no I/O", but here every step of it is a footer read. Nothing says when to stop, and the literal version registers interest in 1,000 footers. A stored likelihood cannot help: the chance of needing file 500 depends on what files 1 to 499 return and changes with every batch. Store position and guarding conditions, and compute the likelihood when dispatch looks.

**TopK.** When the bound tightens, `check_unissued` drops unissued batches (R), so that part of the gain exists. Reads in flight, up to 60 MB, cannot be recalled in either design. If "out of scope means dead" also frees their share of the budget, the scan reads too far ahead. T10 had exactly this bug and read about 10% more for nothing (M).

**The gain that the proposal does not mention:** with statistics for all regions known, dispatch can take the best bound first. For files with disjoint ranges in random order, reading by position opens about 7.5 files of 1,000 (the expected number of new maxima), against 1 by best bound (G, without concurrency). T5 finding 12 is still open. It needs the interest frontier sorted by bound and no change to items.

**Works with a change:** likelihood at dispatch, dead bytes count until they land, exploring stops on expected rows.

## 4. Vortex, 100 columns, 10,000 chunks each, in memory, 32 threads

I read this as 1M leaves. With 10,000 leaves in total everything below is 100 times smaller and nothing matters. No reads and no bytes travel, so all of it is overhead.

| | Now | Proposal, literal |
|---|---|---|
| Overhead per leaf, one thread | 1.4 us (M: 191 against 100 ms for 65,536 leaves, lent) | That plus interest and dispatch |
| Registry entries | 0 | 1M, each 3 to 4 us under contention (M, T4) |
| Serial time in locks | Scan lock, 4 to 5 sections a batch | 3 to 4 s (G) |
| Exploring | **One task**, 0.5 to 1.4 s for 1M leaves (G) | Same |
| State of the frontier | Only what is cut | Up to 1M entries, about 500 MB at 0.5 KB each (G) |

- **Exploring is the ceiling, and the proposal does not address it.** `Explore::split` divides only a `Concat`, and the root of a Vortex file is a struct (R; T13 problem 2). The reader is already slower on 32 workers than on 16 (M: `cb_full` 6.5 to 12.1 ms). Split a struct by rows.
- **"Costs no payload memory" is not "free".** The frontier needs its own limit.
- **A lock nobody has measured (R).** `Slot::leaf` calls `reads.cell()` for each value a lent leaf takes, which locks the one global cell table. A dictionary-coded column pays that once per *leaf*, up to 1M times here. `scaling.rs` has no dictionary column, so T10's 1.3 to 2.1x does not show it. A handle held by the exploring task turns it into one lock per column and region. This is a real argument for region-owned lifetimes.

**Breaks** unless lent bytes skip both new frontiers. With that rule and a split it matches today, and beats it on dictionary columns.

## 5. Dictionary larger than the limit, 1M rows, batches out of order

Limit 64 MB. Dictionary 40 MB on disk, 100 MB in memory. 31 batches.

| | Now (R, G) | Scope, evicted under pressure | Changed proposal |
|---|---|---|---|
| Loads | 1 to 31, by timing | 1 to 31 | 1 |
| Dictionary bytes read | 40 MB to 1.2 GB | Same | 40 MB |
| Peak | 100 MB plus decoded forms | 200 MB if evicted while held | 100 MB plus pages |

- **Now:** the first batch may exceed the limit. When it is done, nothing but the `kept` list holds the dictionary, and `trim` evicts it on its second look, because the scan is over the limit. The next batch may read it again.
- **Proposal:** "something in scope may have to go too" gives the same loop. If a batch still holds the evicted value, eviction frees nothing, and a reload makes a second copy. "A reload gives the same value" is about correctness and hides the cost.
- **Two such dictionaries in one filter** need 200 MB at once. No scope helps. The real limit is the larger of the configured one and what the first batch needs.
- **Weights are too low today (R).** `Dictionary::weight` counts the page. `values` and `lookup` are decoded later inside it and are never counted.

**Works with a change:** never evict what is held. Evict what only an exploring task holds last. While over the limit, prefer batches that use what is resident. Report every decoded form.

## 6. DuckDB blocks shared by columns and by row groups

SF1: 653 blocks of 256 KiB, 171 MB, 250 of them shared (M). A checksum covers a block, so each is read whole.

1. Column A in group 1 asks for block 7. Segments of column B and of group 2 have not been parsed, so nobody knows that they use it too.
2. *Scope taken from known users* says group 1. If a narrow scope also means "no shared table", group 2 cannot find the block and reads it again. For all shared blocks that is up to 65 MB more, or 38% (G). Rows stay correct.
3. *Scope of the whole file* gives no duplicate, but says nothing about eviction: 65 MB in scope until the end.
4. *Now:* the free list says which blocks are shared. Those are cells, and the least recently used goes first. No reread when memory is ample, and 171 reads against 197 on Q1 (M).

- **The key earns its place here.** A block id is a natural key, and the readers' `OnceLock` tables go away.
- **Scope does not.** The format can say "others outside this node may want this" and nothing more exact. That is one bit. The retention list stays for these blocks, so it is not deleted.
- **The 17% reread (M, 16 KiB blocks)** is only partly fixed by interest. A bridged block can be handed to whoever is interested, but in DuckDB that user is often unknown. The bytes have to be kept briefly and found by *containment*.
- **Asking for more still starts over.** The item function keeps today's contract, which makes opening `wide` quadratic: 7.2 of 7.8 G instructions (M). Let it return a state to continue from.
- **Work feeds back.** Opening an overflow string asks for the next block, so the frontiers form a loop, not a line. The head rule must cover those reads.

**Works with a change:** a "shared beyond this node" bit, an LRU for those, and a resumable parser.

## 7. Lists, and deletes from another file

**Lists.** The new engine refuses nested columns, so there is nothing to compare with. Take one offsets chunk of 8K parents over 100 element chunks, with one parent surviving.

- Before the offsets arrive, no element chunk can be tied to parent rows. The only honest scope is the parent node.
- After that, the elements of one parent are 1 or 2 chunks. A list leaf in parent rows, as T8 decided, reads all 100 because `open` does not see the selection. An item with a parent-row lifetime could read 2. This is possible only if the *batch* asks for elements after filtering. "Decode stays outside" has to allow it to ask for reads.
- An element chunk that crosses two offsets chunks has two users, so it needs a key.
- Do not put element rows into scope. A "hierarchical row domain" would need a map between domains for every liveness test. Lifetimes by handle need none.

**Deletes.** One 1 MB delete file serves 50 data files.

- Its users are 50 scattered ranges, not one range. The enclosing node works: the scan root holds it.
- Two steps: the parsed file (one read, shared) and the deleted rows per data file (derived, keyed by both files). Today's cell inputs express this in one read (R).
- Deletes are not evidence. They are required for correct rows and must be applied before any condition that can fail (R: `Batch::run`). In a frontier ordered by likelihood they need a chance of one, and their failure must fail the scan.

**Works with a change:** node lifetimes, derived keys, a "required" mark.

## 8. Two scans at once, and a replaced file

**Two scans.** Now each scan reads everything: twice 44 MB for `li_full`. They share a metadata value only while one of them holds it.

- A key across scans suggests sharing reads in flight. In a sans-IO engine a read moves only when *its* host drives it. If scan B waits for A's read and A is cancelled or not polled, B waits for ever. T0 (B2) removed exactly this.
- Sharing finished metadata is safe and needs an owner outside the scan with its own budget. The proposal names a reuse hint but no owner. For table data the page cache or the host's cache already does it.

**Replaced file.** `Span.object` is a host number with no version (R), so the key has none either.

1. The scan reads the footer of version 1. A dictionary is evicted. The file is replaced.
2. The scan reloads the same span and gets bytes of version 2. A checksum error is the good outcome. Wrong rows are the bad one.
3. With reuse across scans, a new scan finds the version 1 footer and applies it to version 2 data.

An open local file survives a rename, but not an overwrite in place. An object store read by name does not survive either. Today's engine has the first risk already (M2 checklist: "object revision checks"). The proposal makes it worse, because it reloads on purpose and shares by key. "The key makes a reload the same value" is **false** without a version.

**Breaks as written.** Fix: the version is part of the object's identity, every read is conditional on it, and a mismatch fails the scan. It costs no extra read if the first response carries the version.

## What earns its place

| Part | Earns it? | Why |
|---|---|---|
| Key from the format, with kind and file version | Yes | Replaces `OnceLock` memo tables in all three readers (R). Works across scans |
| Memory committed at dispatch | Yes | Scenario 2. Removes `Grant.allowed` |
| Lifetime that covers future users | Yes, as a handle held by the exploring task | Scenarios 4 and 5 |
| Interest as a dormant state, one entry per run | Not yet | Would hand bridged bytes to their users and allow best-bound order. Measure first |
| Interest per page | No | Scenarios 2 and 4 |
| Scope as a row range | No | Wrong end of life, unknown for DuckDB, scattered for deletes |
| Scope decides where an entry lives | No | Leaves are private already. Reads still have to meet to be joined |
| One type for metadata, shared data and leaves in the *format API* | No | A leaf also has rows, a codec that decodes runs, and cuts batches. Inside the engine they are one type already |
| Three frontiers as new structure | No | They exist |
| Bridging and speculation as one rule | No | Different savings |

**What it claims to delete**

| Claim | Holds? |
|---|---|
| `likely` | Half. `Cell`'s has no user. `Leaf`'s carries what a frontier would need anyway, and T12 wants *more* of it |
| `Required` and `Speculative` | Merge into a likelihood, but "certain" stays special: failures, runway and the first batch depend on it |
| `MAX_GAP` | No. It becomes the cost of a request |
| The retention list | Shrinks to values shared beyond their node |
| Grants to exploring | The memory half goes. The goal stays, or all workers explore at once |

## The simplest version I would defend

Five changes to the current engine, no new frontier:

1. **Keys.** `Cell::new(key, ...)` with `(object, kind, place)`, and a version in the object. The scan's table uses the key instead of the address. Plans may be rebuilt freely.
2. **Lifetimes by handle.** The exploring task holds the shared values of the node it walks. Eviction order: nobody holds it, then only an exploring task does, and never what a batch holds. The LRU remains for blocks marked as shared beyond their node.
3. **Reserve at dispatch.** A cut reserves its first stage only. Later stages ask when they are known to be wanted, or when speculation takes them, and go first. The first batch may exceed the limit.
4. **Likelihood given what is left.** Drop the excluded share from the prior in `Ledger::useful`. Use the same formula as now, and only where nothing hides the wait.
5. **Fixes that need no primitive:** split a struct root by rows, let `More` carry a state, keep bridged bytes until the exploring task has passed them.

Order: 3 and the struct split first, because they have the largest expected gain. Then 1 and 2 together. Then 4 and 5.

## What would prove me wrong

- **Interest as its own state is worth it** if bridged rereads stay above a few percent after change 5, or if best-bound order cannot be built on the exploring tasks. Test: the 16 KiB DuckDB files, and a TopK over 1,000 shuffled files in the simulator.
- **Change 3 is not worth it** if scenario 2, simulated at 30 ms with a 256 MB limit, is less than 1.3x faster. I expect about 3x on the filter reads.
- **Handles are not enough** if a case turns up where a value is wanted again after exploring has left its node and the format could not have said so.
- **The global cell lock is harmless** if `scaling.rs` with one dictionary column still lends at 1.3 to 2.1x on 32 threads.
