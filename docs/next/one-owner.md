# One owner (D49)

Answers [one-owner-brief.md](one-owner-brief.md), with the lock as measured in [rounds/onelock.md](rounds/onelock.md). The format API (`Plan`, `Cell`, `Codec`, `Step`) does not change. Files and lines are those of `/mnt/nvme/sn/base3/crates/scandal-next/src`.

## The shape

1. An **owner** holds everything mutable that two workers can see of one contiguous part of a scan: its jobs, what they want, the runs of bytes still to travel, the flights and the output order. It is a plain struct with no lock, atomic, clock or callback, and it changes only in `&mut self` transitions. A scan starts with one owner.
2. Owners share a **bank**: the memory budget, the device (slots, link estimate) and, for each scan, the output front (first part, sequence, rows left under a limit, the end). It is as plain. Scans on one budget and parts of one scan share it in the same way.
3. A shell of about 250 lines has the only locks: a mutex per owner and one for the bank, in that order, the bank's for one decision at a time.
4. Work is a **job**: an explorer, a batch, or the making of one shared value. A worker takes a **packet** of jobs by move, sized by expected work, runs them with no handle to an owner, and returns a report for each.
5. A job that cannot go on comes back with its **wants**: bytes, a shared value or room, each as must, news or speculative. The transition that takes it back files it, readies it, or hands it back at once with what it asked for.
6. Nothing is woken inside an owner. Ready is a function of jobs and wants. The three frontiers (interest, dispatch, work) are indexes of it that `audit` recomputes.
7. A want is live while its job is filed, and only live wants are issued. While the job is ready or out the want is held: kept, paid for and owed its failures. A job that is gone takes its wants along.
8. A must-want that fails ends its job in the transition that learns of it, wherever the job is. Any other failure sits where the data would be.
9. Bytes are charged when they are issued: one `Charge` per backing allocation, made only by the bank and given back with the last holder. `step` takes the caller's waker, and `Idle` means it was registered, in the same lock section, with whoever said no.
10. Pages and cells inside one batch never reach an owner. Per batch it sees one job and about one run per column whatever the page size, and per crossing a packet.

## What the hypothesis gets wrong, and what stands instead

- **"One mutex is the only synchronization."** The owner of a scan cannot own the budget and the device that scans share (D44), and one owner per scan stops scaling between 16 and 32 workers. So there are two kinds of lock from the first day: owners, and the bank between them. The bank answers only questions that decide and take in one call (`draw`, `slot`, `deliver`), so nobody looks at it and acts later.
- **"Nothing shared but the budget and the device."** Parts of a scan also share the output front, the end, and values made before they split. A waker list is needed wherever one of these can say no.
- **"Idle at version v."** A version leaves compare-and-wait to the host, which is where an async host loses a wake (it stores its waker after the check). The waker goes into `step` instead.
- **"A thing is either in the core or out with one worker."** True of what changes. Plan nodes, the query, made values and arrived bytes are immutable and shared by `Arc`. Lent bytes and the host's dynamic bounds are read outside any owner, which is sound because they never change or only tighten.
- **"What is wanted is what waiting work names."** True of what may be issued, false of what is kept and owed. A job that is ready or with a worker still owns its wants: their bytes and charges stay, and a needed failure still ends it (41, 250). Only issue looks at filed jobs alone (52, 53).
- **"A failure is a value where the data would be."** Not enough for a needed read: a batch that picks another filter never looks at that place (42). The owner ends the job itself.
- **"Work is a pure function, so its answer can be taken."** The answer may be old: made under earlier advice, or for a job that failed or ended meanwhile. `report` is the one place that checks an answer against the entry, its generation and the owner's advice number.
- **"A type that can't be made without a charge."** That gives no bytes without a charge, but not the reverse: without an atomic, dropping a charge cannot return it. There is one charge per backing allocation, held by its flight and given back in the transition that sees the last holder go. A `Charge` asserts in its drop that it was given back, one sum checks the rest, and a scan's whole balance goes back when it ends.
- **"Never private pages."** Shared cells named once per leaf are the same traffic (a dictionary per 1K-row chunk). A cell whose declaring node lies inside one batch is private too.
- **One item per crossing** is out, as the brief says. A packet is sized by work, never by a count of items, files or pages.

## 1. Types

```rust
// scandal-next-core. No lock, atomic, clock, callback or call into a format. `Owner: Send + !Sync`.
pub struct Owner {
    part: u32,
    jobs: Slab<Entry>,                     // every job of the part, wherever it is. Ids carry a generation
    order: BTreeMap<u64, JobId>,           // live positions: head, output order, limit
    runs: Slab<Run>,                       // bytes that still have to travel, one want each
    flights: Slab<Flight>,                 // issued reads and landed backings: runs, gaps, slot, the one charge, holders
    made: FxHashMap<usize, JobId>,         // shared recipes by allocation
    // Indexes of the above, dense and small. `audit` recomputes them.
    interest: BinaryHeap<(Rank, JobId)>,   // explorers that may start
    dispatch: BTreeSet<(Urgency, RunId)>,  // queued runs whose job is filed
    places: BTreeSet<(u32, u64, RunId)>,   // the same by place, to join neighbours when issuing
    work: BinaryHeap<(u64, JobId)>,        // ready jobs, each with its expected nanoseconds
    idle: Vec<Idle>, purse: Charge, kept: VecDeque<JobId>, ledger: Ledger, window: Window, advice: u64,
}
enum Entry {
    Filed(Job, Vec<Want>, Have),           // waits. `Have` fills as its wants settle
    Ready(Job, Have),
    Out(Stub),                             // with a worker: position, charge, the runs it left behind
    Made(VortexResult<Value>, Charge),     // a shared value
    Finished(VortexResult<ArrayRef>, Charge), // rows or a failure held for their turn
}
struct Run { span: Span, want: (JobId, u32), state: RunState }   // Queued | Flying(FlightId) | Here(VortexResult<Held>)
pub struct Held { bytes: ByteBuffer, backing: FlightId }          // neither Clone nor constructible outside the crate

pub struct Bank { memory: (usize, usize), slots: (usize, usize), link: Estimator, fronts: Slab<Front>, waiting: Vec<(Waker, Ask)> }
struct Front { head: u32, delivered: u64, remaining: u64, end: Option<VortexResult<()>> }
/// The bank as one scan reaches it. Every method decides and takes, there is no getter, and an ended scan is refused all.
pub trait Teller {
    fn draw(&self, bytes: usize, head: bool, or_wait: &Waker) -> Option<Charge>;
    fn give(&self, charge: Charge);                               // a `Charge` asserts in its drop that it was given
    fn slot(&self, or_wait: &Waker) -> bool;                      // freed by `landed`, with the link sample
    fn landed(&self, sample: Sample);
    fn deliver(&self, part: u32, rows: u64, or_wait: &Waker) -> Option<Delivered>;   // the sequence
    fn end(&self, end: VortexResult<()>) -> VortexResult<()>;     // the first one stands
}

impl Owner {                               // events in. All `&mut self`, all return owned values
    pub fn step(&mut self, bank: &dyn Teller, caller: &mut Caller, fx: &mut Effects) -> Next;
    pub fn report(&mut self, bank: &dyn Teller, outing: Outing, reports: Vec<Report>, caller: &mut Caller, fx: &mut Effects) -> Next;
    pub fn arrive(&mut self, bank: &dyn Teller, done: Vec<Arrived>, fx: &mut Effects);
    pub fn end(&mut self, end: VortexResult<()>, fx: &mut Effects);            // cancel, drop, panic, a sibling's end
    pub fn audit(&self);                   // every index, sum and idle entry again from jobs, wants and runs
}
pub struct Caller { reads: usize, now: u64, advice: u64, debt: bool, waker: Waker, done: Vec<Arrived> }
pub enum Next { Packet(Outing, Vec<(Job, Have)>), Reads(Vec<Issue>), Output(Vec<Batch>), Idle, NeedMemory(usize), Done(VortexResult<()>) }
pub struct Effects { wake: Vec<Waker>, trash: Trash, poke: Option<ScanId> }    // for the shell, after it unlocks

// scandal-next: plan, conditions, exploring, batches. It cannot name an owner or the bank.
pub enum Job { Explore(Explore), Batch(Batch), Make(Recipe) }    // Recipe: a cell, a leaf or a child that a cut goes through
pub enum Report {
    Lacks(Job, NonEmpty<Want>, Vec<New>),  // file it. New: batches cut on the way, remainders, recipes that two of them name
    Explored(Vec<New>), Rows(Option<ArrayRef>), Made(Value, usize), Failed(Vec<New>, VortexError),
}                                          // each with `Seen`: ledger samples, the backings still held, what was allocated
pub struct Want { key: Key, kind: Kind }
pub enum Key { Bytes(Span), Value(Recipe), Room(usize) }
pub enum Kind { Must, News, Spec }         // cannot finish without it; look again when it settles; read it if the link is free
pub struct Have(Vec<Option<VortexResult<Input>>>);                // one place per want
pub fn run(job: Job, have: Have, env: &mut Env<'_>) -> Report;
pub struct Env<'o> { query: &'o Query, advice: &'o Advice, estimates: &'o Estimates, grant: usize,
                     lend: &'o dyn Fn(Span) -> Option<Lent<'o>>, ctx: &'o mut ExecutionCtx, now: &'o dyn Fn() -> u64 }

// scandal-next-host: the shell and the handles.
pub struct Bank(Arc<Mutex<core::Bank>>);
impl Bank { pub fn new(memory: usize, slots: NonZeroUsize, link: LinkEstimate) -> Self; pub fn set_memory(&self, bytes: usize); }
impl Scan {                                // holds Vec<Arc<Mutex<core::Owner>>>, one at first, and its bank
    pub fn open(bank: &Bank, plan: Arc<Plan>, query: Query, config: Config) -> VortexResult<Scan>;
    pub fn complete(&self, done: Vec<Done>);                      // from threads that are not workers. Also load, value, worker, cancel, stats
}
impl Worker {
    pub fn step(&mut self, now: impl Fn() -> u64, done: &mut Vec<Done>, max_reads: usize, waker: &Waker) -> VortexResult<Progress>;
    pub fn step_head(&mut self, now: impl Fn() -> u64, done: &mut Vec<Done>, max_reads: usize, waker: &Waker) -> VortexResult<Progress>;
}
pub struct Done(pub Read, pub u64, pub VortexResult<ByteBuffer>);  // a `Read` knows its owner. Dropped, it is a failed `Done`
pub enum Progress { Output(Batch), Reads(Vec<Read>), Continue, Idle, NeedMemory(usize), Done }   // a `Batch` has its sequence, and its charge until dropped
```

**Who owns what.** An owner: all that changes and that two workers can see of its part. The bank: what owners compete for. A worker: the packet in hand, its `ExecutionCtx`, its own compiled snapshot of the advice, a snapshot of the ledger's estimates, finished batches not yet handed to the host, and lent bytes for the length of one job. The host: reads in flight, its clock, its wakers, its dynamic bounds.

**One `step`.** One lock section hands in the caller's finished reads and takes a packet. The worker runs every job of it, a second section returns the reports, and the call returns the first output. Later calls return the others without a lock. So a worker never holds work it has not started, and a host that stops calling withholds only rows that it has already been given.

**New concepts:** owner, bank, job with its wants, packet. `Charge` is D48's. Gone: slot and phase, waiter and event, sweep, drive, `Until`, wave, request, holds, tally, class, the informed and starved sets, epochs, `notify`.

## 2. Transitions

```text
settled(want) = its run is here, its recipe is made, or its room fits
ready(job)    = a News want settled since it was filed, or it has Must wants and all of them are settled
live(want)    = its job is filed.  held(want) = its job is ready or out: kept, paid for, owed its failures, never issued
live(run)     = its want is live, or its job is a Make that some live want names
urgency(run)  = (it blocks its job, position), speculative last. A Make takes both from its most urgent want
```

A want blocks its job if it is `Must`, or `News` of a job with no `Must` want. So evidence that the head waits for goes before needed bytes of later positions.

- **Choosing (`step`, and the end of `report`).** A pure `choose(&Owner, &Caller)`, in this order: output that is due; the first job that waits for room, if it fits now; live runs if the caller can read, by urgency, the speculative ones only while the device is short of the window's target; a packet from `work`, nearest the output first; an explorer from `interest` while runway is short and the purse allows. Else `NeedMemory` or `Idle`. Every frontier has a length and a byte sum as plain numbers, so the choice is a comparison of queues.
- **Packets.** Jobs are popped until their expected nanoseconds (rows times the ledger's cost) reach the target: 60 µs per worker, between 250 µs and 2 ms, and one job under a limit. If `work` holds less than a target for each worker, it is divided evenly. An explorer of unopened files takes as many as make one packet of work and files all their footers in one report.
- **Descent with inputs found on the way.** The worker asks `lend` first, with no crossing. What is still missing comes back as `Lacks` with the batches cut so far. A shared value that is made already is put into `Have` and the job is handed back in the same section: one crossing per wave of discoveries, none for resident bytes. An explorer keeps the values of what it has named, so it asks once. If the caller can read, the same section returns its own new runs as `Reads`, and its next `step` brings the bytes and takes the job: two crossings for a wave.
- **Private runs.** A batch names its bytes per column as spans, sorted and joined by the worker. Filing makes one `Run` per span with one want. An arrival writes into the filed job's `Have` and may ready it. Runs are joined with neighbours only when issued, so there is nothing to withdraw in part. A job that files again keeps a run by naming the same span or one inside it. Queued runs it no longer names go, and flying ones land as waste.
- **Shared cells and leaves crossing a cut.** A value is shared when two jobs can name it: the explorer keeps rows below the declaring node, or a cut goes through a leaf or an unbuilt child. It is then a `Make` job, filed in the same report as the two jobs that want it, so both exist before either is published. Its own wants are its inputs. One worker makes it, and `More` files it again with more wants while its wanters stay where they are. A `Make` goes into the packet in front of the jobs that wait only for it, and is reported at once if a job outside the packet wants it.
- **Evidence arriving while reads are queued or out.** Evidence is a `News` want of an explorer, or of a batch cut before the evidence came. When it settles the job is ready, its wants are held, and so its queued reads cannot be issued. It applies all it has and files again with the whole list of what it still wants. The rest leaves the queue in that transition, and nothing waits for a want that is no longer named. Flying reads land as waste and stay charged until they do. This costs no stall worth the name: a run is still queued only because a slot, memory or spare capacity was missing.
- **Dynamic advice.** A worker reads the version of the host's bounds before it locks, compiles its own snapshot if it moved, and passes the number. The owner keeps the largest it has seen. A run is issued only if its job holds no recheck or was judged at that number. Otherwise the job goes into the caller's packet first, is judged again outside the lock, and the section that files it issues what is left. So a report made under an older number publishes nothing that can be issued, and a change costs a recheck for the jobs whose reads are next, not for every filed job. Evaluating cannot cause a read: the function takes `&Batch` and returns rows.
- **Ordered and limited output.** `Rows` becomes `Finished` at its position and is handed out when it is the smallest live position, by `Teller::deliver`, which gives the sequence and takes the rows off the limit in one call. Once certain rows ahead cover the limit, later jobs go to the trash, and their wants with them. A scan with a limit has one part.
- **Failure of needed and optional reads.** A run or recipe settles with an error. Every job with a `Must` want on it, filed, ready or out, becomes `Finished(Err)` in that transition, and a later report of it is trash. The scan ends in its turn, at once without a limit. So the first needed failure is recorded before anything else is chosen or issued, and no worker has to look for it. `News` and `Spec` wants get the error in `Have`. A `Must` want filed later on something that failed while no job needed it reads the failed inputs again, those of `More` included, and keeps what is here or flying. A failed flight that had joined runs of different kinds is issued once more for its `Must` runs alone. An explorer that fails reports the batches it cut before, and the error takes the position after them.
- **Refusal of memory.** A flight is issued only if the purse or `Teller::draw` pays for its span, gaps included. Refusal stops dispatch at that run, so later positions do not pass earlier ones, and runs of jobs that already hold bytes go first. A job that would outgrow its grant comes back wanting `Room`. If the caller then has nothing to do it gets `NeedMemory`, and its waker is at the bank. The host waits, spills, or calls `step_head`, which lets the head of the first part and what it wants run on debt for that call. A bank with one scan may be made soft, which does this by itself.
- **End and drop.** `Teller::end` records the first end, inside the owner's section that learns of it, and `Owner::end` empties every table into the trash, gives the purse back and wakes all. From then the bank refuses the scan memory, slots and delivery, so a part that has not heard yet can issue nothing. The shell ends the other owners in turn. Later reports and arrivals find no stub and are dropped by their caller. Dropping the `Scan` early is a failure, dropping a `Read` a failed arrival, and a panic in a job ends the scan through a guard in the shell. A worker that is dropped hands its unreported jobs back.
- **Several scans on one budget and device.** They are owners at one bank. A refusal registers the caller's waker in the bank section that refused, and every `give`, `landed`, `deliver` that moves the head, and `end` drains that list. A scan holds at most its even share of slots while another waits for one.
- **Late column reads (D47).** A batch owns the unfinished walk of each column. After a filter it advances the walks for the surviving rows as ordinary work and comes back wanting their runs. If the leaves it finds exceed its target it reports itself and a remainder as `New`. A child that a cut goes through and that nobody has built is a `Make` named by both sides.
- **Idle.** `Idle` is returned in the section that found nothing, after the waker went into `idle` and, if the bank refused something, into `waiting`. A transition that leaves something to choose drains `idle`. A woken caller that finds nothing registers again.

## 3. What crosses the lock

Four columns. A batch is 32K rows of 1K-row pages (128 leaves, 0.25 ms of decoding) or one 120K-row page per column (4 leaves, 1 ms).

| Per batch | 1K pages | 120K pages |
|---|---|---|
| Leaves, all private | 128 | 4 |
| Jobs / runs / shared names | 1 / 4 / at most 4 | 1 / 4 / at most 8 |
| Updates of an index, one wave of reads | about 26 | about 26 |

| Sections per packet | |
|---|---|
| Bytes lent | 2 (take, report), 1 if it made no output |
| A wave read by the calling thread | 3 (the report returns the reads, the next `step` brings them and takes the job) |
| A wave completed by other threads | 3 and one for each `complete` call |
| At the bank | at most 4 of about 50 ns: draw, slots, landed, deliver |

Measured: a section is held 0.2 µs alone and 1.7 µs at 32 workers as the state moves between cores (H99 6 to 13 µs), and a lock that is busy 18% already costs 24% of throughput. So the bound is 10 to 15%, and the share is `workers × (sections × 1.7 µs / packet + 2 × h / batch)`, with `h` the time per job once the lines are here.

| Needed | 16 workers | 64 workers |
|---|---|---|
| Packet | 1 ms | 2 ms |
| Share, 1K pages lent, `h` = 0.1 µs | 7% | 16% |
| Share, 120K pages lent | 6% | 12% |
| `h` at most, for 15% | 0.9 µs | 0.15 µs |

- **Measured already:** packets of four with resident reads answered keep 96 to 99% at 16 workers, 92% with shared dictionaries, 91% with inputs found on the way. At 32 they keep 81 to 96%, and parts 85 to 95%.
- **To measure before step 4:** `h` at most 0.15 µs. Packets of 1 and 2 ms at 32 workers keep 90% with dictionaries and with inputs found on the way. Two sections per packet lose under 3% against returning and taking in one. A `complete` from another thread waits under 10 µs at the 99th percentile.
- **Not carried by one owner:** more than about 32 workers on 1K pages. A host that answers reads from memory when it could lend (five times the sections). Tiny files: every file is two runs through the owner, about 0.5 µs against 5 µs of work, so an owner feeds about ten workers and parts multiply that. The 5% target is out of reach there with any single owner.
- **With a real device** the rate is the device's: at 3 GB/s a scan makes 3,000 batches a second and the lock is busy under 1%.
- **Never under an owner's lock:** format code (children, parse, open, decode, `lend`), evaluating a condition or evidence, row set operations, dropping a buffer, array, plan or job (they go to `Effects::trash`), wakers and clocks, allocation or loops in proportion to leaves, rows or all jobs, hashing a span. A transition touches the jobs and runs of its packet and nothing else.

**An owner per part.** Not built at first. It must stay possible, and these rules keep it so from the first step:

- Ids of jobs, runs and flights are local to an owner, and no owner refers to another.
- Memory and slots are reached only through `Teller`. Several scans at one bank need that on the first day anyway.
- Order, sequence, the limit and the end are reached only through `Teller::deliver` and `Teller::end`. A part hands out rows only while it is the head part and keeps finished rows until then, charged, so later parts stop for memory as later positions do. Only the head part may run on debt.
- A part boundary is a child boundary of an opened `Concat` above the struct level, so no leaf crosses it. Values made above it go to both sides by `Arc`. What is not made yet is made by each side that needs it, at most twice per boundary. Ledger and window are copied at the split.
- Splitting is one transition: a remainder explorer leaves its owner as a new one. A worker has a home part and visits others when its own is idle.

## 4. Past defects

Families and numbers are those of [reviews/defects.md](reviews/defects.md). The core answers A to D, K, L, J and the rows of E that ask who pays. "Impossible" names the type that leaves no place to write the defect, "one check" the one function.

| Family | Impossible, and by what | One check, and where | Still possible |
|---|---|---|---|
| A. Readiness, 1–13 | 1, 3, 5, 9–12: there is no phase, waiter, event count, announcement or chosen sleeper. The transition that settles a want computes who is ready | 2, 4: `file` settles every want against what is here before it counts, and the stuck test reads one owner. 6–8: `audit` finds no idle caller for whom `choose` has something | 13: a drained idle list is a crowd of empty steps. A host waker that leaves no permit |
| B. Host and end, 14–31 | 14: `Delivered` carries the sequence. 15, 16: a `Read` holds its owner, is not `Clone`, and its drop is a failed arrival. 20: what is out is the `Out` entries, not a count. 21: the core may not call a waker. 28: `end` empties every table | 18, 19, 22–25, 29–31: one function of the shell enters a section and one runs `Effects` after it: wakes one by one, none after the end, trash last. 26, 27: `Teller::end`, and the bank's refusal of an ended scan | 17: a file replaced under the host. A waker that takes a lock its caller holds (29 before the end) |
| C. Failure, 32–48 | 33, 35, 41, 42, 44: the want is on the value, and `settle` ends the job wherever it is. 40: wants of `More` are in the same list. 46, 47: advice takes `&Batch` and returns rows | 32, 43: one branch of `finish` for limits. 34, 36–39: `Owner::want`, which asks whether a failure was needed when it happened. 45: `Failed` carries the cut batches. 48: `arrive` | 48 with a transport that fails twice. Reading again what failed unneeded is a rule, and the rule can be wrong |
| D. Demand, 49–71 | 49, 50, 59–63, 65, 67: urgency and extent are not stored. A report replaces the whole list of wants, and runs come and go with it. 52, 53, 55–57: reads exist only by a report that moves the job in with them, and held wants are not issued | 51: one comparison of numbers in `choose`. 54, 58: `issue` joins only runs it may issue. 64: a recipe stays in `made` while an input of it flies. 66: the worker asks `lend` for every want. 69, 70: `urgency`, rebuilt by `audit` | 68: what is kept unparsed is a policy (`kept`), and a wrong one costs a counted read. 71 and any long transition. An overlapping span named instead of the same one reads twice |
| K, 237–251. L, 252–262 | 237, 238, 240, 252–255, 257, 259–261: there is no second lock, list, inbox or count to disagree with the first | 239, 250: `file`. 241–244: `Have` gives `VortexResult<&T>`, and `file` joins two wants of one job on one key. 247, 256, 258: the generation in an id. 245, 248, 249: `audit`. 251: a `Make` takes the position of its most urgent want | 262: a host that tightens faster than a recheck takes delays those reads |
| J, 231–236 | 232: samples come in the report | 231, 233–235: the counts of section 3, asserted by the scaling test | 236: a job filed by one thread is freed by another |
| E, who pays: 82, 89–91, 93–95, 98, 100, 101, 108 | 89–91, 94, 95, 98: a flight has one `Charge` for its extent, gaps included, and its slot until it lands. 100, 101: `draw` decides and takes | 82: `issue`. 93: filed explorers count against twice the workers, in `choose`. Leaks: the drop of `Charge`, and the sum in `audit` | 108 below the least working set: the core says `NeedMemory` and the host chooses. Opening is weighed afterwards, so a leaf per worker overdraws |

**What the core expects of the types for E to G.** It moves them and never looks inside.

- **Memory (E).** A buffer type that names its backing, so that a slice, an opened value, a parked array and an exported `Batch` hold the backing by type, and the owner counts holders instead of reading `Arc` counts (78–81, 84, 86). A job that lists what it holds, so `report` sums without trusting a number. A rule that compacts a parked slice of a large backing (81, 83, 105), and a bound by count for entries that weigh nothing (97).
- **Rows (F).** `Candidates::split_at` whose two halves are disjoint and together the input. A `New` carries its candidates and extent, and `report` checks only that extents lie inside the reporting job and in order (114, 257). `More` returns the whole typed request, so `Lacks` can replace the list (40, 50, 242). A span names an object revision (17).
- **Evidence (G).** One operation that applies all that a job has, to closure, and returns everything it still wants (150–153). Advice that accepts only opened values (46, 47). Bounds that only tighten and carry a version, which is the number the owner compares (51–53, 246).

**The five hardest tests.**

1. **Needed failure after apparent success (41).** The batch's want is on the value K, so K's bytes settle nothing for it. The opener is a `Make` job. Its further input fails in `arrive`, K settles as failed and needed, and the batch is `Finished(Err)` in that section, before `choose` runs again. Filter costs do not matter, because no worker is asked. It holds with the batch filed, ready or out.
2. **Publication during tightening (52).** A paused worker has published nothing: its reads exist only in the report that files its job. That report carries the older number, so its runs are not issued and the job is judged again first. Ready: wants held. Parked or waiting for room: the same comparison before issue. What remains is a read issued just before the host tightened.
3. **A shared allocation with disappearing demand (81).** One flight, one charge, extent with gaps. A cancelled sibling leaves the holders, a failed one is an error in its place, and the charge goes back with the last holder. The recipe stays in `made` while it is held or an input flies, so it is read once per attempt. A tiny slice is paid for in full, so the budget sees it and refuses. Compacting it is the memory types' rule, and until they give holders by type this test fails on a clone inside an array (79).
4. **A split through a deleted hole (114).** Not decided by the core. It contributes the check of extents, the crossing leaf as a `Make` filed with both sides, and the test that runs transitions in every order.
5. **Proof closure across columns (152).** Each arrival readies the explorer once, with all it has. It files a whole new list, so the read that never comes is no longer named and nothing waits for it. Whether the stronger proof is found is the evidence types' operation, and the core cannot make that wrong or right.

## 5. What holds later contributors to it

- **Crates.** `scandal-next` (plan and work) cannot name `scandal-next-core`, so no job can hold a handle, look, register or wait. The core cannot name the shell. Only `scandal-next-host` may use `Mutex`.
- **Lints, denied in CI** for work and core: `Mutex`, `RwLock`, `Condvar`, atomics, `OnceLock`, channels, threads, `Instant`, `SystemTime`, `Waker::wake`, unsafe code.
- **`Owner` and `Bank` are `!Sync`**, with private fields, `&mut self` transitions and owned return values. They compile behind a `Mutex` and nothing else, and no reference into them outlives a section.
- **`Teller` has no getter**, so nothing can be read from the bank and acted on later.
- **`Outing`** is not `Clone` and `report` consumes it. Its drop ends the scan, so a packet cannot vanish or be reported twice.
- **`Charge` and `Held`** are made only in `core::bank`, and a `Charge` that is dropped without being given back fails a debug build where it happens. **`Lent<'o>`** borrows from the job's run, so it cannot be stored in a `Job`. **`Have`** gives inputs only as `VortexResult<&T>`. Ids carry a generation, so an answer for an entry that is gone finds nothing.
- **`Report::Lacks`** is the only way to ask for a read, and it moves the job in with the whole list of its wants. There is no call that adds one want, raises one, or registers a read before the job is filed.
- **`audit`** runs after every transition in debug builds, in the simulator and in a test that runs transitions in every order of a small scan. The shell has one Loom model.

## 6. Size, order, refutation

| | Lines | Goes | Stays as pure functions |
|---|---|---|---|
| `resolve.rs` | 1,079 | about 1,000 | `leaf_bytes`, reuse of a retained suffix, unread bytes of a plan |
| `reads.rs` | 485 | about 400 | `join` and `group`, which belong in the kernel |
| `scan.rs` | 1,157 | about 650 | Host types, the arithmetic of `admits`, the prefix rule of `trim` |
| `handle.rs`, `sync.rs`, `counters.rs` | 188 | all | |
| `batch.rs`, `explore.rs`, `evidence.rs` | 1,724 | about 210: `drive`, waiters, slots, holds, the memo lock | Walk, cut, divide, look, apply, evaluate, decode |
| `ledger.rs`, `condition.rs` | | about 30: two mutexes | `observe`, `Estimates`, proofs |
| `tests/models.rs`, `tests/slots.rs` | 1,045 | about 800 | Their cases, as transition tests |

Out: about 2,450 lines and 800 of tests. In: owner 600, bank and teller 150, choose and packets 130, audit 130, shell 250, jobs, reports and wants 150, running a packet 150, about 1,550 and 400 of tests. Net about 900 fewer, and D48's inboxes, waiter states and published epochs are not written. The estimates are good to a third. `known.rs`, `fields.rs`, `plan.rs`, `policy.rs`, the simulator and the host-level tests stay.

| Step | Change | Tests |
|---|---|---|
| 1 | `Env`: work reads the query, advice and estimates through it. The ledger is `observe` and a snapshot. Each job has its own recheck memo | All, unchanged |
| 2 | Core crate: tasks, order, frontiers, finish, deliver, trim and end as transitions of `Owner`. Bank with memory, front and end. Shell, `Effects`, `Outing`, packets of ready tasks | All. Findings of the end and of limits |
| 3 | Runs, flights and the estimator into owner and bank. Issue and arrival are transitions. `done` in `step`. The registry lock goes | All. The scaling test counts sections |
| 4 | Wants and `Have` for private leaves, `lend` in the worker. Waiters, events and the woken list go | Catalogue 1 to 13 and 237 to 251, as transition tests |
| 5 | Shared values as `Make` jobs, `settle`, failure and retry. Slots, sweeps, holds and the cell table go. `audit` | Catalogue 32 to 71. Hardest tests 1, 2 and 5 |
| 6 | `Charge` at issue, `Room`, `NeedMemory`, `step_head`, several scans at a bank. Tallies and reservations go | Catalogue 82 to 101 and 108. Hardest test 3 |
| 7 | Waker in `step`. `notify` goes | `tests/host.rs`, `tests/ending.rs` |
| 8 | Crate split and lints. Loom models of slots go, the shell's comes | All |
| 9 | Walks in batches (D47). Then parts, if step 3's counts ask for them | `a_chunk_that_describes_itself`, the refutation study of `codex-late.md` |

**What would prove it wrong.**

- The numbers of section 3 to measure: `h` above 0.3 µs, or packets of 1 to 2 ms that keep less than 85% at 32 workers on the dictionary shape. Then parts move from possible to first.
- A feature that makes a worker ask an owner more than once per wave of reads, or a part that needs something of its sibling besides the bank and made values.
- A lost wait or an unheard failure after step 5 whose fix is anywhere but `file`, `settle` or the shell. Or one of the hardest tests 1 to 3 failing for a reason inside the core.
- An index that `audit` cannot rebuild from jobs, wants and runs: hidden state.
- The simulator's stalls or waste more than 5% worse on the NVMe profile, from held wants or from charging at issue. Or batches that all hold first-stage bytes and wait for room that only output frees, with the head unable to proceed.
- A `step` of 2 ms that a host cannot live with, or draining the idle list costing more than it saves at 32 workers.
- More than about 2,000 lines added.
