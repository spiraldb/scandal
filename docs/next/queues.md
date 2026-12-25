# Queues, adaptive workers and keyed work: an architect's answer

**Build it, with four changes to the direction.** The owner's requirements all hold. What I replace:

1. **No one table.** The table is the tree of scopes that the format names: a few slots under a small lock each, so
   a lookup writes one line that only that scope's batches share. Byte ranges are in a map that only readers write.
2. **An item parks only at a slot that others share, and only while it holds no claim.** Its own bytes travel as one
   job that its last read to land sends on; parking at each of 100 columns in turn is 100 wakes of 100 lookups.
3. **No local queues, no stealing.** A stage has one ring of packets (1 ms of work, moved whole). What a worker has
   in its hands is its locality, and it follows its own packet downstream when nobody else needs to.
4. **No urgency, promotion or withdrawal.** A stock is what one refill time consumes, which bounds unneeded work,
   so nothing is found in a queue and moved. Constants left: margin 1.5, band 2, horizon 8 packets, packet 1 ms.

## Concepts (12; the single owner had about 30)
Region (open rows; exists), Item (a region and the format's machine for it), Scope (rows that share made values),
Work (what a made value is), Claim (the duty to finish a slot), ReadJob (an item's bytes on their way), Air (spans
being read or still held), Packet, Stage (ring, two counters, refill time), Worker, EventCount (sleep), Bank (exists).

## Types
```rust
pub struct Key { kind: TypeId, ordinal: u64 }                    // unique among the slots of one scope
pub trait Work: Eq + Send + Sync + 'static {                     // everything a made value may depend on
    fn needs(&self, asks: &mut Asks);                            // spans of bytes, slots of this scope or outer ones
    fn make(&self, have: &Have) -> Result<Value, Error>;         // sees only `self` and `have`
}
pub struct Scope { rows: Range<u64>, outer: Option<Arc<Scope>>, slots: Mutex<Vec<Slot>> }
struct Slot { key: Key, work: Box<dyn AnyWork>, attempt: u32, state: State }
enum State { Absent, Making(Vec<Item>), Made(Value), Failed(Error), Inner(Arc<Scope>) }
pub enum Asked { Have(Value), Failed(Error, u32), Make(Claim), Wait }
#[must_use] pub struct Claim { scope: Arc<Scope>, key: Key, attempt: u32 }   // not Clone; Drop: Absent, parked go on
impl Scope {
    pub fn inner<K: 'static>(self: &Arc<Self>, ordinal: u64, rows: Range<u64>) -> Arc<Scope>;  // rows inside self.rows
    fn ask<W: Work>(self: &Arc<Self>, ordinal: u64, work: W, at: &Range<u64>) -> Result<Asked, Error>;
    fn park(self: &Arc<Self>, key: Key, item: Item) -> Option<Item>;   // back at once if it is no longer Making
    fn made(claim: Claim, result: Result<Value, Error>) -> Vec<Item>;  // the parked, for the ready stage
}
pub struct Item { region: Region, run: Box<dyn Run>, have: Have, claims: Vec<Claim>, judged: u64, cost_ns: u32 }
pub trait Run: Send { fn step(&mut self, region: &mut Region, cx: &mut Cx) -> Step; }
pub enum Step { Lacks, Split(Vec<Item>), Rows(Batch), Nothing }  // Lacks: `cx` holds the spans and the waits
pub struct ReadJob { item: Item, spans: Vec<Span>, got: Vec<OnceLock<Bytes>> }   // its reads hold it; the last sends it on
pub struct Stage<T> { ring: Ring<Packet<T>>, pushed_ns: PerWorker<u64>, popped_ns: PerWorker<u64>, refill: Ewma }
pub struct Scan {
    frontier: Stage<Region>, reads: Stage<ReadJob>, ready: Stage<Item>, landed: Ring<(Flight, Result<Bytes, Error>)>,
    air: Mutex<BTreeMap<(Object, u64), Held>>,  // disjoint spans by revision and start: Air(Flight) | Kept(Weak<Buf>)
    output: Mutex<Output>,           // finished ranges by first row, the watermark, scopes by their last row
    files: Vec<Arc<Scope>>, bank: Bank, sleep: EventCount, bounds: AtomicU64, end: OnceLock<Result<(), Error>>,
}
pub struct Worker { stage: StageId, taking: Packet<Any>, giving: [Packet<Any>; 3], meter: Meter }
pub struct Packet<T> { items: Vec<T>, work_ns: u64 }     pub enum Turn { Did, Idle(SleepKey), Done }
// Scan::turn(&self, &mut Worker, now_ns, &mut dyn Device) -> Turn never blocks; a host also calls landed() and next().
```

## The worker's loop
```text
turn(w, now):
  if end is set: drop what w holds; return Done
  if w.taking is empty or slack(out(w.stage)) >= 2:
      if w.giving[next(w.stage)] is not empty and slack(out(next)) < 1: follow it (stage = next, taking = it)
      else: flush w.giving to the rings; sleep.notify() if anybody sleeps
            w.stage = the stage with input whose slack(out) is least and below 2, ties to the output's side
            if none: key = sleep.prepare()
                     if a ring has a packet for a stage below 2, or landed is not empty: sleep.cancel(); retry
                     return Idle(key)
            w.taking = ring(w.stage).pop()
  match w.stage:
    Explore: region = w.taking.pop() or frontier.claim(one morsel)
             format.explore(region, bounds, one packet of work) -> items to w.giving[Ready], the rest back
    Read:    for (flight, bytes) in landed: give each of its jobs its bytes; a job whose last read this was goes on
             lock air once: sort the spans of w.taking by place; join each to the entries that cover it
             merge what no entry covers where spans touch or lie within the gap
             for each merged span: bank.draw(len), on debt if its rows hold the watermark, else keep it and stop
                 device.submit(span, Flight{jobs}); air.insert(span)
    Work:    item = w.taking.pop(); if item.judged < bounds: item.region.recheck(); item.judged = bounds
             match item.run.step(region, cx):      # cx.ask -> Have | Failed | Make(claim, its needs join cx) | Wait
               Lacks if cx has spans -> ReadJob{item, spans} to w.giving[Reads]   # its own and its claims' bytes
               Lacks                 -> drop item.claims; scope.park(first wait, item) or run it again
               Split(items) -> back into w.taking;  Rows(batch) | Nothing -> output.finish(item.region, batch)
             every cx.made(claim, value) gave its parked items to w.giving[Ready]
  w.meter.add(w.stage, work done, now); return Did
```
A steady `Work` step touches the item (three lines that another worker wrote), its bytes, the output once for each
batch and a ring once for each packet. It allocates the batch and nothing else; items, spans and packets are reused.

## The rule of choice
For each queue q of {reads, ready, output}, in ns of its consuming stage's work:
- stock S = pushed − popped, summed over the workers' own counters; for `ready`, plus the reads in the air.
- drain D = work that its consumers did for each ns of wall time over their last 8 packets, at least one worker's.
- refill R = time from deciding to supply q until the packet is in it, over 8 samples; for readers submit to landed,
  never less than the age of the oldest read in the air. `next()` measures the output's drain.
- **slack(q) = S / (1.5 · D · R + one packet).** A worker keeps its stage while slack(out) < 2 and it has input,
  then takes the stage with input and the least slack below 2, or sleeps if there is none. Counters are written on
  the worker's own line once for a packet, so a choice is at most a packet stale and a wrong one costs a packet.
- Start: no rates, so every target is one packet; targets grow as rates appear, like slow start. A step asks for
  all it can name at once, so the first output costs the depth of the dependencies, not their number: a Parquet
  footer with its tail, then page index and dictionary together, then data: 90 ms at 30 ms a round trip (60 with
  no filter; 120 asked one by one). Later chains overlap: the stock of `reads` is 1.5 · D · R of work, so explorers
  ask the evidence of what the next R will consume. End: the frontier has no input and its workers move on.
- Stalled device: R grows with the age of the oldest read; readers submit until the bank refuses; the rest sleep.
- Resident file: R is microseconds, the target one packet, and a worker follows its own packet through read and work.
- Selective filter: `explore` asks evidence before data; survivors take longer to find, R of `reads` rises, more explore.
- Tightening top k: `bounds` rises, each item judges itself when it next runs; the waste is at most the stocks.

## Does parking at one key remove the lost wake?
For items yes, on two conditions that the types carry. `park` is a critical section of the slot that parks only if
the slot is still `Making`, and the section that ends `Making` takes the parked with it. An item is a moved value: it
is in that list or not, and nothing counts it. First condition: every `Making` slot has a mover. A `Claim` is made
only by the ask that turns `Absent` into `Making`, cannot be cloned, and its `Drop` frees the slot and releases the
parked, so a dropped, failed or pruned maker strands nobody. Second: no cycle of waits. An item with claims never
parks: it reads and makes, or drops the claims it cannot finish and then parks. So the parked hold nothing.
Not covered, with the same rule each: a thread with nothing to do (one `EventCount`, notified by a pushed packet, a
landing, memory given back, output taken and the end; the one thing to model in Loom), a job that the bank refused
(it stays in its packet, so only a thread sleeps) and the host waiting for output. Two defects become lateness of
at most one read. An item asleep at Z learns that K failed when Z is made: one refill later (30 ms on an object
store, or when the device gives up on Z), and the scan ends as it would have. An explorer that either of two
proofs would free parks at the first that is `Making` and goes on at most one refill of it late; no row changes.

## Keys, scopes and grain
```rust
// Parquet: a scope for the row group and for the chunk. Pages belong to the item that decodes them.
let group = file.inner::<RowGroup>(g, meta.rows(g));
let chunk = group.inner::<Chunk>(c, meta.rows(g));
let dict  = cx.ask(&chunk, 0, Dictionary { page: span(meta.dictionary(g, c)), physical, codec })?;
let index = cx.ask(&chunk, 0, PageIndex { offsets: span(oi), columns: span(ci) })?;   // both inputs are in the work
cx.read(span(pages.first().start..pages.last().end));                                 // own bytes: no slot
// Vortex: the zone table belongs to the zoned layout, not to its first segment.
let zoned = outer.inner::<Zoned>(layout.ordinal, layout.rows.clone());
let zones = cx.ask(&zoned, 0, ZoneTable { segments: layout.stats(), zone_len, rows: layout.rows.clone() })?;
// Lance: a page that many batches cut is a scope, and its mini-block chunks are its slots.
let page  = column.inner::<Page>(p, page_rows);
let block = cx.ask(&page, chunk_no, MiniBlock { span: page.chunk(chunk_no), encoding })?;
```
- **A wrong key.** A key's kind is the type of its work, so kinds never meet. `ask` carries the work, and every hit
  compares it with the slot's (tens of ns): two works under one key end the scan with both printed. `make` sees
  only the work and its declared inputs, so equal works make equal values (`reviews/codex-keys.md` 1 to 4).
- **Caught by the harness.** The audit of `rounds/audit.md` runs each reader three ways and compares rows: with
  slots, with every ask making afresh, with values dropped at random. Only this shows a `make` that reads past its work.
- **A scope that ends too early** costs time, never rows: an ask after the end makes again. A format cannot end a
  scope, and `ask` refuses an item whose region lies outside the scope's rows, which catches one declared too small.
- **Scope and `Region`.** Both are ranges of rows. `output.finish` consumes a `Region`, the only way rows close;
  the watermark is the lowest open row, and since split conserves rows it cannot pass one. The output drops the
  scopes whose last row it has passed: no counts, no holders. Under pressure the oldest `Made` values go first.
- **Grain.** A slot is for work that a second item can ask for: footers, indexes, zone tables, dictionaries. A
  1K-row page decodes in 1.5 µs and has one asker; a lookup costs 0.1 µs when another worker touched the scope
  last, and a slot an allocation. Unless one page in fifteen were shared, redoing is cheaper, so a million pages
  make no entries. A page run or a filtered decode gets a key when a second asker is expected: batches that cut one
  page, a column in both filter and output, a second scan to which the host gives the file's scope. The format
  decides, by asking a scope where it would call `cx.read`. Its metadata holds the facts (a page longer than a
  batch) and a wrong choice costs a slot or a second decode, so no measured rule. **A slot goes away** with its
  scope, earlier under pressure, or when its next attempt is asked.
- **Bytes.** A read is keyed by object revision and range in `air`: disjoint spans that are in the air or whose
  bytes somebody still holds. A reader joins a job to the entries that cover its span and reads only the rest (a
  span in pieces is copied together once). An entry holds its bytes weakly, so it dies with the items and values
  that use them, at the scope's end or the watermark; a reader removes the dead it meets, and all of them when the
  map has doubled. Only the read stage locks `air`, once for a packet: a search, an insert and a removal for each
  merged read, 0.3 µs (estimate). A read's unit is one span for each column of an item (16 pages); across scans, a
  cache under `Device` with the same key.

## Contention
Shared lines written for each batch in steady state, with a separate reader. "All": every worker writes it (ring
ends, cursor, output lock). "Two": handed from one worker to the next (item, spans). "Scope": one scope's batches.
```text
shape  private µs |  all  two  scope | µs for a batch | % of private | single owner at 32, measured
Large     133     |  2.0   11    0   |      1.2       |     0.9      | 10 to 18 µs held
Small     185     |  2.0   33    0   |      2.7       |     1.5      | 10 to 17
Dict      133     |  2.0   11   12   |      2.1       |     1.6      | 18 to 33
More      135     |  3.2   25    0   |      2.4       |     1.8      | not measured
Files     5.5     | 0.03    0    0   |      0.01      |     0.2      | resident: a worker keeps its 64 files
Files     5.5     |  0.1    5    0   |      0.4       |     6.5      | with a reader, and the bytes cost 18 lines more
```
Prices are estimates, not measured: 200 ns for an "all" line, 70 for "two", 80 for "scope". The floor measures them.
At 64 workers only the "all" lines are written more often: 130,000 times a second on Large, 3% of one line's time.

## Ordered output, limits, memory, failure, the end
- **Order.** `finish` puts a range into a map by first row under the output's lock; `next` hands out the entry that
  starts at the watermark. Unordered scans hand out at once and keep only the ranges, for the watermark.
- **Limit and end.** The scan ends when the limit is delivered; what is in flight is at most the stocks. `end` is
  set once, the `EventCount` wakes all, and dropping the scan drops rings, scopes and the parked.
- **Memory.** The bank is drawn at submit and when an item is taken; the charge lives in the allocation. What the
  rows at the watermark need is drawn on debt, also through a claim that they wait for.
- **Failure.** A failed slot keeps its error and attempt; asking for the next attempt retries, read alone. The first
  failure an item cannot do without ends the scan; under an ordered limit it waits at its rows for its turn.

## The defect families
- **A.** 1 to 5: nothing is published outside the slot's section and no event is counted. 6 to 11: one
  `EventCount`. 12 can still be written by a host whose woken thread does not run; 13 remains as one empty wake.
- **C.** 36 to 40, 46, 47: no urgency or optional state is stored, and advice has no `ask`. 33, 41, 43, 44: late,
  not lost. 37: a failed attempt is replaced. 48: a retry is read alone. 42 and 45 are format logic and remain.
- **D.** 49, 50, 69, 70: no urgency. 51 to 53: no shared check of bounds. 59 to 62: nothing is registered that
  could stay behind. 64 to 68: the second asker finds `Making` or `Made`. 54, 55: time, bounded by the stocks.
- **K.** 239 to 243, 248 to 250: no watchers, counts or inboxes. 244 to 247: no urgency or epoch of eligibility.
  251 is the one to watch: only "a claim holder never parks" and debt through claims exclude it.
- **L.** 252, 253: one lock at a time, and a slot's section calls nothing. 254 to 257: the waiter is the item.
  258: attempts. 259: one charge for one allocation. 260: holding is `Arc`. 261, 262: each item judges itself.

## What stays, and who sees what
Of `scandal-next-core`: the bank's memory, debt and charges; the scripts, every-order driver and random scans, run
against `Scan::turn`; and the owner as oracle, which must agree on rows and failures. Its indexes, wake rule and
slots go. A format author writes `explore`, `Run::step` and `Work`s and names scopes: no lock, wake, count or
urgency. A host makes the scan with a bank and a device, calls `turn`, parks on `Idle`, feeds `landed`, pulls `next`.

## The experiment that could refute it, and the order
In `examples/lock`: rings of packets, scopes with slots, read jobs and the output map behind the same shapes, raw
control and `quiet.sh` sessions, roles fixed by hand (1 explorer, 2 readers, the rest work); 400 lines, no policy.
**Refuted if at 32 workers with a device thread it keeps under 95% on Large, Small, Dict or More, or under 90% on
resident Files.** Then: (1) that floor; (2) the rule of choice in the same harness, within 2% of the best fixed
roles on each shape, with a stalled device and a filter that passes 1%; (3) `Scope`, `Claim`, `Item`, `ReadJob` and
`turn` as the sans-IO core under the scripts and the oracle; (4) output, watermark, bank; (5) Parquet; (6) hosts.
