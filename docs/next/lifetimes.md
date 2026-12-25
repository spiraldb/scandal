# Lifetimes of demand, attempts, outcomes and charges (D48)

Who wants a read is not a reference count, what is reserved is not a flag on a page, and a failure is not a bit for whoever listens. The run registry, private leaves and the sweep stay.

Findings: H1 to H10 (`reviews/codex-hostapi.md`), P1 to P8 (`codex-hostapi2.md`), E1 to E8 (`codex-evidence.md`), R1 to R8 (`codex-runs.md`), T4 and T7 (`codex-handles.md`), L1 to L13 (`codex-lifetimes.md`). Lines are in `crates/scandal-next/src` at `1e66cc2f`. **F** is `/mnt/nvme/sn/evifix`.

## 1. The model

A **slot** is the identity of a shared value (a cell, or a leaf that two batches share) for the whole scan. A **run** is contiguous bytes on their way. Each owns its inputs and its charge. Three things hang on them, none inferred from another:

- **Demand** is a list of asks in the slot or run: an urgency and the inbox of the asking task. A `Request` is the only handle that adds one, and its drop removes it. Flights, declarations and the eviction queue pin an `Arc` and have no ask.
- **A wake** is a hint. A derivation that parks leaves one fresh waiter with every unsettled thing it looked at. Every change of that thing wakes all waiters left there. Nothing is counted.
- **A failure** is recorded in the slot and, under the same lock, in the inbox of every ask required at that moment. The scan reads inboxes in one place before it dispatches anything. The next required look by a task that was not told clears the failure and tries again in place, keeping inputs that are here or flying.

A task stores no urgency and no progress of a wait. Each time it runs it derives its requests from its stage and its knowledge.

A private leaf is the same `Recipe` with one asker, its column, so its list, lock and allocation are left out. Cutting it moves the recipe into a slot.

```rust
/// Bytes that count against the scan (D44). Not Clone. Dropping returns them.
#[must_use]
pub struct Charge { account: Arc<Account>, bytes: usize }
impl Charge {
    pub fn new(account: &Arc<Account>, bytes: usize) -> Self;             // never refused: the first live task
    pub fn try_new(account: &Arc<Account>, bytes: usize) -> Option<Self>; // one compare-and-swap against the limit
    pub fn split(&mut self, bytes: usize) -> Option<Self>;                // out of a grant, no atomic
    pub fn merge(&mut self, other: Self);
    pub fn set(&mut self, bytes: usize);
}

/// One per task for its life. It has no position.
pub struct Inbox {
    failed: OnceLock<VortexError>,
    /// The advice epoch its asks were derived at. Zero from a wake or a start until it parks.
    published: AtomicU64,
}

/// One per derivation that parks. Fresh -> Parked -> Woken, or Fresh -> Woken.
pub struct Waiter { pub at: u64, state: AtomicU8, reads: Weak<Reads> }
impl Waiter {
    pub fn park(&self) -> bool;       // Fresh -> Parked. False if it is woken already
    pub fn wake(self: &Arc<Self>);    // -> Woken. Pushed on `Reads::woken` only if it was Parked
}

struct Ask { urgency: Urgency, inbox: Arc<Inbox> }

pub struct Run {
    pub span: Span,
    pub result: OnceLock<VortexResult<Held>>,
    state: Mutex<RunState>,
    cell: Option<Weak<Slot>>,
}
struct RunState { charge: Charge, ask: Option<Ask>, watcher: Option<Arc<Waiter>>, indexed: Option<Class>, issued: bool }
/// A slice of what one read returned. `backing` is that whole buffer, gaps included.
pub struct Held { bytes: ByteBuffer, backing: Arc<Charge> }

pub struct Slot { source: Source, value: OnceLock<Value>, state: Mutex<State> }
struct State {
    recipe: Recipe, charge: Charge, opening: bool, failed: Option<VortexError>,
    asks: SmallVec<[Ask; 2]>, watchers: SmallVec<[Arc<Waiter>; 2]>,
}

pub struct Recipe { inputs: SmallVec<[Input; 1]>, likely: SmallVec<[Input; 1]>, opened: Option<(Value, usize)> }
enum Input {
    Away,                       // position i of the declaration, not asked. No copy of the need
    Deferred(Need),             // withdrawn, or named by `More`, in a slot
    Run(Span, u32), Lent(Span, ByteBuffer), Value(usize),
}

/// A consumer of a slot.
pub struct Request { slot: Arc<Slot>, inbox: Arc<Inbox> }
pub enum Look<'a> { Done(&'a Value), Open(Opening<'a>), Wait }
impl Request {
    /// In one lock: sets the urgency of its ask, returns the failure if this inbox has it and clears it
    /// otherwise, and leaves the waiter if the slot is unsettled.
    pub fn look(&self, urgency: Urgency, waiter: &Arc<Waiter>) -> VortexResult<Look<'_>>;
}
impl ColumnLeaves {
    pub fn edit(&mut self) -> Edit<'_>;                             // Edit::drop reconciles runs and the charge
    pub fn opened(&self, rows: &RowSet) -> Option<Vec<&Value>>;     // all that advice may use
}
/// What a parked task waits for. `Runs`: private runs only.
pub enum Wait { Runs(SmallVec<[Arc<Run>; 4]>), Any }
pub struct Flight { runs: Vec<(Arc<Run>, Option<Arc<Slot>>)>, gaps: Charge }
```

**Only the registry withdraws.** `take` pins each candidate run and checks demand, for a cell's run under the slot lock (**F** `resolve.rs:262–287`, `reads.rs:240–260`):

- No ask: the entry goes and the slot marks the input `Deferred`. A user that returns earlier finds the run still queued.
- No ask whose inbox is published at the present epoch: the entry stays, and the waiters there are woken if the epoch moved.
- The urgency of the asks differs from the index: the entry is indexed again. Runway is counted once per run.

A column that prunes calls `Reads::withdraw`. An issued run stays whole and may have no ask.

**Locks:** scan, registry, slot, run, cell table, then the woken and failed lists. The table is released before a slot is locked. Registration and the drops of pins and requests happen after unlocking.

**Charges** are held by a run until it arrives, the buffer of a flight (its runs and gaps, merged), a slot, a column of a cursor or a batch (through `Edit`), the decoded arrays of a parked batch, finished output and a grant. A task that is not first uses `try_new` or `split` and is `Starved` when refused.

## 2. The wait protocol

**State.** A waiter is `Fresh`, `Parked` or `Woken`. A slot or run holds waiters under its own lock *L*.

| Change | Who | Under |
|---|---|---|
| Create `Fresh` | The task's worker, when a derivation starts | Nothing |
| Leave it with a thing | `look`, or the bind of a private run, together with reading the thing | *L* |
| Take all and wake them | Whoever changes the thing: result, failure, clearing a failure, `More`, last input here, opening given up, drop | *L* |
| `Fresh` to `Parked`, stored in the entry | `State::park` | Scan lock |
| `Parked` entry to ready | `State::unpark`, if the entry's waiter is this one by address | Scan lock |

**No change is lost.** A derivation blocks only on things it looked at. For each, the look read the state and left the waiter under *L*, and a change is made under *L*. A change before the look was seen by it. A change after it found the waiter and woke it. A waiter woken while `Fresh` fails `park`, and the task is ready. One woken while `Parked` goes to the woken list, and `unpark` finds it in its entry. Advice is the only other thing a derivation reads, and `take` wakes for it.

**No wake reaches a later wait.** A waiter enters `Parked` once and is not used again. A late `wake` finds it `Woken` or `Fresh` and pushes nothing. `unpark` compares addresses, so a waiter cannot ready another entry at the same position. A look drops waiters that only the list holds.

**The short way round.** `unpark` readies an entry with `Wait::Any`. With `Wait::Runs` it reads the results. If one is missing and the epoch is the same, it leaves a new waiter with the pending runs, each under its lock, and parks the entry again: a derivation over runs alone, which the proof covers.

**Failures.** Asks change and failures are written to inboxes under *L*, so a task is told exactly if its ask was required then. `Shared::lock` drains `Reads::failed` on every acquisition, finds the entry by its inbox whatever its state, and ends the scan or, under a limit, defers. `step` takes the lock before `issue` while that list is not empty.

**Loom model, before any port.** A task T requires slot K (one run r) and private run q.

- T: derive, park, derive again until done or its inbox has failed.
- A: delivers r. Then, as an optional asker, opens K and either fails or returns `More(c)` and fails c.
- B: delivers q, or fails it.
- I: loops over draining failures and `take`.

Assertions: T is never parked while nothing it named is unsettled. No waiter is pushed twice or readies an entry that holds another. If q or K failed while T's ask was required, the scan ends with that error and `take` returned nothing after the failure was listed. If only c failed, T clears it and finishes. No deadlock.

## 3. Invariants

| | Invariant | Enforced by |
|---|---|---|
| 1 | Bytes on their way or arrived are charged, gaps included | Type: run and `Held` contain the charge |
| 2 | Lent bytes, opened values and decoded arrays are charged whatever the stage | Type: `Edit`, for cursors too. The audit |
| 3 | A queued run is exactly the inputs that name it | `reconcile` in `Edit::drop`, one assertion |
| 4 | Holding is not wanting | Type: only `Request` makes an ask |
| 5 | Advice never starts work | Type: `opened(&self)` |
| 6 | A look leaves the waiter in the same step, and every change wakes | Type and one `fire`. The model |
| 7 | A required failure is heard before anything is dispatched | `Shared::lock` and `step`. The model |
| 8 | No retry inherits a failure it was not told of | One branch in `look` |
| 9 | Requests are derived once, after knowledge has stopped changing | One place per task kind. The audit's irrelevant waits |
| 10 | Nothing is issued for a task between its wake and its next park | The demand check in `take` |
| 11 | An issued slot is found until it settles, and its bytes are kept | The pin in the flight, `keep` in the one arrival function |
| 12 | The lock order | Loom |

## 4. The findings

| Mechanism | Removes |
|---|---|
| The ask persists, every change wakes, failure goes to inboxes, heard before dispatch | H3, P1, R1, P2, R2, E1, L2 to L6 |
| A slot is the identity and a required look clears a failure | R4, L7 |
| Charges with their holders, `try_new` | H5, H6, P7, R5, R6, E4, L11 |
| Registry withdrawal, pins, `keep` on arrival, declarations pin slots | E6, E7, R7, R8, L1, L8 |
| `opened(&self)` | R3, P3, L10 |
| Published at park, checked in `take` | E8, P4, H4, P5, L9 |

| Still possible | Caught by |
|---|---|
| H2 | One line for the limit where failures are drained. Test with two failures |
| E2, E3, E5 | **F**'s walk (`evidence.rs:241–269`) and its tests, step 9 |
| P6 | Admission counts parked explorers with ready ones. Test |
| L12 | `try_new` and `split` decide atomically, and the first task is exempt. Simulator case of D44 |
| L13 | No cell of the allocation tables in `rounds/runs.md` may rise. Inputs keep today's inline size (`resolve.rs:101`) |
| H7, P8, T4 | Closing inside `State::end`. `take` pins while it groups. `More` must name a new input |

Unaffected: H1, H8, H9, H10, T7.

## 5. What is deleted

- `Event`, the counted bits and `Waiter::fail`: `reads.rs:27–65`. Subscribing a task to a cell's runs `:93–98`. `State.waiters`, `Sweep.subscribed`, `Sweep::failed` and scattered failure checks: `resolve.rs:232,291,306,360,378–381,402–403,411–412,428,433–436`.
- `Work.urgency`, which is class, prepared and reserved at once: `resolve.rs:97,180,188–197`, `resolve/column.rs:38–44,91`. The wildcard `resolve.rs:183`.
- Promotion and replacing failed slots: `resolve.rs:123,130–136,193–196,493`.
- `Cells.held` and the counting in `Holds`: `reads.rs:188`, `resolve.rs:52–76`.
- `Slot.weight`, `Reads::count`, `Reads.live`, the cell cases of a run's charge: `resolve.rs:26,299,336,447`, `reads.rs:87,118,145,211,240–246,305`.
- `ColumnLeaves.reserved`, `.live`, `prune`: `resolve/column.rs:62–63,85,101,105–106,155–157`.
- `check_unissued`, `checked`, `is_excluded_by`, the lender case of the grant: `scan.rs:233,864–866,1031–1062`, `batch.rs:80–85`.
- Opening for advice: `batch.rs:155–159`.
- Not ported: hostapi's `insisted`, `release`, `failure`, `informed`, `take(optional)`; evidence's `Waiter::first`, `Event::stale`, `Until::First`.

## 6. Cost

A private leaf costs what it does today: no allocation and no lock. A private run keeps its allocation and locks, and a clone into `Wait::Runs` replaces the four atomics of an `Event`. A request adds a clone of the inbox and a lock on drop.

**Without a count.** Runs of one flight wake once. A batch whose k runs come in k flights is woken k times. Left alone, each extra wake costs a notification, three sections under the scan lock, a waiter and two sweeps: the three extra steps for four reads in `rounds/runs.md`. With `Wait::Runs` it costs k loads, a lock per pending run and one waiter, inside the section that `complete` takes anyway. Deliveries cannot be batched, because a host completes reads one call at a time. Gate: no extra `Continue` in the four-read test, and no longer hold of the scan lock in `complete`.

Deriving again is quadratic in three bounded places. An explorer with S sources derives S times, and S is at most fields times kinds of one node. A chain of n values costs n²/2 looks, as today, within the sweep's fixed depth. A slot with n parked askers has n asks, bounded by P6.

## 7. Steps

Each is at most 400 changed lines, on `ngates/sn-runs`. The gate of all is `tests/findings.rs` and the audit of `rounds/runstests.md`, which fails 59 of 64 seeds now.

| | Step | Passes afterwards |
|---|---|---|
| 1 | The tests of `sn-runstests` and of **F**, ignored where they fail | |
| 2 | Charges and their holders, one account, `try_new` | The audit's comparison of charges with bytes held. R5, R6 |
| 3 | The Loom model of section 2 | Its assertions |
| 4 | Waiters, `fire`, `Wait::Runs` | The four-read gate |
| 5 | `Request`, asks, pins, the demand check in `take`, `Deferred`, declarations pin slots (from **F**) | R7, R8. **F**'s withdrawal tests |
| 6 | `Inbox`, draining before dispatch, clearing in `look` | R1, R2, R4, H2, H3 |
| 7 | `Edit`, no `Work.urgency`, `opened` | R3. The audit's irrelevant waits |
| 8 | Hostapi's end of a scan: closing in `State::end`, eviction outside the lock, token drops | Its `tests/ending.rs` |
| 9 | **F**'s evidence walk. Publishing at park, no `check_unissued` | E1 to E8, P4, P5 |
| 10 | The grant is split into charges. Parked explorers count in admission | H5, P6, L12 |

Hostapi and evidence are ported by hand in steps 8 and 9. This side wins in `reads.rs`, `resolve.rs` and `resolve/column.rs`.

## 8. What would end this, and what was rejected

Give it up if step 3 needs a state the table of section 2 lacks, if step 4 misses its gate or adds an atomic per private leaf, or if a review after step 6 finds three more defects of this family.

Rejected:

- **A count of events.** It is taken at another moment than the waiters are left, and counts things nobody can settle (L2, L3).
- **A waiter for life.** It cannot tell one wait from the next (L5).
- **Withdrawal by the last consumer.** It inverts the locks of `take` (L1).
- **A new slot after a failure.** Crossing leaves are not in the table, and a flying sibling is issued twice (L7).
- **Values as askers of their inputs.** Recursion on the delivering thread.
