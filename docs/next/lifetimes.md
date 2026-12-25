# Lifetimes of demand, attempts, outcomes and charges

The present model is wrong in one respect, and patches cannot fix it. Who wants a read is inferred from reference counts, what is reserved from a flag on the page, and who hears of a failure is whoever is subscribed at that moment, and hears one bit. The reviews found where these inferences differ from the truth. The run registry, private leaves and the sweep stay.

Findings: H1 to H10 (`codex-hostapi.md`), P1 to P8 (`codex-hostapi2.md`), E1 to E8 (`codex-evidence.md`), R1 to R8 (`codex-runs.md`), T4 and T7 (`codex-handles.md`). Lines are in `crates/scandal-next/src` on `ngates/sn-lifetimes`, or in hostapi (**H**) and evidence (**E**).

## 1. The model

An **attempt** is one try at one thing: a run of bytes, or a value that format code makes of inputs (a cell, or a leaf that two batches share). It owns its inputs and its charge and publishes one result, once. An **ask** is the only form of demand: a task's waiter and an urgency, stored in the attempt. Urgency, whether a queued read is still wanted, who is woken and who is told of a failure are all read from the asks, under the lock that publishes the result. A flight, the cell table, a declaration and the eviction queue hold attempts and have no ask, so holding never wants. A **task** stores no urgency and no progress of a wait. Each time it runs it derives what it needs from its stage and its knowledge, replaces its asks with that, and parks on exactly those. A required failure goes into the waiters of the asks that are required when it is published, and such a task never runs again.

A private leaf is the same recipe with one asker, its column, so its list, lock and allocation are left out. Cutting it moves the recipe into a slot. It is one model: the set of askers is stored inline while it has one member.

```rust
/// Bytes that count against the scan (D44). Not Clone. Dropping returns them.
#[must_use]
pub struct Charge { account: Arc<Account>, bytes: usize }
impl Charge {
    pub fn new(account: &Arc<Account>, bytes: usize) -> Self;
    pub fn set(&mut self, bytes: usize);
}

/// A task's inbox. One per task, for its life.
pub struct Waiter { pub at: u64, state: AtomicUsize, failed: OnceLock<VortexError>, epoch: AtomicU64 }
impl Waiter {
    pub fn begin(&self, epoch: u64);              // the task derives its needs again
    pub fn park(&self, need: usize) -> bool;      // false: `need` changes have come, or a failure
    pub fn changed(self: &Arc<Self>);             // one armed ask fired
    pub fn fail(self: &Arc<Self>, error: &VortexError);
    pub fn is_current(&self, epoch: u64) -> bool; // not woken, and derived at this advice epoch
}

struct Ask { waiter: Arc<Waiter>, urgency: Urgency, armed: bool }

pub struct Run {
    pub span: Span,
    charge: Charge,                               // from creation to drop, whoever holds the run
    pub result: OnceLock<VortexResult<ByteBuffer>>,
    state: Mutex<(Phase, Owner)>,
}
enum Phase { Queued, Issued, Withdrawn }
enum Owner { Column(Ask), Value(Weak<Slot>, Urgency) }

pub struct Slot { source: Source, outcome: OnceLock<VortexResult<Value>>, state: Mutex<State> }
struct State { recipe: Recipe, asks: SmallVec<[Ask; 2]>, opening: bool, charge: Charge }

/// Of a private page, or inside a slot.
pub struct Recipe { inputs: SmallVec<[Input; 1]>, likely: SmallVec<[Input; 1]>, opened: Option<(Value, usize)> }
enum Input { Away(Need), Run(Span, u32), Lent(Span, ByteBuffer), Value(usize) }

/// A task's ask of a shared attempt. Dropping it removes the ask.
pub struct Want { slot: Arc<Slot>, who: usize, urgency: Urgency }
pub enum Look<'a> { Done(&'a VortexResult<Value>), Open(Opening<'a>), Wait }

impl Reads {
    pub fn want(self: &Arc<Self>, cell: &Arc<dyn AnyCell>, waiter: &Arc<Waiter>) -> Want;
    pub fn take(&self, max: usize, gap: u64, now: u64, epoch: u64) -> Vec<Flight>;
}
impl Want {
    /// Sets the urgency, arms the ask and reads the state, in one lock. `None` may not ask for anything.
    pub fn look(&mut self, urgency: Option<Urgency>) -> Look<'_>;
}
impl Opening<'_> { pub fn settle(self, step: VortexResult<Step<Value>>); }
impl ColumnLeaves { pub fn edit(&mut self) -> Edit<'_>; }   // Edit::drop reconciles runs and the charge
pub struct Flight { runs: Vec<Arc<Run>>, pins: Vec<Pin> }  // Pin::drop keeps the slot
```

- **Derive.** The sweep asks every unsettled attempt below what the task needs, as today, but it asks a cell and never the cell's runs. The result replaces the task's wants.
- **Publish.** `Ready` and `More` fire the armed asks. A failure at its origin (a read, a parser) also gives the error to the waiters of required asks and leaves the table. A value whose input has failed fails with the same error and tells nobody. Whoever requires it and has no error in its waiter asks the table again and gets a new attempt.
- **Withdraw.** A slot that loses its last ask marks its queued runs `Withdrawn` and keeps issued ones. A column does so in `reconcile`.
- **Wait.** `need` is 1 for evidence and the number of unsettled wants for data. A wake is a hint: a task woken early derives again and loses nothing.

## 2. Invariants

| | Invariant | Enforced by |
|---|---|---|
| 1 | Bytes on their way or arrived are charged | Type: a `Run` contains its `Charge`, and a flight holds the run |
| 2 | Lent bytes and opened values are charged whatever the stage | Type: recipes change only through `Edit`, whose drop sets the charge to their weight |
| 3 | A queued run is exactly the inputs that name it, and a named run exists | `reconcile` in `Edit::drop`, with one debug assertion |
| 4 | Holding is not wanting | Type: an `Ask` needs a waiter and an urgency |
| 5 | Advice never starts I/O | Type: `look(None)` cannot bind. `Input` has no unbound variant |
| 6 | Reading an attempt arms its wake, and every change fires | Type: `look` is the only reader. One `fire`. Loom |
| 7 | A required failure ends its task before the task chooses anything | `State::fail`, called first by `unpark`, `start`, `park`, `finish`. Test |
| 8 | No retry inherits a failure it did not require | Type: no promotion. A failed attempt is not in the table |
| 9 | Wants are derived once, after knowledge has stopped changing | One place per task kind. The simulator recomputes needs at every park |
| 10 | Nothing is issued for an asker about to derive again | One check in `take`, on seed and neighbours. Test |
| 11 | An issued attempt can be found until it settles, and its bytes are kept | Type: `take` pins the owner or discards. `Pin::drop` is `keep` |

## 3. The findings

**Impossible by construction**

| Finding | Why |
|---|---|
| H3, P1, R1 | The ask stays on the cell across delivery and `More`. Failure wakes whatever the count (6, 7) |
| P2, R2, E1 | The error is in the waiter. The task ends before a stage, a filter order or a park on other evidence (7) |
| R3, P3 | 5 |
| R4 | 8. A parent with a failed input is dead with all that `More` added |
| H6, P7 issued | 1 |
| R5, P7 lent | 2 |
| R6 | Unreserved bytes are the `Away` inputs, not a flag. Survivors are bound again in the same `reconcile` |
| R8 | 3. No `prune` argument |
| R7, E7 | 11 |
| E6 | 4. The flight has no ask, so the queued sibling is withdrawn |
| E4, H5 | 1. One run per dependency, charged when asked. No recursive sum, no grant held while parked |
| E8, P4 | 10 with `need = 1`. The mark is the waiter's own state, so completion before parking and a task without a grant are covered |
| H4, P5 | 10. A batch derived under an older epoch is not current, parked or not. `take` wakes it and it runs its own `recheck` |

**Still possible**

| Finding | Caught by |
|---|---|
| H2 | The limit exception is one line in `State::fail`. Test with two failures |
| E2, E3 | 9. Ready sources are applied until nothing changes. A source is skipped only while the counts of candidates and of rows lacking each fact it reads are unchanged. Property test: any arrival order gives the knowledge of applying all at once |
| E5 | Values the engine keeps hold their slot. Collapsing the prefixes is local |
| P6 | Not a lifetime. Admission counts parked explorers with ready ones. Test: many groups on one cold index, no capacity |
| H7 | The registry closes inside `State::end`. Loom: cancel against issue and register |
| P8 | `take` pins while it groups and treats a dead run as a gap. Test counts upgrades |
| T4 | One assertion in `Recipe::more`: `More` names an input the recipe lacks |

**Unaffected:** H1, H8, H9, H10 (the hostapi fixes stay) and T7.

## 4. What is deleted

- `Event`, the counted `PARKED` and `FAILED` bits, a `Waiter` per park: `reads.rs:27–65`, `resolve.rs:590`, `scan.rs:841`.
- Subscribing a task to a cell's runs `reads.rs:93–98`. `State.waiters` `resolve.rs:232,291,306,433–436`. `Sweep.subscribed`, `Sweep::failed` and scattered failure checks `:360,378–381,402–403,411–412,428`.
- `Work.urgency`, which is class, prepared and reserved at once: `resolve.rs:97,180,188–197`, `resolve/column.rs:38–44,91`.
- Promotion: `resolve.rs:123,130–136,193–196,493`.
- `Dep::Unbound`, the wildcard, empty run owners: `resolve.rs:107,113,143,173,182–183`.
- `Slot.weight`, `Reads::count`, `Reads.live`: `resolve.rs:26,299,336,447`, `reads.rs:211,240–246`. One account, so the peak the simulator checks is what admission uses.
- Cell cases of a run's charge, `issued`, `retire`: `reads.rs:81,87,118,128–133,145,305`. Pending and required bytes become two accounts whose charges the ask holds.
- `ColumnLeaves.reserved`, `.live`, `prune`: `resolve/column.rs:62–63,85,101,105–106,155–157`.
- `check_unissued`, `checked`, `is_excluded_by`, the waiter in `Work::Parked`, the lender case of the grant: `scan.rs:233,286,864–866,1031–1062`, `batch.rs:80–85`.
- `Stage::Loading` and its gate: `evidence.rs:106,222–232`.
- Not ported. **H**: `insisted`, `release`, `failure`, the final check (`resolve.rs:49,141–159,222,791–796`), `informed`, `take(optional)` (`scan.rs:239–253,657,735`, `reads.rs:264,274`). **E**: `Waiter::first`, `Event::stale`, `Until::First` (`reads.rs:31,48`, `resolve.rs:144,753`).

## 5. Cost

Counted by reading.

| | Today | Proposed |
|---|---|---|
| Private leaf | No allocation or lock. One uncontended atomic per input read (`Run::used`) | The same |
| Private run | 1 allocation, 5 locks, about 11 atomics, and 4 more per park | 1 allocation, 5 locks, about 10 atomics, none per park. 2 loads in `take` |
| Shared cell, per task | Table lock, slot lock per sweep, an `Event` while it opens | One more slot lock when the want is dropped, one when its urgency changes |
| Task | A waiter allocated per park | One for its life |
| Wakeups | Last success or first failure | The same for data. One per arrival for evidence, as in **E** |

Where deriving again could go quadratic:

- **A batch with many runs** wakes once per wave, because `need` counts. Only advice wakes it early, and a batch whose candidates did not change parks again without a sweep.
- **An explorer with S sources** wakes S times and compares S keys each time. S is at most fields times kinds of one node.
- **A chain of n values** costs n²/2 looks, as today. The sweep fails beyond a fixed depth.
- **A cell with n parked askers** has n asks and linear removal. Counting parked explorers in admission (P6) bounds n by the window.

## 6. Steps

Each is at most 400 changed lines and runs `SIM_CASES=5000` and the Loom models.

| | Step | Gate |
|---|---|---|
| 1 | Tests only: **H** `tests/ending.rs`, **E** `tests/incremental.rs`, one test per "impossible" row. The simulator counts live buffers itself and recomputes needs at each park | Each new test fails on the base for the reason its review gives, or is recorded as not reproduced |
| 2 | `Charge` in `Run`, `Slot`, `ColumnLeaves`. One account | R5, P7, H6. The account is zero when a scan and its reads are gone |
| 3 | `Input`, `Edit`, `reconcile`. No `Work.urgency` | R3, R6, R8. Allocations per leaf at most 1.254 and 10.92 (`rounds/runs.md`) |
| 4 | `Waiter` with `need` and the error. Asks on runs. `State::fail` | H3, R2, P2, H2. No extra `Continue` in the four-read test |
| 5 | Asks on slots, `Want`, `look`, pins. No promotion | R1, R4, R7, E6, E7. Loom: dropping a want against issue and a new ask |
| 6 | Port hostapi: closing in `State::end`, eviction outside the lock, token drops, the snapshot fix | **H** `tests/ending.rs`, `tests/host.rs` |
| 7 | Port evidence: sources applied until nothing changes, `need = 1` | **E** `tests/incremental.rs`, E1 to E3, the order property |
| 8 | `take` issues only for current askers. No `check_unissued` | E8, P4, H4, P5. Reads and bytes at most those of step 7 on the 1,980 physical cases |
| 9 | The grant is a charge that parking returns. Parked explorers count in admission | H5, P6. `rounds/tail16.md` |

**Make the merge in the new model.** Steps 2 to 5 go on `ngates/sn-runs` alone. They replace what the three branches disagree on in `reads.rs` and `resolve.rs`: three waiter protocols and three ways to charge metadata. Steps 6 and 7 are then the merge: hostapi brings `scan.rs`, `handle.rs` and tests, evidence brings `evidence.rs`, `explore.rs` and tests, and this side wins in `reads.rs`, `resolve.rs` and `resolve/column.rs`. Merging first means reconciling patches that step 5 deletes.

## 7. What would end this, and what was rejected

Give it up if:

- Step 3 or 4 adds an allocation or an atomic per private leaf, or over 2% of CPU on 1K lent pages at 8 workers.
- Step 4 adds steps to the four-read test, or switches per batch on a quiet machine.
- Step 5 cannot keep the lock order registry, run, slot without a slot taking the registry, or its Loom models do not finish in CI.
- The brute-force needs of step 1 cannot be written without copying policy. Then demand is not a function of a task's knowledge.
- A review after step 5 still finds three defects of this family.

Rejected:

- **A charge per buffer.** For private 1K pages that is an atomic per leaf on a contended line. A travelling charge holds for runs, slots and grants only.
- **Demand derived at the attempt.** The registry cannot ask tasks, because a claimed task belongs to its worker. Demand is derived per task and kept as asks.
- **`insisted` in the outcome.** A flag per attempt fails a task for what another task required. The error in the waiter is exact per asker.
- **Checking held attempts when the task next runs.** A host with one reader gets another read first (P2).
- **Values as askers of their inputs.** A second kind of asker, and recursion on the delivering thread.
- **Waking a batch on every event.** Three extra steps for four reads (`rounds/runs.md`).
- **One generic attempt type.** A run has no inputs and no opener.
- **A table with strong entries and counted release.** That is the counter this removes.
- **The patches.** The fixes the reviews propose add at least nine pieces of state: `insisted`, `informed`, `first`, a remembered error, a remembered condition, a second subscription, a mark that a dictionary was evaluated, a reservation apart from urgency, retention apart from demand. P1 to P8 show that the first round left the causes.
