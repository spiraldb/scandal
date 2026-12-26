//! The seam between a core and everything above it (`docs/next/core-shape.md`).
//!
//! Three parties meet here. A **format** describes a plan, and each node of it gets an identity
//! from where it stands ([`Node`]). A **frontier** (the engine: plan walk, lattice, query) turns
//! the description into [`Scope`]s of slots and says, after every value, what comes next. A
//! **core** owns scopes, keys, reads, memory and workers, and calls the frontier. Nothing in this
//! module depends on a core: [`serial`] is the reference one, on one thread.
//!
//! The rules a frontier must keep are on [`Ask`]. A core checks them; it never repairs them.
//!
//! One rule shapes the types: laying out, asking, running and closing a region writes no memory
//! that a region of another worker writes, except where the two share a value. So identities are
//! plain values, a slot is plain data in the lists of its scope, a scope has one owner of its
//! recipes, and a recipe is lent its inputs.

use std::any::Any;
use std::fmt::{self, Debug};
use std::hash::Hash;
use std::ops::Range;
use std::sync::Arc;

mod device;
mod extents;
mod id;
mod scope;
pub mod serial;
pub mod step;

pub use device::{Read, Taken};
pub(crate) use device::{File, Route, Reply};
pub use id::{Decl, ExprId, Generation, Key, Name, Node, NodeId, Source, Span, Work};
pub use scope::{Input, Inputs, Layout, Recipes, Scope, Slot};

/// The types a core never looks into. Written by the engine, on a unit type.
pub trait Kinds: Copy + Eq + Hash + Debug + Send + Sync + 'static {
    type Selection: Selection;
    /// Reusable allocations, private to one worker. Contents cannot affect a result.
    type Scratch: Default;
    /// What a recipe fails with. Cloned to every region that asked.
    type Error: Clone + Debug + Send + Sync + 'static;
    type Bytes: Buffer;

    /// Visit the inputs included verbatim in an output's declared weight.
    /// Each visit accounts for one occurrence in the result.
    fn retained(_output: &Value, _inputs: &[Option<&Value>], _keep: &mut dyn FnMut(usize)) {}
}

/// Rows of a node. Its identity is its rows: two selections with the same rows are equal and
/// hash equally, however they were made. Written by the frontier, compared by the core.
pub trait Selection: Clone + Eq + Hash + Debug + Send + Sync + 'static {
    fn all(rows: Range<u64>) -> Self;
    fn count(&self) -> u64;
    /// The first `n` rows.
    fn first(&self, n: u64) -> Self;
    fn clip(&self, rows: &Range<u64>) -> Self;
    fn meets(&self, rows: &Range<u64>) -> bool;
    fn and(&self, other: &Self) -> Self;
}

/// Landed bytes. A core cuts one read into the spans that asked for it and joins spans that
/// cross reads; an implementation decides whether that copies.
pub trait Buffer: Clone + Send + Sync + 'static {
    /// The bytes of an empty span.
    fn empty() -> Self {
        Self::concat(&[])
    }
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn slice(&self, range: Range<usize>) -> Self;
    fn concat(parts: &[Self]) -> Self;
}

impl Buffer for Arc<[u8]> {
    fn len(&self) -> usize {
        <[u8]>::len(self)
    }

    fn slice(&self, range: Range<usize>) -> Self {
        self[range].into()
    }

    fn concat(parts: &[Self]) -> Self {
        parts.iter().flat_map(|part| part.iter().copied()).collect()
    }
}

/// A made value. Opaque to the core; recipes and the host know its type.
#[derive(Clone)]
pub struct Value(Arc<dyn Any + Send + Sync>);

impl Value {
    pub fn new<T: Any + Send + Sync>(value: T) -> Self {
        Self(Arc::new(value))
    }

    pub(crate) fn same_allocation(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0,&other.0)
    }

    pub fn downcast_ref<T: Any>(&self) -> Option<&T> {
        self.0.downcast_ref()
    }
}

impl Debug for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Value")
    }
}

/// Why a slot has no value. The first is the format's or the device's; the rest are the core's.
#[derive(Clone, Debug)]
pub enum Failure<K: Kinds> {
    Format(K::Error),
    /// The device gave fewer or more bytes than the span.
    Short(Span),
    /// The device let go of a read.
    Dropped(Span),
    /// A recipe asked for more bytes and named none.
    EmptyMore(Work),
    /// A region was let go with rows open.
    Lost(Range<u64>),
    /// The frontier answered [`Ask::Wait`] with nothing unmade, or broke a rule of [`Ask`].
    Stuck(Range<u64>, &'static str),
}

/// What a recipe returns.
pub enum Step {
    /// The value and the bytes of memory it holds.
    Ready(Value, usize),
    /// More bytes, named from the bytes it saw. The recipe runs again with all of them.
    More(Vec<Span>),
}

/// The frontier's view of a region: rows nobody else holds.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Region {
    pub rows: Range<u64>,
}

/// A slot the region asked for that now has a value or a failure. Reported once to each region
/// that asked, in the order they were made.
pub struct Made<'a, K: Kinds> {
    pub scope: u16,
    pub slot: u32,
    pub value: Result<&'a Value, &'a Failure<K>>,
    /// Time its recipe ran, for prices. Zero if another region paid.
    pub ns: u64,
}

/// How a slot of a held scope stands, whoever asked for it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Standing {
    /// Laid out and asked by nobody: it still costs its reads and its recipe.
    Unasked,
    /// Asked, by this region or another, and not made.
    Asked,
    /// It has a value or a failure.
    Made,
}

/// What a core keeps of the scopes a region holds, as it stands when the frontier looks. A look
/// and not a promise: another region may ask or make a slot right after. It is for prices, so
/// that evidence is weighed by what it still costs. No rule of [`Ask`] depends on it.
pub trait Standings {
    /// Workers that may consume the same feedback before the next delivery.
    fn workers(&self) -> usize { 1 }

    /// Upper bound on the number of ranges worth describing in one wave.
    fn request_limit(&self) -> usize { 0 }

    /// Workers without a turn at the last gate exit.
    fn pressure(&self) -> usize { 0 }

    /// Bytes in a round trip before subtracting latency hidden by ready
    /// work. Use the host estimate until deliveries supply a measurement.
    fn flight_bytes(&self) -> u64 { 0 }

    /// Size a divisible output against the worker's share of memory.
    /// This is a target only. Actual charges stay with the bank.
    fn worker_bytes(&self) -> usize { usize::MAX }

    /// Cost of handing off a piece now in ns. None when the queues
    /// have cover or the interpreter has no other consumer.
    fn division_cost(&self) -> Option<u64> { None }

    /// None if the region holds no such scope or the scope has no such slot.
    fn standing(&self, scope: u16, slot: u32) -> Option<Standing>;

    /// Start a comparison whose alternatives use subsets of these spans.
    /// A core can restrict its snapshot to the overlapping extents.
    fn prepare(&self, _spans: &[Span]) {}

    /// Marginal transfer bytes against one snapshot, including pending neighbours.
    /// Compare sets before clamping: joining reads can save bytes.
    fn cost(&self, spans: &[Span]) -> i128;

    /// The snapshot's bandwidth and only the latency exposed after
    /// ready work drains. Prices for one choice must share this snapshot.
    fn link(&self) -> crate::Estimate;
}

/// What a region does next. The core calls [`Frontier::next`] when a region starts, after
/// [`Ask::Enter`], and whenever slots the region asked have been made.
pub enum Ask<K: Kinds> {
    /// Lay out a scope. Its rows must lie inside the region's, so that no other region can enter
    /// the same node; its number must not name a scope that still meets the region; inputs must
    /// name slots of this scope before their user, or of scopes the region holds; spans must
    /// name sources that this scope or a scope the region holds brings.
    Enter(Scope<K>),
    /// Ask slots, each under a selection, inputs before their users. A slot is asked under one
    /// selection: asking it again under an equal one is the same ask, under another one an
    /// error. Aliases across scopes declare their common root reach.
    ///
    /// A region asks every input of a slot it asks, in the scopes it holds: it waits for what
    /// it asked and for nothing else by number, so an unmade input that it did not ask fails
    /// the scan. The first ask of a slot binds it to its inputs, so the region must hold their
    /// scopes then. From then on the slot reads the slots it was bound to, wherever its own
    /// scope is held: a region that waits for it and does not hold the scope of an unmade input
    /// also reads and makes that input, and what that one reads, without being told. A made
    /// slot lets its inputs go.
    Slots(Vec<(u16, u32, K::Selection)>),
    /// Split the region at a row inside it. Each half starts with [`Frontier::split`]'s facts
    /// and holds the scopes whose rows meet it. Legal while asked slots are unmade: each half
    /// has asked what the region asked in the scopes it holds, and each is told when it is made.
    Cut(u64),
    /// Same split as Cut, with both pieces immediately available to peers.
    Divide(u64),
    /// Close the region: its rows that passed, and the made slot to emit for them. The two are
    /// one statement, the frontier's last word on the region: everything that takes rows away
    /// (a filter, a limit, a bound) does so before this, by what the frontier asks and closes
    /// with. `None` emits nothing. `Some` emits a [`Batch`] also for no rows. A failed slot
    /// fails the scan there.
    Close(K::Selection, Option<(u16, u32)>),
    /// Close the region with an error of the description or of the query: the scan fails at its
    /// rows, as with a failed slot, and nothing is emitted for them.
    Fail(K::Error),
    /// Nothing to add until something asked is made. Legal only while a slot this region asked
    /// is unmade.
    Wait,
}

/// The engine above a core: it walks the plan, keeps what is known about a region's rows and
/// chooses. Shared by all workers; everything that changes is in `Facts`, which belongs to one
/// region and is touched only by the worker that holds it.
pub trait Frontier<K: Kinds>: Send + Sync {
    type Facts: Send + 'static;

    /// All rows of the scan and what is known before anything is read.
    fn open(&self) -> (Range<u64>, Self::Facts);

    /// The facts of both halves of a cut of `region` at `at`.
    fn split(&self, region: &Region, facts: Self::Facts, at: u64) -> (Self::Facts, Self::Facts);

    /// Publish completed observations once, outside the scheduling gate.
    fn closed(&self, _facts:&mut Self::Facts) {}

    /// Where the region stands among those that wait: a core claims the waiting region of the
    /// lowest rank, ties by first row. Asked once when a region is made, at [`Frontier::open`]
    /// and for each half of a cut, and never corrected; it reads nothing. The rank of a region
    /// is the best of what is in it, so that the region holding the best rows is claimed first
    /// and cut down to them. No rank changes the rows of a scan, only what is read and when. A
    /// scan whose batches leave in the order of rows claims by row and does not ask.
    fn rank(&self, region: &Region, _facts: &Self::Facts) -> u64 {
        region.rows.start
    }

    /// Cold estimate for a dense result before the first batch closes.
    /// Zero leaves the decision to observed charges alone.
    fn output_width(&self) -> usize { 0 }

    /// Can delivering a candidate tighten the bound on later regions?
    fn bound_sensitive(&self) -> bool { false }

    /// Rejudge a ranked region before resuming its waiting recipes.
    fn excluded(&self, _region:&Region, _facts:&mut Self::Facts) -> bool { false }

    /// `made` is what this region asked that has been made since it was last called. `standings`
    /// is how any slot of a scope it holds stands now.
    fn next(&self, region: &Region, facts: &mut Self::Facts, made: &[Made<'_, K>], standings: &dyn Standings) -> Ask<K>;
}

impl<K: Kinds, F: Frontier<K>> Frontier<K> for &F {
    type Facts = F::Facts;

    fn open(&self) -> (Range<u64>, Self::Facts) {
        (**self).open()
    }

    fn closed(&self, facts:&mut Self::Facts) { (**self).closed(facts) }

    fn split(&self, region: &Region, facts: Self::Facts, at: u64) -> (Self::Facts, Self::Facts) {
        (**self).split(region, facts, at)
    }

    fn rank(&self, region: &Region, facts: &Self::Facts) -> u64 {
        (**self).rank(region, facts)
    }

    fn output_width(&self) -> usize { (**self).output_width() }

    fn bound_sensitive(&self) -> bool { (**self).bound_sensitive() }
    fn excluded(&self, r:&Region, f:&mut Self::Facts) -> bool { (**self).excluded(r,f) }

    fn next(&self, region: &Region, facts: &mut Self::Facts, made: &[Made<'_, K>], standings: &dyn Standings) -> Ask<K> {
        (**self).next(region, facts, made, standings)
    }
}

/// Rows and their value, in the order of rows if the scan is ordered. Written by the frontier in
/// [`Ask::Close`], read by the host. The value describes exactly these rows, one entry for each
/// or one aggregate of them all, and only the frontier and the host know which. So a core hands
/// a batch over as it was closed or, once the host wants no more, not at all: it never changes
/// `rows`, never cuts the value and never keeps a value back because no row passed. A host that
/// wants fewer rows than a batch has takes them itself, since it knows the value. A bound that
/// tightens after the close makes later regions close with less and leaves this batch alone.
pub struct Batch<K: Kinds> {
    pub rows: K::Selection,
    pub value: Value,
}
