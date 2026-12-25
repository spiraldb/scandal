//! The seam between a core and everything above it (`docs/next/core-shape.md`).
//!
//! Three parties meet here. A **format** builds a description under a [`Node`] and so gets the
//! identities of its declarations. A **frontier** (the engine: plan walk, lattice, query) turns
//! the description into [`Scope`]s of [`SlotSpec`]s and says, after every value, what comes next.
//! A **core** owns scopes, keys, reads, memory and workers, and calls the frontier. Nothing in
//! this module depends on a core: [`serial`] is the reference one, on one thread.
//!
//! The rules a frontier must keep are on [`Ask`]. A core checks them; it never repairs them.

use std::any::Any;
use std::fmt::{self, Debug};
use std::hash::Hash;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};

pub mod serial;

/// The three types a core never looks into. Written by the engine, on a unit type.
pub trait Kinds: Copy + Eq + Hash + Debug + Send + Sync + 'static {
    /// A set of rows. Written by the frontier, read by recipes, compared by the core.
    type Selection: Selection;
    /// What a recipe or a device reports. Carried by the core, read by the host.
    type Error: Clone + Debug + Send + Sync + 'static;
    /// Bytes that landed. Made by the device, cut by the core, read by recipes.
    type Bytes: Buffer;
}

/// Rows as the engine keeps them. Equal rows are an equal selection, however they were made:
/// a key under a selection depends on it.
pub trait Selection: Clone + Eq + Hash + Debug + Send + Sync + 'static {
    /// Every row of `rows`.
    fn all(rows: Range<u64>) -> Self;
    fn count(&self) -> u64;
    /// The first `n` rows, for a limit.
    fn first(&self, n: u64) -> Self;
    fn clip(&self, rows: &Range<u64>) -> Self;
    fn meets(&self, rows: &Range<u64>) -> bool;
    fn and(&self, other: &Self) -> Self;
}

/// Landed bytes. A core cuts one read into the spans that asked for it and joins spans that
/// cross reads; an implementation decides whether that copies.
pub trait Buffer: Clone + Send + Sync + 'static {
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

/// One revision of one object. Written by the host that lists the data, carried by formats in
/// their spans, compared by the core by value: bytes of two revisions never mix. The device gets
/// both with every read.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
pub struct Source {
    object: Arc<[u8]>,
    revision: Arc<[u8]>,
}

impl Source {
    pub fn new(object: impl Into<Arc<[u8]>>, revision: impl Into<Arc<[u8]>>) -> Self {
        Self { object: object.into(), revision: revision.into() }
    }

    pub fn object(&self) -> &[u8] {
        &self.object
    }

    pub fn revision(&self) -> &[u8] {
        &self.revision
    }
}

/// Bytes of a source. Written by formats, read by the core and the device.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Span {
    pub source: Source,
    pub bytes: Range<u64>,
}

impl Span {
    pub fn new(source: &Source, bytes: Range<u64>) -> Self {
        Self { source: source.clone(), bytes }
    }

    pub fn len(&self) -> u64 {
        self.bytes.end.saturating_sub(self.bytes.start)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Where a node stands in a plan: the root's name and the child numbers down to it. Nobody
/// writes one: [`Node::root`] and [`Node::child`] make them. Building the same description twice,
/// in one scan or in two, gives equal ids.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeId {
    root: Arc<[u8]>,
    path: Arc<[u32]>,
}

impl NodeId {
    pub fn path(&self) -> &[u32] {
        &self.path
    }

    pub fn root(&self) -> &[u8] {
        &self.root
    }

    /// Whether `self` is `other` or stands below it.
    pub fn is_within(&self, other: &NodeId) -> bool {
        self.root == other.root && self.path.starts_with(&other.path)
    }
}

impl Debug for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", String::from_utf8_lossy(&self.root))?;
        self.path.iter().try_for_each(|step| write!(f, "/{step}"))
    }
}

/// The n-th declaration of a node. Made only by [`Node::declare`], so two declarations cannot
/// share one and a format cannot write one. Read by the frontier (to key work) and by cores.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
pub struct Decl {
    node: NodeId,
    index: u32,
}

impl Decl {
    pub fn node(&self) -> &NodeId {
        &self.node
    }

    pub fn index(&self) -> u32 {
        self.index
    }
}

/// The place under which one plan node is built. A plan constructor hands each child builder the
/// `Node` of that child, and a builder calls [`Node::declare`] once for every cell and leaf, in
/// an order that depends only on what it describes.
#[derive(Debug)]
pub struct Node {
    id: NodeId,
    declared: AtomicU32,
}

impl Node {
    /// `name` says which plan this is for whoever opens it: a table and its snapshot, a file and
    /// its revision.
    pub fn root(name: impl Into<Arc<[u8]>>) -> Self {
        Self { id: NodeId { root: name.into(), path: Arc::from([]) }, declared: AtomicU32::new(0) }
    }

    /// The node of child `index`. Shapes number their children: a `Concat`'s i-th child and a
    /// `Struct`'s i-th field are `i`; a `Dict` has codes 0 and values 1, a `List` offsets 0 and
    /// elements 1; what an unopened node opens is 0.
    pub fn child(&self, index: u32) -> Self {
        let path = self.id.path.iter().copied().chain([index]).collect();
        Self { id: NodeId { root: Arc::clone(&self.id.root), path }, declared: AtomicU32::new(0) }
    }

    pub fn id(&self) -> &NodeId {
        &self.id
    }

    pub fn declare(&self) -> Decl {
        Decl { node: self.id.clone(), index: self.declared.fetch_add(1, Relaxed) }
    }

    /// How many declarations were made. A scope entered again must find the same number.
    pub fn declared(&self) -> u32 {
        self.declared.load(Relaxed)
    }
}

/// A bound expression of the query, by its number in the query's list. Written by the frontier,
/// which gives equal expressions one number.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
pub struct ExprId(pub u32);

/// The generation of a bound that a judgement was made under.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug, Default)]
pub struct Generation(pub u64);

/// What a piece of work is. Written by the frontier in a [`SlotSpec`], compared by the core.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum Work {
    /// A cell a format declared: a footer, an index, a child plan, evidence.
    Cell(Decl),
    /// The opening of a leaf, shared by every decode of it.
    Open(Decl),
    /// Rows of a leaf decoded under a selection.
    Decode(Decl),
    /// A decoded value reduced to a smaller selection.
    Narrow(Decl),
    /// An expression over the values of a node.
    Eval(NodeId, ExprId, Generation),
    /// The output of a region.
    Emit,
}

/// What identifies a value: the work, the rows of its node that it covers, and the selection it
/// was asked under. Equal keys are one value. Made by cores from a [`SlotSpec`] and an ask.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Key<K: Kinds> {
    pub work: Work,
    pub rows: Range<u64>,
    pub under: K::Selection,
}

/// A made value. Opaque to the core; recipes and the host know its type.
#[derive(Clone)]
pub struct Value(Arc<dyn Any + Send + Sync>);

impl Value {
    pub fn new<T: Any + Send + Sync>(value: T) -> Self {
        Self(Arc::new(value))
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

/// What a recipe sees, and nothing else: no query, bound, stock, worker, time or other format.
pub struct Inputs<'a, K: Kinds> {
    /// The rows of the slot, in its node's row domain.
    pub rows: Range<u64>,
    pub under: &'a K::Selection,
    /// One for each input of the slot, in order. `None` is an optional input that failed.
    pub values: Vec<Option<&'a Value>>,
    /// One for each span of the slot, then for each span of every `More` so far.
    pub bytes: Vec<K::Bytes>,
}

/// Pure and synchronous. Written by formats (cells, openings, decoding) and by the engine
/// (expressions, narrowing, emitting); run by the core.
pub type Recipe<K> = Arc<dyn for<'a> Fn(Inputs<'a, K>) -> Result<Step, <K as Kinds>::Error> + Send + Sync>;

/// A slot of a scope that an input names.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Input {
    /// [`Scope::at`] of a scope of the region.
    pub scope: u16,
    pub slot: u32,
    /// A failed required input fails its user at once. A failed optional one reads `None`.
    pub required: bool,
}

/// One slot of a scope: laid out when the scope is entered, asked later or never. An unasked
/// slot reads nothing and runs nothing. Written by the frontier, owned by the core.
pub struct SlotSpec<K: Kinds> {
    pub work: Work,
    pub rows: Range<u64>,
    pub inputs: Vec<Input>,
    pub spans: Vec<Span>,
    pub recipe: Recipe<K>,
}

/// The slots of one plan node, or of one region. A region enters scopes; a scope stays with a
/// region and with both halves of a cut as long as its rows meet theirs, and is freed with the
/// last of them. Written by the frontier, owned by the core.
pub struct Scope<K: Kinds> {
    /// The frontier's number for it, by which inputs and asks name it. Free to reuse once the
    /// scope it named no longer meets the region.
    pub at: u16,
    pub node: NodeId,
    pub rows: Range<u64>,
    pub slots: Vec<SlotSpec<K>>,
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

/// What a region does next. The core calls [`Frontier::next`] when a region starts, after
/// [`Ask::Enter`], and whenever slots the region asked have been made.
pub enum Ask<K: Kinds> {
    /// Lay out a scope. Its rows must lie inside the region's, so that no other region can enter
    /// the same node; `at` must not name a scope that still meets the region; inputs must name
    /// slots of this scope before their user, or of scopes the region holds.
    Enter(Scope<K>),
    /// Ask slots, each under a selection, inputs before their users. Every input of an asked
    /// slot must be asked. A slot is asked under one selection: asking it again under an equal
    /// one is the same ask, under another one an error.
    Slots(Vec<(u16, u32, K::Selection)>),
    /// Split the region at a row inside it. Each half starts with [`Frontier::split`]'s facts.
    Cut(u64),
    /// Close the region: its rows that passed, and the made slot to emit for them. `None` emits
    /// nothing. A failed slot fails the scan there.
    Close(K::Selection, Option<(u16, u32)>),
    /// Nothing to add until something asked is made. Legal only while a slot this region asked
    /// is unmade.
    Wait,
}

/// The engine above a core: it walks the plan, keeps what is known about a region's rows and
/// chooses. Shared by all workers; everything that changes is in `Facts`, which belongs to one
/// region and is touched only by the worker that holds it.
pub trait Frontier<K: Kinds>: Send + Sync {
    type Facts: Send;

    /// All rows of the scan and what is known before anything is read.
    fn open(&self) -> (Range<u64>, Self::Facts);

    /// The facts of both halves of a cut of `region` at `at`.
    fn split(&self, region: &Region, facts: Self::Facts, at: u64) -> (Self::Facts, Self::Facts);

    fn next(&self, region: &Region, facts: &mut Self::Facts, made: &[Made<'_, K>]) -> Ask<K>;
}

/// Rows and their value, in the order of rows if the scan is ordered. Read by the host.
pub struct Batch<K: Kinds> {
    pub rows: K::Selection,
    pub value: Value,
}

/// A read in flight. Made by a core with the time of issue, owned by the device until it lands:
/// the host gives it back to the core with the bytes and the time, which is what the link's
/// latency and bandwidth are measured from.
#[derive(Debug)]
pub struct Read {
    pub span: Span,
    pub issued_ns: u64,
    pub(crate) ticket: u64,
}

impl Read {
    /// The core's number for this flight.
    pub fn ticket(&self) -> u64 {
        self.ticket
    }
}

/// The host's side of I/O. A core submits the reads of one turn in one call and never waits.
pub trait Device {
    fn submit(&mut self, reads: Vec<Read>);
}
