//! Identities. All are plain values: comparing, hashing and copying one touches no memory that
//! another worker writes.

use std::fmt::{self, Debug};
use std::ops::Range;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};

use super::Kinds;

/// One step of a 128-bit digest. For a fixed word it is a bijection of the state, so two
/// children of one node never meet.
fn mix(state: u128, word: u64) -> u128 {
    let x = state ^ u128::from(word);
    let x = (x ^ (x >> 67)).wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835);
    let x = (x ^ (x >> 59)).wrapping_mul(0xD6E8_FEB8_6659_FD93_C2B2_AE3D_27D4_EB4F);
    x ^ (x >> 64)
}

/// The length, then the bytes eight at a time. Not cryptographic: the names of one scan come
/// from one table, and a table that forges a collision confuses only its own scan.
#[inline]
fn digest(seed: u128, bytes: &[u8]) -> u128 {
    let mut state = mix(seed, u64::try_from(bytes.len()).unwrap_or(u64::MAX));
    for chunk in bytes.chunks(8) {
        let mut word = [0; 8];
        word[..chunk.len()].copy_from_slice(chunk);
        state = mix(state, u64::from_le_bytes(word));
    }
    state
}

/// One revision of one object, as a digest of its [`Name`]: bytes of two revisions never mix.
/// Spans carry it, and the core compares nothing else. Made by whoever knows the name: the host
/// for the files it lists, a format for the files that a recipe finds.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Source(u128);

impl Source {
    #[inline]
    pub fn new(object: &[u8], revision: &[u8]) -> Self {
        Self(digest(digest(0x5a, object), revision))
    }
}

/// What a device needs to read a source. Written by the frontier in the scope that brings the
/// source (`Layout::source`), kept by the core as long as that scope, lent to the device.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Name<'a> {
    pub object: &'a [u8],
    pub revision: &'a [u8],
}

impl Name<'_> {
    #[inline]
    pub fn source(&self) -> Source {
        Source::new(self.object, self.revision)
    }
}

impl Debug for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "source {:032x}", self.0)
    }
}

/// Bytes of a source. Written by formats, read by the core and the device.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Span {
    pub source: Source,
    pub bytes: Range<u64>,
}

impl Span {
    pub fn new(source: Source, bytes: Range<u64>) -> Self {
        Self { source, bytes }
    }

    pub fn len(&self) -> u64 {
        self.bytes.end.saturating_sub(self.bytes.start)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Where a node stands in a plan, as a digest of the root's name and the child numbers down to
/// it. Nobody writes one: [`Node::root`] and [`Node::child`] make them. Building the same
/// description twice, in one scan or in two, gives equal ids.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeId(u128);

impl NodeId {
    /// Descending to a new occurrence needs only the parent's identity.
    pub fn child(self, index: u32) -> Node {
        Node { id: Self(mix(self.0, u64::from(index))), declared: AtomicU32::new(0) }
    }
}

impl Debug for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "node {:032x}", self.0)
    }
}

/// The n-th declaration of a node. Made only by [`Node::declare`], so two declarations cannot
/// share one and a format cannot write one. Read by the frontier (to key work) and by cores.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
pub struct Decl {
    node: NodeId,
    index: u32,
}

impl Decl {
    pub fn node(&self) -> NodeId {
        self.node
    }

    pub fn index(&self) -> u32 {
        self.index
    }
}

/// The place under which one plan node is built. Whoever walks or builds a plan hands each child
/// the `Node` of that child and calls [`Node::declare`] once for every cell and leaf, in an order
/// that depends only on what is described.
#[derive(Debug)]
pub struct Node {
    id: NodeId,
    declared: AtomicU32,
}

impl Node {
    /// `name` says which plan this is for whoever opens it: a table and its snapshot, a file and
    /// its revision.
    pub fn root(name: &[u8]) -> Self {
        Self { id: NodeId(digest(0xa5, name)), declared: AtomicU32::new(0) }
    }

    /// The node of child `index`. Shapes number their children: a concat's i-th child and a
    /// struct's i-th field are `i`, with the struct's validity after its last field; a dictionary
    /// has codes 0 and values 1; a list has offsets 0, elements 1, validity 2 and sizes 3; what
    /// an unopened node opens is 0.
    pub fn child(&self, index: u32) -> Self {
        self.id.child(index)
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn declare(&self) -> Decl {
        Decl { node: self.id, index: self.declared.fetch_add(1, Relaxed) }
    }

    /// How many declarations were made. A node placed again must find the same number.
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

/// What a piece of work is. Written by the frontier in a slot, compared by the core.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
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
/// was asked under. Equal keys are one value. Made by cores from a slot and an ask.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Key<K: Kinds> {
    pub work: Work,
    pub rows: Range<u64>,
    pub under: K::Selection,
}
