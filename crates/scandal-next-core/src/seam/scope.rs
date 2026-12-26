//! Scopes: slots as plain data in flat lists, and one owner of their recipes.

use std::ops::Range;

use super::{Kinds, Name, NodeId, Source, Span, Step, Value, Work};

/// A slot of a scope that an input names.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Input {
    /// [`Layout::at`] of a scope of the region.
    pub scope: u16,
    pub slot: u32,
    /// A failed required input fails its user at once. A failed optional one reads `None`.
    pub required: bool,
}

/// What a recipe sees, and nothing else: no query, bound, stock, worker, time or other format.
/// Everything is lent by the core for the call.
pub struct Inputs<'a, K: Kinds> {
    /// The rows of the slot, in its node's row domain.
    pub rows: Range<u64>,
    /// Borrowed for this call only. A later call may run on another worker.
    pub scratch: &'a mut K::Scratch,
    pub under: &'a K::Selection,
    /// One for each input of the slot, in order. `None` is an optional input that failed.
    pub values: &'a [Option<&'a Value>],
    /// One for each span of the slot, then for each span of every `More` so far.
    pub bytes: &'a [K::Bytes],
}

/// The recipes of one scope, by slot. Pure and synchronous. The frontier gives one owner for
/// the whole scope, so that a slot is plain data and running one copies nothing: what a recipe
/// needs of a description it borrows from this owner.
pub trait Recipes<K: Kinds>: Send + Sync {
    fn run(&self, slot: u32, inputs: Inputs<'_, K>) -> Result<Step, K::Error>;
}

/// One slot: laid out when its scope is entered, asked later or never. An unasked slot reads
/// nothing and runs nothing.
#[derive(Clone, Copy, Debug)]
pub struct Slot<'a> {
    pub(crate) ahead: &'a [(Span,f64)],
    /// A purchase of evidence by the frontier.
    pub evidence: bool,
    /// All possible users in root coordinates. Independent of the work domain.
    pub reach: &'a Range<u64>,
    pub(crate) aliased: bool,
    pub work: Work,
    pub rows: &'a Range<u64>,
    pub inputs: &'a [Input],
    pub spans: &'a [Span],
}

#[derive(Clone)]
struct Laid {
    evidence: bool,
    reach: Option<Range<u64>>,
    work: Work,
    rows: Range<u64>,
    /// The ends of its inputs and spans in the scope's lists. They start where the slot before ends.
    inputs: u32,
    spans: u32,
}

/// The slots of one plan node, or of one region, without their recipes. Written by the frontier.
#[derive(Clone)]
pub struct Layout {
    pub structure: bool,
    /// Optional ranges held by the first byte consumer of this layout.
    /// No result depends on their arrival.
    pub ahead: Vec<(Span,f64)>,
    sealed: bool,
    at: u16,
    node: NodeId,
    rows: Range<u64>,
    slots: Vec<Laid>,
    inputs: Vec<Input>,
    spans: Vec<Span>,
    /// The sources it brings, with the ends of object and revision in `names`.
    sources: Vec<(Source, u32, u32)>,
    names: Vec<u8>,
}

fn end(len: usize) -> u32 { u32::try_from(len).unwrap_or(u32::MAX) }
fn at(end: u32) -> usize { usize::try_from(end).unwrap_or(usize::MAX) }

impl Layout {
    /// `at` is the frontier's number for the scope, by which inputs and asks name it. It is free
    /// to use again once the scope it named no longer meets the region.
    pub fn new(at: u16, node: NodeId, rows: Range<u64>) -> Self {
        Self { ahead: vec![], structure: false, sealed: false, at, node, rows, slots: vec![], inputs: vec![], spans: vec![], sources: vec![], names: vec![] }
    }

    /// Grow a scope as its dependencies determine the last user.
    /// Set the extent before declaring any shared reaches.
    pub fn extend_to(&mut self, end: u64) {
        assert!(end >= self.rows.end);
        assert!(self.slots.iter().all(|s| s.reach.as_ref().is_none_or(|r| end <= r.end)));
        self.rows.end = end;
    }

    /// Adds a slot and gives its number. Inputs name slots laid out before it, here or in a
    /// scope that the region holds.
    #[inline]
    pub fn slot(&mut self, work: Work, rows: Range<u64>, inputs: &[Input], spans: &[Span]) -> u32 {
        self.slot_with_inputs(work,rows,inputs.iter().copied(),spans)
    }

    /// Append generated dependencies directly to the scope's flat list.
    #[inline]
    pub fn slot_with_inputs(&mut self, work: Work, rows: Range<u64>, inputs: impl Iterator<Item=Input>, spans: &[Span]) -> u32 {
        self.inputs.extend(inputs);
        self.spans.extend_from_slice(spans);
        self.slots.push(Laid { evidence: false, reach: None, work, rows, inputs: end(self.inputs.len()), spans: end(self.spans.len()) });
        end(self.slots.len() - 1)
    }

    /// Reserve a run of slots whose length is already known at placement.
    pub fn reserve(&mut self, additional: usize) { self.slots.reserve(additional); }

    pub fn spans(&self) -> &[Span] { &self.spans }

    /// Placement certifies a unique declaration for each local position and
    /// that no further cuts are legal below this point.
    pub fn seal(&mut self) { self.sealed = true; }
    pub fn sealed(&self) -> bool { self.sealed }

    /// An admitted evidence slot may yield device capacity to direct needs.
    /// Like any other slot, it costs nothing before an explicit ask.
    pub fn evidence(&mut self, slot: u32) { self.slots[at(slot)].evidence = true; }

    /// Declare a shared key, even when its aliases have the same scope rows.
    pub fn reach(&mut self, slot: u32, users: Range<u64>) {
        assert!(users.start <= self.rows.start && self.rows.end <= users.end);
        self.slots[at(slot)].reach = Some(users);
    }

    /// Brings a source: the scope that names the node below which its bytes are read, a file
    /// or a table, says here what the device needs to read it. A span may name a source only
    /// while a scope that brings it is held, by its own region or by one its rows lie inside,
    /// so the name is given once for a file and not for each page. The name leaves with the
    /// scope.
    #[inline]
    pub fn source(&mut self, name: Name<'_>) -> Source {
        self.names.extend_from_slice(name.object);
        let object = end(self.names.len());
        self.names.extend_from_slice(name.revision);
        let source = name.source();
        self.sources.push((source, object, end(self.names.len())));
        source
    }

    /// The sources this scope brings.
    pub fn sources(&self) -> impl Iterator<Item = (Source, Name<'_>)> {
        let mut from = 0;
        self.sources.iter().map(move |&(source, object, revision)| {
            let name = Name { object: &self.names[at(from)..at(object)], revision: &self.names[at(object)..at(revision)] };
            from = revision;
            (source, name)
        })
    }

    #[inline]
    pub fn at(&self) -> u16 { self.at }
    pub fn node(&self) -> NodeId { self.node }
    pub fn rows(&self) -> &Range<u64> { &self.rows }
    pub fn len(&self) -> usize { self.slots.len() }
    pub fn is_empty(&self) -> bool { self.slots.is_empty() }

    pub(crate) fn private(&self) -> bool {
        self.sealed && self.slots.iter().all(|s| s.reach.is_none())
    }

    #[inline]
    pub fn get(&self, slot: u32) -> Option<Slot<'_>> {
        let at = usize::try_from(slot).ok()?;
        let laid = self.slots.get(at)?;
        let before = at.checked_sub(1).and_then(|before| self.slots.get(before));
        Some(Slot {
            ahead: if laid.spans != 0 && before.is_none_or(|s| s.spans == 0) { &self.ahead } else { &[] },
            evidence: laid.evidence,
            reach: laid.reach.as_ref().unwrap_or(&self.rows),
            aliased: laid.reach.is_some(),
            work: laid.work,
            rows: &laid.rows,
            inputs: self.inputs.get(self::at(before.map_or(0, |b| b.inputs))..self::at(laid.inputs))?,
            spans: self.spans.get(self::at(before.map_or(0, |b| b.spans))..self::at(laid.spans))?,
        })
    }

    /// The scope, with the owner of its recipes.
    pub fn with<K: Kinds>(self, recipes: Box<dyn Recipes<K>>) -> Scope<K> {
        Scope { layout: self, recipes }
    }
}

/// A region enters scopes. A scope stays with a region and with both halves of a cut as long as
/// its rows meet theirs, and is freed with the last of them, with the names of its sources. An
/// asked slot is kept, with its key, its value and the bytes that no other slot asked for, by
/// three owners and goes with the last: the scopes that hold it, each while a region holds the
/// scope; every unmade slot that was bound to it; and its declared reach, while an open region
/// meets it. Written by the frontier, owned by the core.
pub struct Scope<K: Kinds> {
    layout: Layout,
    recipes: Box<dyn Recipes<K>>,
}

impl<K: Kinds> Scope<K> {
    #[inline]
    pub fn layout(&self) -> &Layout { &self.layout }

    #[inline]
    pub fn run(&self, slot: u32, inputs: Inputs<'_, K>) -> Result<Step, K::Error> {
        self.recipes.run(slot, inputs)
    }
}
