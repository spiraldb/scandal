//! Plan nodes named by where they stand.
//!
//! No format writes an identity. The root is named by who opens the plan, and a child is its
//! parent's path and a number: the i-th child of a concat, the i-th field of a struct, the values
//! below a validity 0 and its flags 1, the codes of a dictionary 0 and its values 1, the plan that
//! the cell of an unopened or packed node opens 0, and below a node of deletes the plan 0 and the
//! flags 1.
//!
//! A node's declarations are counted the same way each time it is placed: the cells it holds, in
//! the order of [`Plan::holding`], then the node's own work, then its validity alone, then each
//! cell that its own work or a held cell needs and that no node above declares. A lazy child built
//! twice, a plan opened twice and a second scan give equal [`Decl`]s.
//!
//! A need still names its cell by an `Arc`. Placing a node resolves that reference to the
//! declaration, and nothing else here compares an allocation.

use std::sync::{Arc, OnceLock};
use std::ops::Range;
use smallvec::SmallVec;
use scandal::kernel::RowSet;
use crate::fields::Path;
use scandal_next_core::seam::Span;

use scandal_next_core::seam::{Decl, Node, NodeId};
use vortex_error::{VortexResult, vortex_bail};

use crate::plan::{AnyCell, Need, Plan, Shape};

/// The cells that a node declares, and those of the nodes above it.
#[derive(Clone)]
pub(crate) struct Frame {
    // Only a node with late cell declarations needs a shared counter.
    dynamic: Option<Arc<Node>>,
    pub rows: Range<u64>,
    pub own: Decl,
    valid: Decl,
    cells: SmallVec<[(Arc<dyn AnyCell>, Decl);1]>,
    above: Option<Arc<Frame>>,
}

impl Frame {
    pub(crate) fn declare(&self) -> Decl {
        self.dynamic.as_ref().expect("late declaration on a fixed leaf").declare()
    }

    pub(crate) fn continuation(&mut self) {
        let node = self.own.node().child(0);
        self.own = node.declare();
        self.valid = node.declare();
        self.dynamic = Some(Arc::new(node));
    }

    fn register(&mut self, node:&Node, cell:&Arc<dyn AnyCell>) {
        if self.find(cell).is_none() { self.cells.push((cell.clone(),node.declare())); }
    }

    fn inputs(&mut self, node:&Node, needs:&[Need]) {
        for need in needs {
            if let Need::Value(cell) = need { self.register(node,cell); }
        }
    }

    pub(crate) fn find(&self, cell: &Arc<dyn AnyCell>) -> Option<&Decl> {
        let same = |(other, _): &&(Arc<dyn AnyCell>, Decl)| std::ptr::addr_eq(Arc::as_ptr(other), Arc::as_ptr(cell));
        self.cells.iter().find(same).map(|(_, decl)| decl).or_else(|| self.above.as_ref()?.find(cell))
    }
}

/// An occurrence in root coordinates. Only a dictionary values edge
/// starts a new domain. Children are sparse, ordered by physical edge.
/// The declaration frame can be lent to work without cloning the walk.
#[derive(Clone)]
pub struct Placed<const R: bool = true> {
    pub plan: Arc<Plan<R>>,
    pub start: u64,
    pub(crate) at: Frame,
    // A shared parent link exists only when descendants can name cells.
    scope: OnceLock<Arc<Frame>>,
    pub(crate) path: Option<Path>,
    pub(crate) pending: RowSet,
    pub(crate) children: Vec<(usize,Placed<false>)>,
    pub(crate) price: OnceLock<(Vec<Span>,Vec<Arc<dyn AnyCell>>)>,
}

impl Placed {
    /// `name` is given by who opens the plan, such as a table and its snapshot.
    pub fn root(name: &[u8], plan: Arc<Plan>) -> Self { Self::new(Node::root(name), plan, 0, None) }
}

impl<const R: bool> Placed<R> {
    pub(crate) fn new(node: Node, plan: Arc<Plan<R>>, start: u64, above: Option<Arc<Frame>>) -> Self {
        let mut cells = SmallVec::new();
        // A cell that a node above holds too is that node's.
        for cell in plan.held() {
            if above.as_ref().and_then(|f| f.find(cell)).is_none()
                && !cells.iter().any(|(c,_)| Arc::ptr_eq(c,cell)) {
                cells.push((cell.clone(),node.declare()));
            }
        }
        let mut frame = Frame {
            own: node.declare(), valid: node.declare(), rows: start..start + plan.rows(),
            dynamic:None, cells, above,
        };
        // Held cells precede newly encountered dependencies. The latter
        // are already in declaration order, so use the frame as the queue.
        let mut next = frame.cells.len();
        match plan.shape() {
            Shape::Unopened(cell) => frame.register(&node,&cell.erase()),
            Shape::Packed(cell) => frame.register(&node,&cell.erase()),
            Shape::Leaf(leaf) => frame.inputs(&node,leaf.inputs()),
            _ => {}
        }
        for held in plan.held() { frame.inputs(&node,held.inputs()); }
        while let Some((cell,_)) = frame.cells.get(next) {
            let cell = cell.clone();
            frame.inputs(&node,cell.inputs());
            next += 1;
        }
        if !matches!(plan.shape(),Shape::Leaf(_)) || !plan.evidence().is_empty() || plan.refinement().is_some() {
            frame.dynamic = Some(Arc::new(node));
        }
        Self { plan, start, at:frame, scope:OnceLock::new(), path: None, pending: RowSet::empty(),
            children: vec![], price: OnceLock::new() }
    }

    pub fn id(&self) -> NodeId { self.at.own.node() }
    /// The declaration of the node's own work: opening and decoding a leaf, or putting together
    /// what is below it.
    pub fn own(&self) -> Decl { self.at.own }
    /// The declaration of whether each row of the node is null, when that is asked alone.
    pub fn valid(&self) -> Decl { self.at.valid }
    /// The declaration of a cell that this node or its work needs.
    pub fn declared(&self, cell: &Arc<dyn AnyCell>) -> VortexResult<Decl> {
        match self.at.find(cell) {
            Some(decl) => Ok(*decl),
            None => vortex_bail!("a cell that {:?} does not need was asked of it", self.id()),
        }
    }

    pub(crate) fn below<const C: bool>(&self, index: usize, plan: Arc<Plan<C>>, start: u64) -> VortexResult<Placed<C>> {
        let above = if self.at.cells.is_empty() { self.at.above.clone() }
            else { Some(self.scope.get_or_init(|| Arc::new(self.at.clone())).clone()) };
        Ok(Placed::new(self.id().child(u32::try_from(index)?),plan,start,above))
    }

    /// A child of a concat.
    pub fn piece(&self, index: usize) -> VortexResult<Self> {
        let Shape::Concat { row_ends, .. } = self.plan.shape() else { vortex_bail!("{:?} is no concat", self.id()) };
        let child = self.plan.get(index)?;
        let start = self.start + row_ends[index] - child.rows();
        self.below(index, child, start)
    }

    /// The plan that the cell of an unopened or packed node gave.
    pub fn opened(&self, plan: Arc<Plan<R>>) -> VortexResult<Self> {
        self.below(0, self.plan.refined(plan)?, self.start)
    }

    /// A field of a struct. Its rows are those of the struct.
    pub fn field(&self, index: usize) -> VortexResult<Placed<false>> {
        self.below(index, self.plan.field(index)?, self.start)
    }

    /// The values below a validity and its flags. Both have the node's rows.
    pub fn nullable(&self) -> VortexResult<(Placed<false>, Placed<false>)> {
        let Shape::Validity { child, valid, .. } = self.plan.shape() else { vortex_bail!("{:?} is no validity", self.id()) };
        Ok((self.below(0, Arc::clone(child), self.start)?, self.below(1, Arc::clone(valid), self.start)?))
    }

    /// The plan below a node of deletes, which has the node's rows.
    pub fn kept(&self) -> VortexResult<Self> {
        let Shape::Deletes { child, .. } = self.plan.shape() else { vortex_bail!("{:?} has no deletes", self.id()) };
        self.below(0, Arc::clone(child), self.start)
    }

    /// The flags of a node of deletes: a column with one row for each row of the node.
    pub fn deleted(&self) -> VortexResult<Placed<false>> {
        let Shape::Deletes { deleted, .. } = self.plan.shape() else { vortex_bail!("{:?} has no deletes", self.id()) };
        self.below(1, Arc::clone(deleted), self.start)
    }

    /// The codes of a dictionary, which have the node's rows, and its values, which are rows of
    /// their own.
    pub fn dictionary(&self) -> VortexResult<(Placed<false>, Placed<false>)> {
        let Shape::Dict { codes, values } = self.plan.shape() else { vortex_bail!("{:?} is no dictionary", self.id()) };
        Ok((self.below(0, Arc::clone(codes), self.start)?, self.below(1, Arc::clone(values), 0)?))
    }
}
