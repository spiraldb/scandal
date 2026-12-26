//! Plan nodes named by where they stand.
//!
//! No format writes an identity. The root is named by who opens the plan, and a child is its
//! parent's path and a number: the i-th child of a concat, the i-th field of a struct, the values
//! below a validity 0, its flags 1 and both as one plan 2, the codes of a dictionary 0 and its values 1, the plan that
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

use std::sync::Arc;

use scandal_next_core::seam::{Decl, Node, NodeId};
use vortex_error::{VortexResult, vortex_bail};

use crate::plan::{AnyCell, Need, Plan, Shape};

/// The cells that a node declares, and those of the nodes above it.
struct Frame {
    cells: Vec<(Arc<dyn AnyCell>, Decl)>,
    above: Option<Arc<Frame>>,
}

impl Frame {
    fn find(&self, cell: &Arc<dyn AnyCell>) -> Option<&Decl> {
        let same = |(other, _): &&(Arc<dyn AnyCell>, Decl)| std::ptr::addr_eq(Arc::as_ptr(other), Arc::as_ptr(cell));
        self.cells.iter().find(same).map(|(_, decl)| decl).or_else(|| self.above.as_ref()?.find(cell))
    }
}

/// A plan node where it stands. `start` is the row of its domain at which its first row is: an
/// address of the root for a node above the columns, a row of the group for a column.
pub struct Placed<const R: bool = true> {
    pub plan: Arc<Plan<R>>,
    pub start: u64,
    node: Arc<Node>,
    own: Decl,
    valid: Decl,
    frame: Arc<Frame>,
}

impl<const R: bool> Clone for Placed<R> {
    fn clone(&self) -> Self {
        Self { plan: Arc::clone(&self.plan), start: self.start, node: Arc::clone(&self.node), own: self.own, valid: self.valid, frame: Arc::clone(&self.frame) }
    }
}

impl Placed {
    /// `name` is given by who opens the plan, such as a table and its snapshot.
    pub fn root(name: &[u8], plan: Arc<Plan>) -> Self { Self::new(Node::root(name), plan, 0, None) }
}

impl<const R: bool> Placed<R> {
    fn new(node: Node, plan: Arc<Plan<R>>, start: u64, above: Option<Arc<Frame>>) -> Self {
        let mut frame = Frame { cells: vec![], above };
        let mut users: Vec<Arc<dyn AnyCell>> = plan.held().to_vec();
        // A cell that a node above holds too is that node's.
        for cell in plan.held() {
            if frame.find(cell).is_none() { frame.cells.push((Arc::clone(cell), node.declare())); }
        }
        let (own, valid) = (node.declare(), node.declare());
        let mut needs: Vec<Need> = match plan.shape() {
            Shape::Unopened(cell) => vec![Need::Value(cell.erase())],
            Shape::Packed(cell) => vec![Need::Value(cell.erase())],
            Shape::Leaf(leaf) => leaf.inputs().to_vec(),
            _ => vec![],
        };
        // The needs of the node's work, then of each cell in the order it was declared.
        let mut next = 0;
        loop {
            for need in needs.drain(..) {
                let Need::Value(cell) = need else { continue };
                if frame.find(&cell).is_none() {
                    frame.cells.push((Arc::clone(&cell), node.declare()));
                    users.push(cell);
                }
            }
            let Some(user) = users.get(next) else { break };
            needs.extend(user.inputs().iter().cloned());
            next += 1;
        }
        Self { plan, start, node: Arc::new(node), own, valid, frame: Arc::new(frame) }
    }

    pub fn id(&self) -> NodeId { self.node.id() }
    /// The declaration of the node's own work: opening and decoding a leaf, or putting together
    /// what is below it.
    pub fn own(&self) -> Decl { self.own }
    /// The declaration of whether each row of the node is null, when that is asked alone.
    pub fn valid(&self) -> Decl { self.valid }
    /// The declaration of a cell that this node or its work needs.
    pub fn declared(&self, cell: &Arc<dyn AnyCell>) -> VortexResult<Decl> {
        match self.frame.find(cell) {
            Some(decl) => Ok(*decl),
            None => vortex_bail!("a cell that {:?} does not need was asked of it", self.id()),
        }
    }

    fn below<const C: bool>(&self, index: usize, plan: Arc<Plan<C>>, start: u64) -> VortexResult<Placed<C>> {
        Ok(Placed::new(self.node.child(u32::try_from(index)?), plan, start, Some(Arc::clone(&self.frame))))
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
        self.below(index, self.plan.field(index)?, if R { 0 } else { self.start })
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
        self.below(1, Arc::clone(deleted), 0)
    }

    /// The values and the validity as one plan, where the node has it. It is read in their place by
    /// whoever reads a column from one sequence of leaves.
    pub fn joined(&self) -> VortexResult<Option<Placed<false>>> {
        let Shape::Validity { joined, .. } = self.plan.shape() else { vortex_bail!("{:?} is no validity", self.id()) };
        joined.as_ref().map(|plan| self.below(2, Arc::clone(plan), self.start)).transpose()
    }

    /// The codes of a dictionary, which have the node's rows, and its values, which are rows of
    /// their own.
    pub fn dictionary(&self) -> VortexResult<(Placed<false>, Placed<false>)> {
        let Shape::Dict { codes, values } = self.plan.shape() else { vortex_bail!("{:?} is no dictionary", self.id()) };
        Ok((self.below(0, Arc::clone(codes), self.start)?, self.below(1, Arc::clone(values), 0)?))
    }
}
