//! What a region knows of the slots it has laid out, and how a node names what it reads and
//! takes.

use std::collections::HashMap;
use std::ops::Range;

use scandal_next_core::seam::{Decl, Input, NodeId, Value};
use vortex_array::ArrayRef;
use vortex_error::{VortexResult, vortex_err};
use vortex_mask::Mask;

use super::list::Elements;
use super::{Placed, Rows};
use crate::plan;

/// A scope's number and a slot in it.
pub(super) type Id = (u16, u32);

/// What the frontier keeps of a slot: what is asked before it, and the selection it is asked
/// under when that is not the region's.
#[derive(Clone)]
pub(super) struct Laid {
    pub inputs: Vec<Id>,
    pub whole: Option<Rows>,
}

/// What a region knows of the scopes it holds.
#[derive(Clone, Default)]
pub(super) struct Known {
    pub cells: HashMap<Decl, Id>,
    /// The slots that open leaves.
    pub opens: HashMap<Decl, Id>,
    /// The slots that decode, by what they decode, its rows and the selection they are asked under.
    pub decoded: HashMap<(Decl, Range<u64>, Rows), Id>,
    pub laid: HashMap<Id, Laid>,
    /// The plans that the cells of unopened and packed nodes gave.
    pub opened: HashMap<NodeId, plan::Value>,
    /// Which elements the lists of a selection hold, by the slot that said so.
    pub within: HashMap<Id, Elements>,
}

/// What a region must see made before it can lay out what is below a node.
#[derive(Clone, Copy)]
pub(super) enum Gate {
    /// The cell of an unopened or packed node, which gives the plan below it.
    Plan(NodeId),
    /// Which elements the lists of a selection hold.
    Elements,
}

impl Known {
    /// Takes in what a gate's slot gave.
    pub fn learn(&mut self, gate: Gate, id: Id, value: Option<&Value>) -> VortexResult<()> {
        match gate {
            Gate::Plan(node) => drop(self.opened.insert(node, held(value)?)),
            Gate::Elements => {
                let elements = value.and_then(|value| value.downcast_ref::<Elements>()).ok_or_else(|| vortex_err!("a list's slot gave no elements"))?;
                self.within.insert(id, elements.clone());
            }
        }
        Ok(())
    }
}

/// The rows that a column is read for. They are addresses, and `first` is the address of the
/// row that the node's `start` counts from. `region` says that they are what the region has
/// left, under which its slots are then asked. Rows of another domain, the values of a
/// dictionary or the elements of lists, are asked under `rows` themselves.
#[derive(Clone, Copy)]
pub(super) struct Of<'a> {
    pub first: u64,
    pub rows: &'a Rows,
    pub region: bool,
}

impl<'a> Of<'a> {
    pub fn region(first: u64, rows: &'a Rows) -> Self { Self { first, rows, region: true } }
    /// Rows of a domain of their own, which count from 0.
    pub fn own(rows: &'a Rows) -> Self { Self { first: 0, rows, region: false } }
    /// The addresses of `rows` of a node.
    pub fn address<const R: bool>(&self, node: &Placed<R>, rows: &Range<u64>) -> Range<u64> {
        self.first + node.start + rows.start..self.first + node.start + rows.end
    }
    /// The selection its slots are asked under, if not the region's.
    pub fn whole(&self) -> Option<Rows> { (!self.region).then(|| self.rows.clone()) }
}

/// An input of a node's own slot, named when the slot is laid out. The recipe takes it by this
/// name and never by where it stands among the others, so an input that a node may or may not
/// have (a validity, the sizes of a list) cannot be taken for its neighbour.
#[derive(Clone, Copy)]
pub(super) struct Part(usize);

impl Part {
    pub fn of(self, arrays: &[ArrayRef]) -> VortexResult<ArrayRef> {
        arrays.get(self.0).cloned().ok_or_else(|| vortex_err!("input {} of a node is missing", self.0))
    }
}

/// The inputs of a node's own slot. None is a child whose plan is not open yet.
#[derive(Default)]
pub(super) struct Parts(Vec<Option<Id>>);

impl Parts {
    pub fn add(&mut self, id: Option<Id>) -> Part {
        self.0.push(id);
        Part(self.0.len() - 1)
    }

    /// The one input there is, if there is but one. None in it is a child whose plan is not open.
    pub fn only(&self) -> Option<Option<Id>> {
        match self.0.as_slice() {
            [one] => Some(*one),
            _ => None,
        }
    }

    /// The slots, if every one is laid out.
    pub fn ids(self) -> Option<Vec<Id>> { self.0.into_iter().collect() }
}

pub(super) fn input(id: &Id) -> Input { Input { scope: id.0, slot: id.1, required: true } }

/// A cell's or an opened leaf's value.
pub(super) fn held(value: Option<&Value>) -> VortexResult<plan::Value> {
    value.and_then(|value| value.downcast_ref::<plan::Value>()).cloned().ok_or_else(|| vortex_err!("an input holds no value of a cell"))
}

pub(super) fn array(value: Option<&Value>) -> VortexResult<ArrayRef> {
    value.and_then(|value| value.downcast_ref::<ArrayRef>()).cloned().ok_or_else(|| vortex_err!("an input holds no array"))
}

/// One entry for each of the rows whose addresses are `abs`: those that are selected.
pub(super) fn mask(under: &Rows, abs: &Range<u64>) -> VortexResult<Mask> {
    let len = usize::try_from(abs.end - abs.start)?;
    Ok(under.set().slice_to_mask(abs.clone()).unwrap_or_else(|| Mask::new_false(len)))
}
