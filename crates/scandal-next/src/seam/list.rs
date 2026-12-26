//! Lays out lists in three steps, each a slot or more: where the lists of the selected rows
//! begin and end, then which elements those are, then the elements and the lists made of them.
//!
//! The second is a gate. Which elements are read is known only when the offsets are made, so a
//! region asks for it alone and lays out the elements when it has the answer. No element of a
//! list that is not selected is asked for, and none at all if only offsets are wanted.

use std::ops::Range;

use scandal::kernel::RowSet;
use scandal_next_core::seam::{Selection, Value};
use scandal_next_list::{Mapping, boundaries};
use vortex_array::arrays::{ListArray, ListViewArray, PrimitiveArray};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, match_each_integer_ptype};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::known::{Gate, Id, Of, Parts, array, input};
use super::lay::Lay;
use super::{Placed, Rows};

/// The elements that the lists of a selection hold, and where each list is among them.
#[derive(Clone)]
pub(super) struct Elements {
    /// Rows of the elements, each once however many lists hold it.
    pub rows: Rows,
    /// Among `rows` in their order: where each list begins and, without sizes, a last one for
    /// where the last list ends.
    offsets: ArrayRef,
    sizes: Option<ArrayRef>,
}

/// Offsets or sizes as counts of elements.
fn counts(array: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Vec<u64>> {
    let array = array.clone().execute::<PrimitiveArray>(ctx)?;
    match_each_integer_ptype!(array.ptype(), |T| {
        array.as_slice::<T>().iter().map(|&count| u64::try_from(count).map_err(|_| vortex_err!("a list has the offset or size {count}"))).collect()
    })
}

impl Elements {
    /// `offsets` and `sizes` are those of `lists` only: an offset for each list and one more
    /// after each run of lists, or with sizes an offset and a size for each list.
    fn of(lists: &RowSet, offsets: &ArrayRef, sizes: Option<&ArrayRef>, elements: u64, ctx: &mut ExecutionCtx) -> VortexResult<Self> {
        let offsets = counts(offsets, ctx)?;
        let sizes = sizes.map(|sizes| counts(sizes, ctx)).transpose()?;
        let mapping = match &sizes {
            Some(sizes) => Mapping::Views { offsets: &offsets[..], sizes: &sizes[..] },
            None => Mapping::Offsets(&offsets[..]),
        };
        let resolved = mapping.resolve_packed(lists, None, elements).map_err(|error| vortex_err!("the offsets of the lists {lists:?} are wrong: {error:?}"))?;
        let primitive = |counts: Vec<u64>| PrimitiveArray::from_iter(counts).into_array();
        let (offsets, sizes) = match sizes.is_some() {
            true => {
                let (starts, sizes): (Vec<u64>, Vec<u64>) = resolved.lists().map(|list| (list.elements().start, list.elements().end - list.elements().start)).unzip();
                (primitive(starts), Some(primitive(sizes)))
            }
            false => (primitive(resolved.new_offsets().map_err(|error| vortex_err!("{error:?}"))?), None),
        };
        Ok(Self { rows: Rows::new(resolved.rows().clone()), offsets, sizes })
    }
}

impl Lay<'_> {
    /// The slot whose value is the lists of the node's selected `rows`. None while the elements
    /// they hold are not known, which is then a gate.
    pub(super) fn list(&mut self, node: &Placed<false>, rows: Range<u64>, of: Of<'_>) -> VortexResult<Option<Id>> {
        let (offsets, elements, sizes) = node.list()?;
        let (abs, whole, count) = (of.address(node, &rows), of.whole(), elements.plan.rows());
        let key = (node.within(), rows.clone(), of.rows.clone());
        let within = match self.known.decoded.get(&key) {
            Some(id) => *id,
            None => {
                // A plan below the offsets is opened first, as for any column. After that the
                // offsets are laid out even in a probe, since the elements wait for them.
                let (gates, probe) = (self.gates.len(), std::mem::replace(&mut self.probe, false));
                let lists = of.rows.clip(&abs);
                // An offset is also where the list before it ends.
                let ends = Rows::new(boundaries(lists.set()).map_err(|error| vortex_err!("{error:?}"))?);
                let mut parts = Parts::default();
                let first = match sizes.is_some() {
                    true => parts.add(self.column(&offsets, rows.clone(), Of { rows: &lists, region: false, ..of })?),
                    false => parts.add(self.column(&offsets, rows.start..rows.end + 1, Of { rows: &ends, region: false, ..of })?),
                };
                let sizes = sizes.as_ref().map(|sizes| Ok::<_, vortex_error::VortexError>(parts.add(self.column(sizes, rows.clone(), Of { rows: &lists, region: false, ..of })?))).transpose()?;
                self.probe = probe;
                let Some(ids) = parts.ids() else {
                    vortex_ensure!(self.gates.len() > gates, "the offsets of {:?} are not laid out and wait for nothing", node.id());
                    return Ok(None);
                };
                let span = abs.clone();
                let recipe = self.make(move |inputs, ctx| {
                    let arrays = inputs.values.iter().map(|value| array(*value)).collect::<VortexResult<Vec<_>>>()?;
                    let lists = inputs.under.clip(&span);
                    let sizes = sizes.map(|sizes| sizes.of(&arrays)).transpose()?;
                    let held = Elements::of(lists.set(), &first.of(&arrays)?, sizes.as_ref(), count, ctx)?;
                    let weight = usize::try_from(held.offsets.nbytes())?;
                    Ok((held, weight))
                });
                let inputs: Vec<_> = ids.iter().map(input).collect();
                self.decode(node.within(), rows.clone(), &inputs, recipe, whole.clone(), of.rows)
            }
        };
        let Some(held) = self.known.within.get(&within).cloned() else {
            self.gates.push((Gate::Elements, within));
            return Ok(None);
        };
        // Lists that hold nothing read nothing of the elements.
        let below = match held.rows.count() {
            0 => None,
            _ => {
                let Some(id) = self.column(&elements, 0..count, Of::own(&held.rows))? else { return Ok(None) };
                Some(id)
            }
        };
        if self.probe { return Ok(None) }
        let dtype = elements.plan.dtype().clone();
        let recipe = self.make(move |inputs, ctx| {
            let held = inputs.values.first().copied().flatten().and_then(|value: &Value| value.downcast_ref::<Elements>());
            let held = held.ok_or_else(|| vortex_err!("a list is put together from no elements"))?;
            let elements = match inputs.values.get(1) {
                Some(value) => array(*value)?,
                None => Canonical::empty(&dtype).into_array(),
            };
            vortex_ensure!(elements.len() as u64 == held.rows.count(), "{} elements were read for lists that hold {}", elements.len(), held.rows.count());
            let lists = match &held.sizes {
                Some(sizes) => ListViewArray::try_new(elements, held.offsets.clone(), sizes.clone(), Validity::NonNullable, ctx)?.into_array(),
                None => ListArray::try_new(elements, held.offsets.clone(), Validity::NonNullable, ctx)?.into_array(),
            };
            let weight = usize::try_from(lists.nbytes())?;
            Ok((lists, weight))
        });
        let inputs: Vec<_> = [Some(within), below].iter().flatten().map(input).collect();
        Ok(Some(self.decode(node.own(), rows, &inputs, recipe, whole, of.rows)))
    }
}
