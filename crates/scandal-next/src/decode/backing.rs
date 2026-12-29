use super::*;
use crate::kernel::project::Evaluated;
use smallvec::SmallVec;
use vortex_buffer::ByteBuffer;

/// A view and its share of the page maker's credit. A view of a read
/// already carries its charge inside the ByteBuffer, through host export.
#[derive(Clone)]
pub(crate) struct Backing {
    view: Range<usize>,
    credit: Option<Arc<Charge>>,
}

fn extent(b: &ByteBuffer) -> Range<usize> {
    let start = b.as_ptr() as usize;
    start..start + b.len()
}

/// A codec or projection can return a view of one of its arguments.
/// Vortex exposes the visible slice, not the allocation's owner. Check
/// only direct inputs, while the maker still owns them. No bank index.
pub(crate) fn retain<W>(
    mut estimate: Charge,
    array: &ArrayRef,
    inputs: &[Backing],
    reads: &[scope::Arg<W>],
    short: impl FnOnce(usize) -> Option<Charge>,
) -> Option<(usize, Vec<Backing>)> {
    let mut fresh = SmallVec::<[(_, _); 2]>::new();
    let mut made = 0;
    let mut held: Vec<Backing> = vec![];
    for part in array.depth_first_traversal() {
        // Boolean validity constants store their scalar inline. Their buffer
        // is freshly serialized on every access and has no owner to charge.
        if part.dtype().is_boolean() && part.is::<vortex_array::arrays::Constant>() {
            continue;
        }
        for b in part.buffers() {
            let capacity = b.backing_capacity();
            if capacity == 0 {
                continue;
            }
            let view = extent(&b);
            let covers = |r: &Range<usize>| r.start <= view.start && view.end <= r.end;
            if held.iter().any(|h| covers(&h.view)) {
                continue;
            }
            let credit = if let Some(parent) = inputs.iter().find(|h| covers(&h.view)) {
                parent.credit.clone()
            } else if reads.iter().any(|(_, s)| {
                s.get()
                    .and_then(|b| b.as_ref().ok())
                    .is_some_and(|bytes| covers(&extent(&bytes.0)))
            }) {
                None
            } else {
                made += capacity;
                fresh.push((held.len(), capacity));
                None
            };
            held.push(Backing { view, credit });
        }
    }
    // Admit the whole result before sharing any part. Return the guess
    // before parking so its own refund cannot wake this operation.
    if !estimate.cover(made) {
        drop(estimate);
        estimate = short(made)?;
    }
    for (i, bytes) in fresh {
        held[i].credit = Some(Arc::new(estimate.split(bytes).unwrap()));
    }
    Some((made, held))
}

/// Put the ownership on each exported allocation. Cloning a child,
/// taking a slice or moving the array out of Delivery keeps it paid.
#[cfg(feature = "gather")]
pub(crate) fn export(mut array: ArrayRef, held: &[Backing]) -> VortexResult<ArrayRef> {
    if array.dtype().is_boolean() && array.is::<vortex_array::arrays::Constant>() {
        return Ok(array);
    }
    if !array.slots().is_empty() {
        let slots = array
            .slots()
            .iter()
            .map(|child| child.clone().map(|a| export(a, held)).transpose())
            .collect::<VortexResult<_>>()?;
        // SAFETY: only the buffer owners of the same children have changed.
        array = unsafe { array.with_slots(slots)? };
    }
    let mut handles = array.buffer_handles();
    if handles.is_empty() {
        return Ok(array);
    }
    for handle in &mut handles {
        let b = handle.as_host();
        let view = extent(b);
        if let Some(credit) = held
            .iter()
            .find(|h| h.view.start <= view.start && view.end <= h.view.end)
            .and_then(|h| h.credit.clone())
        {
            *handle =
                vortex_array::buffer::BufferHandle::new_host(crate::scan::paid(b.clone(), credit));
        }
    }
    // SAFETY: each replacement retains the identical bytes, address and alignment.
    unsafe { array.with_buffers(handles) }
}

/// A plan dictionary shares results across code pages. Inside an opaque
/// encoding only slices of the decoded page share them.
#[derive(Default)]
pub(crate) struct Projections {
    projected: Vec<(Evaluated, Vec<Backing>)>,
}

impl Projections {
    /// Keep the physical result and its charge together. The expression
    /// includes the identity of its operands, even across chunk boundaries.
    pub(crate) fn project(
        &mut self,
        expr: &ArrayRef,
        ctx: &mut ExecutionCtx,
        inputs: &mut Vec<Backing>,
        fund: impl FnOnce(&ArrayRef, &[Backing]) -> Option<Vec<Backing>>,
    ) -> VortexResult<Evaluated> {
        if let Some((result, paid)) = self.projected.iter().find(|(v, _)| v.matches(expr)) {
            inputs.extend_from_slice(paid);
            return Ok(result.clone());
        }
        let result = Evaluated::new(expr, ctx)?;
        if let Some(paid) = fund(result.result(), inputs) {
            inputs.extend_from_slice(&paid);
            self.projected.push((result.clone(), paid));
        }
        Ok(result)
    }
}
