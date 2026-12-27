use super::*;
use smallvec::SmallVec;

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
    reads: &[(Address, Arc<Slot<VortexResult<Bytes>, W>>)],
    short: impl FnOnce(usize) -> Option<Charge>,
) -> Option<(usize, Vec<Backing>)> {
    let mut fresh = SmallVec::<[(_, _); 2]>::new();
    let mut made = 0;
    let mut held: Vec<Backing> = vec![];
    for part in array.depth_first_traversal() {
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
