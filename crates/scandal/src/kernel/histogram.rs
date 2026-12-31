//! Encoded dictionary counts. A histogram changes cardinality, so it lives
//! in the Vortex session alongside the length-preserving scalar kernels.
use std::any::Any;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_session::{ArcSwapMap, SessionExt, SessionVar, VortexSession, registry::Id};

pub(crate) type Counts = vortex_buffer::Buffer<u64>;
/// The final bin represents null codes, independently of null entries.
#[derive(Clone)]
pub(crate) struct BinFilter {
    pub entries: std::sync::Arc<vortex_mask::Mask>,
    pub null: bool,
    pub rows: u64,
}

pub(crate) type HistogramSlot = std::cell::Cell<Option<(ArrayRef, Counts)>>;

type Kernel = fn(&ArrayRef, &mut [u64], &mut ExecutionCtx) -> VortexResult<bool>;

#[derive(Clone, Debug, Default)]
struct Histograms(ArcSwapMap<Id, Kernel>);

impl SessionVar for Histograms {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

/// Register a kernel for a Vortex codes encoding. The last zeroed slot
/// counts nulls. Reject out-of-range non-null codes, including that slot.
/// Returning false discards all writes and uses ordinary checked decoding.
pub fn register_code_histogram(session: &VortexSession, encoding: Id, kernel: Kernel) {
    session.get::<Histograms>().0.insert(encoding, kernel);
}

pub(crate) fn count(
    codes: &ArrayRef,
    entries: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<Counts>> {
    if entries > codes.len() || entries > u32::MAX as usize || entries == 0 {
        return Ok(None);
    }
    let Some(kernel) = ctx
        .session()
        .get_opt::<Histograms>()
        .and_then(|h| h.0.get(&codes.encoding_id()))
    else {
        return Ok(None);
    };
    let mut counts = ctx.allocator().zeroed::<u64>(entries + 1);
    if !kernel(codes, counts.as_mut_slice(), ctx)? {
        return Ok(None);
    }
    vortex_ensure!(
        counts.iter().try_fold(0u64, |n, &c| n.checked_add(c)) == Some(codes.len() as u64)
            && (codes.dtype().is_nullable() || counts[entries] == 0),
        "invalid dictionary histogram"
    );
    Ok(Some(counts.freeze()))
}
