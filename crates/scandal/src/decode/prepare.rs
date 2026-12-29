//! Prepare decoded values before splitting them among consumers.
use super::*;
use crate::destination::{Column, Packed};
use crate::kernel::FILTER_SLACK_BYTES;
use vortex_array::arrays::chunked::ChunkedSlots;
use vortex_array::arrays::runend::{
    RunEndArrayExt, RunEndArraySlotsExt, compress::runend_decode_primitive,
};
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{Chunked, Constant, Dict, Map, PrimitiveArray, RunEnd};
use vortex_array::arrays::{DictArray, dict::DictArraySlotsExt};
use vortex_array::arrays::{ListViewArray, VarBinViewArray, listview::list_from_list_view};
use vortex_array::stats::{Stat, StatsProviderExt};
use vortex_buffer::{Alignment, BufferAllocatorRef, ByteBufferMut};

/// Share boundary values and cut only the piecewise run indices.
pub(crate) fn split_runs(
    array: &mut ArrayRef,
    grouped: bool,
    ctx: &mut ExecutionCtx,
) -> VortexResult<()> {
    let Some(runs) = array.as_opt::<RunEnd>() else {
        return prepare_packed(array, ctx);
    };
    // Group integers directly. For projections expand just the run
    // numbers once, sharing the values across all output batches.
    *array = if grouped && array.dtype().is_int() {
        array.clone().execute::<PrimitiveArray>(ctx)?.into_array()
    } else {
        let ends = runs.ends().clone().execute::<PrimitiveArray>(ctx)?;
        let indices = PrimitiveArray::from_iter(0..ends.len() as u64);
        let codes = runend_decode_primitive(ends, indices, runs.offset(), array.len(), ctx)?;
        DictArray::try_new(codes, runs.values().clone())?.into_array()
    };
    Ok(())
}

/// A page used for both comparison and export, or split over several
/// vectors, must resume without restarting a packed decoder.
pub(crate) fn prepare_packed(array: &mut ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<()> {
    if array.is::<Packed>()
        || (array.is::<Chunked>()
            && array
                .depth_first_traversal()
                .any(|part| part.is::<Packed>()))
    {
        *array = array.clone().execute::<Canonical>(ctx)?.into_array();
    }
    Ok(())
}

/// A page serving several vectors can retain its prepared representation.
/// Before output is known, only compact filtered primitive test pages.
pub(crate) fn selected(
    array: &ArrayRef,
    under: &RowSet,
    wanted: &RowSet,
    batch: Option<u64>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let compact = if let Some(batch) = batch {
        // One or more workers will export several vectors from this page.
        // Resolve encoded strings once before any worker takes a slice.
        if wanted.len() <= batch
            || !matches!(
                array.dtype(),
                DType::Utf8(_) | DType::Binary(_) | DType::Decimal(..)
            )
            || array.is_canonical()
            || array.is::<Constant>()
            || array.is::<Chunked>()
        {
            return Ok(None);
        }
        if wanted.len() == under.len() {
            array.clone()
        } else {
            array.filter(under.subset_positional_mask(wanted))?
        }
    } else {
        if wanted.len() == under.len() || !array.dtype().is_primitive() {
            return Ok(None);
        }
        let mask = under.subset_positional_mask(wanted);
        // Preserve the domain for subsequent tests and dictionary export
        // when there is still at least one row per entry.
        if let Some(dict) = array.as_opt::<Dict>()
            && dict.values().len() as u64 <= wanted.len()
        {
            let codes = dict.codes().filter(mask)?.execute::<PrimitiveArray>(ctx)?;
            return Ok(Some(
                DictArray::try_new(codes.into_array(), dict.values().clone())?.into_array(),
            ));
        }
        // A contiguous filter can be a view pinning the entire page.
        // Gather that run explicitly. Otherwise pass the bitmap through.
        match (mask.first(), mask.last()) {
            (Some(a), Some(b)) if b - a + 1 == mask.true_count() => {
                array.take(PrimitiveArray::from_iter(a as u64..=b as u64).into_array())?
            }
            _ => array.filter(mask)?,
        }
    };
    Ok(Some(compact.execute::<Canonical>(ctx)?.into_array()))
}

/// A filtered output may outlive the scan. Compare each field with its
/// detached representation, so a compact dictionary in one column never
/// prevents another column from releasing a large page.
pub(crate) fn survivors(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    let mut slots = array.slots().to_vec();
    for field in slots.iter_mut().flatten() {
        // The output already has at least one code per domain entry.
        // Keep the shared encoding and detach its slices. Computing the
        // expanded size can itself decode every string.
        if let Some(dict) = field.as_opt::<Dict>()
            && dict.values().len() <= field.len()
        {
            // A sliced codes expression can still reference the entire page.
            let codes = compact(dict.codes().clone(), ctx)?;
            let values = detach(dict.values().clone(), ctx, Detach::Encoded)?;
            *field = DictArray::try_new(codes, values)?.into_array();
            continue;
        }
        let (visible, bytes) = backing::sizes(field);
        if bytes == 0 {
            continue;
        }
        // Computing a missing size can execute a deferred decoder and discard
        // its result. Use resident sizes or the output layout to price a copy.
        // Views exclude their variable payload. Check actual retention below.
        let logical = field
            .statistics()
            .get_as::<usize>(Stat::UncompressedSizeInBytes)
            .as_exact()
            .or_else(|| match field.dtype() {
                DType::Bool(_) => Some(field.len().div_ceil(8)),
                DType::Utf8(_) | DType::Binary(_) => {
                    field.len().checked_mul(size_of::<BinaryView>())
                }
                dtype => field.len().checked_mul(dtype.element_size()?),
            });
        if logical.is_some_and(|n| n >= bytes) {
            continue;
        }
        // A compressed view can pin a coalesced read much larger than its
        // own buffers. Detach the slices in place when that is cheaper than
        // expanding the values. Count the resulting allocations either way.
        let encoded = logical.is_some_and(|n| visible < n as u64);
        let packed = if !encoded
            && (field.is::<Chunked>() || field.is::<Dict>())
            && let Some(out) = Column(field, ctx.allocator()).native()
        {
            out?
        } else {
            detach(
                field.clone(),
                ctx,
                if encoded {
                    Detach::Encoded
                } else {
                    Detach::Canonical
                },
            )?
        };
        if backing::sizes(&packed).1 < bytes {
            *field = packed;
        }
    }
    // SAFETY: each replacement has identical values, length and dtype.
    unsafe { array.with_slots(slots.into()) }
}

/// Canonicalize children too. A list may still name every element of
/// the page, and a dictionary or a sliced bitmap may keep its input.
pub(crate) fn compact(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    detach(array, ctx, Detach::Canonical)
}

/// Import values from a decoder that has no allocator hook. ScanDAL-owned
/// decoders allocate directly in the session and never need this copy.
pub fn import_array(array: ArrayRef, ctx: &ExecutionCtx) -> VortexResult<ArrayRef> {
    if ctx.allocator().ptr_eq(BufferAllocatorRef::static_ref()) {
        return Ok(array);
    }
    detach(array, &mut ctx.clone(), Detach::Import)
}

/// Encoded pages used by a predicate or compacted into a column are
/// scratch. Only the surviving index streams and Vortex chunk offsets
/// need a session allocation when an encoded batch leaves the scan.
pub(crate) fn handoff(array: ArrayRef, ctx: &ExecutionCtx) -> VortexResult<ArrayRef> {
    if ctx.allocator().ptr_eq(BufferAllocatorRef::static_ref())
        || !array
            .depth_first_traversal()
            .any(|a| a.is::<Packed>() || a.is::<Chunked>())
    {
        return Ok(array);
    }
    detach(array, &mut ctx.clone(), Detach::Output)
}

#[derive(Clone, Copy, PartialEq)]
enum Detach {
    Canonical,
    Encoded,
    Import,
    Output,
}

fn detach(array: ArrayRef, ctx: &mut ExecutionCtx, mode: Detach) -> VortexResult<ArrayRef> {
    // Constants (including all-null validity) serialize an inline scalar
    // on demand. There is no backing buffer to replace.
    if mode != Detach::Canonical && array.is::<Constant>() {
        return Ok(array);
    }
    let mut array = match array.dtype() {
        _ if mode != Detach::Canonical => array,
        DType::Utf8(_) | DType::Binary(_) => array
            .execute::<VarBinViewArray>(ctx)?
            .compact_buffers(ctx)?
            .into_array(),
        DType::List(..) => {
            list_from_list_view(array.execute::<ListViewArray>(ctx)?, ctx)?.into_array()
        }
        _ => array.execute::<Canonical>(ctx)?.into_array(),
    };
    if !array.slots().is_empty() {
        let children = array
            .slots()
            .iter()
            .enumerate()
            .map(|(index, slot)| {
                let Some(child) = slot else { return Ok(None) };
                let child_mode = if mode == Detach::Output
                    && array.is::<Chunked>()
                    && index == ChunkedSlots::CHUNK_OFFSETS
                {
                    Detach::Import
                } else {
                    mode
                };
                let packed = detach(child.clone(), ctx, child_mode)?;
                // A map requires its entries to be a ListView even when
                // compaction has made their offsets contiguous.
                Ok::<_, vortex_error::VortexError>(Some(
                    if mode == Detach::Canonical && array.is::<Map>() {
                        packed.execute::<ListViewArray>(ctx)?.into_array()
                    } else {
                        packed
                    },
                ))
            })
            .collect::<VortexResult<_>>()?;
        // SAFETY: materialization preserves every child's values, type and length.
        array = unsafe { array.with_slots(children)? };
    }
    if mode == Detach::Output && !array.is::<Packed>() {
        return Ok(array);
    }
    let mut buffers = array.buffer_handles();
    let mut copied = false;
    for b in &mut buffers {
        let bytes = b.as_host();
        // Vortex adds one alignment of padding to a fresh allocation.
        // A filtered buffer can also have space for a final SIMD store.
        let padding = bytes
            .alignment()
            .max(Alignment::DEFAULT_ALIGNMENT)
            .as_usize();
        let detached = if bytes.is_empty() {
            0
        } else {
            bytes.len().saturating_add(padding + FILTER_SLACK_BYTES)
        };
        if matches!(mode, Detach::Import | Detach::Output) || bytes.backing_capacity() > detached {
            *b = vortex_array::buffer::BufferHandle::new_host(
                ByteBufferMut::copy_from_aligned_in(
                    bytes.as_slice(),
                    bytes.alignment(),
                    ctx.allocator().clone(),
                )
                .freeze(),
            );
            copied = true;
        }
    }
    // SAFETY: the only changed buffers are byte-for-byte copies at the same alignment.
    if copied {
        unsafe { array.with_buffers(buffers) }
    } else {
        Ok(array)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex_array::arrays::struct_::StructArrayExt;
    use vortex_array::arrays::{Primitive, Struct, StructArray};
    use vortex_array::validity::Validity;

    #[test]
    fn survivors_keep_filter_slack_but_detach_large_slices() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        for extra in [FILTER_SLACK_BYTES / size_of::<u32>(), 4096] {
            let mut values = ctx.allocator().with_capacity(1024 + extra);
            values.extend_trusted(0..1024u32);
            let values = PrimitiveArray::new(values.freeze(), Validity::NonNullable).into_array();
            let rows = StructArray::from_fields(&[("a", values.clone())])?.into_array();
            let result = survivors(rows, &mut ctx)?;
            let fields = result.as_::<Struct>();
            let input = values.as_::<Primitive>();
            let output = fields.unmasked_field(0).as_::<Primitive>();
            let before = input.as_slice::<u32>();
            let after = output.as_slice::<u32>();
            assert_eq!(before, after);
            assert_eq!(
                before.as_ptr() == after.as_ptr(),
                extra == FILTER_SLACK_BYTES / size_of::<u32>()
            );
        }
        Ok(())
    }
}
