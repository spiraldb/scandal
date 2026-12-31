//! Read dictionary entries through the encoded codes of data pages. A run of
//! pages shares one output, so no page of codes or values is copied again.
use super::predicate::compact;
use super::{PageValues, ParquetPage};
use crate::chunk::uses_dictionary;
use crate::pages::HybridRleDecoder;
use scandal::session::register_index_page;
use smallvec::{SmallVec, smallvec};
use std::sync::Arc;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::filter::FilterArraySlotsExt;
use vortex_array::arrays::{
    Bool, Chunked, ChunkedArray, Decimal, DecimalArray, Dict, Extension, ExtensionArray, Filter,
    Primitive, PrimitiveArray, VarBinView, VarBinViewArray,
};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::kernel::ExecuteParentKernel;
use vortex_array::optimizer::kernels::ArrayKernelsExt;
use vortex_array::validity::Validity;
use vortex_array::{
    ArrayRef, ArrayVTable, ArrayView, ExecutionCtx, IntoArray, match_each_decimal_value_type,
    match_each_native_ptype,
};
use vortex_buffer::{BitBuffer, BitBufferMut, Buffer};
use vortex_error::VortexResult;
use vortex_mask::Mask;
use vortex_session::VortexSession;

#[cfg(test)]
thread_local! {
    pub(super) static CODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) fn register(session: &VortexSession) {
    register_index_page(session, ParquetPage.id(), ParquetPage::bound);
    let kernels = session.kernels();
    kernels.register_execute_parent_kernel(Dict.id(), ParquetPage, Lookup);
    kernels.register_execute_parent_kernel(Dict.id(), Filter, Lookup);
    kernels.register_execute_parent_kernel(Dict.id(), Chunked, Lookup);
}

impl ParquetPage {
    /// The same codes, which from now on decode only within the dictionary.
    pub(super) fn bound(codes: &ArrayRef, entries: usize) -> VortexResult<Option<ArrayRef>> {
        let page = codes.as_::<Self>();
        if !uses_dictionary(page.data().encoding) {
            return Ok(None);
        }
        let mut data = page.data().clone();
        data.entries = Some(entries);
        Self::try_new(data, codes.dtype().clone(), codes.len()).map(Some)
    }
}

type Selected<'a> = (ArrayView<'a, ParquetPage>, Mask);

/// The page of codes and its selected rows, unless the codes are decoded.
fn selected(codes: &ArrayRef) -> Option<Selected<'_>> {
    let (page, rows) = match codes.as_opt::<Filter>() {
        Some(filter) => (filter.child(), filter.data().filter_mask().clone()),
        None => (codes, Mask::AllTrue(codes.len())),
    };
    let page = page.as_opt::<ParquetPage>()?;
    uses_dictionary(page.data().encoding).then_some((page, rows))
}

#[derive(Debug)]
struct Lookup;

impl<V: ArrayVTable> ExecuteParentKernel<V> for Lookup {
    type Parent = Dict;

    fn execute_parent(
        &self,
        _codes: ArrayView<'_, V>,
        parent: ArrayView<'_, Dict>,
        child_idx: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        if child_idx != 0 || parent.values().dtype().is_nullable() {
            return Ok(None);
        }
        let chunks = parent.codes().as_opt::<Chunked>();
        let pages: Option<SmallVec<[_; 1]>> = match &chunks {
            Some(chunks) => chunks.iter_chunks().map(selected).collect(),
            None => selected(parent.codes()).map(|page| smallvec![page]),
        };
        let Some(pages) = pages else {
            return Ok(None);
        };
        if let Some(entries) = parent.values().as_opt::<Bool>() {
            let mut parts = pages
                .into_iter()
                .map(|(page, rows)| test(page, &rows, entries, ctx))
                .collect::<VortexResult<Vec<_>>>()?;
            return Ok(Some(if parts.len() == 1 {
                parts.remove(0)
            } else {
                ChunkedArray::try_new(parts, parent.dtype().clone())?.into_array()
            }));
        }
        let mut streams = SmallVec::<[_; 1]>::with_capacity(pages.len());
        for (page, rows) in pages {
            let page = page.data().values(page.len())?;
            // Only the code decoder expands nulls.
            if !page.validity.is_all_present() {
                return Ok(None);
            }
            let start = page.rows.start;
            streams.push((page, offset(start, rows)));
        }
        gather(&streams, parent.values(), parent.dtype(), ctx)
    }
}

/// Selections address the code stream, which begins at the first row of the page.
fn offset(start: usize, rows: Mask) -> Mask {
    if start == 0 {
        return rows;
    }
    let mut bits = BitBufferMut::with_capacity(start + rows.len());
    bits.append_n(false, start);
    bits.append_buffer(&rows.into_bit_buffer());
    Mask::from_buffer(bits.freeze())
}

fn test(
    array: ArrayView<'_, ParquetPage>,
    rows: &Mask,
    entries: ArrayView<'_, Bool>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let page = array.data().values(array.len())?;
    let (start, present) = page.present();
    // Compress the selection by presence for the stream, and presence
    // by the selection for the result. Both have the same set bit count.
    let selected = compact(rows, &present, ctx)?;
    let valid = compact(&present, rows, ctx)?;
    let hits = if selected.true_count() == 0 {
        BitBuffer::empty()
    } else {
        let selection = offset(start, selected);
        #[cfg(test)]
        CODES.set(CODES.get() + selection.true_count());
        HybridRleDecoder::filter_codes(
            &page.bytes,
            &selection,
            entries.bit_buffer_view(),
            ctx.allocator(),
        )?
    };
    page.result(hits, valid, array.dtype().nullability(), ctx)
}

/// The entries of the selected codes, in the encoding of the dictionary.
fn gather(
    pages: &[(PageValues, Mask)],
    entries: &ArrayRef,
    dtype: &DType,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let validity = Validity::from(dtype.nullability());
    if let (Some(array), DType::Extension(ext)) = (entries.as_opt::<Extension>(), dtype) {
        return gather(pages, array.storage_array(), ext.storage_dtype(), ctx)?
            .map(|storage| Ok(ExtensionArray::try_new(ext.clone(), storage)?.into_array()))
            .transpose();
    }
    if let Some(array) = entries.as_opt::<Primitive>()
        && array.buffer_handle().is_on_host()
    {
        return match_each_native_ptype!(array.ptype(), |T| {
            let values = collect(pages, array.as_slice::<T>(), ctx)?;
            Ok(Some(PrimitiveArray::new(values, validity).into_array()))
        });
    }
    if let Some(array) = entries.as_opt::<Decimal>()
        && array.buffer_handle().is_on_host()
    {
        let width = array.values_type();
        let values = match_each_decimal_value_type!(width, |T| {
            collect(pages, array.buffer::<T>().as_slice(), ctx)?.into_byte_buffer()
        });
        let values = DecimalArray::try_new_handle_from_trusted_values(
            BufferHandle::new_host(values),
            width,
            array.decimal_dtype(),
            validity,
        )?;
        return Ok(Some(values.into_array()));
    }
    if let Some(array) = entries.as_opt::<VarBinView>()
        && array.views_handle().is_on_host()
    {
        let views = collect(pages, array.views(), ctx)?;
        // SAFETY: every selected view points into the retained entry buffers.
        let values = unsafe {
            VarBinViewArray::new_handle_unchecked(
                BufferHandle::new_host(views.into_byte_buffer()),
                Arc::clone(array.data_buffers()),
                dtype.clone(),
                validity,
            )
        };
        return Ok(Some(values.into_array()));
    }
    Ok(None)
}

fn collect<T: Copy + 'static>(
    pages: &[(PageValues, Mask)],
    entries: &[T],
    ctx: &ExecutionCtx,
) -> VortexResult<Buffer<T>> {
    let rows = pages.iter().map(|(_, rows)| rows.true_count()).sum();
    let mut out = ctx.allocator().with_capacity(rows);
    for (page, rows) in pages {
        HybridRleDecoder::gather(&page.bytes, rows, entries, &mut out)?;
    }
    Ok(out.freeze())
}
