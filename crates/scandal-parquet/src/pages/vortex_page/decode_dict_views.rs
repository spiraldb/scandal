//! Element-level fused BYTE_ARRAY dictionary decoder.

use std::sync::atomic::{AtomicU64, Ordering};

use vortex_array::arrays::VarBinViewArray;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::dtype::DType;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{BufferAllocatorRef, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::decode::PageSelection;
use super::decode_dict::is_weakly_increasing;
use crate::pages::hybrid_codes::SelectedCodes;
use crate::pages::{HybridRleDecoder, PlainDecoder};

#[expect(clippy::too_many_arguments)]
pub(super) fn decode_dict_views(
    payload: &[u8],
    page_rows: usize,
    dict_views: &[BinaryView],
    backing: &ByteBuffer,
    validated: Option<&[AtomicU64]>,
    dtype: &DType,
    slice_offset: usize,
    slice_len: usize,
    sel: PageSelection<'_>,
    validity: Validity,
    allocator: &BufferAllocatorRef,
) -> VortexResult<ArrayRef> {
    let (&width, stream) = payload
        .split_first()
        .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
    let push_view = |code: usize, views: &mut BufferMut<BinaryView>| -> VortexResult<()> {
        let view = dict_views
            .get(code)
            .ok_or_else(|| vortex_err!("Dictionary index {code} out of bounds"))?;
        if let Some(bits) = validated {
            let word = code >> 6;
            let bit = 1u64 << (code & 63);
            if (bits[word].load(Ordering::Relaxed) & bit) == 0 {
                let slice = if view.is_inlined() {
                    view.as_inlined().value()
                } else {
                    let v = view.as_view();
                    let s = v.offset as usize;
                    &backing[s..s + v.size as usize]
                };
                vortex_ensure!(
                    PlainDecoder::is_valid_utf8_slice(slice),
                    "Invalid UTF-8 at dictionary index {code}"
                );
                bits[word].fetch_or(bit, Ordering::Relaxed);
            }
        }
        views.push(*view);
        Ok(())
    };

    let cap = match &sel {
        PageSelection::All => slice_len,
        PageSelection::Mask(mask) => mask.true_count(),
        PageSelection::Indices { indices, .. } => indices.len(),
    };
    let mut views: BufferMut<BinaryView> = allocator.with_capacity(cap);

    match sel {
        PageSelection::All => {
            let all = HybridRleDecoder::decode_u32_checked(
                stream,
                width,
                page_rows,
                Some(dict_views.len()),
            )?;
            for &c in &all.as_slice()[slice_offset..slice_offset + slice_len] {
                push_view(c as usize, &mut views)?;
            }
        }
        PageSelection::Mask(mask) => {
            let count = mask.true_count();
            let bits = mask.to_bit_buffer();
            if count.saturating_mul(8) <= page_rows {
                let mut codes = SelectedCodes::new(payload, page_rows)?;
                for i in bits.set_indices() {
                    push_view(codes.code(slice_offset + i)? as usize, &mut views)?;
                }
            } else {
                let all = HybridRleDecoder::decode_u32_checked(
                    stream,
                    width,
                    page_rows,
                    Some(dict_views.len()),
                )?;
                let slice = all.as_slice();
                for i in bits.set_indices() {
                    push_view(slice[slice_offset + i] as usize, &mut views)?;
                }
            }
        }
        PageSelection::Indices { indices, valid } => {
            let use_sparse = valid.is_none()
                && indices.len().saturating_mul(8) <= page_rows
                && is_weakly_increasing(indices);
            if use_sparse {
                let mut codes = SelectedCodes::new(payload, page_rows)?;
                for &i in indices {
                    vortex_ensure!(
                        i < slice_len,
                        "Take index {i} out of bounds for ParquetPage length {slice_len}"
                    );
                    push_view(codes.code(slice_offset + i)? as usize, &mut views)?;
                }
            } else {
                let all = HybridRleDecoder::decode_u32_checked(
                    stream,
                    width,
                    page_rows,
                    Some(dict_views.len()),
                )?;
                let slice = all.as_slice();
                for (pos, &i) in indices.iter().enumerate() {
                    if valid.is_some_and(|v| !v.value(pos)) {
                        views.push(BinaryView::empty_view());
                        continue;
                    }
                    vortex_ensure!(
                        i < slice_len,
                        "Take index {i} out of bounds for ParquetPage length {slice_len}"
                    );
                    push_view(slice[slice_offset + i] as usize, &mut views)?;
                }
            }
        }
    }

    // SAFETY: Dictionary view offsets were validated during dictionary construction, UTF-8 was
    // lazily validated for every referenced entry, and `backing` is retained.
    Ok(unsafe {
        VarBinViewArray::new_unchecked(
            views.freeze(),
            [backing.clone()].into(),
            dtype.clone(),
            validity,
        )
    }
    .into_array())
}
