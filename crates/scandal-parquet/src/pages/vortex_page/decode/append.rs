//! PLAIN data and dictionary values use the same physical conversions.
use super::super::plain::{
    append_plain_bool, append_plain_bool_nullable, append_plain_fixed, append_plain_fixed_nullable,
    append_plain_flba_mapped, append_plain_flba_mapped_nullable, append_plain_mapped,
    append_plain_mapped_nullable, be_i128,
};
use super::{AccumulatorInner, PageAccumulator, PageLayout, PageValues, PlainDecoder};
use crate::pages::PageValidity;
use bytes::Bytes;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::dtype::{DecimalType, PType};
use vortex_buffer::{BitBufferMut, BufferAllocatorRef, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_mask::Mask;
/// Compressed and uncompressed page storage is scratch. Keep a reference
/// to it only when the host uses the same allocator.
fn output_bytes(bytes: impl Into<ByteBuffer>, allocator: &BufferAllocatorRef) -> ByteBuffer {
    let bytes = bytes.into();
    if allocator.ptr_eq(BufferAllocatorRef::static_ref()) {
        bytes
    } else {
        ByteBuffer::copy_from_in(bytes.as_slice(), allocator.clone())
    }
}

/// Selected PLAIN strings name disjoint ranges in page order. Keep only
/// their external bytes so sparse views do not pin a decompression buffer.
fn string_backing(
    payload: &Bytes,
    views: &mut [BinaryView],
    page_rows: usize,
    allocator: &BufferAllocatorRef,
) -> VortexResult<ByteBuffer> {
    if views.len() == page_rows {
        return Ok(output_bytes(payload.clone(), allocator));
    }
    let len = views
        .iter()
        .filter(|v| !v.is_inlined())
        .map(|v| v.as_view().size as usize)
        .sum();
    let mut out = allocator.with_capacity(len);
    for view in views.iter_mut().filter(|v| !v.is_inlined()) {
        let v = view.as_view_mut();
        let start = v.offset as usize;
        // Each preceding value occupies at most its original on-page length.
        v.offset = u32::try_from(out.len())?;
        out.extend_from_slice(&payload[start..start + v.size as usize]);
    }
    Ok(out.freeze())
}

impl PageAccumulator {
    pub(crate) fn append_page(
        &mut self,
        page: &PageValues,
        mask: Option<&Mask>,
    ) -> VortexResult<()> {
        let payload = &page.bytes;
        let slice_offset = page.rows.start;
        let slice_len = page.rows.len();
        let selected = mask.map_or(slice_len, Mask::true_count);
        if selected == 0 {
            return Ok(());
        }
        let page_rows = page.validity.logical_len();
        if mask.is_some() || !page.validity.is_all_present() {
            self.increasing = None;
        }
        let nullable = match &page.validity {
            PageValidity::Nullable {
                valid,
                present_count,
            } => {
                let bits = self.validity.get_or_insert_with(|| {
                    let mut bits =
                        BitBufferMut::with_capacity_in(self.expected_count, self.allocator.clone());
                    bits.append_n(true, self.rows);
                    bits
                });
                Some((valid, *present_count, bits))
            }
            _ => {
                if let Some(bits) = &mut self.validity {
                    bits.append_n(true, selected);
                }
                None
            }
        };
        macro_rules! narrow {
            ($out:expr, $physical:ty, $logical:ty) => {{
                if let Some((valid, n, bits)) = nullable {
                    append_plain_mapped_nullable(
                        payload,
                        n,
                        valid,
                        slice_offset,
                        slice_len,
                        mask,
                        |chunk| {
                            let value = <$physical>::from_le_bytes(chunk);
                            <$logical>::try_from(value)
                                .map(|v| v as _)
                                .map_err(|_| vortex_err!("PLAIN integer exceeds logical range"))
                        },
                        $out,
                        bits,
                    )
                } else {
                    append_plain_mapped(
                        payload,
                        page_rows,
                        slice_offset,
                        slice_len,
                        mask,
                        |chunk| {
                            let value = <$physical>::from_le_bytes(chunk);
                            match <$logical>::try_from(value) {
                                Ok(narrow) => (narrow as _, true),
                                Err(_) => (0, false),
                            }
                        },
                        $out,
                    )
                }
            }};
        }
        macro_rules! fixed {
            ($out:expr, $from_le:expr) => {
                if let Some((valid, n, bits)) = nullable {
                    append_plain_fixed_nullable(
                        payload,
                        n,
                        valid,
                        slice_offset,
                        slice_len,
                        mask,
                        $from_le,
                        $out,
                        bits,
                    )
                } else {
                    append_plain_fixed(
                        payload,
                        page_rows,
                        slice_offset,
                        slice_len,
                        mask,
                        $from_le,
                        $out,
                    )
                }
            };
        }
        macro_rules! decimal {
            ($out:expr, $width:expr, $convert:expr) => {
                if let Some((valid, n, bits)) = nullable {
                    append_plain_flba_mapped_nullable(
                        payload,
                        n,
                        $width,
                        valid,
                        slice_offset,
                        slice_len,
                        mask,
                        $convert,
                        $out,
                        bits,
                    )
                } else {
                    append_plain_flba_mapped(
                        payload,
                        page_rows,
                        $width,
                        slice_offset,
                        slice_len,
                        mask,
                        $convert,
                        $out,
                    )
                }
            };
        }
        match (&mut self.inner, self.layout) {
            (AccumulatorInner::Fixed1(out), PageLayout::NarrowInt32(PType::I8)) => {
                narrow!(out, i32, i8)
            }
            (AccumulatorInner::Fixed1(out), PageLayout::NarrowInt32(PType::U8)) => {
                narrow!(out, i32, u8)
            }
            (AccumulatorInner::Fixed2(out), PageLayout::NarrowInt32(PType::I16)) => {
                narrow!(out, i32, i16)
            }
            (AccumulatorInner::Fixed2(out), PageLayout::NarrowInt32(PType::U16)) => {
                narrow!(out, i32, u16)
            }
            (AccumulatorInner::Fixed1(out), PageLayout::NarrowInt64(DecimalType::I8)) => {
                narrow!(out, i64, i8)
            }
            (AccumulatorInner::Fixed2(out), PageLayout::NarrowInt64(DecimalType::I16)) => {
                narrow!(out, i64, i16)
            }
            (AccumulatorInner::Fixed4(out), PageLayout::NarrowInt64(DecimalType::I32)) => {
                narrow!(out, i64, i32)
            }

            (AccumulatorInner::Fixed4(out), PageLayout::Fixed4) => fixed!(out, u32::from_le_bytes),
            (AccumulatorInner::Fixed8(out), PageLayout::Fixed8) => fixed!(out, u64::from_le_bytes),
            (
                AccumulatorInner::Fixed1(out),
                PageLayout::FlbaDecimal {
                    width,
                    target: DecimalType::I8,
                },
            ) => decimal!(out, width, |b| i8::try_from(
                PlainDecoder::be_twos_complement_to_i128(b)
            )
            .map(i8::cast_unsigned)
            .map_err(|_| vortex_err!("FLBA decimal exceeds i8 range"))),
            (
                AccumulatorInner::Fixed2(out),
                PageLayout::FlbaDecimal {
                    width,
                    target: DecimalType::I16,
                },
            ) => decimal!(out, width, |b| i16::try_from(
                PlainDecoder::be_twos_complement_to_i128(b)
            )
            .map(i16::cast_unsigned)
            .map_err(|_| vortex_err!("FLBA decimal exceeds i16 range"))),
            (
                AccumulatorInner::Fixed4(out),
                PageLayout::FlbaDecimal {
                    width,
                    target: DecimalType::I32,
                },
            ) => decimal!(out, width, |b| i32::try_from(
                PlainDecoder::be_twos_complement_to_i128(b)
            )
            .map(i32::cast_unsigned)
            .map_err(|_| vortex_err!("FLBA decimal exceeds i32 range"))),
            (
                AccumulatorInner::Fixed8(out),
                PageLayout::FlbaDecimal {
                    width,
                    target: DecimalType::I64,
                },
            ) => decimal!(out, width, |b| i64::try_from(
                PlainDecoder::be_twos_complement_to_i128(b)
            )
            .map(i64::cast_unsigned)
            .map_err(|_| vortex_err!("FLBA decimal exceeds i64 range"))),
            (
                AccumulatorInner::FlbaI128(out),
                PageLayout::FlbaDecimal {
                    width,
                    target: DecimalType::I128,
                },
            ) => decimal!(out, width, be_i128),

            (AccumulatorInner::Bool(out), PageLayout::Bool) => {
                if let Some((valid, n, bits)) = nullable {
                    append_plain_bool_nullable(
                        payload,
                        n,
                        valid,
                        slice_offset,
                        slice_len,
                        mask,
                        out,
                        bits,
                    )
                } else {
                    append_plain_bool(payload, page_rows, slice_offset, slice_len, mask, out)
                }
            }
            (AccumulatorInner::ByteArray { views, buffers }, PageLayout::ByteArray { utf8 }) => {
                let buf_idx = u32::try_from(buffers.len())?;
                let base = views.len();
                let any_non_inlined = match (nullable, mask) {
                    (None, None) => PlainDecoder::append_plain_range(
                        payload,
                        slice_offset,
                        slice_len,
                        buf_idx,
                        utf8,
                        views,
                        &mut self.increasing,
                    )?,
                    (None, Some(mask)) => PlainDecoder::append_selected_views(
                        payload,
                        mask.to_bit_buffer().set_indices().map(|i| slice_offset + i),
                        buf_idx,
                        utf8,
                        views,
                    )?,
                    (Some((valid, _, bits)), None) if slice_len == page_rows => {
                        bits.append_buffer(valid);
                        PlainDecoder::append_plain_views_fused(
                            payload,
                            &page.validity,
                            buf_idx,
                            utf8,
                            views,
                        )?
                    }
                    (Some((valid, _, bits)), None) => PlainDecoder::append_selected_nullable_views(
                        payload,
                        valid,
                        page.rows.clone(),
                        buf_idx,
                        utf8,
                        views,
                        bits,
                    )?,
                    (Some((valid, _, bits)), Some(mask)) => {
                        PlainDecoder::append_selected_nullable_views(
                            payload,
                            valid,
                            mask.to_bit_buffer().set_indices().map(|i| slice_offset + i),
                            buf_idx,
                            utf8,
                            views,
                            bits,
                        )?
                    }
                };
                if any_non_inlined {
                    buffers.push(string_backing(
                        payload,
                        &mut views.as_mut_slice()[base..],
                        page_rows,
                        &self.allocator,
                    )?);
                }
                Ok(())
            }
            _ => vortex_bail!("PageAccumulator layout mismatch"),
        }?;
        self.rows += selected;
        Ok(())
    }
}
