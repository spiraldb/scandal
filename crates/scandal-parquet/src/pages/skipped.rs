//! `RowSet`-driven Parquet page-level and intra-page **skipped decoding** (`#152`).
//!
//! 1. **Page-level skip**: Untouched pages are omitted from I/O when `OffsetIndex` is present, and
//!    skipped in $O(1)$ without outer decompression via `PageStream::skip_next()` even when
//!    `OffsetIndex` is absent!
//! 2. **Full-page zero-copy fast path**: Pages 100%-covered by `RowSet` delegate directly to
//!    zero-copy [`PlainDecoder`] / [`ParquetDictDecoder`] (`DictArray`).
//! 3. **Intra-page skipped decode**: Partial pages gather **only** surviving rows directly from
//!    `PLAIN` fixed-width, `PLAIN BYTE_ARRAY` (skipping UTF-8 validation & view construction on
//!    unselected strings!), `BYTE_STREAM_SPLIT` ($O(|S|)$ random-access byte gather!), and
//!    `RLE_DICTIONARY` (validating UTF-8 only on dictionary entries referenced by surviving codes!).

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::page::Page;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::schema::types::ColumnDescPtr;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::decimal::DecimalArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::primitive::PrimitiveArrayExt;
use vortex_array::arrays::slice::SliceArraySlotsExt;
use vortex_array::arrays::varbin::{VarBinArrayExt, VarBinArraySlotsExt};
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{
    BoolArray, Chunked, ChunkedArray, Decimal, DecimalArray, Dict, DictArray, Extension,
    ExtensionArray, Primitive, PrimitiveArray, Slice, VarBin, VarBinViewArray,
};
#[allow(deprecated)]
use vortex_array::builders::builder_with_capacity;
use vortex_array::dtype::extension::ExtDTypeRef;
use vortex_array::dtype::{DType, DecimalDType, DecimalType, Nullability, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{BitBuffer, BitBufferMut, Buffer, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use scandal::plan::RowSet;

use super::decompress::{
    DecompressedPageCache, FastPageDecompressor, PageRangePlanner, PageStream, SparseChunkReader,
};
use super::dict::{DecodedDictValues, ParquetDictDecoder};
use super::hybrid_codes::{DefLevelSplitter, HybridRleDecoder, PageValidity};
use super::plain::PlainDecoder;

/// Accumulator fusing consecutive `PLAIN BYTE_ARRAY` (and eager `RLE_DICTIONARY` `BYTE_ARRAY`)
/// pages within a morsel into a **single flat `VarBinViewArray`** (`0` `ChunkedArray` overhead
/// and `$O(1)` zero-copy Arrow `StringViewArray` export!).
struct PendingVarBinView {
    dtype: DType,
    views: BufferMut<BinaryView>,
    buffers: Vec<ByteBuffer>,
    null_bits: Option<BitBufferMut>,
    logical_len: usize,
    dict_backing_registered: bool,
}

impl PendingVarBinView {
    fn new(dtype: DType, capacity_hint: usize) -> Self {
        Self {
            dtype,
            views: BufferMut::with_capacity(capacity_hint),
            buffers: Vec::with_capacity(4),
            null_bits: None,
            logical_len: 0,
            dict_backing_registered: false,
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.logical_len == 0
    }

    fn try_append_dict_full_page(
        &mut self,
        encoded_codes: &Bytes,
        page_valid: &PageValidity,
        dict: &DecodedDictValues,
        out_chunks: &mut Vec<ArrayRef>,
    ) -> VortexResult<bool> {
        if !page_valid.is_all_present() {
            let len = page_valid.logical_len();
            let full_run = 0..len;
            return self.try_append_dict_selected_runs(
                encoded_codes,
                page_valid,
                std::slice::from_ref(&full_run),
                dict,
                out_chunks,
            );
        }
        let present = page_valid.present_count();
        if present == 0 {
            return Ok(true);
        }

        let Some((dict_views, backing_0)) = dict.try_all_valid_views() else {
            return Ok(false);
        };
        self.ensure_dict_backing(backing_0, out_chunks);

        let (&bit_width, code_stream) = encoded_codes
            .split_first()
            .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
        HybridRleDecoder::decode_gather_append(
            code_stream,
            bit_width,
            present,
            dict_views.as_slice(),
            &mut self.views,
        )?;
        self.append_validity(page_valid);
        self.logical_len += present;
        Ok(true)
    }

    fn try_append_dict_selected_runs(
        &mut self,
        encoded_codes: &Bytes,
        page_valid: &PageValidity,
        local_runs: &[Range<usize>],
        dict: &DecodedDictValues,
        out_chunks: &mut Vec<ArrayRef>,
    ) -> VortexResult<bool> {
        let sel_len: usize = local_runs.iter().map(Range::len).sum();
        if sel_len == 0 {
            return Ok(true);
        }
        let Some((dict_views, backing_0)) = dict.try_all_valid_views() else {
            return Ok(false);
        };
        self.ensure_dict_backing(backing_0, out_chunks);

        let code_stream_and_bw = if page_valid.present_count() == 0 {
            (0u8, &[][..])
        } else {
            let (&bw, cs) = encoded_codes
                .split_first()
                .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
            (bw, cs)
        };
        HybridRleDecoder::decode_gather_runs_append(
            code_stream_and_bw.1,
            code_stream_and_bw.0,
            page_valid,
            local_runs,
            dict_views.as_slice(),
            &mut self.views,
            if self.dtype.is_nullable() {
                Some((&mut self.null_bits, self.logical_len))
            } else {
                None
            },
        )?;
        self.logical_len += sel_len;
        Ok(true)
    }

    fn ensure_dict_backing(
        &mut self,
        dict_backing: Option<ByteBuffer>,
        out_chunks: &mut Vec<ArrayRef>,
    ) {
        if !self.dict_backing_registered {
            if !self.buffers.is_empty() {
                self.flush_into(out_chunks);
            }
            if let Some(b0) = dict_backing {
                self.buffers.push(b0);
            }
            self.dict_backing_registered = true;
        }
    }

    fn append_full_page(&mut self, values: &Bytes, page_valid: &PageValidity) -> VortexResult<()> {
        let added = page_valid.logical_len();
        if added == 0 {
            return Ok(());
        }
        let buf_index = if values.is_empty() {
            0
        } else {
            let idx = u32::try_from(self.buffers.len())
                .map_err(|e| vortex_err!("Too many VarBinView buffers: {e}"))?;
            self.buffers.push(ByteBuffer::from(values.clone()));
            idx
        };
        PlainDecoder::append_plain_views_fused(
            values,
            page_valid,
            buf_index,
            self.dtype.is_utf8(),
            &mut self.views,
        )?;
        self.append_validity(page_valid);
        self.logical_len += added;
        Ok(())
    }

    fn append_selected_runs(
        &mut self,
        values: &Bytes,
        page_valid: &PageValidity,
        local_runs: &[Range<usize>],
    ) -> VortexResult<()> {
        let sel_len: usize = local_runs.iter().map(Range::len).sum();
        if sel_len == 0 {
            return Ok(());
        }
        let buf_index = if values.is_empty() {
            0
        } else {
            let idx = u32::try_from(self.buffers.len())
                .map_err(|e| vortex_err!("Too many VarBinView buffers: {e}"))?;
            self.buffers.push(ByteBuffer::from(values.clone()));
            idx
        };
        SkippedPageDecoder::append_plain_byte_array_runs_into(
            values,
            page_valid,
            local_runs,
            buf_index,
            self.dtype.is_utf8(),
            &mut self.views,
            if self.dtype.is_nullable() {
                Some((&mut self.null_bits, self.logical_len))
            } else {
                None
            },
        )?;
        self.logical_len += sel_len;
        Ok(())
    }

    fn append_validity(&mut self, page_valid: &PageValidity) {
        if !self.dtype.is_nullable() {
            return;
        }
        match page_valid {
            PageValidity::NonNullable(n) | PageValidity::AllValid(n) => {
                if let Some(bits) = &mut self.null_bits {
                    bits.append_n(true, *n);
                }
            }
            PageValidity::Nullable {
                valid,
                present_count,
            } => {
                if *present_count == valid.len() {
                    if let Some(bits) = &mut self.null_bits {
                        bits.append_n(true, valid.len());
                    }
                } else {
                    let bits = self.null_bits.get_or_insert_with(|| {
                        let mut b = BitBufferMut::with_capacity(self.logical_len + valid.len());
                        b.append_n(true, self.logical_len);
                        b
                    });
                    for &is_v in valid {
                        bits.append(is_v);
                    }
                }
            }
        }
    }

    fn flush_into(&mut self, out_chunks: &mut Vec<ArrayRef>) {
        if self.logical_len == 0 {
            return;
        }
        let views = std::mem::replace(&mut self.views, BufferMut::with_capacity(0)).freeze();
        let backing: Arc<[ByteBuffer]> = Arc::from(std::mem::take(&mut self.buffers));
        let validity = if !self.dtype.is_nullable() {
            Validity::NonNullable
        } else if let Some(bits) = self.null_bits.take() {
            Validity::from(bits.freeze())
        } else {
            Validity::AllValid
        };
        self.logical_len = 0;
        self.dict_backing_registered = false;
        // SAFETY: all views, backing buffer indices, validity lengths, and UTF-8 invariants were
        // verified while appending each page.
        let arr =
            unsafe { VarBinViewArray::new_unchecked(views, backing, self.dtype.clone(), validity) }
                .into_array();
        out_chunks.push(arr);
    }
}

enum PrimBufAcc {
    I32(BufferMut<i32>),
    U32(BufferMut<u32>),
    I64(BufferMut<i64>),
    U64(BufferMut<u64>),
    F32(BufferMut<f32>),
    F64(BufferMut<f64>),
    DecI32 {
        buf: BufferMut<i32>,
        dec_dt: DecimalDType,
    },
    DecI64 {
        buf: BufferMut<i64>,
        dec_dt: DecimalDType,
    },
    DecI128 {
        buf: BufferMut<i128>,
        dec_dt: DecimalDType,
    },
}

/// Accumulator fusing multi-page `PLAIN` and eager `RLE_DICTIONARY` primitive, temporal `Extension`
/// (`Date32`, `Time32`/`64`, `Timestamp`), and `Decimal` (`I32`, `I64`, `I128`) pages directly into
/// a **single flat `PrimitiveArray` / `ExtensionArray` / `DecimalArray`** per RowGroup/morsel!
struct PendingPrimitive {
    phys: PhysicalType,
    fixed_type_len: i32,
    nullable: bool,
    ext: Option<ExtDTypeRef>,
    buf: PrimBufAcc,
    null_bits: Option<BitBufferMut>,
    logical_len: usize,
}

impl PendingPrimitive {
    fn try_new(
        phys: PhysicalType,
        fixed_type_len: i32,
        dtype: &DType,
        capacity_hint: usize,
    ) -> Option<Self> {
        let (ext, inner_dtype) = match dtype {
            DType::Extension(e) if phys != PhysicalType::INT96 => {
                (Some(e.clone()), e.storage_dtype())
            }
            other => (None, other),
        };
        let (nullable, buf) = match inner_dtype {
            DType::Primitive(ptype, nullability) => {
                let b = match (phys, ptype) {
                    (PhysicalType::INT32, PType::I32) => {
                        PrimBufAcc::I32(BufferMut::with_capacity(capacity_hint))
                    }
                    (PhysicalType::INT32, PType::U32) => {
                        PrimBufAcc::U32(BufferMut::with_capacity(capacity_hint))
                    }
                    (PhysicalType::INT64, PType::I64) => {
                        PrimBufAcc::I64(BufferMut::with_capacity(capacity_hint))
                    }
                    (PhysicalType::INT64, PType::U64) => {
                        PrimBufAcc::U64(BufferMut::with_capacity(capacity_hint))
                    }
                    (PhysicalType::FLOAT, PType::F32) => {
                        PrimBufAcc::F32(BufferMut::with_capacity(capacity_hint))
                    }
                    (PhysicalType::DOUBLE, PType::F64) => {
                        PrimBufAcc::F64(BufferMut::with_capacity(capacity_hint))
                    }
                    _ => return None,
                };
                (*nullability == Nullability::Nullable, b)
            }
            DType::Decimal(dec_dt, nullability) => {
                let valid_phys = match phys {
                    PhysicalType::INT32 | PhysicalType::INT64 => true,
                    PhysicalType::FIXED_LEN_BYTE_ARRAY => {
                        usize::try_from(fixed_type_len).is_ok_and(|w| (1..=16).contains(&w))
                    }
                    _ => false,
                };
                if !valid_phys {
                    return None;
                }
                let b = match dec_dt.canonical_values_type() {
                    DecimalType::I32 => PrimBufAcc::DecI32 {
                        buf: BufferMut::with_capacity(capacity_hint),
                        dec_dt: *dec_dt,
                    },
                    DecimalType::I64 => PrimBufAcc::DecI64 {
                        buf: BufferMut::with_capacity(capacity_hint),
                        dec_dt: *dec_dt,
                    },
                    DecimalType::I128 => PrimBufAcc::DecI128 {
                        buf: BufferMut::with_capacity(capacity_hint),
                        dec_dt: *dec_dt,
                    },
                    _ => return None,
                };
                (*nullability == Nullability::Nullable, b)
            }
            _ => return None,
        };
        Some(Self {
            phys,
            fixed_type_len,
            nullable,
            ext,
            buf,
            null_bits: None,
            logical_len: 0,
        })
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.logical_len == 0
    }

    fn append_all_valid_n(&mut self, count: usize) {
        if self.nullable
            && count > 0
            && let Some(bits) = &mut self.null_bits
        {
            bits.append_n(true, count);
        }
    }

    #[cfg(target_endian = "little")]
    fn append_le_runs<T: Copy>(
        dst: &mut BufferMut<T>,
        raw: &[u8],
        local_runs: &[Range<usize>],
        sel_len: usize,
        max_end: usize,
    ) -> VortexResult<()> {
        let elem_sz = std::mem::size_of::<T>();
        let max_byte = max_end
            .checked_mul(elem_sz)
            .ok_or_else(|| vortex_err!("PLAIN primitive byte_len overflow"))?;
        vortex_ensure!(
            raw.len() >= max_byte,
            "Truncated PLAIN primitive page: need {max_byte} bytes, have {}",
            raw.len()
        );
        let base_len = dst.len();
        dst.reserve(sel_len);
        // SAFETY: `dst` has at least `sel_len` spare slots; `raw` has at least `max_byte` bytes,
        // and for every `r` in `local_runs`, `r.end <= max_end` and `sum(r.len()) == sel_len`.
        unsafe {
            let mut out_ptr = dst.spare_capacity_mut().as_mut_ptr().cast::<T>();
            let raw_ptr = raw.as_ptr();
            for r in local_runs {
                let n = r.len();
                if n == 0 {
                    continue;
                }
                std::ptr::copy_nonoverlapping(
                    raw_ptr.add(r.start * elem_sz),
                    out_ptr.cast::<u8>(),
                    n * elem_sz,
                );
                out_ptr = out_ptr.add(n);
            }
            dst.set_len(base_len + sel_len);
        }
        Ok(())
    }

    fn append_widened_le_i32_to_i64_runs(
        dst: &mut BufferMut<i64>,
        raw: &[u8],
        local_runs: &[Range<usize>],
        sel_len: usize,
        max_end: usize,
    ) -> VortexResult<()> {
        let max_byte = max_end
            .checked_mul(4)
            .ok_or_else(|| vortex_err!("PLAIN INT32 decimal byte_len overflow"))?;
        vortex_ensure!(raw.len() >= max_byte, "Truncated PLAIN INT32 decimal page");
        let base_len = dst.len();
        dst.reserve(sel_len);
        let spare = &mut dst.spare_capacity_mut()[..sel_len];
        let mut pos = 0usize;
        for r in local_runs {
            let (chunks, _) = raw[(r.start * 4)..(r.end * 4)].as_chunks::<4>();
            for c in chunks {
                spare[pos].write(i64::from(i32::from_le_bytes(*c)));
                pos += 1;
            }
        }
        // SAFETY: all `sel_len` slots in `spare` were initialized above.
        unsafe { dst.set_len(base_len + sel_len) };
        Ok(())
    }

    fn append_widened_le_i32_to_i128_runs(
        dst: &mut BufferMut<i128>,
        raw: &[u8],
        local_runs: &[Range<usize>],
        sel_len: usize,
        max_end: usize,
    ) -> VortexResult<()> {
        let max_byte = max_end
            .checked_mul(4)
            .ok_or_else(|| vortex_err!("PLAIN INT32 decimal byte_len overflow"))?;
        vortex_ensure!(raw.len() >= max_byte, "Truncated PLAIN INT32 decimal page");
        let base_len = dst.len();
        dst.reserve(sel_len);
        let spare = &mut dst.spare_capacity_mut()[..sel_len];
        let mut pos = 0usize;
        for r in local_runs {
            let (chunks, _) = raw[(r.start * 4)..(r.end * 4)].as_chunks::<4>();
            for c in chunks {
                spare[pos].write(i128::from(i32::from_le_bytes(*c)));
                pos += 1;
            }
        }
        // SAFETY: all `sel_len` slots in `spare` were initialized above.
        unsafe { dst.set_len(base_len + sel_len) };
        Ok(())
    }

    fn append_widened_le_i64_to_i128_runs(
        dst: &mut BufferMut<i128>,
        raw: &[u8],
        local_runs: &[Range<usize>],
        sel_len: usize,
        max_end: usize,
    ) -> VortexResult<()> {
        let max_byte = max_end
            .checked_mul(8)
            .ok_or_else(|| vortex_err!("PLAIN INT64 decimal byte_len overflow"))?;
        vortex_ensure!(raw.len() >= max_byte, "Truncated PLAIN INT64 decimal page");
        let base_len = dst.len();
        dst.reserve(sel_len);
        let spare = &mut dst.spare_capacity_mut()[..sel_len];
        let mut pos = 0usize;
        for r in local_runs {
            let (chunks, _) = raw[(r.start * 8)..(r.end * 8)].as_chunks::<8>();
            for c in chunks {
                spare[pos].write(i128::from(i64::from_le_bytes(*c)));
                pos += 1;
            }
        }
        // SAFETY: all `sel_len` slots in `spare` were initialized above.
        unsafe { dst.set_len(base_len + sel_len) };
        Ok(())
    }

    fn append_narrowed_le_i64_to_i32_runs(
        dst: &mut BufferMut<i32>,
        raw: &[u8],
        local_runs: &[Range<usize>],
        sel_len: usize,
        max_end: usize,
    ) -> VortexResult<()> {
        let max_byte = max_end
            .checked_mul(8)
            .ok_or_else(|| vortex_err!("PLAIN INT64 decimal byte_len overflow"))?;
        vortex_ensure!(raw.len() >= max_byte, "Truncated PLAIN INT64 decimal page");
        let base_len = dst.len();
        dst.reserve(sel_len);
        let spare = &mut dst.spare_capacity_mut()[..sel_len];
        let mut pos = 0usize;
        for r in local_runs {
            let (chunks, _) = raw[(r.start * 8)..(r.end * 8)].as_chunks::<8>();
            for c in chunks {
                let v = i64::from_le_bytes(*c);
                let n = i32::try_from(v)
                    .map_err(|_| vortex_err!("Decimal INT64 value {v} overflows canonical i32"))?;
                spare[pos].write(n);
                pos += 1;
            }
        }
        // SAFETY: all `sel_len` slots in `spare` were initialized above.
        unsafe { dst.set_len(base_len + sel_len) };
        Ok(())
    }

    fn try_append_plain_runs(
        &mut self,
        values: &Bytes,
        page_valid: &PageValidity,
        local_runs: &[Range<usize>],
    ) -> VortexResult<bool> {
        if !cfg!(target_endian = "little") || !page_valid.is_all_present() {
            return Ok(false);
        }
        let raw = values.as_ref();
        let fixed_w = usize::try_from(self.fixed_type_len).unwrap_or(0);
        if matches!(
            self.buf,
            PrimBufAcc::DecI32 { .. } | PrimBufAcc::DecI64 { .. }
        ) && self.phys == PhysicalType::FIXED_LEN_BYTE_ARRAY
        {
            let max_w = if matches!(self.buf, PrimBufAcc::DecI32 { .. }) {
                4
            } else {
                8
            };
            if fixed_w == 0 || fixed_w > max_w {
                return Ok(false);
            }
        }

        let mut sel_len = 0usize;
        let mut max_end = 0usize;
        for r in local_runs {
            let n = r.len();
            if n > 0 {
                sel_len += n;
                if r.end > max_end {
                    max_end = r.end;
                }
            }
        }
        if sel_len == 0 {
            return Ok(true);
        }

        #[cfg(target_endian = "little")]
        match (&mut self.buf, self.phys) {
            (PrimBufAcc::I32(b) | PrimBufAcc::DecI32 { buf: b, .. }, PhysicalType::INT32) => {
                Self::append_le_runs(b, raw, local_runs, sel_len, max_end)?;
            }
            (PrimBufAcc::U32(b), PhysicalType::INT32) => {
                Self::append_le_runs(b, raw, local_runs, sel_len, max_end)?;
            }
            (PrimBufAcc::I64(b) | PrimBufAcc::DecI64 { buf: b, .. }, PhysicalType::INT64) => {
                Self::append_le_runs(b, raw, local_runs, sel_len, max_end)?;
            }
            (PrimBufAcc::U64(b), PhysicalType::INT64) => {
                Self::append_le_runs(b, raw, local_runs, sel_len, max_end)?;
            }
            (PrimBufAcc::F32(b), PhysicalType::FLOAT) => {
                Self::append_le_runs(b, raw, local_runs, sel_len, max_end)?;
            }
            (PrimBufAcc::F64(b), PhysicalType::DOUBLE) => {
                Self::append_le_runs(b, raw, local_runs, sel_len, max_end)?;
            }
            (PrimBufAcc::DecI32 { buf, .. }, PhysicalType::INT64) => {
                Self::append_narrowed_le_i64_to_i32_runs(buf, raw, local_runs, sel_len, max_end)?;
            }
            (PrimBufAcc::DecI32 { buf, .. }, PhysicalType::FIXED_LEN_BYTE_ARRAY) => {
                let max_byte = max_end
                    .checked_mul(fixed_w)
                    .ok_or_else(|| vortex_err!("Decimal FIXED_LEN_BYTE_ARRAY byte_len overflow"))?;
                vortex_ensure!(
                    raw.len() >= max_byte,
                    "Truncated Decimal FIXED_LEN_BYTE_ARRAY({fixed_w}) page: need {max_byte}, have {}",
                    raw.len()
                );
                buf.reserve(sel_len);
                for r in local_runs {
                    let n = r.len();
                    if n > 0 {
                        PlainDecoder::append_be_bytes_to_i32_all_present(
                            &raw[(r.start * fixed_w)..],
                            fixed_w,
                            n,
                            buf,
                        )?;
                    }
                }
            }
            (PrimBufAcc::DecI64 { buf, .. }, PhysicalType::INT32) => {
                Self::append_widened_le_i32_to_i64_runs(buf, raw, local_runs, sel_len, max_end)?;
            }
            (PrimBufAcc::DecI64 { buf, .. }, PhysicalType::FIXED_LEN_BYTE_ARRAY) => {
                let max_byte = max_end
                    .checked_mul(fixed_w)
                    .ok_or_else(|| vortex_err!("Decimal FIXED_LEN_BYTE_ARRAY byte_len overflow"))?;
                vortex_ensure!(
                    raw.len() >= max_byte,
                    "Truncated Decimal FIXED_LEN_BYTE_ARRAY({fixed_w}) page: need {max_byte}, have {}",
                    raw.len()
                );
                buf.reserve(sel_len);
                for r in local_runs {
                    let n = r.len();
                    if n > 0 {
                        PlainDecoder::append_be_bytes_to_i64_all_present(
                            &raw[(r.start * fixed_w)..],
                            fixed_w,
                            n,
                            buf,
                        )?;
                    }
                }
            }
            (PrimBufAcc::DecI128 { buf, .. }, PhysicalType::INT32) => {
                Self::append_widened_le_i32_to_i128_runs(buf, raw, local_runs, sel_len, max_end)?;
            }
            (PrimBufAcc::DecI128 { buf, .. }, PhysicalType::INT64) => {
                Self::append_widened_le_i64_to_i128_runs(buf, raw, local_runs, sel_len, max_end)?;
            }
            (PrimBufAcc::DecI128 { buf, .. }, PhysicalType::FIXED_LEN_BYTE_ARRAY) => {
                let max_byte = max_end
                    .checked_mul(fixed_w)
                    .ok_or_else(|| vortex_err!("Decimal FIXED_LEN_BYTE_ARRAY byte_len overflow"))?;
                vortex_ensure!(
                    raw.len() >= max_byte,
                    "Truncated Decimal FIXED_LEN_BYTE_ARRAY({fixed_w}) page: need {max_byte}, have {}",
                    raw.len()
                );
                buf.reserve(sel_len);
                for r in local_runs {
                    let n = r.len();
                    if n > 0 {
                        PlainDecoder::append_be_bytes_to_i128_all_present(
                            &raw[(r.start * fixed_w)..],
                            fixed_w,
                            n,
                            buf,
                        )?;
                    }
                }
            }
            _ => return Ok(false),
        }
        self.append_all_valid_n(sel_len);
        self.logical_len += sel_len;
        Ok(true)
    }

    fn unwrap_ready_storage(ready: &ArrayRef) -> ArrayRef {
        if let Some(ext_arr) = ready.as_opt::<Extension>() {
            ext_arr.storage_array().clone()
        } else {
            ready.clone()
        }
    }

    fn try_append_dict_full_page(
        &mut self,
        encoded_codes: &Bytes,
        page_valid: &PageValidity,
        dict: &DecodedDictValues,
    ) -> VortexResult<bool> {
        if !page_valid.is_all_present() {
            let len = page_valid.logical_len();
            let full_run = 0..len;
            return self.try_append_dict_selected_runs(
                encoded_codes,
                page_valid,
                std::slice::from_ref(&full_run),
                dict,
            );
        }
        let present = page_valid.present_count();
        if present == 0 {
            return Ok(true);
        }
        let Some(ready_raw) = dict.ready_array() else {
            return Ok(false);
        };
        let ready = Self::unwrap_ready_storage(ready_raw);
        let (&bit_width, code_stream) = encoded_codes
            .split_first()
            .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
        let dlen = dict.len();
        match &mut self.buf {
            PrimBufAcc::I32(b) => {
                let Some(prim) = ready.as_opt::<Primitive>() else {
                    return Ok(false);
                };
                HybridRleDecoder::decode_gather_append(
                    code_stream,
                    bit_width,
                    present,
                    &prim.as_slice::<i32>()[..dlen],
                    b,
                )?;
            }
            PrimBufAcc::U32(b) => {
                let Some(prim) = ready.as_opt::<Primitive>() else {
                    return Ok(false);
                };
                HybridRleDecoder::decode_gather_append(
                    code_stream,
                    bit_width,
                    present,
                    &prim.as_slice::<u32>()[..dlen],
                    b,
                )?;
            }
            PrimBufAcc::I64(b) => {
                let Some(prim) = ready.as_opt::<Primitive>() else {
                    return Ok(false);
                };
                HybridRleDecoder::decode_gather_append(
                    code_stream,
                    bit_width,
                    present,
                    &prim.as_slice::<i64>()[..dlen],
                    b,
                )?;
            }
            PrimBufAcc::U64(b) => {
                let Some(prim) = ready.as_opt::<Primitive>() else {
                    return Ok(false);
                };
                HybridRleDecoder::decode_gather_append(
                    code_stream,
                    bit_width,
                    present,
                    &prim.as_slice::<u64>()[..dlen],
                    b,
                )?;
            }
            PrimBufAcc::F32(b) => {
                let Some(prim) = ready.as_opt::<Primitive>() else {
                    return Ok(false);
                };
                HybridRleDecoder::decode_gather_append(
                    code_stream,
                    bit_width,
                    present,
                    &prim.as_slice::<f32>()[..dlen],
                    b,
                )?;
            }
            PrimBufAcc::F64(b) => {
                let Some(prim) = ready.as_opt::<Primitive>() else {
                    return Ok(false);
                };
                HybridRleDecoder::decode_gather_append(
                    code_stream,
                    bit_width,
                    present,
                    &prim.as_slice::<f64>()[..dlen],
                    b,
                )?;
            }
            PrimBufAcc::DecI32 { buf, .. } => {
                let Some(dec) = ready.as_opt::<Decimal>() else {
                    return Ok(false);
                };
                if dec.values_type() != DecimalType::I32 {
                    return Ok(false);
                }
                let dict_buf = dec.buffer::<i32>();
                HybridRleDecoder::decode_gather_append(
                    code_stream,
                    bit_width,
                    present,
                    &dict_buf.as_slice()[..dlen],
                    buf,
                )?;
            }
            PrimBufAcc::DecI64 { buf, .. } => {
                let Some(dec) = ready.as_opt::<Decimal>() else {
                    return Ok(false);
                };
                if dec.values_type() != DecimalType::I64 {
                    return Ok(false);
                }
                let dict_buf = dec.buffer::<i64>();
                HybridRleDecoder::decode_gather_append(
                    code_stream,
                    bit_width,
                    present,
                    &dict_buf.as_slice()[..dlen],
                    buf,
                )?;
            }
            PrimBufAcc::DecI128 { buf, .. } => {
                let Some(dec) = ready.as_opt::<Decimal>() else {
                    return Ok(false);
                };
                if dec.values_type() != DecimalType::I128 {
                    return Ok(false);
                }
                let dict_buf = dec.buffer::<i128>();
                HybridRleDecoder::decode_gather_append(
                    code_stream,
                    bit_width,
                    present,
                    &dict_buf.as_slice()[..dlen],
                    buf,
                )?;
            }
        }
        self.append_all_valid_n(present);
        self.logical_len += present;
        Ok(true)
    }

    fn try_append_dict_selected_runs(
        &mut self,
        encoded_codes: &Bytes,
        page_valid: &PageValidity,
        local_runs: &[Range<usize>],
        dict: &DecodedDictValues,
    ) -> VortexResult<bool> {
        let sel_len: usize = local_runs.iter().map(Range::len).sum();
        if sel_len == 0 {
            return Ok(true);
        }
        let Some(ready_raw) = dict.ready_array() else {
            return Ok(false);
        };
        let ready = Self::unwrap_ready_storage(ready_raw);
        let (bit_width, code_stream) = if page_valid.present_count() == 0 {
            (0u8, &[][..])
        } else {
            let (&bw, cs) = encoded_codes
                .split_first()
                .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
            (bw, cs)
        };
        let dlen = dict.len();
        let prior_len = self.logical_len;
        let nullable = self.nullable;
        let null_bits = &mut self.null_bits;
        macro_rules! gather_prim {
            ($ty:ty, $dst:expr) => {{
                let Some(prim) = ready.as_opt::<Primitive>() else {
                    return Ok(false);
                };
                HybridRleDecoder::decode_gather_runs_append(
                    code_stream,
                    bit_width,
                    page_valid,
                    local_runs,
                    &prim.as_slice::<$ty>()[..dlen],
                    $dst,
                    if nullable {
                        Some((null_bits, prior_len))
                    } else {
                        None
                    },
                )?;
            }};
        }
        macro_rules! gather_dec {
            ($ty:ty, $dec_ty:expr, $dst:expr) => {{
                let Some(dec) = ready.as_opt::<Decimal>() else {
                    return Ok(false);
                };
                if dec.values_type() != $dec_ty {
                    return Ok(false);
                }
                let dict_buf = dec.buffer::<$ty>();
                HybridRleDecoder::decode_gather_runs_append(
                    code_stream,
                    bit_width,
                    page_valid,
                    local_runs,
                    &dict_buf.as_slice()[..dlen],
                    $dst,
                    if nullable {
                        Some((null_bits, prior_len))
                    } else {
                        None
                    },
                )?;
            }};
        }

        match &mut self.buf {
            PrimBufAcc::I32(b) => gather_prim!(i32, b),
            PrimBufAcc::U32(b) => gather_prim!(u32, b),
            PrimBufAcc::I64(b) => gather_prim!(i64, b),
            PrimBufAcc::U64(b) => gather_prim!(u64, b),
            PrimBufAcc::F32(b) => gather_prim!(f32, b),
            PrimBufAcc::F64(b) => gather_prim!(f64, b),
            PrimBufAcc::DecI32 { buf, .. } => gather_dec!(i32, DecimalType::I32, buf),
            PrimBufAcc::DecI64 { buf, .. } => gather_dec!(i64, DecimalType::I64, buf),
            PrimBufAcc::DecI128 { buf, .. } => gather_dec!(i128, DecimalType::I128, buf),
        }
        self.logical_len += sel_len;
        Ok(true)
    }

    fn flush_into(&mut self, out_chunks: &mut Vec<ArrayRef>) -> VortexResult<()> {
        if self.logical_len == 0 {
            return Ok(());
        }
        let validity = if !self.nullable {
            Validity::NonNullable
        } else if let Some(bits) = self.null_bits.take() {
            Validity::from(bits.freeze())
        } else {
            Validity::AllValid
        };
        self.logical_len = 0;
        let base_arr = match &mut self.buf {
            PrimBufAcc::I32(b) => PrimitiveArray::new(
                std::mem::replace(b, BufferMut::with_capacity(0)).freeze(),
                validity,
            )
            .into_array(),
            PrimBufAcc::U32(b) => PrimitiveArray::new(
                std::mem::replace(b, BufferMut::with_capacity(0)).freeze(),
                validity,
            )
            .into_array(),
            PrimBufAcc::I64(b) => PrimitiveArray::new(
                std::mem::replace(b, BufferMut::with_capacity(0)).freeze(),
                validity,
            )
            .into_array(),
            PrimBufAcc::U64(b) => PrimitiveArray::new(
                std::mem::replace(b, BufferMut::with_capacity(0)).freeze(),
                validity,
            )
            .into_array(),
            PrimBufAcc::F32(b) => PrimitiveArray::new(
                std::mem::replace(b, BufferMut::with_capacity(0)).freeze(),
                validity,
            )
            .into_array(),
            PrimBufAcc::F64(b) => PrimitiveArray::new(
                std::mem::replace(b, BufferMut::with_capacity(0)).freeze(),
                validity,
            )
            .into_array(),
            PrimBufAcc::DecI32 { buf, dec_dt } => {
                let frozen = std::mem::replace(buf, BufferMut::with_capacity(0)).freeze();
                // SAFETY: `frozen` holds canonical `i32` decimal values matching `*dec_dt` and `validity`.
                unsafe { DecimalArray::new_unchecked(frozen, *dec_dt, validity) }.into_array()
            }
            PrimBufAcc::DecI64 { buf, dec_dt } => {
                let frozen = std::mem::replace(buf, BufferMut::with_capacity(0)).freeze();
                // SAFETY: `frozen` holds canonical `i64` decimal values matching `*dec_dt` and `validity`.
                unsafe { DecimalArray::new_unchecked(frozen, *dec_dt, validity) }.into_array()
            }
            PrimBufAcc::DecI128 { buf, dec_dt } => {
                let frozen = std::mem::replace(buf, BufferMut::with_capacity(0)).freeze();
                // SAFETY: `frozen` holds canonical `i128` decimal values matching `*dec_dt` and `validity`.
                unsafe { DecimalArray::new_unchecked(frozen, *dec_dt, validity) }.into_array()
            }
        };
        let final_arr = match &self.ext {
            Some(ext) => ExtensionArray::try_new(ext.clone(), base_arr)?.into_array(),
            None => base_arr,
        };
        out_chunks.push(final_arr);
        Ok(())
    }
}

struct PlannedPageWork {
    loc: PageLocation,
    page_rows: usize,
    local_runs: Vec<Range<usize>>,
}

/// Stateless `RowSet`-driven skipped Parquet column-chunk decoder.
#[derive(Debug, Default)]
pub struct SkippedPageDecoder;

impl SkippedPageDecoder {
    /// Decodes `rows` (`0..window_len` inside `window_range` of `0..rg_rows`) from `slices`
    /// directly into a Vortex [`ArrayRef`] of `dtype` with zero Arrow intermediates.
    #[allow(deprecated)]
    #[expect(clippy::too_many_arguments)]
    pub fn decode_column(
        col_meta: &ColumnChunkMetaData,
        descr: &ColumnDescPtr,
        dtype: &DType,
        file_len: u64,
        rg_rows: u64,
        locations: Option<&[PageLocation]>,
        window_range: &Range<u64>,
        rows: &RowSet,
        slices: &[(Range<u64>, Bytes)],
        shared_dict: Option<&OnceLock<Arc<DecodedDictValues>>>,
    ) -> VortexResult<ArrayRef> {
        Self::decode_column_with_options(
            col_meta,
            descr,
            dtype,
            file_len,
            rg_rows,
            locations,
            window_range,
            rows,
            slices,
            shared_dict,
            false,
        )
    }

    /// Decodes `rows` (`0..window_len` inside `window_range` of `0..rg_rows`) from `slices`,
    /// optionally materializing `RLE_DICTIONARY` pages directly into a single flat `PrimitiveArray`
    /// or `VarBinViewArray` (`eager_dict = true`) with zero intermediate `u32` code buffers!
    #[allow(deprecated)]
    #[expect(clippy::too_many_arguments)]
    pub fn decode_column_with_options(
        col_meta: &ColumnChunkMetaData,
        descr: &ColumnDescPtr,
        dtype: &DType,
        file_len: u64,
        rg_rows: u64,
        locations: Option<&[PageLocation]>,
        window_range: &Range<u64>,
        rows: &RowSet,
        slices: &[(Range<u64>, Bytes)],
        shared_dict: Option<&OnceLock<Arc<DecodedDictValues>>>,
        eager_dict: bool,
    ) -> VortexResult<ArrayRef> {
        vortex_ensure!(
            descr.max_rep_level() == 0 && descr.max_def_level() <= 1,
            "SkippedPageDecoder handles flat columns (max_rep_level=0, max_def_level<=1); got rep={}, def={}",
            descr.max_rep_level(),
            descr.max_def_level()
        );

        let chunk_range = PageRangePlanner::validate_chunk_bounds(col_meta, file_len)?;
        let rg_runs = PageRangePlanner::to_rg_row_runs(rows, window_range, rg_rows);
        if rg_runs.is_empty() {
            return Self::empty_column_array(descr, dtype);
        }

        let sound_locs =
            locations.filter(|l| PageRangePlanner::offset_index_is_sound(l, &chunk_range, rg_rows));
        let reader = Arc::new(SparseChunkReader::from_slices(file_len, slices)?);

        let mut local_dict: Option<Arc<DecodedDictValues>> =
            shared_dict.and_then(|cell| cell.get().cloned());
        let total_selected_rows: usize = rg_runs
            .iter()
            .map(|r| usize::try_from(r.end.saturating_sub(r.start)).unwrap_or(0))
            .sum();
        let can_fuse_vbv = descr.physical_type() == PhysicalType::BYTE_ARRAY
            && matches!(dtype, DType::Utf8(_) | DType::Binary(_));
        let mut pending_vbv = if can_fuse_vbv {
            Some(PendingVarBinView::new(dtype.clone(), total_selected_rows))
        } else {
            None
        };
        let mut pending_prim = PendingPrimitive::try_new(
            descr.physical_type(),
            descr.type_length(),
            dtype,
            total_selected_rows,
        );
        let mut out_chunks: Vec<ArrayRef> = Vec::new();

        if let Some(locs) = sound_locs {
            let work = Self::collect_indexed_work(locs, rg_rows, &rg_runs)?;
            if work.is_empty() {
                return Self::empty_column_array(descr, dtype);
            }
            let pages = Self::load_indexed_pages(&reader, col_meta, file_len, rg_rows, &work)?;
            for (item, page) in work.iter().zip(pages.iter()) {
                Self::process_decoded_data_page(
                    page,
                    item.page_rows,
                    &item.local_runs,
                    col_meta,
                    descr,
                    dtype,
                    rg_rows,
                    &reader,
                    Some(&locs[0]),
                    None,
                    shared_dict,
                    &mut local_dict,
                    eager_dict,
                    &mut pending_vbv,
                    &mut pending_prim,
                    &mut out_chunks,
                )?;
            }
        } else {
            let mut stream = PageStream::try_new(Arc::clone(&reader), col_meta, rg_rows, None)?;
            let mut page_row_cursor = 0u64;
            let mut run_idx = 0usize;
            let last_needed_row = rg_runs.last().map_or(0, |r| r.end);

            while let Some(peek) = stream.peek_next()? {
                if peek.is_dictionary {
                    stream.skip_next()?;
                    continue;
                }
                if page_row_cursor >= last_needed_row {
                    break;
                }

                let page_start = page_row_cursor;
                let page_end = page_start.saturating_add(peek.num_rows);
                page_row_cursor = page_end;

                while run_idx < rg_runs.len() && rg_runs[run_idx].end <= page_start {
                    run_idx += 1;
                }
                if run_idx >= rg_runs.len() {
                    break;
                }

                let page_rows = usize::try_from(peek.num_rows)
                    .map_err(|e| vortex_err!("Page row count overflow: {e}"))?;
                let local_runs =
                    Self::clip_runs_to_page(&rg_runs, run_idx, page_start, page_end, page_rows);

                if local_runs.is_empty() {
                    stream.skip_next()?;
                    continue;
                }

                let Some(page) = stream.next_page()? else {
                    break;
                };
                if page.is_dictionary_page() {
                    let decoded = Arc::new(ParquetDictDecoder::decode_dictionary_page(
                        &page, descr, dtype,
                    )?);
                    if let Some(cell) = shared_dict {
                        let _ = cell.set(Arc::clone(&decoded));
                    }
                    local_dict = Some(decoded);
                    continue;
                }

                Self::process_decoded_data_page(
                    &page,
                    page_rows,
                    &local_runs,
                    col_meta,
                    descr,
                    dtype,
                    rg_rows,
                    &reader,
                    None,
                    Some(&mut stream),
                    shared_dict,
                    &mut local_dict,
                    eager_dict,
                    &mut pending_vbv,
                    &mut pending_prim,
                    &mut out_chunks,
                )?;
            }
        }

        if let Some(vbv) = &mut pending_vbv
            && !vbv.is_empty()
        {
            vbv.flush_into(&mut out_chunks);
        }
        if let Some(prim) = &mut pending_prim
            && !prim.is_empty()
        {
            prim.flush_into(&mut out_chunks)?;
        }

        if descr.physical_type() == PhysicalType::FIXED_LEN_BYTE_ARRAY
            && matches!(dtype, DType::Binary(_))
        {
            return match out_chunks.len() {
                0 => Self::empty_column_array(descr, dtype),
                1 if out_chunks[0].is::<VarBin>() => Ok(out_chunks.swap_remove(0)),
                _ => {
                    Self::pack_fixed_binary_chunks_to_varbin(out_chunks, descr.type_length(), dtype)
                }
            };
        }

        match out_chunks.len() {
            0 => Self::empty_column_array(descr, dtype),
            1 => Ok(out_chunks.swap_remove(0)),
            _ => Ok(ChunkedArray::try_new(out_chunks, dtype.clone())?.into_array()),
        }
    }

    #[allow(deprecated)]
    fn empty_column_array(descr: &ColumnDescPtr, dtype: &DType) -> VortexResult<ArrayRef> {
        if descr.physical_type() == PhysicalType::FIXED_LEN_BYTE_ARRAY
            && matches!(dtype, DType::Binary(_))
        {
            let width = usize::try_from(descr.type_length())
                .map_err(|e| vortex_err!("Invalid FIXED_LEN_BYTE_ARRAY length: {e}"))?;
            let pv = if dtype.is_nullable() {
                PageValidity::AllValid(0)
            } else {
                PageValidity::NonNullable(0)
            };
            return PlainDecoder::build_fixed_len_varbin_array(
                Bytes::new(),
                width,
                &pv,
                dtype.is_nullable(),
            );
        }
        Ok(builder_with_capacity(dtype, 0).finish())
    }

    fn pack_fixed_binary_chunks_to_varbin(
        chunks: Vec<ArrayRef>,
        fixed_type_len: i32,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        let width = usize::try_from(fixed_type_len)
            .map_err(|e| vortex_err!("Invalid FIXED_LEN_BYTE_ARRAY length: {e}"))?;
        let total_rows: usize = chunks.iter().map(ArrayRef::len).sum();
        let mut out_bytes: Vec<u8> = Vec::with_capacity(total_rows.saturating_mul(width));
        let mut valid_flags: Vec<bool> = Vec::with_capacity(total_rows);
        let mut present_count = 0usize;

        fn append_chunk(
            chunk: &ArrayRef,
            row_range: Option<Range<usize>>,
            width: usize,
            out_bytes: &mut Vec<u8>,
            valid_flags: &mut Vec<bool>,
            present_count: &mut usize,
        ) -> VortexResult<()> {
            if let Some(sliced) = chunk.as_opt::<Slice>() {
                let inner_r = sliced.slice_range().clone();
                let composed = match row_range {
                    Some(sub) => (inner_r.start + sub.start)..(inner_r.start + sub.end),
                    None => inner_r,
                };
                return append_chunk(
                    sliced.child(),
                    Some(composed),
                    width,
                    out_bytes,
                    valid_flags,
                    present_count,
                );
            }
            if let Some(chunked) = chunk.as_opt::<Chunked>() {
                let r = row_range.unwrap_or(0..chunk.len());
                let mut cur = 0usize;
                for sub in chunked.chunks() {
                    let sub_start = cur;
                    let sub_end = cur + sub.len();
                    cur = sub_end;
                    if sub_end <= r.start || sub_start >= r.end {
                        continue;
                    }
                    let lo = r.start.saturating_sub(sub_start);
                    let hi = r.end.min(sub_end) - sub_start;
                    append_chunk(
                        &sub,
                        Some(lo..hi),
                        width,
                        out_bytes,
                        valid_flags,
                        present_count,
                    )?;
                }
                return Ok(());
            }
            let r = row_range.unwrap_or(0..chunk.len());
            if let Some(vb) = chunk.as_opt::<VarBin>() {
                let raw = vb.bytes().as_slice();
                let validity = vb.varbin_validity();
                let offs_prim = vb
                    .offsets()
                    .as_opt::<Primitive>()
                    .ok_or_else(|| vortex_err!("Expected Primitive VarBin offsets"))?;
                let get_off = |i: usize| -> usize {
                    match offs_prim.ptype() {
                        PType::I32 => usize::try_from(offs_prim.as_slice::<i32>()[i]).unwrap_or(0),
                        PType::I64 => usize::try_from(offs_prim.as_slice::<i64>()[i]).unwrap_or(0),
                        PType::U32 => usize::try_from(offs_prim.as_slice::<u32>()[i]).unwrap_or(0),
                        PType::U64 => usize::try_from(offs_prim.as_slice::<u64>()[i]).unwrap_or(0),
                        _ => 0,
                    }
                };
                match validity {
                    Validity::NonNullable | Validity::AllValid => {
                        for i in r {
                            let s = get_off(i);
                            let e = get_off(i + 1);
                            out_bytes.extend_from_slice(&raw[s..e]);
                            valid_flags.push(true);
                            *present_count += 1;
                        }
                    }
                    Validity::AllInvalid => {
                        valid_flags.resize(valid_flags.len() + r.len(), false);
                    }
                    Validity::Array(val_arr) => {
                        let b = val_arr
                            .as_opt::<vortex_array::arrays::Bool>()
                            .ok_or_else(|| vortex_err!("Expected Bool validity array"))?;
                        let bits = b.to_bit_buffer();
                        for i in r {
                            if bits.value(i) {
                                let s = get_off(i);
                                let e = get_off(i + 1);
                                out_bytes.extend_from_slice(&raw[s..e]);
                                valid_flags.push(true);
                                *present_count += 1;
                            } else {
                                valid_flags.push(false);
                            }
                        }
                    }
                }
                return Ok(());
            }
            if let Some(dict_arr) = chunk.as_opt::<Dict>() {
                let codes_prim = dict_arr
                    .codes()
                    .as_opt::<Primitive>()
                    .ok_or_else(|| vortex_err!("Expected Primitive Dict codes"))?;
                let codes = codes_prim.as_slice::<u32>();
                let vals_vb = dict_arr.values().as_opt::<VarBin>().ok_or_else(|| {
                    vortex_err!("Expected VarBin Dict values for FixedSizeBinary")
                })?;
                let raw = vals_vb.bytes().as_slice();
                let validity = codes_prim.validity()?;
                match validity {
                    Validity::NonNullable | Validity::AllValid => {
                        for &c in &codes[r] {
                            let s = (c as usize) * width;
                            out_bytes.extend_from_slice(&raw[s..s + width]);
                            valid_flags.push(true);
                            *present_count += 1;
                        }
                    }
                    Validity::AllInvalid => {
                        valid_flags.resize(valid_flags.len() + r.len(), false);
                    }
                    Validity::Array(val_arr) => {
                        let b = val_arr
                            .as_opt::<vortex_array::arrays::Bool>()
                            .ok_or_else(|| vortex_err!("Expected Bool validity array"))?;
                        let bits = b.to_bit_buffer();
                        for i in r {
                            if bits.value(i) {
                                let c = codes[i];
                                let s = (c as usize) * width;
                                out_bytes.extend_from_slice(&raw[s..s + width]);
                                valid_flags.push(true);
                                *present_count += 1;
                            } else {
                                valid_flags.push(false);
                            }
                        }
                    }
                }
                return Ok(());
            }
            vortex_bail!(
                "Unexpected chunk encoding {} in FixedSizeBinary VarBin packer",
                chunk.encoding_id()
            )
        }

        for chunk in &chunks {
            append_chunk(
                chunk,
                None,
                width,
                &mut out_bytes,
                &mut valid_flags,
                &mut present_count,
            )?;
        }
        let pv = if !dtype.is_nullable() {
            PageValidity::NonNullable(total_rows)
        } else if present_count == total_rows {
            PageValidity::AllValid(total_rows)
        } else {
            PageValidity::Nullable {
                valid: valid_flags,
                present_count,
            }
        };
        PlainDecoder::build_fixed_len_varbin_array(
            Bytes::from(out_bytes),
            width,
            &pv,
            dtype.is_nullable(),
        )
    }

    /// Decodes **only** `u32` dictionary codes (`PrimitiveArray`) for `rows` inside `window_range`,
    /// skipping the dictionary page completely (`0` dict I/O & `0` dict decode!).
    #[allow(deprecated)]
    #[expect(clippy::too_many_arguments)]
    pub fn decode_dict_codes_column(
        col_meta: &ColumnChunkMetaData,
        descr: &ColumnDescPtr,
        dict_len: Option<usize>,
        nullable_codes: bool,
        file_len: u64,
        rg_rows: u64,
        locations: Option<&[PageLocation]>,
        window_range: &Range<u64>,
        rows: &RowSet,
        slices: &[(Range<u64>, Bytes)],
    ) -> VortexResult<ArrayRef> {
        let codes_dtype = DType::Primitive(
            PType::U32,
            if nullable_codes {
                Nullability::Nullable
            } else {
                Nullability::NonNullable
            },
        );
        let chunk_range = PageRangePlanner::validate_chunk_bounds(col_meta, file_len)?;
        let rg_runs = PageRangePlanner::to_rg_row_runs(rows, window_range, rg_rows);
        if rg_runs.is_empty() {
            return Ok(builder_with_capacity(&codes_dtype, 0).finish());
        }

        let total_sel_rows: usize = rg_runs
            .iter()
            .map(|r| usize::try_from(r.end.saturating_sub(r.start)).unwrap_or(0))
            .sum();
        let sound_locs =
            locations.filter(|l| PageRangePlanner::offset_index_is_sound(l, &chunk_range, rg_rows));
        let reader = Arc::new(SparseChunkReader::from_slices(file_len, slices)?);

        let mut fused_codes = BufferMut::<u32>::with_capacity(total_sel_rows);
        let mut out_chunks: Vec<ArrayRef> = Vec::new();
        let flush_fused = |fused: &mut BufferMut<u32>, chunks: &mut Vec<ArrayRef>| {
            if !fused.is_empty() {
                let validity = if nullable_codes {
                    Validity::AllValid
                } else {
                    Validity::NonNullable
                };
                let buf = std::mem::replace(fused, BufferMut::with_capacity(0)).freeze();
                chunks.push(PrimitiveArray::new(buf, validity).into_array());
            }
        };

        if let Some(locs) = sound_locs {
            let work = Self::collect_indexed_work(locs, rg_rows, &rg_runs)?;
            if work.is_empty() {
                return Ok(builder_with_capacity(&codes_dtype, 0).finish());
            }
            let pages = Self::load_indexed_pages(&reader, col_meta, file_len, rg_rows, &work)?;
            for (item, page) in work.iter().zip(pages.iter()) {
                let is_full =
                    item.local_runs.len() == 1 && item.local_runs[0] == (0..item.page_rows);
                if is_full {
                    let (enc_codes, pv) =
                        DefLevelSplitter::split_flat_page(page, descr.max_def_level())?;
                    if pv.is_all_present() {
                        let present = pv.present_count();
                        if present > 0 {
                            let (&bw, stream) = enc_codes
                                .split_first()
                                .ok_or_else(|| vortex_err!("Empty Parquet dict code stream"))?;
                            HybridRleDecoder::decode_u32_append(
                                stream,
                                bw,
                                present,
                                dict_len,
                                &mut fused_codes,
                            )?;
                        }
                        continue;
                    }
                    flush_fused(&mut fused_codes, &mut out_chunks);
                    out_chunks.push(ParquetDictDecoder::decode_codes_only(
                        page,
                        descr,
                        dict_len,
                        nullable_codes,
                    )?);
                } else {
                    flush_fused(&mut fused_codes, &mut out_chunks);
                    let (sel_codes, sel_validity, _) = Self::decode_selected_dict_codes(
                        page,
                        descr,
                        &item.local_runs,
                        dict_len,
                        nullable_codes,
                        false,
                    )?;
                    out_chunks.push(PrimitiveArray::new(sel_codes, sel_validity).into_array());
                }
            }
        } else {
            let mut stream = PageStream::try_new(reader, col_meta, rg_rows, None)?;
            let mut page_row_cursor = 0u64;
            let mut run_idx = 0usize;
            let last_needed_row = rg_runs.last().map_or(0, |r| r.end);

            while let Some(peek) = stream.peek_next()? {
                if peek.is_dictionary {
                    stream.skip_next()?;
                    continue;
                }
                if page_row_cursor >= last_needed_row {
                    break;
                }
                let page_start = page_row_cursor;
                let page_end = page_start.saturating_add(peek.num_rows);
                page_row_cursor = page_end;

                while run_idx < rg_runs.len() && rg_runs[run_idx].end <= page_start {
                    run_idx += 1;
                }
                if run_idx >= rg_runs.len() {
                    break;
                }

                let page_rows = usize::try_from(peek.num_rows)
                    .map_err(|e| vortex_err!("Page row count overflow: {e}"))?;
                let local_runs =
                    Self::clip_runs_to_page(&rg_runs, run_idx, page_start, page_end, page_rows);

                if local_runs.is_empty() {
                    stream.skip_next()?;
                    continue;
                }
                let Some(page) = stream.next_page()? else {
                    break;
                };
                if page.is_dictionary_page() {
                    continue;
                }

                let is_full = local_runs.len() == 1 && local_runs[0] == (0..page_rows);
                if is_full {
                    let (enc_codes, pv) =
                        DefLevelSplitter::split_flat_page(&page, descr.max_def_level())?;
                    if pv.is_all_present() {
                        let present = pv.present_count();
                        if present > 0 {
                            let (&bw, cstream) = enc_codes
                                .split_first()
                                .ok_or_else(|| vortex_err!("Empty Parquet dict code stream"))?;
                            HybridRleDecoder::decode_u32_append(
                                cstream,
                                bw,
                                present,
                                dict_len,
                                &mut fused_codes,
                            )?;
                        }
                        continue;
                    }
                    flush_fused(&mut fused_codes, &mut out_chunks);
                    out_chunks.push(ParquetDictDecoder::decode_codes_only(
                        &page,
                        descr,
                        dict_len,
                        nullable_codes,
                    )?);
                } else {
                    flush_fused(&mut fused_codes, &mut out_chunks);
                    let (sel_codes, sel_validity, _) = Self::decode_selected_dict_codes(
                        &page,
                        descr,
                        &local_runs,
                        dict_len,
                        nullable_codes,
                        false,
                    )?;
                    out_chunks.push(PrimitiveArray::new(sel_codes, sel_validity).into_array());
                }
            }
        }
        flush_fused(&mut fused_codes, &mut out_chunks);

        match out_chunks.len() {
            0 => Ok(builder_with_capacity(&codes_dtype, 0).finish()),
            1 => Ok(out_chunks.swap_remove(0)),
            _ => Ok(ChunkedArray::try_new(out_chunks, codes_dtype)?.into_array()),
        }
    }

    #[inline]
    fn clip_runs_to_page(
        rg_runs: &[Range<u64>],
        start_run_idx: usize,
        page_start: u64,
        page_end: u64,
        page_rows: usize,
    ) -> Vec<Range<usize>> {
        let mut local_runs: Vec<Range<usize>> = Vec::new();
        let mut probe = start_run_idx;
        while probe < rg_runs.len() && rg_runs[probe].start < page_end {
            let ov_lo = rg_runs[probe].start.max(page_start) - page_start;
            let ov_hi = rg_runs[probe].end.min(page_end) - page_start;
            if ov_lo < ov_hi {
                local_runs.push(
                    usize::try_from(ov_lo).unwrap_or(0)
                        ..usize::try_from(ov_hi).unwrap_or(page_rows),
                );
            }
            if rg_runs[probe].end <= page_end {
                probe += 1;
            } else {
                break;
            }
        }
        local_runs
    }

    fn collect_indexed_work(
        locs: &[PageLocation],
        rg_rows: u64,
        rg_runs: &[Range<u64>],
    ) -> VortexResult<Vec<PlannedPageWork>> {
        if locs.is_empty() || rg_runs.is_empty() {
            return Ok(Vec::new());
        }
        let first_needed = rg_runs[0].start;
        let last_needed = rg_runs.last().map_or(0, |r| r.end);
        let start_p = locs
            .partition_point(|l| u64::try_from(l.first_row_index).unwrap_or(0) <= first_needed)
            .saturating_sub(1);

        let mut work = Vec::new();
        let mut run_idx = 0usize;
        for (offset_i, loc) in locs[start_p..].iter().enumerate() {
            let p_idx = start_p + offset_i;
            let page_start = u64::try_from(loc.first_row_index).unwrap_or(0);
            if page_start >= last_needed {
                break;
            }
            let page_end = locs
                .get(p_idx + 1)
                .and_then(|n| u64::try_from(n.first_row_index).ok())
                .unwrap_or(rg_rows);
            while run_idx < rg_runs.len() && rg_runs[run_idx].end <= page_start {
                run_idx += 1;
            }
            if run_idx >= rg_runs.len() {
                break;
            }
            let page_rows = usize::try_from(page_end.saturating_sub(page_start))
                .map_err(|e| vortex_err!("Page row count overflow: {e}"))?;
            let local_runs =
                Self::clip_runs_to_page(rg_runs, run_idx, page_start, page_end, page_rows);
            if !local_runs.is_empty() {
                work.push(PlannedPageWork {
                    loc: loc.clone(),
                    page_rows,
                    local_runs,
                });
            }
        }
        Ok(work)
    }

    fn load_indexed_pages(
        reader: &Arc<SparseChunkReader>,
        col_meta: &ColumnChunkMetaData,
        file_len: u64,
        rg_rows: u64,
        work: &[PlannedPageWork],
    ) -> VortexResult<Vec<Page>> {
        let compression = col_meta.compression();
        let phys = col_meta.column_type();
        let mut resolved: Vec<Option<Page>> = Vec::with_capacity(work.len());
        let mut fallback_misses: Vec<(usize, u64, Bytes, bool)> = Vec::new();
        let mut fallback_locs: Vec<PageLocation> = Vec::new();

        for (i, item) in work.iter().enumerate() {
            let off = u64::try_from(item.loc.offset)
                .map_err(|e| vortex_err!("Invalid page offset: {e}"))?;
            let len = usize::try_from(item.loc.compressed_page_size)
                .map_err(|e| vortex_err!("Invalid compressed_page_size: {e}"))?;
            let is_partial =
                !(item.local_runs.len() == 1 && item.local_runs[0] == (0..item.page_rows));
            let raw = reader.slice_range(off, len)?;
            if let Some(cached) = DecompressedPageCache::get(file_len, off, compression, phys, &raw)
            {
                resolved.push(Some(cached));
            } else if let Some(page) = FastPageDecompressor::try_decode_page(&raw, col_meta)? {
                // Only cache straddling/partial pages (`is_partial`) so 100%-consumed pages return
                // their `PageBuffer` to the thread-local pool immediately after batch drop!
                if is_partial {
                    DecompressedPageCache::insert(file_len, off, compression, phys, raw, &page);
                }
                resolved.push(Some(page));
            } else {
                resolved.push(None);
                fallback_locs.push(item.loc.clone());
                fallback_misses.push((i, off, raw, is_partial));
            }
        }

        if !fallback_locs.is_empty() {
            let mut stream =
                PageStream::try_new(Arc::clone(reader), col_meta, rg_rows, Some(fallback_locs))?;
            if let Some(peek) = stream.peek_next()?
                && peek.is_dictionary
            {
                stream.skip_next()?;
            }
            for (slot_idx, off, raw, is_partial) in fallback_misses {
                let page = stream.next_page()?.ok_or_else(|| {
                    vortex_err!("Unexpected EOF reading indexed Parquet page at offset {off}")
                })?;
                if is_partial {
                    DecompressedPageCache::insert(file_len, off, compression, phys, raw, &page);
                }
                resolved[slot_idx] = Some(page);
            }
        }

        resolved
            .into_iter()
            .map(|opt| opt.ok_or_else(|| vortex_err!("Missing resolved Parquet page")))
            .collect()
    }

    #[allow(deprecated)]
    #[expect(clippy::too_many_arguments)]
    fn process_decoded_data_page(
        page: &Page,
        page_rows: usize,
        local_runs: &[Range<usize>],
        col_meta: &ColumnChunkMetaData,
        descr: &ColumnDescPtr,
        dtype: &DType,
        rg_rows: u64,
        reader: &Arc<SparseChunkReader>,
        first_data_loc: Option<&PageLocation>,
        stream_opt: Option<&mut PageStream>,
        shared_dict: Option<&OnceLock<Arc<DecodedDictValues>>>,
        local_dict: &mut Option<Arc<DecodedDictValues>>,
        eager_dict: bool,
        pending_vbv: &mut Option<PendingVarBinView>,
        pending_prim: &mut Option<PendingPrimitive>,
        out_chunks: &mut Vec<ArrayRef>,
    ) -> VortexResult<()> {
        let is_full_page = local_runs.len() == 1 && local_runs[0] == (0..page_rows);
        let uses_dict = matches!(
            page.encoding(),
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
        );

        if !uses_dict && page.encoding() == Encoding::PLAIN {
            if let Some(vbv) = pending_vbv.as_mut() {
                let (values, page_valid) =
                    DefLevelSplitter::split_flat_page(page, descr.max_def_level())?;
                if is_full_page {
                    vbv.append_full_page(&values, &page_valid)?;
                } else {
                    vbv.append_selected_runs(&values, &page_valid, local_runs)?;
                }
                return Ok(());
            }
            // Note: only fuse `PLAIN` primitives into `PendingPrimitive` when `out_chunks` has > 1
            // pages OR after another page already started fusing? Actually `PendingPrimitive` allocates
            // 1 buffer of exact `total_selected_rows` (aligned!), which is ALSO faster than `.aligned()`
            // on unaligned Zstd pages even for 1 page!
            if let Some(prim) = pending_prim.as_mut() {
                let (values, page_valid) =
                    DefLevelSplitter::split_flat_page(page, descr.max_def_level())?;
                if prim.try_append_plain_runs(&values, &page_valid, local_runs)? {
                    return Ok(());
                }
            }
        }

        let dict_ref: Option<&DecodedDictValues> = if uses_dict {
            if local_dict.is_none() {
                let def_page = if let Some(stream) = stream_opt {
                    stream.take_deferred_dictionary()?
                } else if let Some(loc0) = first_data_loc {
                    PageStream::decode_dictionary_only(
                        Arc::clone(reader),
                        col_meta,
                        rg_rows,
                        loc0.clone(),
                    )?
                } else {
                    None
                }
                .ok_or_else(|| {
                    vortex_err!("Dictionary-encoded Parquet data page has no dictionary page")
                })?;
                let decoded = Arc::new(ParquetDictDecoder::decode_dictionary_page(
                    &def_page, descr, dtype,
                )?);
                if let Some(cell) = shared_dict {
                    let _ = cell.set(Arc::clone(&decoded));
                }
                *local_dict = Some(decoded);
            }
            local_dict.as_deref()
        } else {
            None
        };

        if eager_dict && let Some(d) = dict_ref {
            if let Some(prim) = pending_prim.as_mut() {
                let (encoded_codes, page_valid) =
                    DefLevelSplitter::split_flat_page(page, descr.max_def_level())?;
                let appended = if is_full_page {
                    prim.try_append_dict_full_page(&encoded_codes, &page_valid, d)?
                } else {
                    prim.try_append_dict_selected_runs(&encoded_codes, &page_valid, local_runs, d)?
                };
                if appended {
                    return Ok(());
                }
            }
            if let Some(vbv) = pending_vbv.as_mut() {
                let (encoded_codes, page_valid) =
                    DefLevelSplitter::split_flat_page(page, descr.max_def_level())?;
                let appended = if is_full_page {
                    vbv.try_append_dict_full_page(&encoded_codes, &page_valid, d, out_chunks)?
                } else {
                    vbv.try_append_dict_selected_runs(
                        &encoded_codes,
                        &page_valid,
                        local_runs,
                        d,
                        out_chunks,
                    )?
                };
                if appended {
                    return Ok(());
                }
            }
        }

        if let Some(vbv) = pending_vbv.as_mut()
            && !vbv.is_empty()
        {
            vbv.flush_into(out_chunks);
        }
        if let Some(prim) = pending_prim.as_mut()
            && !prim.is_empty()
        {
            prim.flush_into(out_chunks)?;
        }

        let chunk = if is_full_page {
            if let Some(d) = dict_ref {
                ParquetDictDecoder::decode_data_page(page, descr, d, dtype)?
            } else {
                PlainDecoder::decode_data_page(page, descr, dtype)?
            }
        } else {
            Self::decode_page_selected(page, descr, dtype, local_runs, dict_ref)?
        };
        out_chunks.push(chunk);
        Ok(())
    }

    fn decode_page_selected(
        page: &Page,
        descr: &ColumnDescPtr,
        dtype: &DType,
        local_runs: &[Range<usize>],
        dict_opt: Option<&DecodedDictValues>,
    ) -> VortexResult<ArrayRef> {
        if let Some(dict) = dict_opt {
            let collect_present_sel = dict.needs_present_codes_for_validation();
            let (sel_codes, sel_validity, present_sel_codes) = Self::decode_selected_dict_codes(
                page,
                descr,
                local_runs,
                Some(dict.len()),
                dtype.is_nullable(),
                collect_present_sel,
            )?;
            let values = dict.resolve_values_for_codes(&present_sel_codes)?;
            let codes_arr = PrimitiveArray::new(sel_codes, sel_validity).into_array();
            return Ok(DictArray::try_new(codes_arr, values)?.into_array());
        }

        let (values, page_valid) = DefLevelSplitter::split_flat_page(page, descr.max_def_level())?;
        Self::decode_values_selected(
            page.encoding(),
            descr.physical_type(),
            descr.type_length(),
            &values,
            &page_valid,
            local_runs,
            dtype,
        )
    }

    fn decode_selected_dict_codes(
        page: &Page,
        descr: &ColumnDescPtr,
        local_runs: &[Range<usize>],
        dict_len: Option<usize>,
        nullable_codes: bool,
        collect_present_sel: bool,
    ) -> VortexResult<(Buffer<u32>, Validity, Vec<u32>)> {
        let (encoded_codes, page_valid) =
            DefLevelSplitter::split_flat_page(page, descr.max_def_level())?;
        let present = page_valid.present_count();
        let all_present_codes: Buffer<u32> = if present == 0 {
            Buffer::empty()
        } else {
            let (&bit_width, code_stream) = encoded_codes
                .split_first()
                .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
            HybridRleDecoder::decode_u32(code_stream, bit_width, present)?
        };

        let sel_len: usize = local_runs.iter().map(Range::len).sum();
        let code_slice = all_present_codes.as_slice();

        // Zero-copy contiguous slice fast path when all rows are present and `local_runs` is 1 range!
        if matches!(
            &page_valid,
            PageValidity::NonNullable(_) | PageValidity::AllValid(_)
        ) && local_runs.len() == 1
        {
            let r = local_runs[0].clone();
            let sub = &code_slice[r.clone()];
            if let Some(d_len) = dict_len {
                for &c in sub {
                    vortex_ensure!((c as usize) < d_len, "Dictionary code {c} >= {d_len}");
                }
            }
            let validity = if nullable_codes {
                Validity::AllValid
            } else {
                Validity::NonNullable
            };
            let present_sel = if collect_present_sel {
                sub.to_vec()
            } else {
                Vec::new()
            };
            return Ok((all_present_codes.slice(r), validity, present_sel));
        }

        let mut out_codes = BufferMut::<u32>::with_capacity(sel_len);
        let mut present_sel: Vec<u32> = if collect_present_sel {
            Vec::with_capacity(sel_len)
        } else {
            Vec::new()
        };

        let validity = match &page_valid {
            PageValidity::NonNullable(_) | PageValidity::AllValid(_) => {
                for r in local_runs {
                    for &c in &code_slice[r.clone()] {
                        if let Some(d_len) = dict_len {
                            vortex_ensure!((c as usize) < d_len, "Dictionary code {c} >= {d_len}");
                        }
                        out_codes.push(c);
                        if collect_present_sel {
                            present_sel.push(c);
                        }
                    }
                }
                if nullable_codes {
                    Validity::AllValid
                } else {
                    Validity::NonNullable
                }
            }
            PageValidity::Nullable { valid, .. } => {
                let mut bits = BitBufferMut::with_capacity(sel_len);
                let mut valid_cursor = 0usize;
                let mut p_idx = 0usize;
                let mut any_null = false;
                for r in local_runs {
                    // Advance `p_idx` across skipped rows `[valid_cursor .. r.start)`.
                    for &is_v in &valid[valid_cursor..r.start] {
                        p_idx += usize::from(is_v);
                    }
                    for &is_v in &valid[r.clone()] {
                        bits.append(is_v);
                        if is_v {
                            let c = code_slice[p_idx];
                            if let Some(d_len) = dict_len {
                                vortex_ensure!(
                                    (c as usize) < d_len,
                                    "Dictionary code {c} >= {d_len}"
                                );
                            }
                            out_codes.push(c);
                            if collect_present_sel {
                                present_sel.push(c);
                            }
                            p_idx += 1;
                        } else {
                            any_null = true;
                            out_codes.push(0);
                        }
                    }
                    valid_cursor = r.end;
                }
                if !any_null {
                    if nullable_codes {
                        Validity::AllValid
                    } else {
                        Validity::NonNullable
                    }
                } else {
                    Validity::from(bits.freeze())
                }
            }
        };

        Ok((out_codes.freeze(), validity, present_sel))
    }

    fn decode_values_selected(
        encoding: Encoding,
        phys: PhysicalType,
        fixed_type_len: i32,
        values: &Bytes,
        page_valid: &PageValidity,
        local_runs: &[Range<usize>],
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        if let DType::Extension(ext) = dtype
            && phys != PhysicalType::INT96
        {
            let storage = Self::decode_values_selected(
                encoding,
                phys,
                fixed_type_len,
                values,
                page_valid,
                local_runs,
                ext.storage_dtype(),
            )?;
            return Ok(ExtensionArray::try_new(ext.clone(), storage)?.into_array());
        }

        // Zero-copy contiguous sub-range slice for all-present fixed-width PLAIN pages!
        if encoding == Encoding::PLAIN && page_valid.is_all_present() && local_runs.len() == 1 {
            let r = &local_runs[0];
            let elem_width = match phys {
                PhysicalType::INT32 | PhysicalType::FLOAT => Some(4usize),
                PhysicalType::INT64 | PhysicalType::DOUBLE => Some(8usize),
                PhysicalType::FIXED_LEN_BYTE_ARRAY => usize::try_from(fixed_type_len).ok(),
                _ => None,
            };
            if let Some(w) = elem_width {
                let need = page_valid.present_count().saturating_mul(w);
                vortex_ensure!(values.len() >= need, "Truncated PLAIN {phys:?} page");
                let sub_bytes = values.slice((r.start * w)..(r.end * w));
                let sub_valid = match page_valid {
                    PageValidity::NonNullable(_) => PageValidity::NonNullable(r.len()),
                    _ => PageValidity::AllValid(r.len()),
                };
                return PlainDecoder::decode_values_with_validity(
                    encoding,
                    phys,
                    fixed_type_len,
                    &sub_bytes,
                    &sub_valid,
                    dtype,
                );
            }
        }

        if phys == PhysicalType::BYTE_ARRAY && encoding == Encoding::PLAIN {
            let sel_len: usize = local_runs.iter().map(Range::len).sum();
            let mut views = BufferMut::<BinaryView>::with_capacity(sel_len);
            let mut null_bits: Option<BitBufferMut> = None;
            Self::append_plain_byte_array_runs_into(
                values,
                page_valid,
                local_runs,
                0,
                dtype.is_utf8(),
                &mut views,
                if dtype.is_nullable() {
                    Some((&mut null_bits, 0))
                } else {
                    None
                },
            )?;
            let validity = if !dtype.is_nullable() {
                Validity::NonNullable
            } else if let Some(bits) = null_bits {
                Validity::from(bits.freeze())
            } else {
                Validity::AllValid
            };
            let backing: Arc<[ByteBuffer]> = if values.is_empty() {
                Arc::from([] as [ByteBuffer; 0])
            } else {
                Arc::from([ByteBuffer::from(values.clone())])
            };
            // SAFETY: `append_plain_byte_array_runs_into` validated all selected offsets, lengths,
            // and UTF-8 invariants.
            return Ok(unsafe {
                VarBinViewArray::new_unchecked(views.freeze(), backing, dtype.clone(), validity)
            }
            .into_array());
        }

        // Map `local_runs` (logical page row indices) to `(sel_page_valid, present_indices_to_gather)`.
        let (sel_valid, present_indices) = Self::select_present_indices(page_valid, local_runs);
        let sel_present = present_indices.len();

        match (phys, encoding) {
            // 1. O(|S|) direct byte-offset gather on PLAIN fixed-width primitives & decimals!
            (PhysicalType::INT32, Encoding::PLAIN) => {
                let need = page_valid.present_count().saturating_mul(4);
                vortex_ensure!(values.len() >= need, "Truncated PLAIN INT32 page");
                let mut gathered = Vec::with_capacity(sel_present);
                for &p_idx in &present_indices {
                    let off = p_idx * 4;
                    gathered.push(i32::from_le_bytes([
                        values[off],
                        values[off + 1],
                        values[off + 2],
                        values[off + 3],
                    ]));
                }
                let validity = sel_valid.to_vortex_validity(dtype.is_nullable());
                if let DType::Decimal(dec_dt, _) = dtype {
                    PlainDecoder::build_decimal_from_i128_iter(
                        gathered.into_iter().map(i128::from),
                        &sel_valid,
                        *dec_dt,
                        validity,
                    )
                } else if let DType::Primitive(ptype, _) = dtype {
                    PlainDecoder::scatter_i32_to_ptype(&gathered, &sel_valid, *ptype, validity)
                } else {
                    vortex_bail!("Unexpected INT32 dtype {dtype}");
                }
            }
            (PhysicalType::INT64, Encoding::PLAIN) => {
                let need = page_valid.present_count().saturating_mul(8);
                vortex_ensure!(values.len() >= need, "Truncated PLAIN INT64 page");
                let mut gathered = Vec::with_capacity(sel_present);
                for &p_idx in &present_indices {
                    let off = p_idx * 8;
                    gathered.push(i64::from_le_bytes([
                        values[off],
                        values[off + 1],
                        values[off + 2],
                        values[off + 3],
                        values[off + 4],
                        values[off + 5],
                        values[off + 6],
                        values[off + 7],
                    ]));
                }
                let validity = sel_valid.to_vortex_validity(dtype.is_nullable());
                if let DType::Decimal(dec_dt, _) = dtype {
                    PlainDecoder::build_decimal_from_i128_iter(
                        gathered.into_iter().map(i128::from),
                        &sel_valid,
                        *dec_dt,
                        validity,
                    )
                } else if matches!(dtype, DType::Primitive(PType::U64, _)) {
                    let u: Vec<u64> = gathered
                        .into_iter()
                        .map(|v| u64::from_ne_bytes(v.to_ne_bytes()))
                        .collect();
                    Ok(
                        PrimitiveArray::new(PlainDecoder::scatter_slice(&u, &sel_valid), validity)
                            .into_array(),
                    )
                } else {
                    Ok(PrimitiveArray::new(
                        PlainDecoder::scatter_slice(&gathered, &sel_valid),
                        validity,
                    )
                    .into_array())
                }
            }
            (PhysicalType::FLOAT, Encoding::PLAIN) => {
                let need = page_valid.present_count().saturating_mul(4);
                vortex_ensure!(values.len() >= need, "Truncated PLAIN FLOAT page");
                let mut gathered = Vec::with_capacity(sel_present);
                for &p_idx in &present_indices {
                    let off = p_idx * 4;
                    gathered.push(f32::from_le_bytes([
                        values[off],
                        values[off + 1],
                        values[off + 2],
                        values[off + 3],
                    ]));
                }
                let validity = sel_valid.to_vortex_validity(dtype.is_nullable());
                Ok(PrimitiveArray::new(
                    PlainDecoder::scatter_slice(&gathered, &sel_valid),
                    validity,
                )
                .into_array())
            }
            (PhysicalType::DOUBLE, Encoding::PLAIN) => {
                let need = page_valid.present_count().saturating_mul(8);
                vortex_ensure!(values.len() >= need, "Truncated PLAIN DOUBLE page");
                let mut gathered = Vec::with_capacity(sel_present);
                for &p_idx in &present_indices {
                    let off = p_idx * 8;
                    gathered.push(f64::from_le_bytes([
                        values[off],
                        values[off + 1],
                        values[off + 2],
                        values[off + 3],
                        values[off + 4],
                        values[off + 5],
                        values[off + 6],
                        values[off + 7],
                    ]));
                }
                let validity = sel_valid.to_vortex_validity(dtype.is_nullable());
                Ok(PrimitiveArray::new(
                    PlainDecoder::scatter_slice(&gathered, &sel_valid),
                    validity,
                )
                .into_array())
            }
            // 2. O(|S|) random-access gather on BYTE_STREAM_SPLIT without transposing unselected rows!
            (PhysicalType::FLOAT, Encoding::BYTE_STREAM_SPLIT) => {
                let p_total = page_valid.present_count();
                vortex_ensure!(
                    values.len() >= p_total * 4,
                    "Truncated BYTE_STREAM_SPLIT FLOAT"
                );
                let mut gathered = Vec::with_capacity(sel_present);
                for &i in &present_indices {
                    gathered.push(f32::from_le_bytes([
                        values[i],
                        values[p_total + i],
                        values[p_total * 2 + i],
                        values[p_total * 3 + i],
                    ]));
                }
                let validity = sel_valid.to_vortex_validity(dtype.is_nullable());
                Ok(PrimitiveArray::new(
                    PlainDecoder::scatter_slice(&gathered, &sel_valid),
                    validity,
                )
                .into_array())
            }
            (PhysicalType::DOUBLE, Encoding::BYTE_STREAM_SPLIT) => {
                let p_total = page_valid.present_count();
                vortex_ensure!(
                    values.len() >= p_total * 8,
                    "Truncated BYTE_STREAM_SPLIT DOUBLE"
                );
                let mut gathered = Vec::with_capacity(sel_present);
                for &i in &present_indices {
                    gathered.push(f64::from_le_bytes([
                        values[i],
                        values[p_total + i],
                        values[p_total * 2 + i],
                        values[p_total * 3 + i],
                        values[p_total * 4 + i],
                        values[p_total * 5 + i],
                        values[p_total * 6 + i],
                        values[p_total * 7 + i],
                    ]));
                }
                let validity = sel_valid.to_vortex_validity(dtype.is_nullable());
                Ok(PrimitiveArray::new(
                    PlainDecoder::scatter_slice(&gathered, &sel_valid),
                    validity,
                )
                .into_array())
            }
            (PhysicalType::INT32, Encoding::BYTE_STREAM_SPLIT) => {
                let p_total = page_valid.present_count();
                vortex_ensure!(
                    values.len() >= p_total * 4,
                    "Truncated BYTE_STREAM_SPLIT INT32"
                );
                let mut gathered = Vec::with_capacity(sel_present);
                for &i in &present_indices {
                    gathered.push(i32::from_le_bytes([
                        values[i],
                        values[p_total + i],
                        values[p_total * 2 + i],
                        values[p_total * 3 + i],
                    ]));
                }
                let validity = sel_valid.to_vortex_validity(dtype.is_nullable());
                if let DType::Primitive(ptype, _) = dtype {
                    PlainDecoder::scatter_i32_to_ptype(&gathered, &sel_valid, *ptype, validity)
                } else if let DType::Decimal(dec_dt, _) = dtype {
                    PlainDecoder::build_decimal_from_i128_iter(
                        gathered.into_iter().map(i128::from),
                        &sel_valid,
                        *dec_dt,
                        validity,
                    )
                } else {
                    vortex_bail!("Unexpected BYTE_STREAM_SPLIT INT32 dtype {dtype}");
                }
            }
            (PhysicalType::INT64, Encoding::BYTE_STREAM_SPLIT) => {
                let p_total = page_valid.present_count();
                vortex_ensure!(
                    values.len() >= p_total * 8,
                    "Truncated BYTE_STREAM_SPLIT INT64"
                );
                let mut gathered = Vec::with_capacity(sel_present);
                for &i in &present_indices {
                    gathered.push(i64::from_le_bytes([
                        values[i],
                        values[p_total + i],
                        values[p_total * 2 + i],
                        values[p_total * 3 + i],
                        values[p_total * 4 + i],
                        values[p_total * 5 + i],
                        values[p_total * 6 + i],
                        values[p_total * 7 + i],
                    ]));
                }
                let validity = sel_valid.to_vortex_validity(dtype.is_nullable());
                if let DType::Decimal(dec_dt, _) = dtype {
                    PlainDecoder::build_decimal_from_i128_iter(
                        gathered.into_iter().map(i128::from),
                        &sel_valid,
                        *dec_dt,
                        validity,
                    )
                } else if matches!(dtype, DType::Primitive(PType::U64, _)) {
                    let u: Vec<u64> = gathered
                        .into_iter()
                        .map(|v| u64::from_ne_bytes(v.to_ne_bytes()))
                        .collect();
                    Ok(
                        PrimitiveArray::new(PlainDecoder::scatter_slice(&u, &sel_valid), validity)
                            .into_array(),
                    )
                } else {
                    Ok(PrimitiveArray::new(
                        PlainDecoder::scatter_slice(&gathered, &sel_valid),
                        validity,
                    )
                    .into_array())
                }
            }
            // 4. PLAIN BOOLEAN: O(|S|) bit gather!
            (PhysicalType::BOOLEAN, Encoding::PLAIN) => {
                let p_total = page_valid.present_count();
                vortex_ensure!(
                    values.len() >= p_total.div_ceil(8),
                    "Truncated PLAIN BOOLEAN page"
                );
                let mut bits = BitBufferMut::with_capacity(sel_valid.logical_len());
                let mut p_cursor = 0usize;
                match &sel_valid {
                    PageValidity::NonNullable(n) | PageValidity::AllValid(n) => {
                        for &idx in &present_indices[..*n] {
                            bits.append(((values[idx / 8] >> (idx % 8)) & 1) != 0);
                        }
                    }
                    PageValidity::Nullable { valid, .. } => {
                        for &is_v in valid {
                            if is_v {
                                let idx = present_indices[p_cursor];
                                p_cursor += 1;
                                bits.append(((values[idx / 8] >> (idx % 8)) & 1) != 0);
                            } else {
                                bits.append(false);
                            }
                        }
                    }
                }
                let validity = sel_valid.to_vortex_validity(dtype.is_nullable());
                Ok(BoolArray::new(bits.freeze(), validity).into_array())
            }
            // 4b. PLAIN FIXED_LEN_BYTE_ARRAY: O(|S|) contiguous slice gather!
            (PhysicalType::FIXED_LEN_BYTE_ARRAY, Encoding::PLAIN) => {
                let width = usize::try_from(fixed_type_len)
                    .map_err(|e| vortex_err!("Invalid FIXED_LEN_BYTE_ARRAY length: {e}"))?;
                let need = page_valid.present_count().saturating_mul(width);
                vortex_ensure!(
                    values.len() >= need,
                    "Truncated PLAIN FIXED_LEN_BYTE_ARRAY page"
                );
                let mut gathered = Vec::with_capacity(sel_present.saturating_mul(width));
                for &idx in &present_indices {
                    let s = idx * width;
                    gathered.extend_from_slice(&values[s..s + width]);
                }
                PlainDecoder::decode_values_with_validity(
                    Encoding::PLAIN,
                    PhysicalType::FIXED_LEN_BYTE_ARRAY,
                    fixed_type_len,
                    &Bytes::from(gathered),
                    &sel_valid,
                    dtype,
                )
            }
            // 5. General fallback for sequential delta/RLE encodings (`DELTA_BINARY_PACKED`,
            //    `DELTA_LENGTH_BYTE_ARRAY`, `DELTA_BYTE_ARRAY`, `RLE` bool, `FIXED_LEN_BYTE_ARRAY`, `INT96`):
            //    decode into Vortex array and gather `local_runs` via Vortex `.slice()`!
            _ => {
                let full_page = PlainDecoder::decode_values_with_validity(
                    encoding,
                    phys,
                    fixed_type_len,
                    values,
                    page_valid,
                    dtype,
                )?;
                if local_runs.len() == 1 {
                    full_page.slice(local_runs[0].clone())
                } else {
                    let mut parts = Vec::with_capacity(local_runs.len());
                    for r in local_runs {
                        parts.push(full_page.slice(r.clone())?);
                    }
                    Ok(ChunkedArray::try_new(parts, dtype.clone())?.into_array())
                }
            }
        }
    }

    /// Appends `local_runs` from a `PLAIN BYTE_ARRAY` page directly into `views` (at `buf_index`)
    /// without intermediate `Vec<usize>` or `Vec<BinaryView>` allocations!
    ///
    /// - Skips unselected rows strictly by hopping 4-byte length prefixes (`0` UTF-8 checks on
    ///   skipped rows!).
    /// - Validates UTF-8 across contiguous selected runs in bulk via `simdutf8` (`check_valid_utf8`),
    ///   using inline 8-byte ASCII word checks for 1–2 row scattered runs (`cb10m_like`!).
    fn append_plain_byte_array_runs_into(
        values: &Bytes,
        page_valid: &PageValidity,
        local_runs: &[Range<usize>],
        buf_index: u32,
        check_utf8: bool,
        views: &mut BufferMut<BinaryView>,
        mut null_bits_ctx: Option<(&mut Option<BitBufferMut>, usize)>,
    ) -> VortexResult<()> {
        let sel_len: usize = local_runs.iter().map(Range::len).sum();
        if sel_len == 0 {
            return Ok(());
        }
        let buf = values.as_ref();
        let buf_len = buf.len();
        vortex_ensure!(
            u32::try_from(buf_len).is_ok(),
            "PLAIN BYTE_ARRAY page buffer ({buf_len} bytes) exceeds 4GiB BinaryView limit"
        );
        views.reserve(sel_len);
        let base_len = views.len();

        let skip_n_present = |n_skip: usize, cursor: &mut usize| -> VortexResult<()> {
            let mut c = *cursor;
            for _ in 0..n_skip {
                if buf_len < 4 || c > buf_len - 4 {
                    vortex_bail!("Truncated PLAIN BYTE_ARRAY length while skipping at {c}");
                }
                let sz = u32::from_le_bytes([buf[c], buf[c + 1], buf[c + 2], buf[c + 3]]) as usize;
                let next_c = c + 4;
                if sz > buf_len - next_c {
                    vortex_bail!("Truncated PLAIN BYTE_ARRAY payload while skipping");
                }
                c = next_c + sz;
            }
            *cursor = c;
            Ok(())
        };

        {
            let spare = &mut views.spare_capacity_mut()[..sel_len];
            let mut out_i = 0usize;
            let mut byte_cursor = 0usize;

            match page_valid {
                PageValidity::NonNullable(_) | PageValidity::AllValid(_) => {
                    if let Some((Some(bits), _)) = &mut null_bits_ctx {
                        bits.append_n(true, sel_len);
                    }
                    let mut cur_row = 0usize;
                    for r in local_runs {
                        if r.start > cur_row {
                            skip_n_present(r.start - cur_row, &mut byte_cursor)?;
                        }
                        let run_len = r.len();
                        if run_len <= 2 {
                            for _ in 0..run_len {
                                if buf_len < 4 || byte_cursor > buf_len - 4 {
                                    vortex_bail!(
                                        "Truncated PLAIN BYTE_ARRAY length at selected row"
                                    );
                                }
                                let raw_len = u32::from_le_bytes([
                                    buf[byte_cursor],
                                    buf[byte_cursor + 1],
                                    buf[byte_cursor + 2],
                                    buf[byte_cursor + 3],
                                ]);
                                let sz = raw_len as usize;
                                let start = byte_cursor + 4;
                                if sz > buf_len - start {
                                    vortex_bail!("Truncated PLAIN BYTE_ARRAY payload at {start}");
                                }
                                let end = start + sz;
                                if check_utf8
                                    && !PlainDecoder::is_valid_utf8_slice(&buf[start..end])
                                {
                                    vortex_bail!("Invalid UTF-8 in selected PLAIN BYTE_ARRAY row");
                                }
                                spare[out_i].write(PlainDecoder::make_binary_view_inline(
                                    buf, start, sz, raw_len, buf_index,
                                ));
                                out_i += 1;
                                byte_cursor = end;
                            }
                        } else {
                            let mut utf8_run_start = byte_cursor;
                            for _ in 0..run_len {
                                if buf_len < 4 || byte_cursor > buf_len - 4 {
                                    vortex_bail!(
                                        "Truncated PLAIN BYTE_ARRAY length at selected row"
                                    );
                                }
                                let raw_len = u32::from_le_bytes([
                                    buf[byte_cursor],
                                    buf[byte_cursor + 1],
                                    buf[byte_cursor + 2],
                                    buf[byte_cursor + 3],
                                ]);
                                let sz = raw_len as usize;
                                let start = byte_cursor + 4;
                                if sz > buf_len - start {
                                    vortex_bail!("Truncated PLAIN BYTE_ARRAY payload at {start}");
                                }
                                if check_utf8 && (raw_len & 0x8080_8080) != 0 {
                                    vortex_ensure!(
                                        parquet::utf8::check_valid_utf8(
                                            &buf[utf8_run_start..byte_cursor]
                                        )
                                        .is_ok(),
                                        "Invalid UTF-8 in selected PLAIN BYTE_ARRAY run"
                                    );
                                    utf8_run_start = start;
                                }
                                spare[out_i].write(PlainDecoder::make_binary_view_inline(
                                    buf, start, sz, raw_len, buf_index,
                                ));
                                out_i += 1;
                                byte_cursor = start + sz;
                            }
                            if check_utf8 && utf8_run_start < byte_cursor {
                                vortex_ensure!(
                                    parquet::utf8::check_valid_utf8(
                                        &buf[utf8_run_start..byte_cursor]
                                    )
                                    .is_ok(),
                                    "Invalid UTF-8 in selected PLAIN BYTE_ARRAY run"
                                );
                            }
                        }
                        cur_row = r.end;
                    }
                }
                PageValidity::Nullable { valid, .. } => {
                    let mut valid_cursor = 0usize;
                    let mut any_null = false;
                    let mut local_flags: Vec<bool> = if null_bits_ctx.is_some() {
                        Vec::with_capacity(sel_len)
                    } else {
                        Vec::new()
                    };

                    for r in local_runs {
                        let mut skip_present = 0usize;
                        for &is_v in &valid[valid_cursor..r.start] {
                            skip_present += usize::from(is_v);
                        }
                        if skip_present > 0 {
                            skip_n_present(skip_present, &mut byte_cursor)?;
                        }
                        let mut utf8_run_start = byte_cursor;
                        for &is_v in &valid[r.clone()] {
                            if null_bits_ctx.is_some() {
                                local_flags.push(is_v);
                            }
                            if is_v {
                                if buf_len < 4 || byte_cursor > buf_len - 4 {
                                    vortex_bail!(
                                        "Truncated PLAIN BYTE_ARRAY length at selected row"
                                    );
                                }
                                let raw_len = u32::from_le_bytes([
                                    buf[byte_cursor],
                                    buf[byte_cursor + 1],
                                    buf[byte_cursor + 2],
                                    buf[byte_cursor + 3],
                                ]);
                                let sz = raw_len as usize;
                                let start = byte_cursor + 4;
                                if sz > buf_len - start {
                                    vortex_bail!("Truncated PLAIN BYTE_ARRAY payload at {start}");
                                }
                                if check_utf8 && (raw_len & 0x8080_8080) != 0 {
                                    vortex_ensure!(
                                        parquet::utf8::check_valid_utf8(
                                            &buf[utf8_run_start..byte_cursor]
                                        )
                                        .is_ok(),
                                        "Invalid UTF-8 in selected PLAIN BYTE_ARRAY run"
                                    );
                                    utf8_run_start = start;
                                }
                                spare[out_i].write(PlainDecoder::make_binary_view_inline(
                                    buf, start, sz, raw_len, buf_index,
                                ));
                                out_i += 1;
                                byte_cursor = start + sz;
                            } else {
                                any_null = true;
                                spare[out_i].write(BinaryView::empty_view());
                                out_i += 1;
                            }
                        }
                        if check_utf8 && utf8_run_start < byte_cursor {
                            vortex_ensure!(
                                parquet::utf8::check_valid_utf8(&buf[utf8_run_start..byte_cursor])
                                    .is_ok(),
                                "Invalid UTF-8 in selected PLAIN BYTE_ARRAY run"
                            );
                        }
                        valid_cursor = r.end;
                    }

                    if let Some((null_bits_opt, prior_len)) = null_bits_ctx {
                        if any_null {
                            let bits = null_bits_opt.get_or_insert_with(|| {
                                let mut b = BitBufferMut::with_capacity(prior_len + sel_len);
                                b.append_n(true, prior_len);
                                b
                            });
                            for is_v in local_flags {
                                bits.append(is_v);
                            }
                        } else if let Some(bits) = null_bits_opt.as_mut() {
                            bits.append_n(true, sel_len);
                        }
                    }
                }
            }
            debug_assert_eq!(out_i, sel_len);
        }

        // SAFETY: `out_i == sel_len` contiguous elements in `spare[..sel_len]` were initialized.
        unsafe {
            views.set_len(base_len + sel_len);
        }
        Ok(())
    }

    fn select_present_indices(
        page_valid: &PageValidity,
        local_runs: &[Range<usize>],
    ) -> (PageValidity, Vec<usize>) {
        let sel_len: usize = local_runs.iter().map(Range::len).sum();
        match page_valid {
            PageValidity::NonNullable(_) => {
                let mut indices = Vec::with_capacity(sel_len);
                for r in local_runs {
                    indices.extend(r.clone());
                }
                (PageValidity::NonNullable(sel_len), indices)
            }
            PageValidity::AllValid(_) => {
                let mut indices = Vec::with_capacity(sel_len);
                for r in local_runs {
                    indices.extend(r.clone());
                }
                (PageValidity::AllValid(sel_len), indices)
            }
            PageValidity::Nullable { valid, .. } => {
                let mut sel_flags = Vec::with_capacity(sel_len);
                let mut indices = Vec::with_capacity(sel_len);
                let mut cursor = 0usize;
                let mut p_idx = 0usize;
                for r in local_runs {
                    for &is_v in &valid[cursor..r.start] {
                        p_idx += usize::from(is_v);
                    }
                    for &is_v in &valid[r.clone()] {
                        sel_flags.push(is_v);
                        if is_v {
                            indices.push(p_idx);
                            p_idx += 1;
                        }
                    }
                    cursor = r.end;
                }
                let present_count = indices.len();
                if present_count == sel_len {
                    (PageValidity::AllValid(sel_len), indices)
                } else {
                    (
                        PageValidity::Nullable {
                            valid: sel_flags,
                            present_count,
                        },
                        indices,
                    )
                }
            }
        }
    }
}

#[allow(dead_code)]
fn _assert_bitbuf_send_sync(_b: &BitBuffer) {}
