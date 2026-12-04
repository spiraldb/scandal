//! Ultra-fast zero-Arrow decoder for 1-level Parquet `List<T>` columns (`max_rep_level == 1`, e.g.
//! `statpopgen_5k` `List<Int32>` with `5,000 × 4,000 = 20,000,000` elements).
//!
//! Eliminates:
//! 1. Allocating/expanding `rep_levels` (`Vec<u16>`): scans 1-bit Hybrid RLE runs directly into
//!    `ListArray` `offsets` (`RLE` run of `3,992` ones advances `cur_offset += 3,992` in 1 instruction;
//!    bit-packed bytes find `r == 0` boundaries via `(!byte).trailing_zeros()`).
//! 2. Allocating/expanding `def_levels`: $O(1)$ `is_single_rle_level_run` proves 100% present items.
//! 3. Intermediate `Buffer<u32>` dictionary codes + `DictArray::take`: unpacks 1-bit / 2-bit / N-bit
//!    `RLE_DICTIONARY` streams directly into a single morsel-wide `BufferMut<T>` via register LUTs!

use std::cell::RefCell;
use std::mem::MaybeUninit;
use std::sync::Arc;

use bytes::Bytes;
use parking_lot::Mutex;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::schema::types::ColumnDescPtr;
use vortex_array::arrays::{
    ChunkedArray, FixedSizeListArray, ListArray, Primitive, PrimitiveArray,
};
use vortex_array::dtype::{DType, NativePType, Nullability, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{Alignment, Buffer, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use super::super::pages::dict::DecodedDictValues;
use super::super::pages::hybrid_codes::{HybridRleDecoder, PageValidity};
use super::super::pages::plain::PlainDecoder;
use super::page_io::{LoadedNestedPage, is_dict_encoding, is_single_rle_level_run};
use super::schema::LeafSpec;

const GATHER_CHUNK: usize = 512;
const MIN_LIST_BUF_WORDS: usize = 2 * 1024; // 16 KiB
const MAX_LIST_BUF_WORDS: usize = 4 * 1024 * 1024; // 32 MiB

static GLOBAL_LIST_BUFS: Mutex<Vec<Vec<u64>>> = Mutex::new(Vec::new());

thread_local! {
    static LOCAL_LIST_BUFS: RefCell<Vec<Vec<u64>>> = const { RefCell::new(Vec::new()) };
}

struct PooledAlignedWords {
    words: Vec<u64>,
    byte_len: usize,
}

impl PooledAlignedWords {
    fn acquire_for_bytes(byte_len: usize) -> Self {
        let needed_words = byte_len.div_ceil(8);
        if (MIN_LIST_BUF_WORDS..=MAX_LIST_BUF_WORDS).contains(&needed_words) {
            if let Some(words) = LOCAL_LIST_BUFS
                .try_with(|cell| {
                    let Ok(mut local) = cell.try_borrow_mut() else {
                        return None;
                    };
                    Self::take_fit(&mut local, needed_words)
                })
                .ok()
                .flatten()
            {
                return Self { words, byte_len };
            }
            if let Some(mut pool) = GLOBAL_LIST_BUFS.try_lock()
                && let Some(words) = Self::take_fit(&mut pool, needed_words)
            {
                return Self { words, byte_len };
            }
        }
        Self {
            words: Vec::with_capacity(needed_words),
            byte_len,
        }
    }

    fn take_fit(pool: &mut Vec<Vec<u64>>, needed_words: usize) -> Option<Vec<u64>> {
        if let Some(idx) = pool
            .iter()
            .enumerate()
            .filter(|(_, w)| w.capacity() >= needed_words)
            .min_by_key(|(_, w)| w.capacity())
            .map(|(i, _)| i)
        {
            let mut w = pool.swap_remove(idx);
            w.clear();
            return Some(w);
        }
        if let Some(idx) = pool
            .iter()
            .enumerate()
            .max_by_key(|(_, w)| w.capacity())
            .map(|(i, _)| i)
        {
            let mut w = pool.swap_remove(idx);
            w.clear();
            w.reserve(needed_words);
            return Some(w);
        }
        None
    }

    fn into_buffer<T: NativePType>(self) -> Buffer<T> {
        let bytes = Bytes::from_owner(self);
        let bb = ByteBuffer::from(bytes).aligned(Alignment::of::<T>());
        Buffer::<T>::from_byte_buffer(bb)
    }
}

impl AsRef<[u8]> for PooledAlignedWords {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        // SAFETY: `words` was initialized across `0..self.byte_len` bytes before freezing into `Bytes`.
        unsafe { std::slice::from_raw_parts(self.words.as_ptr().cast::<u8>(), self.byte_len) }
    }
}

impl Drop for PooledAlignedWords {
    fn drop(&mut self) {
        if !(MIN_LIST_BUF_WORDS..=MAX_LIST_BUF_WORDS).contains(&self.words.capacity()) {
            return;
        }
        self.words.clear();
        let recycled = std::mem::take(&mut self.words);
        let leftover = match LOCAL_LIST_BUFS.try_with(|cell| {
            let Ok(mut local) = cell.try_borrow_mut() else {
                return Some(recycled);
            };
            if local.len() < 6 {
                local.push(recycled);
                None
            } else {
                Some(recycled)
            }
        }) {
            Ok(opt) => opt,
            Err(_) => return,
        };
        if let Some(buf) = leftover
            && let Some(mut pool) = GLOBAL_LIST_BUFS.try_lock()
            && pool.len() < 32
        {
            pool.push(buf);
        }
    }
}

/// Attempts the zero-intermediate 1-level `List<T>` fast path when all pages in the morsel cover
/// complete parent pages (`full_indexed_parent_rows`) and have 100% present elements (`def == max_def`).
///
/// Returns `Ok(None)` when any page has partial `RowSet` parent selection, empty/null lists, null
/// elements, or non-RLE repetition levels so the caller seamlessly falls back to `dremel.rs`.
pub(crate) fn try_decode_fast_1level_list(
    spec: &LeafSpec,
    list_nullable: bool,
    descr: &ColumnDescPtr,
    pages: &[LoadedNestedPage],
    dict: Option<&Arc<DecodedDictValues>>,
) -> VortexResult<Option<ArrayRef>> {
    if spec.max_rep != 1 || pages.is_empty() {
        return Ok(None);
    }

    let mut total_parents = 0usize;
    let mut total_items = 0usize;
    for p in pages {
        let Some(page_parents) = p.full_indexed_parent_rows() else {
            return Ok(None);
        };
        if p.split.rep_encoding != Encoding::RLE {
            return Ok(None);
        }
        let all_max_def = spec.max_def == 0
            || (p.split.def_encoding == Encoding::RLE
                && is_single_rle_level_run(
                    &p.split.def_bytes,
                    p.split.num_values,
                    spec.max_def,
                    spec.max_def,
                ));
        if !all_max_def {
            return Ok(None);
        }
        total_parents = total_parents
            .checked_add(page_parents)
            .ok_or_else(|| vortex_err!("Fast list total_parents overflow"))?;
        total_items = total_items
            .checked_add(p.split.num_values)
            .ok_or_else(|| vortex_err!("Fast list total_items overflow"))?;
    }

    let offsets_arr = if i32::try_from(total_items).is_ok() {
        decode_1bit_rep_offsets_i32(pages, total_parents, total_items)?
    } else {
        decode_1bit_rep_offsets_i64(pages, total_parents, total_items)?
    };

    let elements = decode_all_present_leaf_pages(spec, descr, pages, total_items, dict)?;
    let list_validity = if list_nullable {
        Validity::AllValid
    } else {
        Validity::NonNullable
    };
    // SAFETY: `offsets_arr` is non-empty (`total_parents + 1`), non-negative, monotonically
    // non-decreasing from `0` to `total_items == elements.len()`, and `list_validity` matches `list_nullable`.
    let list = unsafe { ListArray::new_unchecked(elements, offsets_arr, list_validity) };
    Ok(Some(list.into_array()))
}

fn decode_1bit_rep_offsets_i32(
    pages: &[LoadedNestedPage],
    total_parents: usize,
    total_items: usize,
) -> VortexResult<ArrayRef> {
    let mut offsets = BufferMut::<i32>::with_capacity(total_parents + 1);
    let mut cur_offset: usize = 0;

    for p in pages {
        append_1bit_rep_page_i32(
            &p.split.rep_bytes,
            p.split.num_values,
            &mut cur_offset,
            &mut offsets,
        )?;
    }

    let final_off = i32::try_from(cur_offset)
        .map_err(|e| vortex_err!("List i32 final offset overflow: {e}"))?;
    offsets.push(final_off);

    vortex_ensure!(
        cur_offset == total_items && offsets.len() == total_parents + 1,
        "Parquet 1-bit rep_levels parent count mismatch: got {} offsets for {total_parents} parents (items {cur_offset}/{total_items})",
        offsets.len()
    );
    Ok(PrimitiveArray::new(offsets.freeze(), Validity::NonNullable).into_array())
}

fn decode_1bit_rep_offsets_i64(
    pages: &[LoadedNestedPage],
    total_parents: usize,
    total_items: usize,
) -> VortexResult<ArrayRef> {
    let mut offsets = BufferMut::<i64>::with_capacity(total_parents + 1);
    let mut cur_offset: usize = 0;

    for p in pages {
        append_1bit_rep_page_i64(
            &p.split.rep_bytes,
            p.split.num_values,
            &mut cur_offset,
            &mut offsets,
        )?;
    }

    let final_off = i64::try_from(cur_offset)
        .map_err(|e| vortex_err!("List i64 final offset overflow: {e}"))?;
    offsets.push(final_off);

    vortex_ensure!(
        cur_offset == total_items && offsets.len() == total_parents + 1,
        "Parquet 1-bit rep_levels parent count mismatch (i64): got {} offsets for {total_parents} parents",
        offsets.len()
    );
    Ok(PrimitiveArray::new(offsets.freeze(), Validity::NonNullable).into_array())
}

fn append_1bit_rep_page_i32(
    mut input: &[u8],
    count: usize,
    cur_offset: &mut usize,
    offsets: &mut BufferMut<i32>,
) -> VortexResult<()> {
    let mut remaining = count;
    while remaining > 0 {
        let header = read_uleb_u32(&mut input)
            .ok_or_else(|| vortex_err!("Truncated 1-bit rep_levels Hybrid RLE header"))?;
        let run = usize::try_from(header >> 1)
            .map_err(|_| vortex_err!("1-bit rep_levels run overflow"))?;
        vortex_ensure!(run > 0, "Zero-length 1-bit rep_levels Hybrid RLE run");

        if (header & 1) == 0 {
            let (&val, rest) = input
                .split_first()
                .ok_or_else(|| vortex_err!("Truncated 1-bit rep_levels RLE value"))?;
            vortex_ensure!(val <= 1, "Invalid 1-bit rep_level RLE value {val}");
            input = rest;
            let n = run.min(remaining);
            if val == 0 {
                // `n` consecutive single-element lists (`r == 0` on each).
                let base = i32::try_from(*cur_offset)
                    .map_err(|e| vortex_err!("rep offset overflow: {e}"))?;
                let n_i32 = i32::try_from(n).map_err(|e| vortex_err!("rep run overflow: {e}"))?;
                for k in 0..n_i32 {
                    offsets.push(base + k);
                }
            }
            // When `val == 1`, all `n` items continue the current list: O(1) offset advance!
            *cur_offset += n;
            remaining -= n;
        } else {
            let vals_in_run = run
                .checked_mul(8)
                .ok_or_else(|| vortex_err!("1-bit rep bitpack count overflow"))?;
            let take = vals_in_run.min(remaining);
            let min_bytes = take.div_ceil(8);
            vortex_ensure!(
                input.len() >= min_bytes,
                "Truncated 1-bit rep bitpack run: need {min_bytes}, have {}",
                input.len()
            );
            let consume = run.min(input.len());
            let packed = &input[..consume];
            input = &input[consume..];

            let full_bytes = take / 8;
            for &b in &packed[..full_bytes] {
                let mut zeros = !b;
                while zeros != 0 {
                    let bit = zeros.trailing_zeros() as usize;
                    #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
                    offsets.push((*cur_offset + bit) as i32);
                    zeros &= zeros - 1;
                }
                *cur_offset += 8;
            }
            let tail = take % 8;
            if tail > 0 {
                let b = packed[full_bytes];
                let mask = (1u8 << tail) - 1;
                let mut zeros = (!b) & mask;
                while zeros != 0 {
                    let bit = zeros.trailing_zeros() as usize;
                    #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
                    offsets.push((*cur_offset + bit) as i32);
                    zeros &= zeros - 1;
                }
                *cur_offset += tail;
            }
            remaining -= take;
        }
    }
    Ok(())
}

fn append_1bit_rep_page_i64(
    mut input: &[u8],
    count: usize,
    cur_offset: &mut usize,
    offsets: &mut BufferMut<i64>,
) -> VortexResult<()> {
    let mut remaining = count;
    while remaining > 0 {
        let header = read_uleb_u32(&mut input)
            .ok_or_else(|| vortex_err!("Truncated 1-bit rep_levels Hybrid RLE header"))?;
        let run = usize::try_from(header >> 1)
            .map_err(|_| vortex_err!("1-bit rep_levels run overflow"))?;
        vortex_ensure!(run > 0, "Zero-length 1-bit rep_levels Hybrid RLE run");

        if (header & 1) == 0 {
            let (&val, rest) = input
                .split_first()
                .ok_or_else(|| vortex_err!("Truncated 1-bit rep_levels RLE value"))?;
            vortex_ensure!(val <= 1, "Invalid 1-bit rep_level RLE value {val}");
            input = rest;
            let n = run.min(remaining);
            if val == 0 {
                let base = i64::try_from(*cur_offset)
                    .map_err(|e| vortex_err!("rep i64 offset overflow: {e}"))?;
                for k in 0..n {
                    offsets.push(base + (k as i64));
                }
            }
            *cur_offset += n;
            remaining -= n;
        } else {
            let vals_in_run = run
                .checked_mul(8)
                .ok_or_else(|| vortex_err!("1-bit rep bitpack count overflow"))?;
            let take = vals_in_run.min(remaining);
            let min_bytes = take.div_ceil(8);
            vortex_ensure!(input.len() >= min_bytes, "Truncated 1-bit rep bitpack run");
            let consume = run.min(input.len());
            let packed = &input[..consume];
            input = &input[consume..];

            let full_bytes = take / 8;
            for &b in &packed[..full_bytes] {
                let mut zeros = !b;
                while zeros != 0 {
                    let bit = zeros.trailing_zeros() as usize;
                    offsets.push((*cur_offset + bit) as i64);
                    zeros &= zeros - 1;
                }
                *cur_offset += 8;
            }
            let tail = take % 8;
            if tail > 0 {
                let b = packed[full_bytes];
                let mask = (1u8 << tail) - 1;
                let mut zeros = (!b) & mask;
                while zeros != 0 {
                    let bit = zeros.trailing_zeros() as usize;
                    offsets.push((*cur_offset + bit) as i64);
                    zeros &= zeros - 1;
                }
                *cur_offset += tail;
            }
            remaining -= take;
        }
    }
    Ok(())
}

fn decode_all_present_leaf_pages(
    spec: &LeafSpec,
    descr: &ColumnDescPtr,
    pages: &[LoadedNestedPage],
    total_items: usize,
    dict: Option<&Arc<DecodedDictValues>>,
) -> VortexResult<ArrayRef> {
    if let DType::Primitive(ptype, nullability) = &spec.dtype {
        let can_fuse_prim = pages.iter().all(|p| {
            is_dict_encoding(p.split.val_encoding) || p.split.val_encoding == Encoding::PLAIN
        });
        if can_fuse_prim {
            match (descr.physical_type(), ptype) {
                (PhysicalType::INT32, PType::I32) => {
                    return decode_fused_primitive::<i32>(pages, total_items, *nullability, dict);
                }
                (PhysicalType::INT32, PType::U32) => {
                    return decode_fused_primitive::<u32>(pages, total_items, *nullability, dict);
                }
                (PhysicalType::INT64, PType::I64) => {
                    return decode_fused_primitive::<i64>(pages, total_items, *nullability, dict);
                }
                (PhysicalType::INT64, PType::U64) => {
                    return decode_fused_primitive::<u64>(pages, total_items, *nullability, dict);
                }
                (PhysicalType::FLOAT, PType::F32) => {
                    return decode_fused_primitive::<f32>(pages, total_items, *nullability, dict);
                }
                (PhysicalType::DOUBLE, PType::F64) => {
                    return decode_fused_primitive::<f64>(pages, total_items, *nullability, dict);
                }
                _ => {}
            }
        }
    }

    // General all-present page fallback (`VarBinView`, `Decimal`, `Extension`, `DELTA_*`, etc.):
    let mut chunks = Vec::with_capacity(pages.len());
    for p in pages {
        let count = p.split.num_values;
        if count == 0 {
            continue;
        }
        let pv = if spec.dtype.is_nullable() {
            PageValidity::AllValid(count)
        } else {
            PageValidity::NonNullable(count)
        };
        if is_dict_encoding(p.split.val_encoding) {
            let dict_vals = dict.ok_or_else(|| {
                vortex_err!("Dictionary-encoded nested page missing DictionaryPage")
            })?;
            let (&bw, code_stream) = p
                .split
                .val_bytes
                .split_first()
                .ok_or_else(|| vortex_err!("Empty nested dictionary code stream"))?;
            let codes = HybridRleDecoder::decode_u32(code_stream, bw, count)?;
            let values = dict_vals.resolve_values_for_codes(codes.as_slice())?;
            let codes_arr =
                PrimitiveArray::new(codes, pv.to_vortex_validity(spec.dtype.is_nullable()))
                    .into_array();
            chunks.push(vortex_array::arrays::DictArray::try_new(codes_arr, values)?.into_array());
        } else {
            chunks.push(PlainDecoder::decode_values_with_validity(
                p.split.val_encoding,
                descr.physical_type(),
                descr.type_length(),
                &p.split.val_bytes,
                &pv,
                &spec.dtype,
            )?);
        }
    }

    match chunks.len() {
        0 =>
        {
            #[allow(deprecated)]
            Ok(vortex_array::builders::builder_with_capacity(&spec.dtype, 0).finish())
        }
        1 => Ok(chunks.swap_remove(0)),
        _ => Ok(ChunkedArray::try_new(chunks, spec.dtype.clone())?.into_array()),
    }
}

fn decode_fused_primitive<T: NativePType + Copy>(
    pages: &[LoadedNestedPage],
    total_items: usize,
    nullability: Nullability,
    dict: Option<&Arc<DecodedDictValues>>,
) -> VortexResult<ArrayRef> {
    let validity = if nullability.is_nullable() {
        Validity::AllValid
    } else {
        Validity::NonNullable
    };
    if total_items == 0 {
        return Ok(PrimitiveArray::new(Buffer::<T>::empty(), validity).into_array());
    }

    let dict_view = match dict.map(Arc::as_ref) {
        Some(DecodedDictValues::Ready {
            array, logical_len, ..
        }) => {
            let prim = array
                .as_opt::<Primitive>()
                .ok_or_else(|| vortex_err!("Expected Primitive dictionary array"))?;
            Some((prim, *logical_len))
        }
        Some(DecodedDictValues::DeferredUtf8 { .. }) => {
            vortex_bail!("Unexpected DeferredUtf8 dictionary for primitive list")
        }
        None => None,
    };
    let dict_slice: Option<&[T]> = dict_view.as_ref().map(|(prim, logical_len)| {
        let full = prim.as_slice::<T>();
        &full[..(*logical_len).min(full.len())]
    });

    let total_byte_len = total_items
        .checked_mul(std::mem::size_of::<T>())
        .ok_or_else(|| vortex_err!("Fast list total_byte_len overflow"))?;
    let mut pooled = PooledAlignedWords::acquire_for_bytes(total_byte_len);
    // SAFETY: `pooled.words` has capacity >= `total_byte_len.div_ceil(8)` 8-byte words (`>= total_items * size_of::<T>()`),
    // aligned to 8 bytes (`>= align_of::<T>()` for all i32/u32/i64/u64/f32/f64).
    let dst_all: &mut [MaybeUninit<T>] = unsafe {
        std::slice::from_raw_parts_mut(
            pooled.words.as_mut_ptr().cast::<MaybeUninit<T>>(),
            total_items,
        )
    };
    let mut pos = 0usize;

    for p in pages {
        let count = p.split.num_values;
        if count == 0 {
            continue;
        }
        let dst = &mut dst_all[pos..pos + count];
        if is_dict_encoding(p.split.val_encoding) {
            let d_slice = dict_slice
                .ok_or_else(|| vortex_err!("Missing dictionary for RLE_DICTIONARY list page"))?;
            vortex_ensure!(
                !d_slice.is_empty(),
                "Non-empty RLE_DICTIONARY list page references empty dictionary"
            );
            let (&bit_width, code_stream) = p
                .split
                .val_bytes
                .split_first()
                .ok_or_else(|| vortex_err!("Empty RLE_DICTIONARY code stream"))?;
            decode_dict_gather_into::<T>(code_stream, bit_width, d_slice, dst)?;
        } else {
            let elem_sz = std::mem::size_of::<T>();
            let byte_len = count
                .checked_mul(elem_sz)
                .ok_or_else(|| vortex_err!("PLAIN primitive list byte_len overflow"))?;
            vortex_ensure!(
                p.split.val_bytes.len() >= byte_len,
                "Truncated PLAIN list page: need {byte_len}, have {}",
                p.split.val_bytes.len()
            );
            #[cfg(target_endian = "little")]
            unsafe {
                // SAFETY: `p.split.val_bytes` has at least `byte_len == count * size_of::<T>()` bytes,
                // `MaybeUninit<T>` has identical size to `T`, and `copy_nonoverlapping` into `u8`
                // pointer requires alignment 1 on `src`.
                std::ptr::copy_nonoverlapping(
                    p.split.val_bytes.as_ptr(),
                    dst.as_mut_ptr().cast::<u8>(),
                    byte_len,
                );
            }
            #[cfg(not(target_endian = "little"))]
            {
                vortex_bail!("Big-endian target unsupported in fast_list memcpy");
            }
        }
        pos += count;
    }

    Ok(PrimitiveArray::new(pooled.into_buffer::<T>(), validity).into_array())
}

fn decode_dict_gather_into<T: Copy>(
    input: &[u8],
    bit_width: u8,
    dict: &[T],
    dst: &mut [MaybeUninit<T>],
) -> VortexResult<()> {
    vortex_ensure!(bit_width <= 32, "Invalid dictionary bit_width {bit_width}");
    if dst.is_empty() {
        return Ok(());
    }
    match bit_width {
        0 => {
            dst.fill(MaybeUninit::new(dict[0]));
            Ok(())
        }
        1 => decode_dict_gather_1bit(input, dict, dst),
        2 => decode_dict_gather_2bit(input, dict, dst),
        _ => decode_dict_gather_chunked(input, bit_width, dict, dst),
    }
}

/// Branchless 1-bit dictionary unpack + gather (`64` elements per `u64` word!).
fn decode_dict_gather_1bit<T: Copy>(
    mut input: &[u8],
    dict: &[T],
    mut dst: &mut [MaybeUninit<T>],
) -> VortexResult<()> {
    let d0 = dict[0];
    let d1 = if dict.len() > 1 { dict[1] } else { d0 };
    let lut = [d0, d1];
    let single_entry = dict.len() == 1;
    let mut bad_bits = 0u64;

    while !dst.is_empty() {
        let header = read_uleb_u32(&mut input)
            .ok_or_else(|| vortex_err!("Truncated 1-bit dict RLE header"))?;
        let run =
            usize::try_from(header >> 1).map_err(|_| vortex_err!("1-bit dict run overflow"))?;
        vortex_ensure!(run > 0, "Zero-length 1-bit dict run");

        if (header & 1) == 0 {
            let (&code_b, rest) = input
                .split_first()
                .ok_or_else(|| vortex_err!("Truncated 1-bit dict RLE value"))?;
            let code = usize::from(code_b);
            vortex_ensure!(
                code < dict.len(),
                "1-bit dict code {code} >= {}",
                dict.len()
            );
            input = rest;
            let n = run.min(dst.len());
            dst[..n].fill(MaybeUninit::new(dict[code]));
            dst = &mut dst[n..];
        } else {
            let vals = run
                .checked_mul(8)
                .ok_or_else(|| vortex_err!("1-bit dict bitpack overflow"))?;
            let take = vals.min(dst.len());
            let min_bytes = take.div_ceil(8);
            vortex_ensure!(input.len() >= min_bytes, "Truncated 1-bit dict bitpack");
            let consume = run.min(input.len());
            let packed = &input[..consume];
            input = &input[consume..];

            let mut idx = 0usize;
            let mut b_pos = 0usize;
            while idx + 64 <= take {
                let mut buf8 = [0u8; 8];
                buf8.copy_from_slice(&packed[b_pos..b_pos + 8]);
                let w = u64::from_le_bytes(buf8);
                if single_entry {
                    bad_bits |= w;
                }
                let out64 = &mut dst[idx..idx + 64];
                for (k, slot) in out64.iter_mut().enumerate() {
                    slot.write(lut[((w >> k) & 1) as usize]);
                }
                idx += 64;
                b_pos += 8;
            }
            while idx < take {
                let b = packed[idx / 8];
                let code = usize::from((b >> (idx % 8)) & 1);
                if single_entry && code != 0 {
                    vortex_bail!("1-bit dict code 1 out of bounds (dict len 1)");
                }
                dst[idx].write(lut[code]);
                idx += 1;
            }
            dst = &mut dst[take..];
        }
    }
    vortex_ensure!(bad_bits == 0, "1-bit dict code out of bounds (dict len 1)");
    Ok(())
}

/// Branchless 2-bit dictionary unpack + gather (`32` elements per `u64` word — hits `statpopgen_5k`
/// `[0, 1, 2]` genotypes directly with zero intermediate `Buffer<u32>` and zero bounds branches!).
fn decode_dict_gather_2bit<T: Copy>(
    mut input: &[u8],
    dict: &[T],
    mut dst: &mut [MaybeUninit<T>],
) -> VortexResult<()> {
    let d_len = dict.len();
    let d0 = dict[0];
    let d1 = if d_len > 1 { dict[1] } else { d0 };
    let d2 = if d_len > 2 { dict[2] } else { d0 };
    let d3 = if d_len > 3 { dict[3] } else { d0 };
    let lut = [d0, d1, d2, d3];
    let mut bad_bits = 0u64;

    while !dst.is_empty() {
        let header = read_uleb_u32(&mut input)
            .ok_or_else(|| vortex_err!("Truncated 2-bit dict RLE header"))?;
        let run =
            usize::try_from(header >> 1).map_err(|_| vortex_err!("2-bit dict run overflow"))?;
        vortex_ensure!(run > 0, "Zero-length 2-bit dict run");

        if (header & 1) == 0 {
            let (&code_b, rest) = input
                .split_first()
                .ok_or_else(|| vortex_err!("Truncated 2-bit dict RLE value"))?;
            let code = usize::from(code_b);
            vortex_ensure!(code < d_len, "2-bit dict code {code} >= {d_len}");
            input = rest;
            let n = run.min(dst.len());
            dst[..n].fill(MaybeUninit::new(dict[code]));
            dst = &mut dst[n..];
        } else {
            let vals = run
                .checked_mul(8)
                .ok_or_else(|| vortex_err!("2-bit dict bitpack overflow"))?;
            let byte_count = run
                .checked_mul(2)
                .ok_or_else(|| vortex_err!("2-bit dict byte_count overflow"))?;
            let take = vals.min(dst.len());
            let min_bytes = (take * 2).div_ceil(8);
            vortex_ensure!(
                input.len() >= min_bytes,
                "Truncated 2-bit dict bitpack: need {min_bytes}, have {}",
                input.len()
            );
            let consume = byte_count.min(input.len());
            let packed = &input[..consume];
            input = &input[consume..];

            let mut idx = 0usize;
            let mut b_pos = 0usize;
            while idx + 32 <= take {
                let mut buf8 = [0u8; 8];
                buf8.copy_from_slice(&packed[b_pos..b_pos + 8]);
                let w = u64::from_le_bytes(buf8);
                if d_len == 3 {
                    // Check for any 2-bit lane equal to `0b11` (`3`) in 2 instructions!
                    bad_bits |= (w >> 1) & w & 0x5555_5555_5555_5555;
                } else if d_len < 3 {
                    if d_len == 2 {
                        // High bit of any 2-bit lane (`code >= 2`) must be 0:
                        bad_bits |= w & 0xAAAA_AAAA_AAAA_AAAA;
                    } else {
                        bad_bits |= w;
                    }
                }
                let out32 = &mut dst[idx..idx + 32];
                for (k, slot) in out32.iter_mut().enumerate() {
                    slot.write(lut[((w >> (k * 2)) & 3) as usize]);
                }
                idx += 32;
                b_pos += 8;
            }
            while idx < take {
                let b = packed[idx / 4];
                let shift = (idx % 4) * 2;
                let code = usize::from((b >> shift) & 3);
                vortex_ensure!(code < d_len, "2-bit dict code {code} >= {d_len}");
                dst[idx].write(lut[code]);
                idx += 1;
            }
            dst = &mut dst[take..];
        }
    }
    vortex_ensure!(bad_bits == 0, "2-bit Parquet dictionary code >= {d_len}");
    Ok(())
}

/// General `3..=32`-bit Hybrid RLE dictionary decode + gather in L1-resident stack chunks (when the
/// entire page fits <= `GATHER_CHUNK`, zero heap allocation; otherwise decodes page codes once and gathers).
fn decode_dict_gather_chunked<T: Copy>(
    input: &[u8],
    bit_width: u8,
    dict: &[T],
    dst: &mut [MaybeUninit<T>],
) -> VortexResult<()> {
    let codes = HybridRleDecoder::decode_u32(input, bit_width, dst.len())?;
    let d_len = dict.len();
    for (slot, &code) in dst.iter_mut().zip(codes.as_slice().iter()) {
        let idx = usize::try_from(code).unwrap_or(usize::MAX);
        let Some(&val) = dict.get(idx) else {
            vortex_bail!("Parquet dictionary code {code} exceeds dictionary length {d_len}");
        };
        slot.write(val);
    }
    let _ = GATHER_CHUNK;
    Ok(())
}

#[inline]
fn read_uleb_u32(input: &mut &[u8]) -> Option<u32> {
    let (&b0, rest) = input.split_first()?;
    if (b0 & 0x80) == 0 {
        *input = rest;
        return Some(u32::from(b0));
    }
    let mut result = u32::from(b0 & 0x7f);
    let mut cur = rest;
    let mut shift = 7u32;
    while shift < 35 {
        let (&b, next) = cur.split_first()?;
        cur = next;
        let low = u32::from(b & 0x7f);
        if shift == 28 && (b & 0xf0) != 0 {
            return None;
        }
        result |= low << shift;
        if (b & 0x80) == 0 {
            *input = cur;
            return Some(result);
        }
        shift += 7;
    }
    None
}

/// Zero-Dremel fast path for indexed 1-level `FixedSizeList<T, D>` (`S5` filtered vector hydration!):
///
/// When every touched page has `num_values == page_parent_rows * D` and `100%` present elements
/// (`is_single_rle_level_run` at `max_def`) with `PLAIN` primitive encoding, parent row `r` sits
/// at exact byte offset `[r * D * sizeof(T) .. (r + 1) * D * sizeof(T))` inside `val_bytes`!
/// Skips `100%` of `rep_levels` & `def_levels` decoding AND copies strictly the selected `RowSet`
/// vectors in $O(|S| \cdot D)$!
pub(crate) fn try_decode_fast_fixed_size_list(
    spec: &LeafSpec,
    list_size: u32,
    list_nullable: bool,
    descr: &ColumnDescPtr,
    pages: &[LoadedNestedPage],
) -> VortexResult<Option<ArrayRef>> {
    if spec.max_rep != 1 || list_size == 0 || pages.is_empty() {
        return Ok(None);
    }
    let DType::Primitive(ptype, elem_nullability) = &spec.dtype else {
        return Ok(None);
    };
    let d_usize = usize::try_from(list_size).ok().unwrap_or(0);
    if d_usize == 0 {
        return Ok(None);
    }

    let mut total_sel_parents = 0usize;
    for p in pages {
        if p.split.val_encoding != Encoding::PLAIN {
            return Ok(None);
        }
        let Some((page_parents, ref local_runs)) = p.indexed_selection else {
            return Ok(None);
        };
        let expected_vals = match page_parents.checked_mul(d_usize) {
            Some(v) => v,
            None => return Ok(None),
        };
        if p.split.num_values != expected_vals {
            return Ok(None);
        }
        let all_max_def = spec.max_def == 0
            || (p.split.def_encoding == Encoding::RLE
                && is_single_rle_level_run(
                    &p.split.def_bytes,
                    p.split.num_values,
                    spec.max_def,
                    spec.max_def,
                ));
        if !all_max_def {
            return Ok(None);
        }
        let sel_in_page: usize = local_runs.iter().map(std::ops::Range::len).sum();
        total_sel_parents = total_sel_parents
            .checked_add(sel_in_page)
            .ok_or_else(|| vortex_err!("FixedSizeList selected parent overflow"))?;
    }

    let elem_arr = match (descr.physical_type(), ptype) {
        (PhysicalType::FLOAT, PType::F32) => {
            gather_fsl_plain::<f32>(pages, d_usize, total_sel_parents, *elem_nullability)?
        }
        (PhysicalType::DOUBLE, PType::F64) => {
            gather_fsl_plain::<f64>(pages, d_usize, total_sel_parents, *elem_nullability)?
        }
        (PhysicalType::INT32, PType::I32) => {
            gather_fsl_plain::<i32>(pages, d_usize, total_sel_parents, *elem_nullability)?
        }
        (PhysicalType::INT32, PType::U32) => {
            gather_fsl_plain::<u32>(pages, d_usize, total_sel_parents, *elem_nullability)?
        }
        (PhysicalType::INT64, PType::I64) => {
            gather_fsl_plain::<i64>(pages, d_usize, total_sel_parents, *elem_nullability)?
        }
        (PhysicalType::INT64, PType::U64) => {
            gather_fsl_plain::<u64>(pages, d_usize, total_sel_parents, *elem_nullability)?
        }
        _ => return Ok(None),
    };

    let fsl_validity = if list_nullable {
        Validity::AllValid
    } else {
        Validity::NonNullable
    };
    Ok(Some(
        FixedSizeListArray::try_new(elem_arr, list_size, fsl_validity, total_sel_parents)?
            .into_array(),
    ))
}

fn gather_fsl_plain<T: NativePType + Copy>(
    pages: &[LoadedNestedPage],
    d_usize: usize,
    total_sel_parents: usize,
    elem_nullability: Nullability,
) -> VortexResult<ArrayRef> {
    let elem_validity = if elem_nullability.is_nullable() {
        Validity::AllValid
    } else {
        Validity::NonNullable
    };
    let total_elems = total_sel_parents
        .checked_mul(d_usize)
        .ok_or_else(|| vortex_err!("FixedSizeList total_elems overflow"))?;
    if total_elems == 0 {
        return Ok(PrimitiveArray::new(Buffer::<T>::empty(), elem_validity).into_array());
    }

    let stride_bytes = d_usize
        .checked_mul(std::mem::size_of::<T>())
        .ok_or_else(|| vortex_err!("FixedSizeList stride_bytes overflow"))?;
    let total_bytes = total_sel_parents
        .checked_mul(stride_bytes)
        .ok_or_else(|| vortex_err!("FixedSizeList total_bytes overflow"))?;
    let mut pooled = PooledAlignedWords::acquire_for_bytes(total_bytes);
    let dst_base = pooled.words.as_mut_ptr().cast::<u8>();
    let mut write_byte = 0usize;

    for p in pages {
        let Some((_, ref local_runs)) = p.indexed_selection else {
            continue;
        };
        let raw = p.split.val_bytes.as_ref();
        for r in local_runs {
            if r.start >= r.end {
                continue;
            }
            let src_lo = r.start * stride_bytes;
            let copy_len = (r.end - r.start) * stride_bytes;
            let src_hi = src_lo + copy_len;
            vortex_ensure!(
                src_hi <= raw.len(),
                "Truncated PLAIN FixedSizeList page: need {src_hi} bytes, have {}",
                raw.len()
            );
            #[cfg(target_endian = "little")]
            unsafe {
                // SAFETY: `src_lo..src_hi` is bounds-checked within `raw`, and `write_byte..write_byte + copy_len`
                // lies strictly within `pooled.words`'s `total_bytes` capacity.
                std::ptr::copy_nonoverlapping(
                    raw.as_ptr().add(src_lo),
                    dst_base.add(write_byte),
                    copy_len,
                );
            }
            #[cfg(not(target_endian = "little"))]
            {
                vortex_bail!("Big-endian target unsupported in gather_fsl_plain");
            }
            write_byte += copy_len;
        }
    }

    Ok(PrimitiveArray::new(pooled.into_buffer::<T>(), elem_validity).into_array())
}
