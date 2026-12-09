//! Pure-Rust Parquet Hybrid RLE / BitPack block decoder (with aarch64 NEON & fast word unpackers)
//! and flat definition-level validity splitter (including single-present-run 0-alloc fast path).

use std::mem::MaybeUninit;
use std::ops::Range;

use bytes::Bytes;
use parquet::basic::Encoding;
use parquet::column::page::Page;
use vortex_array::validity::Validity;
use vortex_buffer::{BitBuffer, BitBufferMut, Buffer, BufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

/// Decoded validity representation of a flat Parquet data page (`max_rep_level == 0`).
#[derive(Clone, Debug)]
pub enum PageValidity {
    /// Required column (`max_def_level == 0`) with `len` rows.
    NonNullable(usize),
    /// Optional column (`max_def_level == 1`) where all `len` rows in this page are non-null
    /// (detected in $O(1)$ via single-present-run without allocating a row-sized validity Vec!).
    AllValid(usize),
    /// Optional column with explicit row-level validity flags and pre-counted `present_count`.
    Nullable {
        valid: Vec<bool>,
        present_count: usize,
    },
}

impl PageValidity {
    /// Total logical rows in this page (null + non-null).
    #[inline]
    #[must_use]
    pub fn logical_len(&self) -> usize {
        match self {
            Self::NonNullable(n) | Self::AllValid(n) => *n,
            Self::Nullable { valid, .. } => valid.len(),
        }
    }

    /// Number of non-null physical values encoded in the page's value stream.
    #[inline]
    #[must_use]
    pub const fn present_count(&self) -> usize {
        match self {
            Self::NonNullable(n) | Self::AllValid(n) => *n,
            Self::Nullable { present_count, .. } => *present_count,
        }
    }

    /// Returns `true` iff every row in the page is non-null (`NonNullable` or `AllValid`).
    #[inline]
    #[must_use]
    pub const fn is_all_present(&self) -> bool {
        matches!(self, Self::NonNullable(_) | Self::AllValid(_))
    }

    /// Converts this `PageValidity` into a Vortex [`Validity`] matching `target_nullable`.
    #[must_use]
    pub fn to_vortex_validity(&self, target_nullable: bool) -> Validity {
        match self {
            Self::NonNullable(_) => {
                if target_nullable {
                    Validity::AllValid
                } else {
                    Validity::NonNullable
                }
            }
            Self::AllValid(_) => {
                if target_nullable {
                    Validity::AllValid
                } else {
                    Validity::NonNullable
                }
            }
            Self::Nullable {
                valid,
                present_count,
            } => {
                if *present_count == valid.len() {
                    if target_nullable {
                        Validity::AllValid
                    } else {
                        Validity::NonNullable
                    }
                } else {
                    Validity::from(BitBuffer::from(valid.as_slice()))
                }
            }
        }
    }
}

/// Splits a decompressed flat Parquet `Page` into `(value_bytes, PageValidity)`.
#[derive(Debug, Default)]
pub struct DefLevelSplitter;

impl DefLevelSplitter {
    /// Splits `page` (`max_rep_level == 0`, `max_def_level <= 1`) into its raw value byte slice and
    /// [`PageValidity`], applying the $O(1)$ single-present-run fast path before touching RLE.
    pub fn split_flat_page(page: &Page, max_def_level: i16) -> VortexResult<(Bytes, PageValidity)> {
        vortex_ensure!(
            (0..=1).contains(&max_def_level),
            "Flat Parquet page decoder requires max_def_level in 0..=1, got {max_def_level}"
        );
        match page {
            Page::DataPage {
                buf,
                num_values,
                def_level_encoding,
                ..
            } => {
                let count = usize::try_from(*num_values)
                    .map_err(|e| vortex_err!("DataPage num_values overflow: {e}"))?;
                if max_def_level == 0 {
                    return Ok((buf.clone(), PageValidity::NonNullable(count)));
                }
                if let Some(values) = Self::try_single_present_run(page) {
                    return Ok((values, PageValidity::AllValid(count)));
                }
                match *def_level_encoding {
                    Encoding::RLE => {
                        let Some(len_bytes) = buf.first_chunk::<4>() else {
                            vortex_bail!("Truncated Parquet v1 RLE definition-level length");
                        };
                        let level_len = usize::try_from(u32::from_le_bytes(*len_bytes))
                            .map_err(|e| vortex_err!("RLE def-level length overflow: {e}"))?;
                        let end = 4usize
                            .checked_add(level_len)
                            .ok_or_else(|| vortex_err!("RLE def-level end overflow"))?;
                        vortex_ensure!(
                            end <= buf.len(),
                            "Parquet v1 RLE definition levels ({end}) exceed page buffer ({})",
                            buf.len()
                        );
                        let (valid, present_count) =
                            HybridRleDecoder::decode_bool_levels(&buf[4..end], count)?;
                        if present_count == count {
                            Ok((buf.slice(end..), PageValidity::AllValid(count)))
                        } else {
                            Ok((
                                buf.slice(end..),
                                PageValidity::Nullable {
                                    valid,
                                    present_count,
                                },
                            ))
                        }
                    }
                    #[allow(deprecated)]
                    Encoding::BIT_PACKED => {
                        let level_bytes = count.div_ceil(8);
                        vortex_ensure!(
                            level_bytes <= buf.len(),
                            "Legacy BIT_PACKED definition levels ({level_bytes}) exceed page ({})",
                            buf.len()
                        );
                        let mut valid = Vec::with_capacity(count);
                        let mut present_count = 0usize;
                        // Legacy Parquet BIT_PACKED level encoding packs MSB-first per byte;
                        // however parquet-rs BitReader uses LSB-first bit unpacking.
                        for i in 0..count {
                            let is_v = ((buf[i / 8] >> (i % 8)) & 1) != 0;
                            present_count += usize::from(is_v);
                            valid.push(is_v);
                        }
                        if present_count == count {
                            Ok((buf.slice(level_bytes..), PageValidity::AllValid(count)))
                        } else {
                            Ok((
                                buf.slice(level_bytes..),
                                PageValidity::Nullable {
                                    valid,
                                    present_count,
                                },
                            ))
                        }
                    }
                    other => vortex_bail!("Unsupported v1 definition-level encoding {other:?}"),
                }
            }
            Page::DataPageV2 {
                buf,
                num_values,
                num_nulls,
                def_levels_byte_len,
                rep_levels_byte_len,
                ..
            } => {
                vortex_ensure!(
                    *rep_levels_byte_len == 0,
                    "Nested DataPageV2 (rep_levels_byte_len={rep_levels_byte_len}) reached flat decoder"
                );
                let count = usize::try_from(*num_values)
                    .map_err(|e| vortex_err!("DataPageV2 num_values overflow: {e}"))?;
                if max_def_level == 0 {
                    return Ok((buf.clone(), PageValidity::NonNullable(count)));
                }
                let def_end = usize::try_from(*def_levels_byte_len)
                    .map_err(|e| vortex_err!("DataPageV2 def_levels_byte_len overflow: {e}"))?;
                vortex_ensure!(
                    def_end <= buf.len(),
                    "DataPageV2 def_levels_byte_len ({def_end}) exceeds page ({})",
                    buf.len()
                );
                // DataPageV2 header carries exact `num_nulls` AND single-present-run check!
                if *num_nulls == 0 || Self::try_single_present_run(page).is_some() {
                    return Ok((buf.slice(def_end..), PageValidity::AllValid(count)));
                }
                let (valid, present_count) =
                    HybridRleDecoder::decode_bool_levels(&buf[..def_end], count)?;
                Ok((
                    buf.slice(def_end..),
                    PageValidity::Nullable {
                        valid,
                        present_count,
                    },
                ))
            }
            Page::DictionaryPage {
                buf, num_values, ..
            } => {
                let count = usize::try_from(*num_values)
                    .map_err(|e| vortex_err!("DictionaryPage num_values overflow: {e}"))?;
                Ok((buf.clone(), PageValidity::NonNullable(count)))
            }
        }
    }

    /// $O(1)$ fast-path recognizing a single canonical RLE definition-level run marking all rows present.
    #[must_use]
    pub fn try_single_present_run(page: &Page) -> Option<Bytes> {
        let (buf, count, start, end) = match page {
            Page::DataPage {
                buf,
                num_values,
                def_level_encoding: Encoding::RLE,
                ..
            } => {
                let length = u32::from_le_bytes(*buf.first_chunk::<4>()?);
                let end = 4usize.checked_add(usize::try_from(length).ok()?)?;
                (buf, *num_values, 4, end)
            }
            Page::DataPageV2 {
                buf,
                num_values,
                def_levels_byte_len,
                rep_levels_byte_len: 0,
                ..
            } => (
                buf,
                *num_values,
                0,
                usize::try_from(*def_levels_byte_len).ok()?,
            ),
            _ => return None,
        };
        if count == 0 {
            return None;
        }
        let mut levels = buf.get(start..end)?;
        let mut header = u64::from(count) << 1;
        loop {
            let mut expected = u8::try_from(header & 0x7f).ok()?;
            header >>= 7;
            if header != 0 {
                expected |= 0x80;
            }
            let (&byte, rest) = levels.split_first()?;
            if byte != expected {
                return None;
            }
            levels = rest;
            if header == 0 {
                break;
            }
        }
        (levels == [1]).then(|| buf.slice(end..))
    }
}

/// Pure-Rust 32-code block Hybrid RLE / BitPack decoder with Apple Silicon NEON fast paths.
#[derive(Debug, Default)]
pub struct HybridRleDecoder;

impl HybridRleDecoder {
    /// Decodes `count` dictionary indices of `bit_width` (`0..=32`) from a Parquet Hybrid RLE stream
    /// directly into an aligned Vortex `Buffer<u32>`.
    pub fn decode_u32(input: &[u8], bit_width: u8, count: usize) -> VortexResult<Buffer<u32>> {
        Self::decode_u32_checked(input, bit_width, count, None)
    }

    /// Decodes `count` dictionary indices of `bit_width` (`0..=32`) directly into an aligned Vortex
    /// `Buffer<u32>`, validating `code < dict_len` during unpacking with zero extra memory passes!
    pub fn decode_u32_checked(
        input: &[u8],
        bit_width: u8,
        count: usize,
        dict_len: Option<usize>,
    ) -> VortexResult<Buffer<u32>> {
        vortex_ensure!(
            bit_width <= 32,
            "Invalid Parquet dictionary bit_width {bit_width} (must be <= 32)"
        );
        if count == 0 {
            return Ok(Buffer::empty());
        }
        let mut out = BufferMut::<u32>::with_capacity(count);
        if bit_width == 0 {
            if let Some(dlen) = dict_len {
                vortex_ensure!(dlen > 0, "Empty Parquet dictionary with non-null code 0");
            }
            out.push_n(0u32, count);
            return Ok(out.freeze());
        }

        let width = usize::from(bit_width);
        let dst = &mut out.spare_capacity_mut()[..count];
        let or_mask = Self::decode_u32_into(input, width, dst)?;
        // SAFETY: `decode_u32_into` returns `Ok` only after initializing every slot in `dst` (`0..count`).
        unsafe { out.set_len(count) };
        if let Some(dlen) = dict_len
            && (usize::try_from(or_mask).unwrap_or(usize::MAX)) >= dlen
        {
            for &c in out.as_slice() {
                vortex_ensure!(
                    (usize::try_from(c).unwrap_or(usize::MAX)) < dlen,
                    "Parquet dictionary code {c} exceeds dictionary length {dlen}"
                );
            }
        }
        Ok(out.freeze())
    }

    /// Appends `count` dictionary indices of `bit_width` (`0..=32`) directly onto `out` (with
    /// optional `dict_len` bounds check), fusing multi-page code streams into a single buffer.
    pub fn decode_u32_append(
        input: &[u8],
        bit_width: u8,
        count: usize,
        dict_len: Option<usize>,
        out: &mut BufferMut<u32>,
    ) -> VortexResult<()> {
        vortex_ensure!(
            bit_width <= 32,
            "Invalid Parquet dictionary bit_width {bit_width} (must be <= 32)"
        );
        if count == 0 {
            return Ok(());
        }
        if bit_width == 0 {
            if let Some(dlen) = dict_len {
                vortex_ensure!(dlen > 0, "Empty Parquet dictionary with non-null code 0");
            }
            out.push_n(0u32, count);
            return Ok(());
        }
        let base_len = out.len();
        out.reserve(count);
        let dst = &mut out.spare_capacity_mut()[..count];
        let or_mask = Self::decode_u32_into(input, usize::from(bit_width), dst)?;
        // SAFETY: `decode_u32_into` initialized all `count` slots in `dst`.
        unsafe { out.set_len(base_len + count) };
        if let Some(dlen) = dict_len
            && (usize::try_from(or_mask).unwrap_or(usize::MAX)) >= dlen
        {
            for &c in &out.as_slice()[base_len..(base_len + count)] {
                vortex_ensure!(
                    (usize::try_from(c).unwrap_or(usize::MAX)) < dlen,
                    "Parquet dictionary index {c} out of bounds (dict_len = {dlen})"
                );
            }
        }
        Ok(())
    }

    /// Decodes `count` dictionary indices of `bit_width` (`0..=32`) and gathers `dict[code]`
    /// directly into `out` in a single pass with zero heap intermediate `u32` allocation!
    pub fn decode_gather_append<T: Copy>(
        mut input: &[u8],
        bit_width: u8,
        count: usize,
        dict: &[T],
        out: &mut BufferMut<T>,
    ) -> VortexResult<()> {
        vortex_ensure!(
            bit_width <= 32,
            "Invalid Parquet dictionary bit_width {bit_width} (must be <= 32)"
        );
        if count == 0 {
            return Ok(());
        }
        vortex_ensure!(
            !dict.is_empty(),
            "Parquet dictionary is empty while decoding {count} non-null values"
        );
        if bit_width == 0 {
            out.push_n(dict[0], count);
            return Ok(());
        }

        let base_len = out.len();
        out.reserve(count);
        let mut output = &mut out.spare_capacity_mut()[..count];
        let width = usize::from(bit_width);
        let dict_len = dict.len();

        while !output.is_empty() {
            let header = Self::read_uleb_u32(&mut input)
                .ok_or_else(|| vortex_err!("Truncated Hybrid RLE run header"))?;
            let run = usize::try_from(header >> 1)
                .map_err(|_| vortex_err!("Hybrid RLE run count overflow"))?;
            vortex_ensure!(run > 0, "Zero-length Hybrid RLE run");

            if (header & 1) == 0 {
                let val_bytes = width.div_ceil(8);
                let raw = input
                    .get(..val_bytes)
                    .ok_or_else(|| vortex_err!("Truncated Hybrid RLE repeated value"))?;
                let code = match val_bytes {
                    0 => 0,
                    1 => u32::from(raw[0]),
                    2 => u32::from(u16::from_le_bytes([raw[0], raw[1]])),
                    3 => u32::from(raw[0]) | (u32::from(raw[1]) << 8) | (u32::from(raw[2]) << 16),
                    4 => u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]),
                    _ => vortex_bail!("Invalid Hybrid RLE byte width {val_bytes}"),
                };
                let idx = usize::try_from(code).unwrap_or(usize::MAX);
                let &mapped = dict.get(idx).ok_or_else(|| {
                    vortex_err!("Parquet dictionary index {code} out of bounds (len={dict_len})")
                })?;
                input = &input[val_bytes..];
                let n = run.min(output.len());
                let (head, rest) = output.split_at_mut(n);
                head.fill(MaybeUninit::new(mapped));
                output = rest;
            } else {
                let run_values = run
                    .checked_mul(8)
                    .ok_or_else(|| vortex_err!("Hybrid RLE bitpack value count overflow"))?;
                let take = run_values.min(output.len());
                let nominal_bytes = run
                    .checked_mul(width)
                    .ok_or_else(|| vortex_err!("Hybrid RLE bitpack byte length overflow"))?;
                let required_bytes = (take * width).div_ceil(8);
                vortex_ensure!(
                    input.len() >= required_bytes,
                    "Truncated Hybrid RLE bitpack payload: need {required_bytes} bytes, have {}",
                    input.len()
                );
                let consume = nominal_bytes.min(input.len());
                let mut packed = &input[..consume];
                input = &input[consume..];

                let (head, rest) = output.split_at_mut(take);
                let (blocks, tail) = head.as_chunks_mut::<32>();
                let block_bytes = width * 4;
                let mut codes_buf = [MaybeUninit::<u32>::uninit(); 32];

                for block in blocks {
                    let max_code = if packed.len() >= block_bytes {
                        let m = Self::unpack_block(packed, &mut codes_buf, width);
                        packed = &packed[block_bytes..];
                        m
                    } else {
                        let mut padded = [0u8; 128];
                        padded[..packed.len()].copy_from_slice(packed);
                        packed = &[];
                        Self::unpack_block(&padded, &mut codes_buf, width)
                    };
                    // SAFETY: `unpack_block` initializes all 32 entries of `codes_buf`.
                    let codes: &[u32; 32] = unsafe { &*codes_buf.as_ptr().cast::<[u32; 32]>() };
                    if (usize::try_from(max_code).unwrap_or(usize::MAX)) < dict_len {
                        for i in 0..32 {
                            // SAFETY: `codes[i] <= max_code < dict_len`.
                            let v = unsafe {
                                *dict.get_unchecked(usize::try_from(codes[i]).unwrap_or(0))
                            };
                            block[i].write(v);
                        }
                    } else {
                        for i in 0..32 {
                            let idx = usize::try_from(codes[i]).unwrap_or(usize::MAX);
                            let &v = dict.get(idx).ok_or_else(|| {
                                vortex_err!(
                                    "Parquet dictionary index {} out of bounds (len={dict_len})",
                                    codes[i]
                                )
                            })?;
                            block[i].write(v);
                        }
                    }
                }
                if !tail.is_empty() {
                    let tail_bytes = (tail.len() * width).div_ceil(8);
                    let copy_len = tail_bytes.min(packed.len());
                    let mut padded = [0u8; 128];
                    padded[..copy_len].copy_from_slice(&packed[..copy_len]);
                    let _ = Self::unpack_block(&padded, &mut codes_buf, width);
                    // SAFETY: `unpack_block` initializes all 32 entries of `codes_buf`.
                    let codes: &[u32; 32] = unsafe { &*codes_buf.as_ptr().cast::<[u32; 32]>() };
                    for (dst_slot, &c) in tail.iter_mut().zip(codes.iter()) {
                        let idx = usize::try_from(c).unwrap_or(usize::MAX);
                        let &v = dict.get(idx).ok_or_else(|| {
                            vortex_err!(
                                "Parquet dictionary index {c} out of bounds (len={dict_len})"
                            )
                        })?;
                        dst_slot.write(v);
                    }
                }
                output = rest;
            }
        }

        // SAFETY: every slot in `0..count` was initialized above before exiting the loop.
        unsafe { out.set_len(base_len + count) };
        Ok(())
    }

    /// Decodes only the non-null dictionary entries intersecting `local_runs` from a Parquet
    /// Hybrid RLE code stream and gathers `dict[code]` directly into `out` (with `T::default()`
    /// padding on null selected rows), updating `null_bits_ctx` when nullable!
    ///
    /// Skips unselected RLE runs and non-overlapping 32-code BitPack blocks in $O(1)$ without
    /// unpacking or heap-allocating full-page `u32` code buffers!
    pub fn decode_gather_runs_append<T: Copy + Default>(
        mut input: &[u8],
        bit_width: u8,
        page_valid: &PageValidity,
        local_runs: &[Range<usize>],
        dict: &[T],
        out: &mut BufferMut<T>,
        mut null_bits_ctx: Option<(&mut Option<BitBufferMut>, usize)>,
    ) -> VortexResult<()> {
        vortex_ensure!(
            bit_width <= 32,
            "Invalid Parquet dictionary bit_width {bit_width} (must be <= 32)"
        );
        let sel_len: usize = local_runs.iter().map(Range::len).sum();
        if sel_len == 0 {
            return Ok(());
        }

        match page_valid {
            PageValidity::NonNullable(page_rows) | PageValidity::AllValid(page_rows) => {
                vortex_ensure!(
                    !dict.is_empty(),
                    "Parquet dictionary is empty while decoding {sel_len} non-null values"
                );
                if let Some((Some(bits), _)) = &mut null_bits_ctx {
                    bits.append_n(true, sel_len);
                }
                if bit_width == 0 {
                    out.push_n(dict[0], sel_len);
                    return Ok(());
                }
                let base_len = out.len();
                out.reserve(sel_len);
                let dst = &mut out.spare_capacity_mut()[..sel_len];
                if local_runs.len() > 8 && sel_len.saturating_mul(4) >= *page_rows {
                    let last_needed = local_runs.last().map_or(0, |r| r.end);
                    let written = Self::gather_present_runs_dense_from_stream(
                        &mut input,
                        usize::from(bit_width),
                        last_needed,
                        local_runs,
                        dict,
                        dst,
                    )?;
                    vortex_ensure!(
                        written == sel_len,
                        "Truncated Hybrid RLE dictionary stream: gathered {written} of {sel_len} values"
                    );
                } else {
                    let written = Self::gather_present_runs_from_stream(
                        &mut input,
                        usize::from(bit_width),
                        local_runs,
                        dict,
                        dst,
                    )?;
                    vortex_ensure!(
                        written == sel_len,
                        "Truncated Hybrid RLE dictionary stream: gathered {written} of {sel_len} values"
                    );
                }
                // SAFETY: all `sel_len` slots in `dst` were initialized above.
                unsafe { out.set_len(base_len + sel_len) };
                Ok(())
            }
            PageValidity::Nullable {
                valid,
                present_count,
            } => {
                // Map logical `local_runs` to contiguous present-stream runs + optional validity flags.
                let mut present_runs: Vec<Range<usize>> = Vec::with_capacity(local_runs.len());
                let mut local_flags: Vec<bool> = Vec::with_capacity(sel_len);
                let mut valid_cursor = 0usize;
                let mut p_idx = 0usize;
                let mut any_null = false;

                for r in local_runs {
                    for &is_v in &valid[valid_cursor..r.start] {
                        p_idx += usize::from(is_v);
                    }
                    let mut run_p_start: Option<usize> = None;
                    for &is_v in &valid[r.clone()] {
                        local_flags.push(is_v);
                        if is_v {
                            if run_p_start.is_none() {
                                run_p_start = Some(p_idx);
                            }
                            p_idx += 1;
                        } else {
                            any_null = true;
                            if let Some(ps) = run_p_start.take() {
                                present_runs.push(ps..p_idx);
                            }
                        }
                    }
                    if let Some(ps) = run_p_start {
                        present_runs.push(ps..p_idx);
                    }
                    valid_cursor = r.end;
                }

                let sel_present: usize = present_runs.iter().map(Range::len).sum();
                if !any_null {
                    vortex_ensure!(
                        !dict.is_empty(),
                        "Parquet dictionary is empty while decoding {sel_len} non-null values"
                    );
                    if let Some((Some(bits), _)) = &mut null_bits_ctx {
                        bits.append_n(true, sel_len);
                    }
                    if bit_width == 0 {
                        out.push_n(dict[0], sel_len);
                        return Ok(());
                    }
                    let base_len = out.len();
                    out.reserve(sel_len);
                    let dst = &mut out.spare_capacity_mut()[..sel_len];
                    if present_runs.len() > 8 && sel_len.saturating_mul(4) >= *present_count {
                        let last_needed = present_runs.last().map_or(0, |r| r.end);
                        let written = Self::gather_present_runs_dense_from_stream(
                            &mut input,
                            usize::from(bit_width),
                            last_needed,
                            &present_runs,
                            dict,
                            dst,
                        )?;
                        vortex_ensure!(
                            written == sel_len,
                            "Truncated Hybrid RLE dictionary stream: gathered {written} of {sel_len} values"
                        );
                    } else {
                        let written = Self::gather_present_runs_from_stream(
                            &mut input,
                            usize::from(bit_width),
                            &present_runs,
                            dict,
                            dst,
                        )?;
                        vortex_ensure!(
                            written == sel_len,
                            "Truncated Hybrid RLE dictionary stream: gathered {written} of {sel_len} values"
                        );
                    }
                    // SAFETY: all `sel_len` slots were initialized.
                    unsafe { out.set_len(base_len + sel_len) };
                    return Ok(());
                }

                if let Some((null_bits_opt, prior_len)) = null_bits_ctx {
                    let bits = null_bits_opt.get_or_insert_with(|| {
                        let mut b = BitBufferMut::with_capacity(prior_len + sel_len);
                        b.append_n(true, prior_len);
                        b
                    });
                    for &is_v in &local_flags {
                        bits.append(is_v);
                    }
                }

                if sel_present == 0 {
                    out.push_n(T::default(), sel_len);
                    return Ok(());
                }
                vortex_ensure!(
                    !dict.is_empty(),
                    "Parquet dictionary is empty while decoding {sel_present} non-null values"
                );
                let mut gathered_present = Vec::<MaybeUninit<T>>::with_capacity(sel_present);
                // SAFETY: `MaybeUninit<T>` requires no initialization before writing `sel_present` slots.
                unsafe { gathered_present.set_len(sel_present) };
                if bit_width == 0 {
                    gathered_present.fill(MaybeUninit::new(dict[0]));
                } else if present_runs.len() > 8 && sel_present.saturating_mul(4) >= *present_count
                {
                    let last_needed = present_runs.last().map_or(0, |r| r.end);
                    let written = Self::gather_present_runs_dense_from_stream(
                        &mut input,
                        usize::from(bit_width),
                        last_needed,
                        &present_runs,
                        dict,
                        &mut gathered_present,
                    )?;
                    vortex_ensure!(
                        written == sel_present,
                        "Truncated Hybrid RLE dictionary stream: gathered {written} of {sel_present} present values"
                    );
                } else {
                    let written = Self::gather_present_runs_from_stream(
                        &mut input,
                        usize::from(bit_width),
                        &present_runs,
                        dict,
                        &mut gathered_present,
                    )?;
                    vortex_ensure!(
                        written == sel_present,
                        "Truncated Hybrid RLE dictionary stream: gathered {written} of {sel_present} present values"
                    );
                }

                let base_len = out.len();
                out.reserve(sel_len);
                let dst = &mut out.spare_capacity_mut()[..sel_len];
                let mut gp_i = 0usize;
                for (slot, &is_v) in dst.iter_mut().zip(local_flags.iter()) {
                    if is_v {
                        // SAFETY: `gathered_present[gp_i]` was initialized above.
                        let val = unsafe { gathered_present[gp_i].assume_init() };
                        gp_i += 1;
                        slot.write(val);
                    } else {
                        slot.write(T::default());
                    }
                }
                // SAFETY: all `sel_len` slots in `dst` were initialized.
                unsafe { out.set_len(base_len + sel_len) };
                Ok(())
            }
        }
    }

    /// Dense-selection fast path (`sel_len * 4 >= page_rows` with fragmented `present_runs`):
    /// unpacks `0..last_needed` straight through in L1 cache without per-32-code-block `present_runs`
    /// stepping/clipping, then gathers `dict[codes[idx]]` linearly across `present_runs`!
    fn gather_present_runs_dense_from_stream<T: Copy>(
        input: &mut &[u8],
        width: usize,
        last_needed: usize,
        present_runs: &[Range<usize>],
        dict: &[T],
        output: &mut [MaybeUninit<T>],
    ) -> VortexResult<usize> {
        if last_needed == 0 || output.is_empty() {
            return Ok(0);
        }
        let dict_len = dict.len();
        let mut codes_uninit = Vec::<MaybeUninit<u32>>::with_capacity(last_needed);
        // SAFETY: `MaybeUninit<u32>` requires no initialization before `decode_u32_into`.
        unsafe { codes_uninit.set_len(last_needed) };
        let or_mask = Self::decode_u32_into(input, width, &mut codes_uninit)?;
        // SAFETY: `decode_u32_into` returns `Ok` only after initializing all `last_needed` slots.
        let codes: &[u32] =
            unsafe { std::slice::from_raw_parts(codes_uninit.as_ptr().cast::<u32>(), last_needed) };

        let mut out_pos = 0usize;
        if (usize::try_from(or_mask).unwrap_or(usize::MAX)) < dict_len {
            for r in present_runs {
                for &c in &codes[r.clone()] {
                    // SAFETY: `c <= or_mask < dict_len`.
                    let v = unsafe { *dict.get_unchecked(usize::try_from(c).unwrap_or(0)) };
                    output[out_pos].write(v);
                    out_pos += 1;
                }
            }
        } else {
            for r in present_runs {
                for &c in &codes[r.clone()] {
                    let idx = usize::try_from(c).unwrap_or(usize::MAX);
                    let &v = dict.get(idx).ok_or_else(|| {
                        vortex_err!("Parquet dictionary index {c} out of bounds (len={dict_len})")
                    })?;
                    output[out_pos].write(v);
                    out_pos += 1;
                }
            }
        }
        Ok(out_pos)
    }

    fn gather_present_runs_from_stream<T: Copy>(
        input: &mut &[u8],
        width: usize,
        present_runs: &[Range<usize>],
        dict: &[T],
        output: &mut [MaybeUninit<T>],
    ) -> VortexResult<usize> {
        let last_needed = present_runs.last().map_or(0, |r| r.end);
        if last_needed == 0 || output.is_empty() {
            return Ok(0);
        }
        let dict_len = dict.len();
        let mut stream_pos = 0usize;
        let mut run_idx = 0usize;
        let mut out_pos = 0usize;
        let mut codes_buf = [MaybeUninit::<u32>::uninit(); 32];

        while stream_pos < last_needed && run_idx < present_runs.len() {
            let header = Self::read_uleb_u32(input)
                .ok_or_else(|| vortex_err!("Truncated Hybrid RLE run header"))?;
            let run = usize::try_from(header >> 1)
                .map_err(|_| vortex_err!("Hybrid RLE run count overflow"))?;
            vortex_ensure!(run > 0, "Zero-length Hybrid RLE run");

            if (header & 1) == 0 {
                let val_bytes = width.div_ceil(8);
                let raw = input
                    .get(..val_bytes)
                    .ok_or_else(|| vortex_err!("Truncated Hybrid RLE repeated value"))?;
                let code = match val_bytes {
                    0 => 0,
                    1 => u32::from(raw[0]),
                    2 => u32::from(u16::from_le_bytes([raw[0], raw[1]])),
                    3 => u32::from(raw[0]) | (u32::from(raw[1]) << 8) | (u32::from(raw[2]) << 16),
                    4 => u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]),
                    _ => vortex_bail!("Invalid Hybrid RLE byte width {val_bytes}"),
                };
                *input = &input[val_bytes..];

                let seg_start = stream_pos;
                let seg_end = seg_start + run;
                stream_pos = seg_end;

                while run_idx < present_runs.len() && present_runs[run_idx].end <= seg_start {
                    run_idx += 1;
                }
                let mut probe = run_idx;
                let mut mapped_opt: Option<T> = None;
                while probe < present_runs.len() && present_runs[probe].start < seg_end {
                    let ov_lo = present_runs[probe].start.max(seg_start);
                    let ov_hi = present_runs[probe].end.min(seg_end);
                    if ov_lo < ov_hi {
                        let mapped = match mapped_opt {
                            Some(v) => v,
                            None => {
                                let idx = usize::try_from(code).unwrap_or(usize::MAX);
                                let &v = dict.get(idx).ok_or_else(|| {
                                    vortex_err!(
                                        "Parquet dictionary index {code} out of bounds (len={dict_len})"
                                    )
                                })?;
                                mapped_opt = Some(v);
                                v
                            }
                        };
                        let n = ov_hi - ov_lo;
                        output[out_pos..(out_pos + n)].fill(MaybeUninit::new(mapped));
                        out_pos += n;
                    }
                    if present_runs[probe].end <= seg_end {
                        probe += 1;
                    } else {
                        break;
                    }
                }
                run_idx = probe;
            } else {
                let run_values = run
                    .checked_mul(8)
                    .ok_or_else(|| vortex_err!("Hybrid RLE bitpack value count overflow"))?;
                let seg_start = stream_pos;
                let seg_end = seg_start + run_values;
                let take = seg_end.min(last_needed).saturating_sub(seg_start);
                let nominal_bytes = run
                    .checked_mul(width)
                    .ok_or_else(|| vortex_err!("Hybrid RLE bitpack byte length overflow"))?;
                let required_bytes = (take * width).div_ceil(8);
                vortex_ensure!(
                    input.len() >= required_bytes,
                    "Truncated Hybrid RLE bitpack payload: need {required_bytes} bytes, have {}",
                    input.len()
                );
                let consume = nominal_bytes.min(input.len());
                let packed = &input[..consume];
                *input = &input[consume..];
                stream_pos = seg_end;

                while run_idx < present_runs.len() && present_runs[run_idx].end <= seg_start {
                    run_idx += 1;
                }
                if run_idx >= present_runs.len() || present_runs[run_idx].start >= seg_end {
                    continue;
                }

                // Step 32-code blocks (`block_bytes = width * 4`), unpacking ONLY blocks overlapping `present_runs`!
                let block_bytes = width * 4;
                let num_blocks = take.div_ceil(32);
                for b_idx in 0..num_blocks {
                    let b_val_start = seg_start + b_idx * 32;
                    let b_val_end = (b_val_start + 32).min(seg_start + take);
                    while run_idx < present_runs.len() && present_runs[run_idx].end <= b_val_start {
                        run_idx += 1;
                    }
                    if run_idx >= present_runs.len() {
                        break;
                    }
                    if present_runs[run_idx].start >= b_val_end {
                        continue;
                    }

                    let byte_off = b_idx * block_bytes;
                    let rem_packed = packed.get(byte_off..).unwrap_or(&[]);
                    let max_code =
                        if rem_packed.len() >= block_bytes && (b_val_end - b_val_start) == 32 {
                            Self::unpack_block(&rem_packed[..block_bytes], &mut codes_buf, width)
                        } else {
                            let need_b = ((b_val_end - b_val_start) * width).div_ceil(8);
                            let copy_len = need_b.min(rem_packed.len());
                            let mut padded = [0u8; 128];
                            padded[..copy_len].copy_from_slice(&rem_packed[..copy_len]);
                            Self::unpack_block(&padded, &mut codes_buf, width)
                        };
                    // SAFETY: `unpack_block` initializes all 32 entries of `codes_buf`.
                    let codes: &[u32; 32] = unsafe { &*codes_buf.as_ptr().cast::<[u32; 32]>() };
                    let all_in_bounds =
                        (usize::try_from(max_code).unwrap_or(usize::MAX)) < dict_len;

                    let mut probe = run_idx;
                    while probe < present_runs.len() && present_runs[probe].start < b_val_end {
                        let ov_lo = present_runs[probe].start.max(b_val_start) - b_val_start;
                        let ov_hi = present_runs[probe].end.min(b_val_end) - b_val_start;
                        if ov_lo < ov_hi {
                            if all_in_bounds {
                                for &c in &codes[ov_lo..ov_hi] {
                                    // SAFETY: `c <= max_code < dict_len`.
                                    let v = unsafe {
                                        *dict.get_unchecked(usize::try_from(c).unwrap_or(0))
                                    };
                                    output[out_pos].write(v);
                                    out_pos += 1;
                                }
                            } else {
                                for &c in &codes[ov_lo..ov_hi] {
                                    let idx = usize::try_from(c).unwrap_or(usize::MAX);
                                    let &v = dict.get(idx).ok_or_else(|| {
                                        vortex_err!(
                                            "Parquet dictionary index {c} out of bounds (len={dict_len})"
                                        )
                                    })?;
                                    output[out_pos].write(v);
                                    out_pos += 1;
                                }
                            }
                        }
                        if present_runs[probe].end <= b_val_end {
                            probe += 1;
                        } else {
                            break;
                        }
                    }
                    run_idx = probe;
                }
            }
        }
        Ok(out_pos)
    }

    /// Decodes `count` 1-bit Hybrid RLE definition levels into `(valid, present_count)`.
    pub fn decode_bool_levels(mut input: &[u8], count: usize) -> VortexResult<(Vec<bool>, usize)> {
        let mut valid = Vec::with_capacity(count);
        let mut present = 0usize;

        while valid.len() < count {
            let header = Self::read_uleb_u32(&mut input)
                .ok_or_else(|| vortex_err!("Truncated 1-bit Hybrid RLE header"))?;
            let run =
                usize::try_from(header >> 1).map_err(|_| vortex_err!("Hybrid RLE run overflow"))?;
            vortex_ensure!(run > 0, "Zero-length 1-bit Hybrid RLE run");

            let rem = count - valid.len();
            if (header & 1) == 0 {
                // RLE run: 1 byte (`0` or `1`).
                let (&val_byte, rest) = input
                    .split_first()
                    .ok_or_else(|| vortex_err!("Truncated 1-bit RLE value byte"))?;
                vortex_ensure!(val_byte <= 1, "Invalid 1-bit RLE level value {val_byte}");
                input = rest;
                let is_one = val_byte == 1;
                let n = run.min(rem);
                valid.resize(valid.len() + n, is_one);
                if is_one {
                    present += n;
                }
            } else {
                // Bit-packed run: `run` groups of 8 bits (`run` bytes; last group may be truncated if `rem < run * 8`).
                let vals_in_run = run
                    .checked_mul(8)
                    .ok_or_else(|| vortex_err!("1-bit bitpack count overflow"))?;
                let take = vals_in_run.min(rem);
                let min_bytes = take.div_ceil(8);
                vortex_ensure!(
                    input.len() >= min_bytes,
                    "Truncated 1-bit bitpack run: need {min_bytes} bytes, have {}",
                    input.len()
                );
                let consume = run.min(input.len());
                let packed = &input[..consume];
                input = &input[consume..];

                let full_bytes = take / 8;
                for &b in &packed[..full_bytes] {
                    present += b.count_ones() as usize;
                    for bit in 0..8 {
                        valid.push(((b >> bit) & 1) != 0);
                    }
                }
                let tail_bits = take % 8;
                if tail_bits > 0 {
                    let b = packed[full_bytes];
                    for bit in 0..tail_bits {
                        let is_one = ((b >> bit) & 1) != 0;
                        present += usize::from(is_one);
                        valid.push(is_one);
                    }
                }
            }
        }
        Ok((valid, present))
    }

    /// Decodes `count` booleans from a Parquet `Encoding::RLE` boolean data stream (4B length prefix
    /// + 1-bit Hybrid RLE stream) directly into a Vortex [`BitBuffer`].
    pub fn decode_rle_bool_data(input: &[u8], count: usize) -> VortexResult<BitBuffer> {
        if count == 0 {
            return Ok(BitBuffer::empty());
        }
        let Some(len_bytes) = input.first_chunk::<4>() else {
            vortex_bail!("Truncated Parquet RLE boolean length prefix");
        };
        let byte_len = usize::try_from(u32::from_le_bytes(*len_bytes))
            .map_err(|e| vortex_err!("RLE boolean byte_len overflow: {e}"))?;
        let end = 4usize
            .checked_add(byte_len)
            .ok_or_else(|| vortex_err!("RLE boolean end overflow"))?;
        vortex_ensure!(
            end <= input.len(),
            "RLE boolean stream ({end}) exceeds page buffer ({})",
            input.len()
        );
        let (bools, _) = Self::decode_bool_levels(&input[4..end], count)?;
        let mut bits = BitBufferMut::with_capacity(count);
        for b in bools {
            bits.append(b);
        }
        Ok(bits.freeze())
    }

    fn decode_u32_into(
        mut input: &[u8],
        width: usize,
        mut output: &mut [MaybeUninit<u32>],
    ) -> VortexResult<u32> {
        let mut or_mask = 0u32;
        while !output.is_empty() {
            let header = Self::read_uleb_u32(&mut input)
                .ok_or_else(|| vortex_err!("Truncated Hybrid RLE run header"))?;
            let run = usize::try_from(header >> 1)
                .map_err(|_| vortex_err!("Hybrid RLE run count overflow"))?;
            vortex_ensure!(run > 0, "Zero-length Hybrid RLE run");

            if (header & 1) == 0 {
                let val_bytes = width.div_ceil(8);
                let raw = input
                    .get(..val_bytes)
                    .ok_or_else(|| vortex_err!("Truncated Hybrid RLE repeated value"))?;
                let value = match val_bytes {
                    0 => 0,
                    1 => u32::from(raw[0]),
                    2 => u32::from(u16::from_le_bytes([raw[0], raw[1]])),
                    3 => u32::from(raw[0]) | (u32::from(raw[1]) << 8) | (u32::from(raw[2]) << 16),
                    4 => u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]),
                    _ => vortex_bail!("Invalid Hybrid RLE byte width {val_bytes}"),
                };
                input = &input[val_bytes..];
                let n = run.min(output.len());
                if n > 0 {
                    or_mask |= value;
                }
                let (head, rest) = output.split_at_mut(n);
                head.fill(MaybeUninit::new(value));
                output = rest;
            } else {
                let run_values = run
                    .checked_mul(8)
                    .ok_or_else(|| vortex_err!("Hybrid RLE bitpack value count overflow"))?;
                let take = run_values.min(output.len());
                let nominal_bytes = run
                    .checked_mul(width)
                    .ok_or_else(|| vortex_err!("Hybrid RLE bitpack byte length overflow"))?;
                let required_bytes = (take * width).div_ceil(8);
                vortex_ensure!(
                    input.len() >= required_bytes,
                    "Truncated Hybrid RLE bitpack payload: need {required_bytes} bytes, have {}",
                    input.len()
                );
                let consume = nominal_bytes.min(input.len());
                let mut packed = &input[..consume];
                input = &input[consume..];

                let (head, rest) = output.split_at_mut(take);
                let (blocks, tail) = head.as_chunks_mut::<32>();
                let block_bytes = width * 4;
                for block in blocks {
                    if packed.len() >= block_bytes {
                        or_mask |= Self::unpack_block(packed, block, width);
                        packed = &packed[block_bytes..];
                    } else {
                        // Writer omitted unused trailing padding on final 32-code block.
                        let mut padded = [0u8; 128];
                        padded[..packed.len()].copy_from_slice(packed);
                        or_mask |= Self::unpack_block(&padded, block, width);
                        packed = &[];
                    }
                }
                if !tail.is_empty() {
                    let tail_bytes = (tail.len() * width).div_ceil(8);
                    let copy_len = tail_bytes.min(packed.len());
                    let mut padded = [0u8; 128];
                    padded[..copy_len].copy_from_slice(&packed[..copy_len]);
                    let mut decoded = [MaybeUninit::uninit(); 32];
                    let _ = Self::unpack_block(&padded, &mut decoded, width);
                    // SAFETY: `unpack_block` initialized all 32 entries of `decoded`.
                    let codes: &[u32; 32] = unsafe { &*decoded.as_ptr().cast::<[u32; 32]>() };
                    for &c in &codes[..tail.len()] {
                        or_mask |= c;
                    }
                    tail.copy_from_slice(&decoded[..tail.len()]);
                }
                output = rest;
            }
        }
        Ok(or_mask)
    }

    #[inline]
    fn read_uleb_u32(input: &mut &[u8]) -> Option<u32> {
        let (&first, rest) = input.split_first()?;
        *input = rest;
        if first < 128 {
            return Some(u32::from(first));
        }
        let mut value = u32::from(first & 0x7f);
        for shift in [7u32, 14, 21, 28] {
            let (&byte, rest2) = input.split_first()?;
            *input = rest2;
            if shift == 28 && byte > 15 {
                return None;
            }
            value |= u32::from(byte & 0x7f) << shift;
            if byte < 128 {
                return Some(value);
            }
        }
        None
    }

    fn unpack_block(input: &[u8], output: &mut [MaybeUninit<u32>; 32], width: usize) -> u32 {
        macro_rules! dispatch {
            ($($w:literal),*) => {
                match width {
                    $($w => Self::unpack_const::<$w>(input, output),)*
                    _ => {
                        output.fill(MaybeUninit::new(0));
                        0
                    }
                }
            };
        }
        dispatch!(
            0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,
            24, 25, 26, 27, 28, 29, 30, 31, 32
        )
    }

    fn unpack_const<const WIDTH: usize>(input: &[u8], output: &mut [MaybeUninit<u32>; 32]) -> u32 {
        if WIDTH == 0 {
            output.fill(MaybeUninit::new(0));
            return 0;
        }
        #[cfg(all(
            target_arch = "aarch64",
            target_endian = "little",
            target_feature = "neon"
        ))]
        {
            if WIDTH == 8 && input.len() >= 32 {
                // SAFETY: compiled only for little-endian aarch64 NEON and `input.len() >= 32` is checked.
                return unsafe { neon::unpack_8(input, output) };
            }
            if WIDTH == 12 && input.len() >= 48 {
                // SAFETY: compiled only for little-endian aarch64 NEON and `input.len() >= 48` is checked.
                return unsafe { neon::unpack_12(input, output) };
            }
            if WIDTH == 14 && input.len() >= 56 {
                // SAFETY: compiled only for little-endian aarch64 NEON and `input.len() >= 56` is checked.
                return unsafe { neon::unpack_14(input, output) };
            }
            if WIDTH == 16 && input.len() >= 64 {
                // SAFETY: compiled only for little-endian aarch64 NEON and `input.len() >= 64` is checked.
                return unsafe { neon::unpack_16(input, output) };
            }
            if (7..=24).contains(&WIDTH) && input.len() >= WIDTH * 4 {
                // SAFETY: compiled only for little-endian aarch64 NEON and `input.len() >= WIDTH * 4` is checked.
                return unsafe { neon::unpack_7_to_24::<WIDTH>(input, output) };
            }
        }

        // Fast single-load register shift unpackers for the hottest TPC-H dictionary bit-widths!
        if WIDTH == 1 && input.len() >= 4 {
            let w = u32::from_le_bytes([input[0], input[1], input[2], input[3]]);
            let mut acc = 0u32;
            for (i, slot) in output.iter_mut().enumerate() {
                let v = (w >> i) & 1;
                acc |= v;
                slot.write(v);
            }
            return acc;
        }
        if WIDTH == 2 && input.len() >= 8 {
            let w = u64::from_le_bytes([
                input[0], input[1], input[2], input[3], input[4], input[5], input[6], input[7],
            ]);
            let mut acc = 0u32;
            for (i, slot) in output.iter_mut().enumerate() {
                let v = u32::try_from((w >> (i * 2)) & 0x3).unwrap_or(0);
                acc |= v;
                slot.write(v);
            }
            return acc;
        }
        if WIDTH == 3 && input.len() >= 12 {
            let lo = u64::from_le_bytes([
                input[0], input[1], input[2], input[3], input[4], input[5], input[6], input[7],
            ]);
            let hi = u32::from_le_bytes([input[8], input[9], input[10], input[11]]);
            let w = u128::from(lo) | (u128::from(hi) << 64);
            let mut acc = 0u32;
            for (i, slot) in output.iter_mut().enumerate() {
                let v = u32::try_from((w >> (i * 3)) & 0x7).unwrap_or(0);
                acc |= v;
                slot.write(v);
            }
            return acc;
        }
        if WIDTH == 4 && input.len() >= 16 {
            let w0 = u64::from_le_bytes([
                input[0], input[1], input[2], input[3], input[4], input[5], input[6], input[7],
            ]);
            let w1 = u64::from_le_bytes([
                input[8], input[9], input[10], input[11], input[12], input[13], input[14],
                input[15],
            ]);
            let mut acc = 0u32;
            for (i, slot) in output[..16].iter_mut().enumerate() {
                let v = u32::try_from((w0 >> (i * 4)) & 0xf).unwrap_or(0);
                acc |= v;
                slot.write(v);
            }
            for (i, slot) in output[16..].iter_mut().enumerate() {
                let v = u32::try_from((w1 >> (i * 4)) & 0xf).unwrap_or(0);
                acc |= v;
                slot.write(v);
            }
            return acc;
        }
        if WIDTH == 5 && input.len() >= 20 {
            let mut acc = 0u32;
            for g in 0..4 {
                let base = g * 5;
                let w = u64::from(u32::from_le_bytes([
                    input[base],
                    input[base + 1],
                    input[base + 2],
                    input[base + 3],
                ])) | (u64::from(input[base + 4]) << 32);
                let out_base = g * 8;
                for j in 0..8 {
                    let v = u32::try_from((w >> (j * 5)) & 0x1f).unwrap_or(0);
                    acc |= v;
                    output[out_base + j].write(v);
                }
            }
            return acc;
        }
        if WIDTH == 6 && input.len() >= 24 {
            let mut acc = 0u32;
            for g in 0..4 {
                let base = g * 6;
                let w = u64::from(u32::from_le_bytes([
                    input[base],
                    input[base + 1],
                    input[base + 2],
                    input[base + 3],
                ])) | (u64::from(u16::from_le_bytes([input[base + 4], input[base + 5]]))
                    << 32);
                let out_base = g * 8;
                for j in 0..8 {
                    let v = u32::try_from((w >> (j * 6)) & 0x3f).unwrap_or(0);
                    acc |= v;
                    output[out_base + j].write(v);
                }
            }
            return acc;
        }
        if WIDTH == 7 && input.len() >= 28 {
            let mut acc = 0u32;
            for g in 0..4 {
                let base = g * 7;
                let lo = u64::from(u32::from_le_bytes([
                    input[base],
                    input[base + 1],
                    input[base + 2],
                    input[base + 3],
                ]));
                let hi = (u64::from(input[base + 4]) << 32)
                    | (u64::from(input[base + 5]) << 40)
                    | (u64::from(input[base + 6]) << 48);
                let w = lo | hi;
                let out_base = g * 8;
                for j in 0..8 {
                    let v = u32::try_from((w >> (j * 7)) & 0x7f).unwrap_or(0);
                    acc |= v;
                    output[out_base + j].write(v);
                }
            }
            return acc;
        }
        if WIDTH == 8 && input.len() >= 32 {
            let mut acc = 0u32;
            for (i, slot) in output.iter_mut().enumerate() {
                let v = u32::from(input[i]);
                acc |= v;
                slot.write(v);
            }
            return acc;
        }
        if WIDTH == 15 && input.len() >= 60 {
            let mut acc = 0u32;
            for g in 0..4 {
                let base = g * 15;
                let lo = u64::from_le_bytes([
                    input[base],
                    input[base + 1],
                    input[base + 2],
                    input[base + 3],
                    input[base + 4],
                    input[base + 5],
                    input[base + 6],
                    input[base + 7],
                ]);
                let hi = u64::from(u32::from_le_bytes([
                    input[base + 8],
                    input[base + 9],
                    input[base + 10],
                    input[base + 11],
                ])) | (u64::from(input[base + 12]) << 32)
                    | (u64::from(input[base + 13]) << 40)
                    | (u64::from(input[base + 14]) << 48);
                let w = u128::from(lo) | (u128::from(hi) << 64);
                let out_base = g * 8;
                for j in 0..8 {
                    let v = u32::try_from((w >> (j * 15)) & 0x7fff).unwrap_or(0);
                    acc |= v;
                    output[out_base + j].write(v);
                }
            }
            return acc;
        }
        if WIDTH == 16 && input.len() >= 64 {
            let mut acc = 0u32;
            for (i, slot) in output.iter_mut().enumerate() {
                let v = u32::from(u16::from_le_bytes([input[i * 2], input[i * 2 + 1]]));
                acc |= v;
                slot.write(v);
            }
            return acc;
        }
        if WIDTH == 17 && input.len() >= 68 {
            let mut acc = 0u32;
            for g in 0..8 {
                let bit_base = g * 68;
                let byte_off = bit_base / 8;
                let bit_shift = bit_base % 8;
                let lo = u64::from_le_bytes([
                    input[byte_off],
                    input[byte_off + 1],
                    input[byte_off + 2],
                    input[byte_off + 3],
                    input[byte_off + 4],
                    input[byte_off + 5],
                    input[byte_off + 6],
                    input[byte_off + 7],
                ]);
                let hi = if g < 7 {
                    u16::from_le_bytes([input[byte_off + 8], input[byte_off + 9]])
                } else {
                    u16::from(input[byte_off + 8])
                };
                let w = (u128::from(lo) | (u128::from(hi) << 64)) >> bit_shift;
                let out_base = g * 4;
                for j in 0..4 {
                    let v = u32::try_from((w >> (j * 17)) & 0x1_ffff).unwrap_or(0);
                    acc |= v;
                    output[out_base + j].write(v);
                }
            }
            return acc;
        }
        if WIDTH == 24 && input.len() >= 96 {
            let mut acc = 0u32;
            for (i, slot) in output.iter_mut().enumerate() {
                let b = i * 3;
                let v = u32::from(input[b])
                    | (u32::from(input[b + 1]) << 8)
                    | (u32::from(input[b + 2]) << 16);
                acc |= v;
                slot.write(v);
            }
            return acc;
        }

        let mut acc = 0u32;
        macro_rules! slots {
            ($($idx:literal),*) => { $(
                let v = Self::unpack_one::<WIDTH, $idx>(input);
                acc |= v;
                output[$idx].write(v);
            )* };
        }
        slots!(
            0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,
            24, 25, 26, 27, 28, 29, 30, 31
        );
        acc
    }

    #[inline(always)]
    fn unpack_one<const WIDTH: usize, const INDEX: usize>(input: &[u8]) -> u32 {
        let word = |w_idx: usize| -> u32 {
            let base = w_idx * 4;
            u32::from_le_bytes([
                input[base],
                input[base + 1],
                input[base + 2],
                input[base + 3],
            ])
        };
        let start = INDEX * WIDTH;
        let shift = start % 32;
        let mut value = word(start / 32) >> shift;
        if shift + WIDTH > 32 {
            value |= word(start / 32 + 1) << (32 - shift);
        }
        if WIDTH == 32 {
            value
        } else {
            value & (u32::MAX >> (32 - WIDTH))
        }
    }
}

#[cfg(all(
    target_arch = "aarch64",
    target_endian = "little",
    target_feature = "neon"
))]
mod neon {
    use std::arch::aarch64::{
        vaddq_u8, vandq_u16, vandq_u32, vdupq_n_u8, vdupq_n_u16, vdupq_n_u32, vget_low_u8,
        vget_low_u16, vld1q_s16, vld1q_s32, vld1q_u8, vld1q_u16, vmaxvq_u8, vmaxvq_u16, vmaxvq_u32,
        vmovl_high_u8, vmovl_high_u16, vmovl_u8, vmovl_u16, vorrq_u8, vorrq_u16, vorrq_u32,
        vqtbl1q_u8, vreinterpretq_u16_u8, vreinterpretq_u32_u8, vshlq_u16, vshlq_u32, vst1q_u32,
    };
    use std::mem::MaybeUninit;

    #[target_feature(enable = "neon")]
    pub(super) unsafe fn unpack_8(input: &[u8], output: &mut [MaybeUninit<u32>; 32]) -> u32 {
        // SAFETY: `input.len() >= 32` and `output` has 32 writable `u32` slots.
        unsafe {
            let b0 = vld1q_u8(input.as_ptr());
            let b1 = vld1q_u8(input.as_ptr().add(16));
            let or_b = vorrq_u8(b0, b1);

            let lo0 = vmovl_u8(vget_low_u8(b0));
            let hi0 = vmovl_high_u8(b0);
            let lo1 = vmovl_u8(vget_low_u8(b1));
            let hi1 = vmovl_high_u8(b1);

            let out_ptr = output.as_mut_ptr().cast::<u32>();
            vst1q_u32(out_ptr, vmovl_u16(vget_low_u16(lo0)));
            vst1q_u32(out_ptr.add(4), vmovl_high_u16(lo0));
            vst1q_u32(out_ptr.add(8), vmovl_u16(vget_low_u16(hi0)));
            vst1q_u32(out_ptr.add(12), vmovl_high_u16(hi0));
            vst1q_u32(out_ptr.add(16), vmovl_u16(vget_low_u16(lo1)));
            vst1q_u32(out_ptr.add(20), vmovl_high_u16(lo1));
            vst1q_u32(out_ptr.add(24), vmovl_u16(vget_low_u16(hi1)));
            vst1q_u32(out_ptr.add(28), vmovl_high_u16(hi1));

            u32::from(vmaxvq_u8(or_b))
        }
    }

    #[target_feature(enable = "neon")]
    pub(super) unsafe fn unpack_16(input: &[u8], output: &mut [MaybeUninit<u32>; 32]) -> u32 {
        // SAFETY: `input.len() >= 64` and `output` has 32 writable `u32` slots.
        unsafe {
            let in_ptr = input.as_ptr().cast::<u16>();
            let w0 = vld1q_u16(in_ptr);
            let w1 = vld1q_u16(in_ptr.add(8));
            let w2 = vld1q_u16(in_ptr.add(16));
            let w3 = vld1q_u16(in_ptr.add(24));
            let or_w = vorrq_u16(vorrq_u16(w0, w1), vorrq_u16(w2, w3));

            let out_ptr = output.as_mut_ptr().cast::<u32>();
            vst1q_u32(out_ptr, vmovl_u16(vget_low_u16(w0)));
            vst1q_u32(out_ptr.add(4), vmovl_high_u16(w0));
            vst1q_u32(out_ptr.add(8), vmovl_u16(vget_low_u16(w1)));
            vst1q_u32(out_ptr.add(12), vmovl_high_u16(w1));
            vst1q_u32(out_ptr.add(16), vmovl_u16(vget_low_u16(w2)));
            vst1q_u32(out_ptr.add(20), vmovl_high_u16(w2));
            vst1q_u32(out_ptr.add(24), vmovl_u16(vget_low_u16(w3)));
            vst1q_u32(out_ptr.add(28), vmovl_high_u16(w3));

            u32::from(vmaxvq_u16(or_w))
        }
    }

    #[target_feature(enable = "neon")]
    pub(super) unsafe fn unpack_12(input: &[u8], output: &mut [MaybeUninit<u32>; 32]) -> u32 {
        let gather = [0u8, 1, 1, 2, 3, 4, 4, 5, 6, 7, 7, 8, 9, 10, 10, 11];
        let shifts = [0i16, -4, 0, -4, 0, -4, 0, -4];
        // SAFETY: fixed 16-byte stack arrays; unaligned NEON loads.
        let (gather_v, shifts_v) =
            unsafe { (vld1q_u8(gather.as_ptr()), vld1q_s16(shifts.as_ptr())) };
        let mask = vdupq_n_u16(0x0fff);
        let mut or_acc = vdupq_n_u16(0);

        macro_rules! block12 {
            ($in_off:literal, $out_off:literal, $g:expr) => {{
                // SAFETY: `input.len() >= 48` guarantees `in_off + 16 <= 48` for 0, 12, 24, 32,
                // and `output` has 32 writable `u32` slots.
                unsafe {
                    let bytes = vld1q_u8(input.as_ptr().add($in_off));
                    let windows = vreinterpretq_u16_u8(vqtbl1q_u8(bytes, $g));
                    let codes = vandq_u16(vshlq_u16(windows, shifts_v), mask);
                    or_acc = vorrq_u16(or_acc, codes);
                    vst1q_u32(
                        output.as_mut_ptr().cast::<u32>().add($out_off),
                        vmovl_u16(vget_low_u16(codes)),
                    );
                    vst1q_u32(
                        output.as_mut_ptr().cast::<u32>().add($out_off + 4),
                        vmovl_high_u16(codes),
                    );
                }
            }};
        }

        block12!(0, 0, gather_v);
        block12!(12, 8, gather_v);
        block12!(24, 16, gather_v);
        block12!(32, 24, vaddq_u8(gather_v, vdupq_n_u8(4)));
        u32::from(vmaxvq_u16(or_acc))
    }

    #[target_feature(enable = "neon")]
    pub(super) unsafe fn unpack_14(input: &[u8], output: &mut [MaybeUninit<u32>; 32]) -> u32 {
        let gather = [0u8, 1, 0, 0, 1, 2, 3, 0, 3, 4, 5, 0, 5, 6, 0, 0];
        let shifts = [0i32, -6, -4, -2];
        // SAFETY: fixed 16-byte stack arrays; unaligned NEON loads.
        let (gather_v, shifts_v) =
            unsafe { (vld1q_u8(gather.as_ptr()), vld1q_s32(shifts.as_ptr())) };
        let mask = vdupq_n_u32(0x3fff);
        let next_v = vaddq_u8(gather_v, vdupq_n_u8(7));
        let mut or_acc = vdupq_n_u32(0);

        macro_rules! block14 {
            ($in_off:literal, $out_off:literal, $first:expr, $second:expr) => {{
                // SAFETY: `input.len() >= 56` guarantees `in_off + 16 <= 56` for 0, 14, 28, 40,
                // and `output` has 32 writable `u32` slots.
                unsafe {
                    let bytes = vld1q_u8(input.as_ptr().add($in_off));
                    let f = vreinterpretq_u32_u8(vqtbl1q_u8(bytes, $first));
                    let s = vreinterpretq_u32_u8(vqtbl1q_u8(bytes, $second));
                    let c0 = vandq_u32(vshlq_u32(f, shifts_v), mask);
                    let c1 = vandq_u32(vshlq_u32(s, shifts_v), mask);
                    or_acc = vorrq_u32(or_acc, vorrq_u32(c0, c1));
                    vst1q_u32(output.as_mut_ptr().cast::<u32>().add($out_off), c0);
                    vst1q_u32(output.as_mut_ptr().cast::<u32>().add($out_off + 4), c1);
                }
            }};
        }

        block14!(0, 0, gather_v, next_v);
        block14!(14, 8, gather_v, next_v);
        block14!(28, 16, gather_v, next_v);
        block14!(
            40,
            24,
            vaddq_u8(gather_v, vdupq_n_u8(2)),
            vaddq_u8(next_v, vdupq_n_u8(2))
        );
        vmaxvq_u32(or_acc)
    }

    const fn make_window_offsets<const WIDTH: usize>() -> [usize; 8] {
        let total = WIDTH * 4;
        let max_off = total.saturating_sub(16);
        let mut offs = [0usize; 8];
        let mut g = 0;
        while g < 8 {
            let start = (g * 4 * WIDTH) / 8;
            offs[g] = if start > max_off { max_off } else { start };
            g += 1;
        }
        offs
    }

    const fn make_window_shuffles<const WIDTH: usize>() -> [[u8; 16]; 8] {
        let offs = make_window_offsets::<WIDTH>();
        let total = WIDTH * 4;
        let mut shufs = [[0xffu8; 16]; 8];
        if WIDTH < 7 || WIDTH > 24 {
            return shufs;
        }
        let mut g = 0;
        while g < 8 {
            let win_off = offs[g];
            let mut lane = 0;
            while lane < 4 {
                let idx = g * 4 + lane;
                let byte_start = (idx * WIDTH) / 8;
                let mut b = 0;
                while b < 4 {
                    let abs_b = byte_start + b;
                    if abs_b < total {
                        // `abs_b - win_off` is guaranteed in `0..16` for all `WIDTH in 7..=24`
                        // because `4 * 24 = 96` bits spans at most 13 bytes (`<= 16`).
                        #[expect(clippy::cast_possible_truncation)]
                        {
                            shufs[g][lane * 4 + b] = (abs_b - win_off) as u8;
                        }
                    }
                    b += 1;
                }
                lane += 1;
            }
            g += 1;
        }
        shufs
    }

    const fn make_window_shifts<const WIDTH: usize>() -> [[i32; 4]; 8] {
        let mut shifts = [[0i32; 4]; 8];
        if WIDTH == 0 {
            return shifts;
        }
        let mut g = 0;
        while g < 8 {
            let mut lane = 0;
            while lane < 4 {
                let idx = g * 4 + lane;
                #[expect(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
                {
                    shifts[g][lane] = -(((idx * WIDTH) % 8) as i32);
                }
                lane += 1;
            }
            g += 1;
        }
        shifts
    }

    const fn make_width_mask<const WIDTH: usize>() -> u32 {
        if WIDTH == 0 {
            0
        } else if WIDTH >= 32 {
            u32::MAX
        } else {
            (1u32 << WIDTH) - 1
        }
    }

    /// General 4-lane NEON `vqtbl1q_u8` + `vshlq_u32` + `vandq_u32` unpacker for `WIDTH in 7..=24`
    /// (covering `bw = 15` `l_orderkey` and `bw = 17` `l_partkey`/`o_custkey`/`l_extendedprice`!).
    ///
    /// Every code of `WIDTH <= 25` bits starting at bit offset `0..=7` within a 4-byte LE window
    /// fits completely within 32 bits (`7 + 24 = 31 <= 32`), and every 4-code group (`<= 96` bits)
    /// fits completely inside a single 16-byte `vld1q_u8` load clamped to `WIDTH * 4 - 16`!
    #[target_feature(enable = "neon")]
    pub(super) unsafe fn unpack_7_to_24<const WIDTH: usize>(
        input: &[u8],
        output: &mut [MaybeUninit<u32>; 32],
    ) -> u32 {
        let offs = const { make_window_offsets::<WIDTH>() };
        let shufs = const { make_window_shuffles::<WIDTH>() };
        let shifts = const { make_window_shifts::<WIDTH>() };
        let mask_scalar: u32 = const { make_width_mask::<WIDTH>() };

        let mask = vdupq_n_u32(mask_scalar);
        let mut or_acc = vdupq_n_u32(0);
        let in_ptr = input.as_ptr();
        let out_ptr = output.as_mut_ptr().cast::<u32>();

        macro_rules! step4 {
            ($g:literal) => {{
                // SAFETY: `offs[$g] <= WIDTH * 4 - 16` and `input.len() >= WIDTH * 4`;
                // `shufs[$g]` and `shifts[$g]` are 16-byte const arrays; `output` has 32 `u32` slots.
                unsafe {
                    let raw = vld1q_u8(in_ptr.add(offs[$g]));
                    let tbl = vld1q_u8(shufs[$g].as_ptr());
                    let sh = vld1q_s32(shifts[$g].as_ptr());
                    let words = vreinterpretq_u32_u8(vqtbl1q_u8(raw, tbl));
                    let codes = vandq_u32(vshlq_u32(words, sh), mask);
                    or_acc = vorrq_u32(or_acc, codes);
                    vst1q_u32(out_ptr.add($g * 4), codes);
                }
            }};
        }

        step4!(0);
        step4!(1);
        step4!(2);
        step4!(3);
        step4!(4);
        step4!(5);
        step4!(6);
        step4!(7);
        vmaxvq_u32(or_acc)
    }
}
