//! Pure-Rust Parquet Hybrid RLE / BitPack block decoder (with aarch64 NEON 12-bit & 14-bit fast paths)
//! and flat definition-level validity splitter (including single-present-run 0-alloc fast path).

use std::mem::MaybeUninit;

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
        vortex_ensure!(
            bit_width <= 32,
            "Invalid Parquet dictionary bit_width {bit_width} (must be <= 32)"
        );
        if count == 0 {
            return Ok(Buffer::empty());
        }
        let mut out = BufferMut::<u32>::with_capacity(count);
        if bit_width == 0 {
            out.push_n(0u32, count);
            return Ok(out.freeze());
        }

        let width = usize::from(bit_width);
        let dst = &mut out.spare_capacity_mut()[..count];
        Self::decode_u32_into(input, width, dst)?;
        // SAFETY: `decode_u32_into` returns `Ok(())` only after initializing every slot in `dst` (`0..count`).
        unsafe { out.set_len(count) };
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
        Self::decode_u32_into(input, usize::from(bit_width), dst)?;
        // SAFETY: `decode_u32_into` initialized all `count` slots in `dst`.
        unsafe { out.set_len(base_len + count) };
        if let Some(dlen) = dict_len {
            let mut max_c = 0u32;
            for &c in &out.as_slice()[base_len..(base_len + count)] {
                max_c |= c;
            }
            if (usize::try_from(max_c).unwrap_or(usize::MAX)) >= dlen {
                for &c in &out.as_slice()[base_len..(base_len + count)] {
                    vortex_ensure!(
                        (usize::try_from(c).unwrap_or(usize::MAX)) < dlen,
                        "Parquet dictionary index {c} out of bounds (dict_len = {dlen})"
                    );
                }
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
                    if packed.len() >= block_bytes {
                        Self::unpack_block(packed, &mut codes_buf, width);
                        packed = &packed[block_bytes..];
                    } else {
                        let mut padded = [0u8; 128];
                        padded[..packed.len()].copy_from_slice(packed);
                        Self::unpack_block(&padded, &mut codes_buf, width);
                        packed = &[];
                    }
                    let mut max_code = 0u32;
                    // SAFETY: `unpack_block` initializes all 32 entries of `codes_buf`.
                    let codes: &[u32; 32] = unsafe { &*codes_buf.as_ptr().cast::<[u32; 32]>() };
                    for &c in codes {
                        max_code |= c;
                    }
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
                    Self::unpack_block(&padded, &mut codes_buf, width);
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
    ) -> VortexResult<()> {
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
                        Self::unpack_block(packed, block, width);
                        packed = &packed[block_bytes..];
                    } else {
                        // Writer omitted unused trailing padding on final 32-code block.
                        let mut padded = [0u8; 128];
                        padded[..packed.len()].copy_from_slice(packed);
                        Self::unpack_block(&padded, block, width);
                        packed = &[];
                    }
                }
                if !tail.is_empty() {
                    let tail_bytes = (tail.len() * width).div_ceil(8);
                    let copy_len = tail_bytes.min(packed.len());
                    let mut padded = [0u8; 128];
                    padded[..copy_len].copy_from_slice(&packed[..copy_len]);
                    let mut decoded = [MaybeUninit::uninit(); 32];
                    Self::unpack_block(&padded, &mut decoded, width);
                    tail.copy_from_slice(&decoded[..tail.len()]);
                }
                output = rest;
            }
        }
        Ok(())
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

    fn unpack_block(input: &[u8], output: &mut [MaybeUninit<u32>; 32], width: usize) {
        macro_rules! dispatch {
            ($($w:literal),*) => {
                match width {
                    $($w => Self::unpack_const::<$w>(input, output),)*
                    _ => output.fill(MaybeUninit::new(0)),
                }
            };
        }
        dispatch!(
            0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,
            24, 25, 26, 27, 28, 29, 30, 31, 32
        );
    }

    fn unpack_const<const WIDTH: usize>(input: &[u8], output: &mut [MaybeUninit<u32>; 32]) {
        #[cfg(all(
            target_arch = "aarch64",
            target_endian = "little",
            target_feature = "neon"
        ))]
        if WIDTH == 12 && input.len() >= 48 {
            // SAFETY: compiled only for little-endian aarch64 NEON and `input.len() >= 48` is checked.
            unsafe { neon::unpack_12(input, output) };
            return;
        }
        #[cfg(all(
            target_arch = "aarch64",
            target_endian = "little",
            target_feature = "neon"
        ))]
        if WIDTH == 14 && input.len() >= 56 {
            // SAFETY: compiled only for little-endian aarch64 NEON and `input.len() >= 56` is checked.
            unsafe { neon::unpack_14(input, output) };
            return;
        }
        if WIDTH == 0 {
            output.fill(MaybeUninit::new(0));
            return;
        }
        macro_rules! slots {
            ($($idx:literal),*) => { $(
                output[$idx].write(Self::unpack_one::<WIDTH, $idx>(input));
            )* };
        }
        slots!(
            0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,
            24, 25, 26, 27, 28, 29, 30, 31
        );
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
        vaddq_u8, vandq_u16, vandq_u32, vdupq_n_u8, vdupq_n_u16, vdupq_n_u32, vget_low_u16,
        vld1q_s16, vld1q_s32, vld1q_u8, vmovl_high_u16, vmovl_u16, vqtbl1q_u8,
        vreinterpretq_u16_u8, vreinterpretq_u32_u8, vshlq_u16, vshlq_u32, vst1q_u32,
    };
    use std::mem::MaybeUninit;

    #[target_feature(enable = "neon")]
    pub(super) unsafe fn unpack_12(input: &[u8], output: &mut [MaybeUninit<u32>; 32]) {
        let gather = [0u8, 1, 1, 2, 3, 4, 4, 5, 6, 7, 7, 8, 9, 10, 10, 11];
        let shifts = [0i16, -4, 0, -4, 0, -4, 0, -4];
        // SAFETY: fixed 16-byte stack arrays; unaligned NEON loads.
        let (gather_v, shifts_v) =
            unsafe { (vld1q_u8(gather.as_ptr()), vld1q_s16(shifts.as_ptr())) };
        let mask = vdupq_n_u16(0x0fff);

        macro_rules! block12 {
            ($in_off:literal, $out_off:literal, $g:expr) => {{
                // SAFETY: `input.len() >= 48` guarantees `in_off + 16 <= 48` for 0, 12, 24, 32,
                // and `output` has 32 writable `u32` slots.
                unsafe {
                    let bytes = vld1q_u8(input.as_ptr().add($in_off));
                    let windows = vreinterpretq_u16_u8(vqtbl1q_u8(bytes, $g));
                    let codes = vandq_u16(vshlq_u16(windows, shifts_v), mask);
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
    }

    #[target_feature(enable = "neon")]
    pub(super) unsafe fn unpack_14(input: &[u8], output: &mut [MaybeUninit<u32>; 32]) {
        let gather = [0u8, 1, 0, 0, 1, 2, 3, 0, 3, 4, 5, 0, 5, 6, 0, 0];
        let shifts = [0i32, -6, -4, -2];
        // SAFETY: fixed 16-byte stack arrays; unaligned NEON loads.
        let (gather_v, shifts_v) =
            unsafe { (vld1q_u8(gather.as_ptr()), vld1q_s32(shifts.as_ptr())) };
        let mask = vdupq_n_u32(0x3fff);
        let next_v = vaddq_u8(gather_v, vdupq_n_u8(7));

        macro_rules! block14 {
            ($in_off:literal, $out_off:literal, $first:expr, $second:expr) => {{
                // SAFETY: `input.len() >= 56` guarantees `in_off + 16 <= 56` for 0, 14, 28, 40,
                // and `output` has 32 writable `u32` slots.
                unsafe {
                    let bytes = vld1q_u8(input.as_ptr().add($in_off));
                    let f = vreinterpretq_u32_u8(vqtbl1q_u8(bytes, $first));
                    let s = vreinterpretq_u32_u8(vqtbl1q_u8(bytes, $second));
                    vst1q_u32(
                        output.as_mut_ptr().cast::<u32>().add($out_off),
                        vandq_u32(vshlq_u32(f, shifts_v), mask),
                    );
                    vst1q_u32(
                        output.as_mut_ptr().cast::<u32>().add($out_off + 4),
                        vandq_u32(vshlq_u32(s, shifts_v), mask),
                    );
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
    }
}
