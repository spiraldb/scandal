//! Parquet Hybrid RLE / BitPack decoder with AVX2, NEON and portable parquet-rs unpackers
//! and flat definition-level validity splitter (including single-present-run 0-alloc fast path).

use std::mem::MaybeUninit;

use bytes::Bytes;
use parquet::basic::Encoding;
use parquet::column::page::Page;
use parquet::util::bit_util::BitPacking;
use scandal_next::destination::{IndexSink, IndexStream};
use vortex_array::validity::Validity;
#[cfg(test)]
use vortex_buffer::Buffer;
use vortex_buffer::{BitBuffer, BufferMut, ByteBuffer, ByteBufferMut};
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
        valid: BitBuffer,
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
                    Validity::from(valid.clone())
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
                            HybridRleDecoder::decode_bool_levels_bytes(buf, 4, end, count)?;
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
                        // The deprecated encoding stores the first level in
                        // the high bit. Hybrid literal groups use the low bit.
                        let bytes = buf[..level_bytes]
                            .iter()
                            .map(|b| b.reverse_bits())
                            .collect::<Vec<_>>();
                        let valid = BitBuffer::new(ByteBuffer::from(bytes), count);
                        let present_count = valid.count_range(0, count);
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
                num_rows,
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
                    vortex_ensure!(
                        num_rows == num_values && *num_nulls == 0 && *def_levels_byte_len == 0,
                        "Invalid required DataPageV2 counts"
                    );
                    return Ok((buf.clone(), PageValidity::NonNullable(count)));
                }
                let def_end = usize::try_from(*def_levels_byte_len)
                    .map_err(|e| vortex_err!("DataPageV2 def_levels_byte_len overflow: {e}"))?;
                vortex_ensure!(
                    def_end <= buf.len(),
                    "DataPageV2 def_levels_byte_len ({def_end}) exceeds page ({})",
                    buf.len()
                );
                vortex_ensure!(
                    num_rows == num_values && num_nulls <= num_values,
                    "Invalid optional DataPageV2 counts"
                );
                if let Some(payload) = Self::try_single_present_run(page) {
                    return Ok((payload, PageValidity::AllValid(count)));
                }
                let (valid, present_count) =
                    HybridRleDecoder::decode_bool_levels_bytes(buf, 0, def_end, count)?;
                vortex_ensure!(
                    present_count == usize::try_from(num_values - num_nulls)?,
                    "DataPageV2 null count disagrees with definition levels"
                );
                if present_count == count {
                    return Ok((buf.slice(def_end..), PageValidity::AllValid(count)));
                }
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
                num_rows,
                num_nulls: 0,
                ..
            } if num_rows == num_values => (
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

/// Hybrid RLE / BitPack decoder for dictionary indices and definition levels.
#[derive(Debug, Default)]
pub struct HybridRleDecoder;

impl IndexStream for HybridRleDecoder {
    fn write(&self, page: &[u8], mut count: usize, sink: &mut dyn IndexSink) -> VortexResult<()> {
        let (&width, mut input) = page
            .split_first()
            .ok_or_else(|| vortex_err!("Missing dictionary bit width"))?;
        vortex_ensure!(width <= 32, "Invalid dictionary bit width {width}");
        if width == 0 {
            return sink.repeat(0, count);
        }
        let width = usize::from(width);
        // Reuse the SIMD unpacker's native block group. No page-sized index array.
        let mut scratch = [MaybeUninit::<u32>::uninit(); 8 * 32];
        while count != 0 {
            let (run, n) = Self::read_run(&mut input, width, count)?;
            match run {
                Run::Repeated(code) => sink.repeat(code, n)?,
                Run::Packed(mut bytes) => {
                    let mut left = n;
                    while left > 0 {
                        let take = left.min(scratch.len());
                        let (part, tail) = bytes.split_at((take * width).div_ceil(8));
                        let block = &mut scratch[..take];
                        Self::unpack_packed(part, width, block, false);
                        // SAFETY: unpack_packed initializes every slot including the tail.
                        sink.indices(unsafe { block.assume_init_ref() })?;
                        bytes = tail;
                        left -= take;
                    }
                }
            }
            count -= n;
        }
        Ok(())
    }
}

enum Run<'a> {
    Repeated(u32),
    Packed(&'a [u8]),
}

/// Forward-only cursor over non-null dictionary indices. A skipped packed run
/// costs only its header. Unpack a touched block once, regardless of how
/// many selected rows use it. Validate only codes consumed by the caller.
pub(super) struct SelectedCodes<'a> {
    input: &'a [u8],
    width: usize,
    count: usize,
    run: Run<'a>,
    block: [u32; 32],
    block_start: usize,
    start: usize,
    end: usize,
}

impl<'a> SelectedCodes<'a> {
    pub(super) fn new(encoded: &'a [u8], count: usize) -> VortexResult<Self> {
        let (&width, input) = encoded
            .split_first()
            .ok_or_else(|| vortex_err!("Missing dictionary bit width"))?;
        vortex_ensure!(width <= 32, "Invalid dictionary bit width {width}");
        Ok(Self {
            input,
            width: usize::from(width),
            count,
            run: Run::Repeated(0),
            block: [0; 32],
            block_start: usize::MAX,
            start: 0,
            end: if width == 0 { count } else { 0 },
        })
    }

    pub(super) fn code(&mut self, index: usize) -> VortexResult<u32> {
        vortex_ensure!(
            index >= self.start && index < self.count,
            "Invalid dictionary index position"
        );
        while index >= self.end {
            self.start = self.end;
            let (run, n) =
                HybridRleDecoder::read_run(&mut self.input, self.width, self.count - self.start)?;
            self.run = run;
            self.end += n;
        }
        match &self.run {
            Run::Repeated(value) => Ok(*value),
            Run::Packed(bytes) => {
                let position = index - self.start;
                let block = position / 32;
                let start = self.start + block * 32;
                if self.block_start != start {
                    let stride = self.width * 4;
                    let data = &bytes[block * stride..];
                    HybridRleDecoder::unpack_block(
                        &data[..stride.min(data.len())],
                        self.width,
                        &mut self.block,
                    );
                    self.block_start = start;
                }
                Ok(self.block[position % 32])
            }
        }
    }
}

impl HybridRleDecoder {
    #[inline(always)]
    fn read_run<'a>(
        input: &mut &'a [u8],
        width: usize,
        remaining: usize,
    ) -> VortexResult<(Run<'a>, usize)> {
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
            let value = match val_bytes {
                0 => 0,
                1 => u32::from(raw[0]),
                2 => u32::from(u16::from_le_bytes([raw[0], raw[1]])),
                3 => u32::from(raw[0]) | (u32::from(raw[1]) << 8) | (u32::from(raw[2]) << 16),
                4 => u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]),
                _ => vortex_bail!("Invalid Hybrid RLE byte width {val_bytes}"),
            };
            *input = &input[val_bytes..];
            let n = run.min(remaining);
            vortex_ensure!(
                u64::from(value) < (1u64 << width),
                "Hybrid RLE value {value} exceeds bit width {width}"
            );
            Ok((Run::Repeated(value), n))
        } else {
            let run_values = run
                .checked_mul(8)
                .ok_or_else(|| vortex_err!("Hybrid RLE bitpack value count overflow"))?;
            vortex_ensure!(
                i32::try_from(run_values).is_ok(),
                "Hybrid RLE packed run exceeds the Parquet length limit"
            );
            let take = run_values.min(remaining);
            let required_bytes = take
                .checked_mul(width)
                .ok_or_else(|| vortex_err!("Hybrid RLE bitpack length overflow"))?
                .div_ceil(8);
            vortex_ensure!(
                input.len() >= required_bytes,
                "Truncated Hybrid RLE bitpack payload: need {required_bytes} bytes, have {}",
                input.len()
            );
            // A clipped run exhausts the requested output, so its padding is irrelevant.
            let (packed, remaining) = input.split_at(required_bytes);
            *input = remaining;
            Ok((Run::Packed(packed), take))
        }
    }

    #[inline]
    fn unpack_block(bytes: &[u8], width: usize, codes: &mut [u32; 32]) {
        let mut padded;
        let block = if bytes.len() == width * 4 {
            bytes
        } else {
            padded = [0u8; 128];
            padded[..bytes.len()].copy_from_slice(bytes);
            &padded[..width * 4]
        };
        u32::unpack_batch(block, codes, width);
    }

    /// Expand required dictionary-encoded fixed-width values directly into `output` without
    /// materializing a full-page `Buffer<u32>` of dictionary indices, using AVX2/NEON SIMD
    /// unpacking and hoisting bounds checks out of the gather loop.
    pub(super) fn expand_fixed<T: Copy>(
        input: &[u8],
        width: u8,
        dict: &[T],
        count: usize,
        output: &mut BufferMut<T>,
    ) -> VortexResult<()> {
        vortex_ensure!(width <= 32, "Invalid Parquet dictionary bit_width {width}");
        if count == 0 {
            return Ok(());
        }
        let base_len = output.len();
        output.reserve(count);
        let dst = &mut output.spare_capacity_mut()[..count];
        Self::expand_fixed_into(input, usize::from(width), dict, dst)?;
        // SAFETY: `expand_fixed_into` initialized all `count` slots in `dst`.
        unsafe { output.set_len(base_len + count) };
        Ok(())
    }

    fn expand_fixed_into<T: Copy>(
        mut input: &[u8],
        width: usize,
        dict: &[T],
        mut output: &mut [MaybeUninit<T>],
    ) -> VortexResult<()> {
        let dict_len = dict.len();
        let needs_bounds_check = (dict_len as u64) < (1u64 << width);
        let block_bytes = width * 4;
        #[cfg(target_arch = "x86_64")]
        let use_avx2 = width > 0 && width <= 24 && is_x86_feature_detected!("avx2");
        let mut code_blocks = [[MaybeUninit::<u32>::uninit(); 32]; 8];

        while !output.is_empty() {
            let (run, n) = Self::read_run(&mut input, width, output.len())?;
            let (head, rest) = output.split_at_mut(n);
            output = rest;
            match run {
                Run::Repeated(code) => {
                    let idx = usize::try_from(code)?;
                    let val = *dict.get(idx).ok_or_else(|| {
                        vortex_err!(
                            "Parquet dictionary index {idx} out of bounds (dict_len = {dict_len})"
                        )
                    })?;
                    head.fill(MaybeUninit::new(val));
                }
                Run::Packed(_) if width == 0 => {
                    let val = *dict.first().ok_or_else(|| {
                        vortex_err!("Empty Parquet dictionary with non-null code 0")
                    })?;
                    head.fill(MaybeUninit::new(val));
                }
                Run::Packed(bytes) if width == 8 => {
                    let codes = &bytes[..n];
                    if needs_bounds_check {
                        let max_code = usize::from(codes.iter().copied().max().unwrap_or(0));
                        vortex_ensure!(
                            max_code < dict_len,
                            "Dictionary code {max_code} out of bounds for dictionary of length {dict_len}"
                        );
                    }
                    for (slot, &code) in head.iter_mut().zip(codes.iter()) {
                        // SAFETY: Either `dict_len >= 256` or `max_code < dict_len` was verified above.
                        slot.write(unsafe { *dict.get_unchecked(usize::from(code)) });
                    }
                }
                Run::Packed(mut packed) => {
                    let (out_chunks, out_tail) = head.as_chunks_mut::<32>();
                    for batch in out_chunks.chunks_mut(code_blocks.len()) {
                        let num_blocks = batch.len();
                        let dst_blocks = &mut code_blocks[..num_blocks];
                        let mut max_code = 0u32;

                        #[cfg(target_arch = "x86_64")]
                        let unpacked = if use_avx2 {
                            let suffix = 16usize.saturating_sub(width);
                            if packed.len() >= block_bytes + suffix {
                                let avx_blocks =
                                    ((packed.len() - suffix) / block_bytes).min(num_blocks);
                                if avx_blocks > 0 {
                                    // SAFETY: AVX2 was detected and `packed` retains the required suffix.
                                    let max = unsafe {
                                        avx2::unpack(packed, &mut dst_blocks[..avx_blocks], width)
                                    };
                                    max_code = max_code.max(max);
                                    packed = &packed[avx_blocks * block_bytes..];
                                    avx_blocks
                                } else {
                                    0
                                }
                            } else {
                                0
                            }
                        } else {
                            0
                        };
                        #[cfg(not(target_arch = "x86_64"))]
                        let unpacked = 0usize;

                        for block in &mut dst_blocks[unpacked..] {
                            let (bytes, remaining) = packed.split_at(block_bytes);
                            packed = remaining;
                            #[cfg(all(
                                target_arch = "aarch64",
                                target_endian = "little",
                                target_feature = "neon"
                            ))]
                            if let Some(max) = neon::unpack(bytes, block, width) {
                                max_code = max_code.max(max);
                                continue;
                            }
                            max_code =
                                max_code.max(Self::unpack(bytes, block, width, needs_bounds_check));
                        }

                        if needs_bounds_check {
                            vortex_ensure!(
                                usize::try_from(max_code).unwrap_or(usize::MAX) < dict_len,
                                "Dictionary code {max_code} out of bounds for dictionary of length {dict_len}"
                            );
                        }

                        for (out_block, code_block) in batch.iter_mut().zip(dst_blocks.iter()) {
                            for (slot, code_slot) in out_block.iter_mut().zip(code_block.iter()) {
                                // SAFETY: Every code in `code_block` was initialized by unpacking
                                // above and proven `< dict_len` (either by `width` bits or `max_code`).
                                let code = unsafe { code_slot.assume_init() } as usize;
                                slot.write(unsafe { *dict.get_unchecked(code) });
                            }
                        }
                    }

                    if !out_tail.is_empty() {
                        let mut padded = [0u8; 128];
                        padded[..packed.len()].copy_from_slice(packed);
                        let tail_codes = &mut code_blocks[0][..out_tail.len()];
                        let max_code = Self::unpack(
                            &padded[..block_bytes],
                            tail_codes,
                            width,
                            needs_bounds_check,
                        );
                        if needs_bounds_check {
                            vortex_ensure!(
                                usize::try_from(max_code).unwrap_or(usize::MAX) < dict_len,
                                "Dictionary code {max_code} out of bounds for dictionary of length {dict_len}"
                            );
                        }
                        for (slot, code_slot) in out_tail.iter_mut().zip(tail_codes.iter()) {
                            // SAFETY: Every code in `tail_codes` was initialized above and `< dict_len`.
                            let code = unsafe { code_slot.assume_init() } as usize;
                            slot.write(unsafe { *dict.get_unchecked(code) });
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Decodes `count` dictionary indices of `bit_width` (`0..=32`) from a Parquet Hybrid RLE stream
    /// directly into an aligned Vortex `Buffer<u32>`.
    #[cfg(test)]
    pub fn decode_u32(input: &[u8], bit_width: u8, count: usize) -> VortexResult<Buffer<u32>> {
        Self::decode_u32_checked(input, bit_width, count, None)
    }

    /// Decodes `count` dictionary indices of `bit_width` (`0..=32`) directly into an aligned Vortex
    /// `Buffer<u32>`, validating the dictionary bound when supplied.
    #[cfg(test)]
    pub fn decode_u32_checked(
        input: &[u8],
        bit_width: u8,
        count: usize,
        dict_len: Option<usize>,
    ) -> VortexResult<Buffer<u32>> {
        let mut out = BufferMut::empty();
        Self::decode_u32_append(input, bit_width, count, dict_len, &mut out)?;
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
        Self::decode_u32_into(input, usize::from(bit_width), dst, dict_len)?;
        // SAFETY: `decode_u32_into` initialized all `count` slots in `dst`.
        unsafe { out.set_len(base_len + count) };
        Ok(())
    }

    /// Decodes `count` 1-bit Hybrid RLE definition levels from a `Bytes` slice (`start..end`),
    /// returning a zero-copy `BitBuffer` slice when a single bit-packed run covers all `count` rows.
    pub fn decode_bool_levels_bytes(
        buf: &Bytes,
        start: usize,
        end: usize,
        count: usize,
    ) -> VortexResult<(BitBuffer, usize)> {
        if count == 0 {
            return Ok((BitBuffer::empty(), 0));
        }
        let mut input = &buf[start..end];
        let initial_len = input.len();
        let header = Self::read_uleb_u32(&mut input)
            .ok_or_else(|| vortex_err!("Truncated 1-bit Hybrid RLE header"))?;
        let run =
            usize::try_from(header >> 1).map_err(|_| vortex_err!("Hybrid RLE run overflow"))?;
        vortex_ensure!(run > 0, "Zero-length 1-bit Hybrid RLE run");

        if (header & 1) == 1 {
            let vals_in_run = run
                .checked_mul(8)
                .ok_or_else(|| vortex_err!("1-bit bitpack count overflow"))?;
            if vals_in_run >= count {
                let min_bytes = count.div_ceil(8);
                vortex_ensure!(
                    input.len() >= min_bytes,
                    "Truncated 1-bit bitpack run: need {min_bytes} bytes, have {}",
                    input.len()
                );
                let hdr_len = initial_len - input.len();
                let present = count_packed_ones(&input[..min_bytes], count);
                let slice = buf.slice(start + hdr_len..start + hdr_len + min_bytes);
                return Ok((BitBuffer::new(ByteBuffer::from(slice), count), present));
            }
        }
        Self::decode_bool_levels(&buf[start..end], count)
    }

    /// Decodes `count` 1-bit Hybrid RLE definition levels into `(valid, present_count)` with zero
    /// intermediate per-run allocations.
    pub fn decode_bool_levels(mut input: &[u8], count: usize) -> VortexResult<(BitBuffer, usize)> {
        let mut writer = RawBitWriter::with_capacity(count);
        let mut present = 0usize;

        while writer.bit_len < count {
            let header = Self::read_uleb_u32(&mut input)
                .ok_or_else(|| vortex_err!("Truncated 1-bit Hybrid RLE header"))?;
            let run =
                usize::try_from(header >> 1).map_err(|_| vortex_err!("Hybrid RLE run overflow"))?;
            vortex_ensure!(run > 0, "Zero-length 1-bit Hybrid RLE run");

            let rem = count - writer.bit_len;
            if (header & 1) == 0 {
                // RLE run: 1 byte (`0` or `1`).
                let (&val_byte, rest) = input
                    .split_first()
                    .ok_or_else(|| vortex_err!("Truncated 1-bit RLE value byte"))?;
                vortex_ensure!(val_byte <= 1, "Invalid 1-bit RLE level value {val_byte}");
                input = rest;
                let is_one = val_byte == 1;
                let n = run.min(rem);
                writer.append_n(is_one, n);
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
                let packed = &input[..min_bytes];
                input = &input[consume..];

                present += count_packed_ones(packed, take);
                writer.append_packed(packed, take);
            }
        }
        Ok((writer.finish(), present))
    }

    fn decode_u32_into(
        mut input: &[u8],
        width: usize,
        mut output: &mut [MaybeUninit<u32>],
        dict_len: Option<usize>,
    ) -> VortexResult<()> {
        let check_packed = dict_len.is_some_and(|len| (len as u64) < (1u64 << width));
        let mut max_code = 0u32;
        while !output.is_empty() {
            let (run, n) = Self::read_run(&mut input, width, output.len())?;
            let packed = match run {
                Run::Repeated(value) => {
                    max_code = max_code.max(value);
                    // One vector store for short runs. The next run writes
                    // over any extra lanes before exposing the output.
                    const LANES: usize = 256 / u32::BITS as usize;
                    if n <= LANES && output.len() >= LANES {
                        output[..LANES].fill(MaybeUninit::new(value));
                    } else {
                        output[..n].fill(MaybeUninit::new(value));
                    }
                    output = &mut output[n..];
                    continue;
                }
                Run::Packed(bytes) => bytes,
            };
            let (head, rest) = output.split_at_mut(n);
            output = rest;
            max_code = max_code.max(Self::unpack_packed(packed, width, head, check_packed));
        }
        if let Some(len) = dict_len {
            vortex_ensure!(
                usize::try_from(max_code).unwrap_or(usize::MAX) < len,
                "Parquet dictionary index {max_code} out of bounds (dict_len = {len})"
            );
        }
        Ok(())
    }

    fn unpack_packed(
        mut packed: &[u8],
        width: usize,
        head: &mut [MaybeUninit<u32>],
        check_packed: bool,
    ) -> u32 {
        let mut max_code = 0;
        let (blocks, tail) = head.as_chunks_mut::<32>();
        let block_bytes = width * 4;
        #[cfg(target_arch = "x86_64")]
        let blocks = if width <= 24
            && packed.len() >= block_bytes + 16usize.saturating_sub(width)
            && is_x86_feature_detected!("avx2")
        {
            // Narrow groups need a readable suffix for the 16-byte load.
            let n = (packed.len() - 16usize.saturating_sub(width)) / block_bytes;
            let (prefix, rest) = blocks.split_at_mut(n);
            // SAFETY: AVX2 was detected and the prefix leaves the required suffix.
            let max = unsafe { avx2::unpack(packed, prefix, width) };
            max_code = max_code.max(max);
            packed = &packed[n * block_bytes..];
            rest
        } else {
            blocks
        };
        for block in blocks {
            let (bytes, remaining) = packed.split_at(block_bytes);
            packed = remaining;
            #[cfg(all(
                target_arch = "aarch64",
                target_endian = "little",
                target_feature = "neon"
            ))]
            if let Some(max) = neon::unpack(bytes, block, width) {
                max_code = max_code.max(max);
                continue;
            }
            max_code = max_code.max(Self::unpack(bytes, block, width, check_packed));
        }
        if !tail.is_empty() {
            let mut padded = [0u8; 128];
            padded[..packed.len()].copy_from_slice(packed);
            let bytes = &padded[..block_bytes];
            max_code = max_code.max(Self::unpack(bytes, tail, width, check_packed));
        }
        max_code
    }

    #[inline]
    /// Read an unsigned hybrid run header, rejecting overflow and truncation.
    pub fn read_uleb_u32(input: &mut &[u8]) -> Option<u32> {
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

    fn unpack(input: &[u8], output: &mut [MaybeUninit<u32>], width: usize, check: bool) -> u32 {
        let mut codes = [0u32; 32];
        u32::unpack_batch(input, &mut codes, width);
        let codes = output.write_copy_of_slice(&codes[..output.len()]);
        if check {
            codes.iter().copied().max().unwrap_or(0)
        } else {
            0
        }
    }
}

#[cfg(target_arch = "x86_64")]
mod avx2 {
    use std::arch::x86_64::{
        _mm_loadu_si128, _mm256_add_epi32, _mm256_and_si256, _mm256_broadcastsi128_si256,
        _mm256_max_epu32, _mm256_mullo_epi32, _mm256_set_m128i, _mm256_set1_epi32,
        _mm256_setr_epi32, _mm256_setzero_si256, _mm256_shuffle_epi8, _mm256_srli_epi32,
        _mm256_srlv_epi32, _mm256_storeu_si256, _mm256_sub_epi32,
    };
    use std::mem::MaybeUninit;

    /// Widths below 16 require a readable suffix of 16 - width bytes.
    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn unpack(
        input: &[u8],
        blocks: &mut [[MaybeUninit<u32>; 32]],
        width: usize,
    ) -> u32 {
        debug_assert!((1..=24).contains(&width));
        debug_assert!(input.len() >= blocks.len() * 4 * width + 16usize.saturating_sub(width));
        let lanes = _mm256_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7);
        let bits = _mm256_mullo_epi32(
            lanes,
            _mm256_set1_epi32(i32::try_from(width).unwrap_or_default()),
        );
        let shifts = _mm256_and_si256(bits, _mm256_set1_epi32(7));
        // For wider groups each lane shuffles from the nearest end of
        // the group. The two 16-byte loads overlap entirely inside it.
        let high = width.saturating_sub(16);
        let delta = i32::try_from(high).unwrap_or_default();
        let offsets = _mm256_sub_epi32(
            _mm256_srli_epi32::<3>(bits),
            _mm256_setr_epi32(0, 0, 0, 0, delta, delta, delta, delta),
        );
        // Each lane gathers four bytes starting at its code's first byte. A shuffle
        // index beyond 15 wraps only in bytes discarded by the final mask.
        let shuffle = _mm256_add_epi32(
            _mm256_mullo_epi32(offsets, _mm256_set1_epi32(0x01010101)),
            _mm256_set1_epi32(0x03020100),
        );
        let mask = _mm256_set1_epi32((1 << width) - 1);
        let mut max = _mm256_setzero_si256();
        let mut src = input.as_ptr();
        for block in blocks {
            for group in block.as_chunks_mut::<8>().0 {
                // SAFETY: each group advances by width bytes. The last load includes
                // the required suffix. Each unaligned store fills exactly eight slots.
                unsafe {
                    let lo = _mm_loadu_si128(src.cast());
                    let bytes = if high == 0 {
                        _mm256_broadcastsi128_si256(lo)
                    } else {
                        _mm256_set_m128i(_mm_loadu_si128(src.add(high).cast()), lo)
                    };
                    let words = _mm256_shuffle_epi8(bytes, shuffle);
                    let codes = _mm256_and_si256(_mm256_srlv_epi32(words, shifts), mask);
                    max = _mm256_max_epu32(max, codes);
                    _mm256_storeu_si256(group.as_mut_ptr().cast(), codes);
                    src = src.add(width);
                }
            }
        }
        let mut maxima = [0u32; 8];
        // SAFETY: maxima holds one full vector.
        unsafe { _mm256_storeu_si256(maxima.as_mut_ptr().cast(), max) };
        maxima.into_iter().fold(0, u32::max)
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
        vget_low_u16, vld1q_s16, vld1q_s32, vld1q_u8, vld1q_u16, vmaxq_u8, vmaxq_u16, vmaxq_u32,
        vmaxvq_u8, vmaxvq_u16, vmaxvq_u32, vmovl_high_u8, vmovl_high_u16, vmovl_u8, vmovl_u16,
        vqtbl1q_u8, vreinterpretq_u16_u8, vreinterpretq_u32_u8, vshlq_u16, vshlq_u32, vst1q_u32,
    };
    use std::mem::MaybeUninit;

    pub(super) fn unpack(
        input: &[u8],
        output: &mut [MaybeUninit<u32>; 32],
        width: usize,
    ) -> Option<u32> {
        assert_eq!(input.len(), width * 4);
        // SAFETY: little-endian NEON, a complete packed block and 32 writable slots.
        unsafe {
            Some(match width {
                7 => unpack_7_to_24::<7>(input, output),
                8 => unpack_8(input, output),
                9 => unpack_7_to_24::<9>(input, output),
                10 => unpack_7_to_24::<10>(input, output),
                11 => unpack_7_to_24::<11>(input, output),
                12 => unpack_12(input, output),
                13 => unpack_7_to_24::<13>(input, output),
                14 => unpack_14(input, output),
                15 => unpack_7_to_24::<15>(input, output),
                16 => unpack_16(input, output),
                17 => unpack_7_to_24::<17>(input, output),
                18 => unpack_7_to_24::<18>(input, output),
                19 => unpack_7_to_24::<19>(input, output),
                20 => unpack_7_to_24::<20>(input, output),
                21 => unpack_7_to_24::<21>(input, output),
                22 => unpack_7_to_24::<22>(input, output),
                23 => unpack_7_to_24::<23>(input, output),
                24 => unpack_7_to_24::<24>(input, output),
                _ => return None,
            })
        }
    }

    #[target_feature(enable = "neon")]
    pub(super) unsafe fn unpack_8(input: &[u8], output: &mut [MaybeUninit<u32>; 32]) -> u32 {
        // SAFETY: `input.len() >= 32` and `output` has 32 writable `u32` slots.
        unsafe {
            let b0 = vld1q_u8(input.as_ptr());
            let b1 = vld1q_u8(input.as_ptr().add(16));
            let max_b = vmaxq_u8(b0, b1);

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

            u32::from(vmaxvq_u8(max_b))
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
            let max_w = vmaxq_u16(vmaxq_u16(w0, w1), vmaxq_u16(w2, w3));

            let out_ptr = output.as_mut_ptr().cast::<u32>();
            vst1q_u32(out_ptr, vmovl_u16(vget_low_u16(w0)));
            vst1q_u32(out_ptr.add(4), vmovl_high_u16(w0));
            vst1q_u32(out_ptr.add(8), vmovl_u16(vget_low_u16(w1)));
            vst1q_u32(out_ptr.add(12), vmovl_high_u16(w1));
            vst1q_u32(out_ptr.add(16), vmovl_u16(vget_low_u16(w2)));
            vst1q_u32(out_ptr.add(20), vmovl_high_u16(w2));
            vst1q_u32(out_ptr.add(24), vmovl_u16(vget_low_u16(w3)));
            vst1q_u32(out_ptr.add(28), vmovl_high_u16(w3));

            u32::from(vmaxvq_u16(max_w))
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
        let mut max_acc = vdupq_n_u16(0);

        macro_rules! block12 {
            ($in_off:literal, $out_off:literal, $g:expr) => {{
                // SAFETY: `input.len() >= 48` guarantees `in_off + 16 <= 48` for 0, 12, 24, 32,
                // and `output` has 32 writable `u32` slots.
                unsafe {
                    let bytes = vld1q_u8(input.as_ptr().add($in_off));
                    let windows = vreinterpretq_u16_u8(vqtbl1q_u8(bytes, $g));
                    let codes = vandq_u16(vshlq_u16(windows, shifts_v), mask);
                    max_acc = vmaxq_u16(max_acc, codes);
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
        u32::from(vmaxvq_u16(max_acc))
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
        let mut max_acc = vdupq_n_u32(0);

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
                    max_acc = vmaxq_u32(max_acc, vmaxq_u32(c0, c1));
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
        vmaxvq_u32(max_acc)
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
        let mut max_acc = vdupq_n_u32(0);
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
                    max_acc = vmaxq_u32(max_acc, codes);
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
        vmaxvq_u32(max_acc)
    }
}

#[inline]
fn count_packed_ones(bytes: &[u8], bit_len: usize) -> usize {
    if bit_len == 0 {
        return 0;
    }
    let full_bytes = bit_len >> 3;
    let rem_bits = bit_len & 7;
    let (chunks, tail) = bytes[..full_bytes].as_chunks::<8>();
    let mut ones = 0usize;
    for &c in chunks {
        ones += u64::from_ne_bytes(c).count_ones() as usize;
    }
    for &b in tail {
        ones += b.count_ones() as usize;
    }
    if rem_bits != 0 {
        let mask = (1u8 << rem_bits) - 1;
        ones += (bytes[full_bytes] & mask).count_ones() as usize;
    }
    ones
}

/// Zero-allocation LSB-first bit writer for 1-bit Hybrid RLE definition-level decoding.
///
/// Invariant: unused high bits of the trailing partial byte (when `bit_len & 7 != 0`) are always 0.
struct RawBitWriter {
    bytes: ByteBufferMut,
    bit_len: usize,
}

impl RawBitWriter {
    fn with_capacity(bit_cap: usize) -> Self {
        Self {
            bytes: ByteBufferMut::with_capacity(bit_cap.div_ceil(8)),
            bit_len: 0,
        }
    }

    fn append_n(&mut self, value: bool, mut n: usize) {
        if n == 0 {
            return;
        }
        let bit_off = self.bit_len & 7;
        if bit_off != 0 {
            let take = (8 - bit_off).min(n);
            if value {
                let mask = ((1u8 << take) - 1) << bit_off;
                if let Some(last) = self.bytes.as_mut_slice().last_mut() {
                    *last |= mask;
                }
            }
            self.bit_len += take;
            n -= take;
        }
        if n == 0 {
            return;
        }
        let full = n >> 3;
        if full > 0 {
            self.bytes.push_n(if value { 0xFF } else { 0x00 }, full);
            self.bit_len += full << 3;
            n &= 7;
        }
        if n > 0 {
            self.bytes.push(if value { (1u8 << n) - 1 } else { 0x00 });
            self.bit_len += n;
        }
    }

    fn append_packed(&mut self, packed: &[u8], take: usize) {
        if take == 0 {
            return;
        }
        let full_bytes = take >> 3;
        let rem_bits = take & 7;
        let bit_off = self.bit_len & 7;
        if bit_off == 0 {
            self.bytes.extend_from_slice(&packed[..full_bytes]);
            if rem_bits != 0 {
                self.bytes
                    .push(packed[full_bytes] & ((1u8 << rem_bits) - 1));
            }
            self.bit_len += take;
            return;
        }
        let shift_r = 8 - bit_off;
        self.bytes.reserve(full_bytes + usize::from(rem_bits != 0));
        for &b in &packed[..full_bytes] {
            if let Some(last) = self.bytes.as_mut_slice().last_mut() {
                *last |= b << bit_off;
            }
            self.bytes.push(b >> shift_r);
        }
        if rem_bits != 0 {
            let b = packed[full_bytes] & ((1u8 << rem_bits) - 1);
            if let Some(last) = self.bytes.as_mut_slice().last_mut() {
                *last |= b << bit_off;
            }
            if bit_off + rem_bits > 8 {
                self.bytes.push(b >> shift_r);
            }
        }
        self.bit_len += take;
    }

    fn finish(self) -> BitBuffer {
        BitBuffer::new(self.bytes.freeze(), self.bit_len)
    }
}

/// Scatters `present` values into `out` according to `valid` using 64-bit word loops:
/// - `!0u64`: bulk copy 64 elements
/// - `0u64`: bulk fill 64 `T::default()`
/// - mixed word: unboxed `spare_capacity_mut` bit-loop with branchless present-cursor increment
pub(crate) fn scatter_slice_into<T: Copy + Default + 'static>(
    valid: &BitBuffer,
    present: &[T],
    out: &mut BufferMut<T>,
) {
    let total = valid.len();
    out.reserve(total);
    let mut p = 0usize;
    let chunks = valid.chunks();
    for word in chunks.iter() {
        if word == !0u64 {
            out.extend_from_slice(&present[p..p + 64]);
            p += 64;
        } else if word == 0 {
            out.push_n(T::default(), 64);
        } else {
            let base = out.len();
            let dst = &mut out.spare_capacity_mut()[..64];
            let mut w = word;
            for slot in dst.iter_mut() {
                let is_v = (w & 1) != 0;
                slot.write(if is_v { present[p] } else { T::default() });
                p += usize::from(is_v);
                w >>= 1;
            }
            // SAFETY: all 64 slots in `dst` were initialized above.
            unsafe { out.set_len(base + 64) };
        }
    }
    let rem_len = chunks.remainder_len();
    if rem_len > 0 {
        let mut w = chunks.remainder_bits();
        let base = out.len();
        let dst = &mut out.spare_capacity_mut()[..rem_len];
        for slot in dst.iter_mut() {
            let is_v = (w & 1) != 0;
            slot.write(if is_v { present[p] } else { T::default() });
            p += usize::from(is_v);
            w >>= 1;
        }
        // SAFETY: all `rem_len` slots in `dst` were initialized above.
        unsafe { out.set_len(base + rem_len) };
    }
}

/// Scatters values produced by `next_present(p)` into `out` according to `valid` using 64-bit word
/// loops (`!0u64` dense 64-element loop, `0` bulk default fill, mixed bit loop).
#[inline]
pub(crate) fn scatter_try_fn_into<T: Copy + 'static>(
    valid: &BitBuffer,
    default_val: T,
    out: &mut BufferMut<T>,
    mut p: usize,
    mut next_present: impl FnMut(usize) -> VortexResult<T>,
) -> VortexResult<usize> {
    out.reserve(valid.len());
    let chunks = valid.chunks();
    for word in chunks.iter() {
        if word == 0 {
            out.push_n(default_val, 64);
        } else if word == !0u64 {
            let base = out.len();
            let dst = &mut out.spare_capacity_mut()[..64];
            for slot in dst.iter_mut() {
                slot.write(next_present(p)?);
                p += 1;
            }
            // SAFETY: all 64 slots in `dst` were initialized above.
            unsafe { out.set_len(base + 64) };
        } else {
            let base = out.len();
            let dst = &mut out.spare_capacity_mut()[..64];
            let mut w = word;
            for slot in dst.iter_mut() {
                let val = if (w & 1) != 0 {
                    let v = next_present(p)?;
                    p += 1;
                    v
                } else {
                    default_val
                };
                slot.write(val);
                w >>= 1;
            }
            // SAFETY: all 64 slots in `dst` were initialized above.
            unsafe { out.set_len(base + 64) };
        }
    }
    let rem_len = chunks.remainder_len();
    if rem_len > 0 {
        let mut w = chunks.remainder_bits();
        let base = out.len();
        let dst = &mut out.spare_capacity_mut()[..rem_len];
        for slot in dst.iter_mut() {
            let val = if (w & 1) != 0 {
                let v = next_present(p)?;
                p += 1;
                v
            } else {
                default_val
            };
            slot.write(val);
            w >>= 1;
        }
        // SAFETY: all `rem_len` slots in `dst` were initialized above.
        unsafe { out.set_len(base + rem_len) };
    }
    Ok(p)
}
