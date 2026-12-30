//! PLAIN dictionary values and byte-array kernels.

use bytes::Bytes;
use memchr::memmem::Finder;
use parquet::basic::Type as PhysicalType;
use vortex_array::arrays::DecimalArray;
use vortex_array::arrays::decimal::check_precision;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::dtype::{DType, DecimalDType, NativeDecimalType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{BitBuffer, BitBufferMut, Buffer, BufferAllocatorRef, BufferMut};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use super::hybrid_codes::PageValidity;
use super::vortex_page::PageValues;
use super::vortex_page::decode::{PageAccumulator, PageLayout};

/// Physical values only. Null slots consume no bytes.
struct PlainByteArrays<'a> {
    buffer: &'a [u8],
    offset: usize,
    run_start: usize,
    check_utf8: bool,
    has_non_inlined: bool,
}

impl<'a> PlainByteArrays<'a> {
    fn new(buffer: &'a [u8], check_utf8: bool) -> Self {
        Self {
            buffer,
            offset: 0,
            run_start: 0,
            check_utf8,
            has_non_inlined: false,
        }
    }

    fn validate_run(&mut self, end: usize) -> VortexResult<()> {
        if self.check_utf8 && self.run_start < end {
            vortex_ensure!(
                PlainDecoder::is_valid_utf8_slice(&self.buffer[self.run_start..end]),
                "Invalid UTF-8 in PLAIN BYTE_ARRAY"
            );
        }
        self.run_start = end;
        Ok(())
    }

    #[inline(always)]
    fn advance(&mut self, validate: bool) -> VortexResult<(usize, u32)> {
        let end = self
            .offset
            .checked_add(4)
            .ok_or_else(|| vortex_err!("BYTE_ARRAY offset overflow"))?;
        let len_bytes = self
            .buffer
            .get(self.offset..end)
            .ok_or_else(|| vortex_err!("Truncated BYTE_ARRAY length at {}", self.offset))?;
        let raw_len = u32::from_le_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]]);
        let size = usize::try_from(raw_len)
            .map_err(|e| vortex_err!("BYTE_ARRAY item length overflow: {e}"))?;
        let start = end;
        let next = start
            .checked_add(size)
            .ok_or_else(|| vortex_err!("BYTE_ARRAY item end overflow"))?;
        vortex_ensure!(
            next <= self.buffer.len(),
            "Truncated BYTE_ARRAY payload at {start}..{next} (buf len = {})",
            self.buffer.len()
        );
        vortex_ensure!(u32::try_from(start).is_ok(), "BYTE_ARRAY offset > u32::MAX");
        if validate && self.check_utf8 && raw_len >= 128 {
            // Length prefix has non-ASCII bytes; flush prior ASCII-header run and coalesce this
            // string payload with the following run.
            self.validate_run(self.offset)?;
            self.run_start = start;
        }
        self.offset = next;
        Ok((start, raw_len))
    }

    #[inline(always)]
    fn next_view(&mut self, buf_index: u32) -> VortexResult<BinaryView> {
        let (start, raw_len) = self.advance(true)?;
        let size = self.offset - start;
        if size > BinaryView::MAX_INLINED_SIZE {
            self.has_non_inlined = true;
        }
        Ok(PlainDecoder::make_binary_view_inline(
            self.buffer,
            start,
            size,
            raw_len,
            buf_index,
        ))
    }
}

/// Decodes contiguous present Parquet values into canonical Vortex arrays.
pub struct PlainDecoder;

impl PlainDecoder {
    /// A dictionary holds the present values of a single PLAIN page.
    pub fn decode_present_values(
        allocator: &BufferAllocatorRef,
        phys: PhysicalType,
        fixed_type_len: i32,
        values: &Bytes,
        n: usize,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        vortex_ensure!(
            !dtype.is_nullable(),
            "Expected non-nullable dictionary type, got {dtype}"
        );
        let mut layout = PageLayout::classify(phys, fixed_type_len, dtype);
        // A wide decimal may use more bytes than its logical precision needs.
        // Before narrowing, check every high byte is sign extension.
        if phys == PhysicalType::FIXED_LEN_BYTE_ARRAY
            && (17..=32).contains(&fixed_type_len)
            && let Some(PageLayout::FlbaDecimal { target, .. }) =
                PageLayout::classify(phys, 16, dtype)
        {
            let width = usize::try_from(fixed_type_len)?;
            for bytes in values.chunks_exact(width) {
                let (high, low) = bytes.split_at(width - 16);
                let fill = if low[0] & 0x80 != 0 { 0xff } else { 0 };
                vortex_ensure!(
                    high.iter().all(|&byte| byte == fill),
                    "Decimal value overflows i128"
                );
            }
            layout = Some(PageLayout::FlbaDecimal { width, target });
        }
        let layout = layout
            .ok_or_else(|| vortex_err!("Unsupported Parquet dictionary ({phys:?}, {dtype})"))?;
        let page = PageValues::required(values.clone(), n);
        if let Some(array) = page.try_borrow(allocator, layout, dtype)? {
            return Ok(array);
        }
        let mut output = PageAccumulator::new(layout, n, allocator);
        output.append_page(&page, None)?;
        output.finish(dtype)
    }

    #[inline]
    pub(crate) fn make_binary_view_inline(
        buffer: &[u8],
        start: usize,
        size: usize,
        raw_len: u32,
        buf_index: u32,
    ) -> BinaryView {
        let slice = &buffer[start..start + size];
        if size <= BinaryView::MAX_INLINED_SIZE {
            BinaryView::make_view(slice, buf_index, 0)
        } else {
            BinaryView::new_ref(
                raw_len,
                [slice[0], slice[1], slice[2], slice[3]],
                buf_index,
                u32::try_from(start).unwrap_or(u32::MAX),
            )
        }
    }

    #[inline]
    pub(crate) fn is_valid_utf8_slice(slice: &[u8]) -> bool {
        parquet::utf8::check_valid_utf8(slice).is_ok()
    }

    /// A candidate only. Every prefix must match before offsets are trusted.
    fn stride(buffer: &[u8], count: usize, check_utf8: bool) -> Option<(&[u8; 4], u32, usize)> {
        if let Some(header) = buffer.first_chunk::<4>()
            && let len = u32::from_le_bytes(*header)
            && len as usize > BinaryView::MAX_INLINED_SIZE
            && (!check_utf8 || header.is_ascii())
            && u32::try_from(buffer.len()).is_ok()
            && let Some(stride) = (len as usize).checked_add(4)
            && stride.checked_mul(count) == Some(buffer.len())
        {
            Some((header, len, stride))
        } else {
            None
        }
    }

    /// A contiguous slice needs no per-row selection. Offsets still address the whole page.
    pub(super) fn append_plain_range(
        buffer: &[u8],
        start: usize,
        count: usize,
        buf_index: u32,
        check_utf8: bool,
        views: &mut BufferMut<BinaryView>,
        increasing: &mut Option<u64>,
    ) -> VortexResult<bool> {
        let mut cursor = PlainByteArrays::new(buffer, check_utf8);
        for _ in 0..start {
            cursor.advance(false)?;
        }
        cursor.run_start = cursor.offset;
        views.reserve(count);
        let base = views.len();
        let dst = &mut views.spare_capacity_mut()[..count];
        // Equal-length records let us issue independent loads. Check every
        // header before committing the views or the cross-page order proof.
        if start == 0
            && let Some((header, len, stride)) = Self::stride(buffer, count, check_utf8)
        {
            let mut previous = increasing.unwrap_or_default();
            let mut ordered = increasing.is_some();
            let complete = buffer
                .chunks_exact(stride)
                .zip(dst.iter_mut())
                .enumerate()
                .all(|(i, (record, slot))| {
                    if record.first_chunk() != Some(header) {
                        return false;
                    }
                    let prefix = &record[4..];
                    let Some(bytes) = prefix.first_chunk() else {
                        return false;
                    };
                    let word = u64::from_be_bytes(*bytes);
                    ordered &= word > previous;
                    previous = word;
                    slot.write(BinaryView::new_ref(
                        len,
                        [bytes[0], bytes[1], bytes[2], bytes[3]],
                        buf_index,
                        u32::try_from(i * stride + 4).unwrap_or(u32::MAX),
                    ));
                    true
                });
            if complete {
                cursor.validate_run(buffer.len())?;
                *increasing = ordered.then_some(previous);
                // SAFETY: exactly count complete records initialized dst.
                unsafe { views.set_len(base + count) };
                return Ok(true);
            }
        }
        // Strictly increasing big-endian prefixes suffice to prove binary
        // order. A short or equal prefix leaves order unknown.
        for slot in dst.iter_mut() {
            let header = cursor.offset;
            slot.write(cursor.next_view(buf_index)?);
            if let Some(previous) = *increasing {
                *increasing = buffer[header + 4..cursor.offset]
                    .first_chunk()
                    .map(|b| u64::from_be_bytes(*b))
                    .filter(|&prefix| prefix > previous);
            }
        }
        // SAFETY: all `count` slots in `dst` were initialized above.
        unsafe { views.set_len(base + count) };
        cursor.validate_run(cursor.offset)?;
        Ok(cursor.has_non_inlined)
    }

    /// Appends `BinaryView` entries for `PLAIN` `BYTE_ARRAY` directly into `views`, validating
    /// offsets and (when `check_utf8` is true) UTF-8 for each contiguous run of valid entries.
    /// Returns `true` iff any appended view references `buffer` (i.e. length > `MAX_INLINED_SIZE`).
    pub(crate) fn append_plain_views_fused(
        buffer: &[u8],
        page_valid: &PageValidity,
        buf_index: u32,
        check_utf8: bool,
        views: &mut BufferMut<BinaryView>,
    ) -> VortexResult<bool> {
        let mut cursor = PlainByteArrays::new(buffer, check_utf8);
        match page_valid {
            PageValidity::NonNullable(n) | PageValidity::AllValid(n) => {
                return Self::append_plain_range(
                    buffer, 0, *n, buf_index, check_utf8, views, &mut None,
                );
            }
            PageValidity::Nullable { valid, .. } => {
                let count = valid.len();
                views.reserve(count);
                let chunks = valid.chunks();
                for word in chunks.iter() {
                    if word == 0 {
                        views.push_n(BinaryView::empty_view(), 64);
                    } else if word == !0u64 {
                        let base = views.len();
                        let dst = &mut views.spare_capacity_mut()[..64];
                        for slot in dst.iter_mut() {
                            slot.write(cursor.next_view(buf_index)?);
                        }
                        // SAFETY: all 64 slots initialized above.
                        unsafe { views.set_len(base + 64) };
                    } else {
                        let mut w = word;
                        let base = views.len();
                        let dst = &mut views.spare_capacity_mut()[..64];
                        for slot in dst.iter_mut() {
                            slot.write(if (w & 1) != 0 {
                                cursor.next_view(buf_index)?
                            } else {
                                BinaryView::empty_view()
                            });
                            w >>= 1;
                        }
                        // SAFETY: all 64 slots initialized above.
                        unsafe { views.set_len(base + 64) };
                    }
                }
                let rem_len = chunks.remainder_len();
                if rem_len > 0 {
                    let mut w = chunks.remainder_bits();
                    let base = views.len();
                    let dst = &mut views.spare_capacity_mut()[..rem_len];
                    for slot in dst.iter_mut() {
                        slot.write(if (w & 1) != 0 {
                            cursor.next_view(buf_index)?
                        } else {
                            BinaryView::empty_view()
                        });
                        w >>= 1;
                    }
                    // SAFETY: all `rem_len` slots initialized above.
                    unsafe { views.set_len(base + rem_len) };
                }
                cursor.validate_run(cursor.offset)?;
            }
        }
        Ok(cursor.has_non_inlined)
    }

    #[inline]
    fn selected_spans(
        bits: &BitBuffer,
        mut advance: impl FnMut(usize, usize) -> VortexResult<()>,
    ) -> VortexResult<()> {
        let mut full = 0;
        for (i, mut word) in bits.chunks().iter_padded().enumerate() {
            if word == u64::MAX {
                full += 64;
                continue;
            }
            let row = 64 * i;
            if full != 0 {
                advance(row - full, full)?;
                full = 0;
            }
            while word != 0 {
                advance(row + word.trailing_zeros() as usize, 1)?;
                word &= word - 1;
            }
        }
        if full != 0 {
            advance(bits.len() - full, full)?;
        }
        Ok(())
    }

    /// Validate across gaps first. Only invalid spans need another walk
    /// with validation restricted to the live strings.
    pub(super) fn append_selected_views(
        buffer: &[u8],
        start: usize,
        mask: &Mask,
        buf_index: u32,
        check_utf8: bool,
        views: &mut BufferMut<BinaryView>,
    ) -> VortexResult<bool> {
        let bits = mask.to_bit_buffer();
        let base = views.len();
        views.reserve(mask.true_count());
        // Equal widths break the dependency between successive offsets.
        // Verify even skipped lengths, then gather only the selected prefixes.
        if start == 0
            && let Some((header, len, stride)) = Self::stride(buffer, mask.len(), check_utf8)
            && buffer
                .chunks_exact(stride)
                .all(|r| r.first_chunk() == Some(header))
            && (!check_utf8 || Self::is_valid_utf8_slice(buffer))
        {
            let dst = views.spare_capacity_mut();
            let mut written = 0;
            bits.for_each_set_index(|i| {
                let offset = i * stride + 4;
                let prefix = &buffer[offset..];
                dst[written].write(BinaryView::new_ref(
                    len,
                    [prefix[0], prefix[1], prefix[2], prefix[3]],
                    buf_index,
                    u32::try_from(offset).unwrap_or(u32::MAX),
                ));
                written += 1;
            });
            // SAFETY: every slot below written was initialized above.
            unsafe { views.set_len(base + written) };
            return Ok(true);
        }
        let decode = |views: &mut BufferMut<BinaryView>, include_gaps: bool| {
            let mut cursor = PlainByteArrays::new(buffer, check_utf8);
            let mut pos = 0;
            let advance = |row: usize, count: usize| -> VortexResult<()> {
                let target = start + row;
                if target > pos {
                    if !include_gaps {
                        cursor.validate_run(cursor.offset)?;
                    }
                    for _ in pos..target {
                        cursor.advance(include_gaps)?;
                    }
                    if !include_gaps {
                        cursor.run_start = cursor.offset;
                    }
                }
                let offset = views.len();
                for slot in &mut views.spare_capacity_mut()[..count] {
                    slot.write(cursor.next_view(buf_index)?);
                }
                // SAFETY: all count slots were written before publishing.
                unsafe { views.set_len(offset + count) };
                pos = target + count;
                Ok(())
            };
            Self::selected_spans(&bits, advance)?;
            cursor.validate_run(cursor.offset)?;
            Ok(cursor.has_non_inlined)
        };
        match decode(views, true) {
            Err(_) if check_utf8 => {
                views.truncate(base);
                decode(views, false)
            }
            result => result,
        }
    }

    /// Appends views and validity bits for strictly increasing logical rows of a nullable `PLAIN`
    /// `BYTE_ARRAY` page. Returns `true` iff any appended view references `buffer`.
    pub(super) fn append_selected_nullable_views(
        buffer: &[u8],
        valid: &BitBuffer,
        logical_rows: impl IntoIterator<Item = usize>,
        buf_index: u32,
        check_utf8: bool,
        views: &mut BufferMut<BinaryView>,
        out_valid: &mut vortex_buffer::BitBufferMut,
    ) -> VortexResult<bool> {
        let mut cursor = PlainByteArrays::new(buffer, check_utf8);
        let mut prior_logical = 0usize;
        let mut physical = 0usize;
        let mut cursor_phys = 0usize;
        for row in logical_rows {
            vortex_ensure!(
                row >= prior_logical && row < valid.len(),
                "Invalid selected nullable BYTE_ARRAY row {row}"
            );
            physical += valid.count_range(prior_logical, row);
            prior_logical = row + 1;
            if !valid.value(row) {
                views.push(BinaryView::empty_view());
                out_valid.append(false);
                continue;
            }
            if physical > cursor_phys {
                cursor.validate_run(cursor.offset)?;
                for _ in cursor_phys..physical {
                    cursor.advance(false)?;
                }
                cursor.run_start = cursor.offset;
            }
            views.push(cursor.next_view(buf_index)?);
            out_valid.append(true);
            physical += 1;
            cursor_phys = physical;
        }
        cursor.validate_run(cursor.offset)?;
        Ok(cursor.has_non_inlined)
    }

    /// Visit one length-prefixed value per present row. Nulls consume no bytes.
    fn visit_bytes(
        page: &PageValues,
        check_utf8: bool,
        mut visit: impl FnMut(Option<(usize, usize)>),
    ) -> VortexResult<()> {
        let mut cursor = PlainByteArrays::new(&page.bytes, check_utf8);
        let valid = match &page.validity {
            PageValidity::Nullable { valid, .. } => Some(valid),
            _ => None,
        };
        let start = valid.map_or(page.rows.start, |v| v.count_range(0, page.rows.start));
        for _ in 0..start {
            cursor.advance(false)?;
        }
        cursor.run_start = cursor.offset;
        for i in page.rows.clone() {
            if valid.is_some_and(|bits| !bits.value(i)) {
                visit(None);
            } else {
                let (at, _) = cursor.advance(true)?;
                visit(Some((at, cursor.offset)));
            }
        }
        cursor.validate_run(cursor.offset)
    }

    pub(super) fn plain_lengths(
        page: &PageValues,
        check_utf8: bool,
        out: &mut BufferMut<u64>,
    ) -> VortexResult<()> {
        Self::visit_bytes(page, check_utf8, |span| {
            out.push(span.map_or(0, |(start, end)| (end - start) as u64))
        })
    }

    /// A hit must lie inside one value, clear of every length prefix.
    pub(super) fn contains(
        page: &PageValues,
        needle: &[u8],
        negated: bool,
        allocator: &BufferAllocatorRef,
    ) -> VortexResult<BitBuffer> {
        let finder = Finder::new(needle);
        let mut next = 0;
        let mut result = BitBufferMut::with_capacity_in(page.rows.len(), allocator.clone());
        Self::visit_bytes(page, true, |span| {
            result.append(span.is_some_and(|(at, end)| {
                if next < at {
                    next = finder
                        .find(&page.bytes[at..])
                        .map_or(usize::MAX, |pos| at + pos);
                }
                negated ^ (next.saturating_add(needle.len()) <= end)
            }));
        })?;
        Ok(result.freeze())
    }

    #[cfg(test)]
    /// Validates UTF-8 across `present_count` `PLAIN`-encoded `BYTE_ARRAY` items in `buffer`.
    pub fn validate_plain_utf8(buffer: &[u8], present_count: usize) -> VortexResult<()> {
        let mut cursor = PlainByteArrays::new(buffer, true);
        for _ in 0..present_count {
            cursor.advance(true)?;
        }
        cursor.validate_run(cursor.offset)?;
        Ok(())
    }

    #[inline]
    pub(crate) fn be_twos_complement_to_i128(bytes: &[u8]) -> i128 {
        let fill = if bytes.first().is_some_and(|&b| (b & 0x80) != 0) {
            0xff
        } else {
            0x00
        };
        let mut buf = [fill; 16];
        let copy = bytes.len().min(16);
        buf[16 - copy..].copy_from_slice(&bytes[bytes.len() - copy..]);
        i128::from_be_bytes(buf)
    }

    pub(crate) fn checked_decimal<T: NativeDecimalType>(
        values: Buffer<T>,
        dtype: DecimalDType,
        validity: Validity,
    ) -> VortexResult<ArrayRef> {
        check_precision(values.as_slice(), &Mask::AllTrue(values.len()), dtype)?;
        // SAFETY: precision check above covers every slot (nulls are zero-filled).
        Ok(unsafe { DecimalArray::new_unchecked(values, dtype, validity) }.into_array())
    }
}
