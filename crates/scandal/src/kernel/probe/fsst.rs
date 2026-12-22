//! Decode FSST strings at search pivots or in bulk according to probe density.

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::Arc;

use fsst::{Decompressor, ESCAPE_CODE as FSST_ESCAPE_CODE, Symbol};
use vortex_array::arrays::VarBinViewArray;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::varbinview::build_views::{MAX_BUFFER_LEN, build_views};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::validity::Validity;
use vortex_buffer::{ByteBuffer, ByteBufferMut};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;

use super::{CompressedProbe, SortDirection, SortOrder, SortedNullSpan};
use crate::kernel::gallop::ZoneGallop;
use crate::kernel::row_set::RowSet;

/// Extra tail headroom keeping [`fsst::Decompressor::decompress_into`] on its wide 8-byte store loop.
const FSST_DECODE_SLACK: usize = 7;
/// Number of usable 1-byte symbol slots in an FSST symbol table (`0..255`; `0xFF` is [`FSST_ESCAPE_CODE`]).
const FSST_SYMBOL_TABLE_LEN: usize = 255;

/// 255-entry FSST symbol table backed by [`fsst::Decompressor`].
#[derive(Copy, Clone, Debug)]
pub struct FsstSymbolTable<'a> {
    /// Up to 255 8-byte little-endian symbols indexed by `code: u8`.
    pub symbols: &'a [u64],
    /// Byte length (`1..=8`) of each symbol in `symbols`.
    pub symbol_lengths: &'a [u8],
    padded_symbols: [Symbol; FSST_SYMBOL_TABLE_LEN],
    padded_lengths: [u8; FSST_SYMBOL_TABLE_LEN],
}

impl<'a> FsstSymbolTable<'a> {
    /// Escape byte (`0xFF`) indicating the next byte in `compressed` is a verbatim literal byte.
    pub const ESCAPE_CODE: u8 = FSST_ESCAPE_CODE;

    /// Creates a `FsstSymbolTable` padded once to `FSST_SYMBOL_TABLE_LEN` entries for
    /// zero-allocation [`fsst::Decompressor`] execution.
    #[must_use]
    pub fn new(symbols: &'a [u64], symbol_lengths: &'a [u8]) -> Self {
        let n = symbols
            .len()
            .min(symbol_lengths.len())
            .min(FSST_SYMBOL_TABLE_LEN);
        let mut padded_symbols = [Symbol::ZERO; FSST_SYMBOL_TABLE_LEN];
        let mut padded_lengths = [0u8; FSST_SYMBOL_TABLE_LEN];
        for i in 0..n {
            padded_symbols[i] = Symbol::from_slice(&symbols[i].to_le_bytes());
            padded_lengths[i] = symbol_lengths[i];
        }
        Self {
            symbols,
            symbol_lengths,
            padded_symbols,
            padded_lengths,
        }
    }

    /// Borrows the underlying [`fsst::Decompressor`] over the 255-entry padded symbol table.
    #[must_use]
    #[inline]
    pub fn decompressor(&self) -> Decompressor<'_> {
        Decompressor::new(&self.padded_symbols, &self.padded_lengths)
    }
}

/// Borrowed view of an FSST-compressed sorted string leaf chunk.
#[derive(Copy, Clone, Debug)]
pub struct FsstChunk<'a> {
    pub table: FsstSymbolTable<'a>,
    pub compressed_bytes: &'a [u8],
    /// Byte offsets into `compressed_bytes` (`row_count + 1` entries).
    pub offsets: &'a [u32],
    /// Uncompressed byte lengths (`row_count` entries).
    pub uncompressed_lengths: &'a [u32],
    pub nulls: SortedNullSpan,
}

impl CompressedProbe {
    /// Sparse vs dense FSST threshold: when `keys.len() * 16 < valid_rows`, decode only probed
    /// pivot rows on-the-fly during galloping binary search; otherwise bulk-decode once into an
    /// L1-friendly `VarBinViewArray` and probe 16-byte German-string views.
    const FSST_SPARSE_FACTOR: usize = 16;

    /// Probes a sorted `FSST`-compressed string chunk (`R10`):
    /// Because `FSST` 1-byte symbol codes are NOT lexicographically order-preserving:
    /// - **Sparse seam** (`keys.len() * 16 < valid_rows`): decodes only the $O(K \log N)$ pivot
    ///   strings touched during galloping search into a tiny reusable scratch `Vec<u8>`.
    /// - **Dense seam** (`keys.len() * 16 >= valid_rows`): bulk-decodes the chunk once into an
    ///   L1-friendly `VarBinViewArray` (`BinaryView` 4-byte `order_prefix` fast rejection!) and
    ///   gallops over the views. Also returns the decoded `Option<VarBinViewArray>` so callers can
    ///   cache it in `ColumnCache` without re-decoding for projection!
    pub fn probe_fsst_utf8(
        chunk: &FsstChunk<'_>,
        keys: &[&[u8]],
        has_null_key: bool,
        order: SortOrder,
    ) -> VortexResult<(RowSet, Option<VarBinViewArray>)> {
        let row_count = chunk.uncompressed_lengths.len();
        vortex_ensure!(
            chunk.offsets.len() == row_count + 1,
            "FSST offsets length {} must equal row_count + 1 ({})",
            chunk.offsets.len(),
            row_count + 1
        );
        vortex_ensure!(
            chunk.nulls.row_count == row_count,
            "SortedNullSpan row_count {} != FSST row_count {}",
            chunk.nulls.row_count,
            row_count
        );

        let (null_range, valid_range) = chunk.nulls.split_ranges(order.nulls);
        let extra = usize::from(has_null_key && order.null_eq && !null_range.is_empty());
        let mut runs: Vec<Range<u64>> = Vec::with_capacity(keys.len() + extra);
        if has_null_key && order.null_eq && !null_range.is_empty() {
            runs.push(null_range.start as u64..null_range.end as u64);
        }
        if valid_range.is_empty() || keys.is_empty() {
            return Ok((RowSet::from_ranges(runs), None));
        }

        let valid_len = valid_range.len();

        if keys.len().saturating_mul(Self::FSST_SPARSE_FACTOR) < valid_len {
            // Sparse scalar decode seam: zero full-chunk allocation!
            let mut scratch: Vec<u8> = Vec::with_capacity(128);
            let mut cursor = valid_range.start;
            let mut decode_err: Option<vortex_error::VortexError> = None;

            for &key in keys {
                if cursor >= valid_range.end {
                    break;
                }
                let lo = ZoneGallop::partition_point_from(cursor, valid_range.end, |idx| {
                    if decode_err.is_some() {
                        return false;
                    }
                    match Self::decode_fsst_single(chunk, idx, &mut scratch) {
                        Ok(s) => order.cmp_ord(&s, &key) == Ordering::Less,
                        Err(e) => {
                            decode_err = Some(e);
                            false
                        }
                    }
                });
                if let Some(e) = decode_err {
                    return Err(e);
                }
                cursor = lo;
                if lo < valid_range.end {
                    let eq_lo = Self::decode_fsst_single(chunk, lo, &mut scratch)? == key;
                    if eq_lo {
                        let hi = ZoneGallop::partition_point_from(lo, valid_range.end, |idx| {
                            if decode_err.is_some() {
                                return false;
                            }
                            match Self::decode_fsst_single(chunk, idx, &mut scratch) {
                                Ok(s) => s == key,
                                Err(e) => {
                                    decode_err = Some(e);
                                    false
                                }
                            }
                        });
                        if let Some(e) = decode_err {
                            return Err(e);
                        }
                        runs.push(lo as u64..hi as u64);
                        cursor = hi;
                    }
                }
            }
            return Ok((RowSet::from_ranges(runs), None));
        }

        // Dense L1 decode seam: bulk decode into `VarBinViewArray` via a single
        // `fsst::Decompressor::decompress_into` call (matching `vortex-fsst` `FsstDecodePlan`)
        // and compare 16B `BinaryView`s!
        // Validate lengths before allocating. Equal aggregate lengths can
        // still move bytes across string boundaries, changing sort order.
        let mut total_uncompressed = 0usize;
        for row in 0..row_count {
            let _ = Self::checked_fsst_row(chunk, row)?;
            total_uncompressed = total_uncompressed
                .checked_add(chunk.uncompressed_lengths[row] as usize)
                .ok_or_else(|| vortex_error::vortex_err!("FSST length overflow"))?;
        }
        let capacity = total_uncompressed
            .checked_add(FSST_DECODE_SLACK)
            .ok_or_else(|| vortex_error::vortex_err!("FSST allocation overflow"))?;
        let mut out_buf = ByteBufferMut::with_capacity(capacity);
        let decompressor = chunk.table.decompressor();
        let src =
            &chunk.compressed_bytes[chunk.offsets[0] as usize..chunk.offsets[row_count] as usize];
        let write_pos = decompressor.decompress_into(src, out_buf.spare_capacity_mut());
        vortex_ensure!(
            write_pos == total_uncompressed,
            "FSST decoded length mismatch"
        );
        // SAFETY: `decompress_into` initialized the first `write_pos` bytes.
        unsafe { out_buf.set_len(write_pos) };
        let frozen: ByteBuffer = out_buf.freeze();
        let (buffers, views) = build_views(0, MAX_BUFFER_LEN, frozen, chunk.uncompressed_lengths);

        let raw_buf_slices: Vec<&[u8]> = buffers.iter().map(ByteBuffer::as_slice).collect();
        let view_slice: &[BinaryView] = views.as_slice();

        let mut cursor = valid_range.start;
        for &key in keys {
            if cursor >= valid_range.end {
                break;
            }
            let key_prefix = BinaryView::order_prefix_of(key);
            let key_head = BinaryView::head_of(key);

            let lo = ZoneGallop::partition_point_from(cursor, valid_range.end, |idx| {
                let v = &view_slice[idx];
                let ord = match v.order_prefix().cmp(&key_prefix) {
                    Ordering::Equal => v.bytes(&raw_buf_slices).cmp(key),
                    non_eq => non_eq,
                };
                match order.direction {
                    SortDirection::Ascending => ord == Ordering::Less,
                    SortDirection::Descending => ord == Ordering::Greater,
                }
            });
            cursor = lo;
            if lo < valid_range.end {
                let v0 = &view_slice[lo];
                if v0.head() == key_head && v0.bytes(&raw_buf_slices) == key {
                    let hi = ZoneGallop::partition_point_from(lo, valid_range.end, |idx| {
                        let v = &view_slice[idx];
                        v.head() == key_head && v.bytes(&raw_buf_slices) == key
                    });
                    runs.push(lo as u64..hi as u64);
                    cursor = hi;
                }
            }
        }

        let validity = if chunk.nulls.null_count == 0 {
            Validity::NonNullable
        } else {
            let slices = vec![(valid_range.start, valid_range.end)];
            Validity::from_mask(Mask::from_slices(row_count, slices), Nullability::Nullable)
        };
        let nullability = if chunk.nulls.null_count == 0 {
            Nullability::NonNullable
        } else {
            Nullability::Nullable
        };
        // SAFETY: `build_views` constructs valid views over `buffers` for `Binary` dtype.
        let decoded_view = unsafe {
            VarBinViewArray::new_unchecked(
                views,
                Arc::from(buffers),
                DType::Binary(nullability),
                validity,
            )
        };

        Ok((RowSet::from_ranges(runs), Some(decoded_view)))
    }

    #[inline]
    fn checked_fsst_row<'a>(chunk: &FsstChunk<'a>, row: usize) -> VortexResult<&'a [u8]> {
        let start = chunk.offsets[row] as usize;
        let end = chunk.offsets[row + 1] as usize;
        let bytes = chunk
            .compressed_bytes
            .get(start..end)
            .ok_or_else(|| vortex_error::vortex_err!("invalid FSST offsets at row {row}"))?;
        let mut codes = bytes.iter().copied();
        let mut len = 0u64;
        while let Some(code) = codes.next() {
            if code == FSST_ESCAPE_CODE {
                vortex_ensure!(codes.next().is_some(), "truncated FSST escape at row {row}");
                len += 1;
            } else {
                let width = chunk.table.padded_lengths[usize::from(code)];
                vortex_ensure!((1..=8).contains(&width), "invalid FSST symbol at row {row}");
                len += u64::from(width);
            }
        }
        vortex_ensure!(
            len == u64::from(chunk.uncompressed_lengths[row]),
            "invalid FSST length at row {row}"
        );
        Ok(bytes)
    }

    fn decode_fsst_single<'b>(
        chunk: &FsstChunk<'_>,
        row: usize,
        scratch: &'b mut Vec<u8>,
    ) -> VortexResult<&'b [u8]> {
        let u_len = chunk.uncompressed_lengths[row] as usize;
        let src = Self::checked_fsst_row(chunk, row)?;
        scratch.clear();
        scratch.reserve(u_len + FSST_DECODE_SLACK);
        let written = chunk
            .table
            .decompressor()
            .decompress_into(src, scratch.spare_capacity_mut());
        vortex_ensure!(
            written == u_len,
            "FSST row {row} decompressed {written} bytes, expected {u_len}"
        );
        // SAFETY: `decompress_into` initialized the first `written` bytes of `scratch`.
        unsafe { scratch.set_len(written) };
        Ok(scratch.as_slice())
    }
}
