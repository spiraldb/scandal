//! Native Parquet `DICTIONARY_PAGE` + `RLE_DICTIONARY` / `PLAIN_DICTIONARY` -> Vortex `DictArray`
//! decoder, with lazy UTF-8 validation **only** on dictionary entries referenced by surviving
//! non-null codes (`#151`, `#152`).

use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::page::Page;
use parquet::schema::types::ColumnDescPtr;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{DictArray, PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{Buffer, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use super::hybrid_codes::{DefLevelSplitter, HybridRleDecoder, PageValidity};
use super::plain::PlainDecoder;

const UTF8_BULK_UNCHECKED: u8 = 0;
const UTF8_BULK_ALL_VALID: u8 = 1;
const UTF8_BULK_FAILED: u8 = 2;

/// Decoded Parquet dictionary value table for a single ColumnChunk, shared across data pages.
///
/// For `DType::Utf8`, holds the raw zero-copy `ByteBuffer` + `Buffer<BinaryView>` without eagerly
/// validating UTF-8 on unreferenced dictionary entries!
#[derive(Debug)]
pub enum DecodedDictValues {
    /// Non-Utf8 dictionary values (or empty dictionary dummy slot) already in canonical Vortex form.
    Ready { array: ArrayRef, logical_len: usize },
    /// Deferred-UTF-8 `BYTE_ARRAY` dictionary: `views` borrow `backing` (`buffer_index = 0`).
    /// Once every entry is proven valid UTF-8, `cached_utf8` caches a single shared `ArrayRef` so
    /// `values.addr()` remains stable across intra-RG morsels.
    DeferredUtf8 {
        raw_bytes: Bytes,
        backing: Arc<[ByteBuffer]>,
        views: Buffer<BinaryView>,
        validated: Box<[AtomicU64]>,
        bulk_state: AtomicU8,
        cached_utf8: OnceLock<ArrayRef>,
    },
}

impl DecodedDictValues {
    /// Borrows the raw bytes referenced by `view` against `raw_bytes`.
    #[inline]
    pub(crate) fn view_bytes<'a>(view: &'a BinaryView, raw_bytes: &'a [u8]) -> &'a [u8] {
        if view.is_inlined() {
            view.as_inlined().value()
        } else {
            let v = view.as_view();
            let s = v.offset as usize;
            &raw_bytes[s..s + v.size as usize]
        }
    }

    /// Number of logical dictionary entries in the Parquet `DICTIONARY_PAGE`.
    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Ready { logical_len, .. } => *logical_len,
            Self::DeferredUtf8 { views, .. } => views.len(),
        }
    }

    /// Returns `true` if the dictionary has zero entries.
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns `true` iff [`Self::resolve_values_for_codes`] requires the list of referenced
    /// `present_codes` (`DeferredUtf8` whose entries have not yet all passed UTF-8 validation).
    #[inline]
    #[must_use]
    pub fn needs_present_codes_for_validation(&self) -> bool {
        match self {
            Self::Ready { .. } => false,
            Self::DeferredUtf8 {
                views, cached_utf8, ..
            } => !views.is_empty() && cached_utf8.get().is_none(),
        }
    }

    /// Attempts the dense full-dictionary UTF-8 validation fast path without requiring callers
    /// to collect a `present_codes` slice first.
    ///
    /// Returns `Some(array)` if `self` is already resolved or if `present_count * 2 >= self.len()`
    /// and bulk UTF-8 validation succeeds (populating `cached_utf8` for stable `values.addr()`).
    pub fn try_resolve_dense(&self, present_count: usize) -> Option<ArrayRef> {
        match self {
            Self::Ready { array, .. } => Some(array.clone()),
            Self::DeferredUtf8 {
                raw_bytes,
                backing,
                views,
                bulk_state,
                cached_utf8,
                ..
            } => {
                if let Some(cached) = cached_utf8.get() {
                    return Some(cached.clone());
                }
                let dict_len = views.len();
                let utf8_dt = DType::Utf8(Nullability::NonNullable);
                if dict_len == 0 {
                    return Some(
                        cached_utf8
                            .get_or_init(|| Self::empty_utf8_dummy(utf8_dt))
                            .clone(),
                    );
                }
                if present_count.saturating_mul(2) >= dict_len
                    && bulk_state.load(Ordering::Acquire) == UTF8_BULK_UNCHECKED
                {
                    if PlainDecoder::validate_plain_utf8(raw_bytes, dict_len).is_ok() {
                        bulk_state.store(UTF8_BULK_ALL_VALID, Ordering::Release);
                        let arr = cached_utf8.get_or_init(|| {
                            // SAFETY: `validate_plain_utf8` verified all `dict_len` entries.
                            unsafe {
                                VarBinViewArray::new_unchecked(
                                    views.clone(),
                                    Arc::clone(backing),
                                    utf8_dt,
                                    Validity::NonNullable,
                                )
                            }
                            .into_array()
                        });
                        return Some(arr.clone());
                    }
                    bulk_state.store(UTF8_BULK_FAILED, Ordering::Release);
                }
                None
            }
        }
    }

    fn empty_utf8_dummy(utf8_dt: DType) -> ArrayRef {
        let mut dummy = BufferMut::<BinaryView>::with_capacity(1);
        dummy.push(BinaryView::default());
        // SAFETY: empty ASCII view is valid UTF-8.
        unsafe {
            VarBinViewArray::new_unchecked(
                dummy.freeze(),
                Arc::from([] as [ByteBuffer; 0]),
                utf8_dt,
                Validity::NonNullable,
            )
        }
        .into_array()
    }

    /// Resolves a Vortex `ArrayRef` of `DType` (non-nullable) suitable for `DictArray::try_new(codes, values)`
    /// given the `present_codes` referenced by a page or `RowSet`-filtered batch!
    ///
    /// - For `DeferredUtf8`:
    ///   - If `cached_utf8` is populated, returns a cheap `Arc` clone preserving `values.addr()`!
    ///   - If `present_codes.len() * 2 >= dict_len` (dense reference), bulk-validates the entire
    ///     `PLAIN` buffer once (`PlainDecoder::validate_plain_utf8`) and caches `cached_utf8`!
    ///   - Otherwise (sparse / selective `RowSet`!), validates UTF-8 **only** on dictionary
    ///     indices not yet recorded in the persistent `validated` bitset, masking unvalidated
    ///     entries to `""` (`BinaryView::default()`). If every entry has become validated,
    ///     promotes to `cached_utf8`!
    pub fn resolve_values_for_codes(&self, present_codes: &[u32]) -> VortexResult<ArrayRef> {
        if let Some(arr) = self.try_resolve_dense(present_codes.len()) {
            return Ok(arr);
        }
        let Self::DeferredUtf8 {
            raw_bytes,
            backing,
            views,
            validated,
            bulk_state,
            cached_utf8,
        } = self
        else {
            unreachable!("Ready handled by try_resolve_dense")
        };

        let dict_len = views.len();
        let utf8_dt = DType::Utf8(Nullability::NonNullable);
        let view_slice = views.as_slice();

        // Sparse / selective UTF-8 validation: check ONLY referenced dictionary codes not yet
        // marked valid in the persistent per-entry bitset.
        for &code in present_codes {
            let idx = usize::try_from(code).unwrap_or(usize::MAX);
            if idx < dict_len {
                let (word, bit) = (idx >> 6, 1u64 << (idx & 63));
                if (validated[word].load(Ordering::Relaxed) & bit) == 0 {
                    let slice = Self::view_bytes(&view_slice[idx], raw_bytes);
                    vortex_ensure!(
                        PlainDecoder::is_valid_utf8_slice(slice),
                        "Invalid UTF-8 in referenced Parquet dictionary entry {idx}"
                    );
                    validated[word].fetch_or(bit, Ordering::Relaxed);
                }
            }
        }

        // Check if every dictionary entry is now validated; if so, promote directly to `cached_utf8`
        // without allocating a filtered view buffer.
        let full_words = dict_len >> 6;
        let rem_bits = dict_len & 63;
        let all_words_valid = validated[..full_words]
            .iter()
            .all(|w| w.load(Ordering::Relaxed) == !0u64)
            && (rem_bits == 0 || {
                let tail_mask = (1u64 << rem_bits) - 1;
                (validated[full_words].load(Ordering::Relaxed) & tail_mask) == tail_mask
            });
        if all_words_valid {
            bulk_state.store(UTF8_BULK_ALL_VALID, Ordering::Release);
            let arr = cached_utf8.get_or_init(|| {
                // SAFETY: every entry in `0..dict_len` passed UTF-8 validation above.
                unsafe {
                    VarBinViewArray::new_unchecked(
                        views.clone(),
                        Arc::clone(backing),
                        utf8_dt,
                        Validity::NonNullable,
                    )
                }
                .into_array()
            });
            return Ok(arr.clone());
        }

        // Build a view buffer retaining validated views and zeroing unvalidated ones using a
        // 64-bit word loop so `VarBinViewArray` (`Utf8`) strictly upholds Vortex's UTF-8 invariant.
        let mut filtered_views = BufferMut::<BinaryView>::with_capacity(dict_len);
        for (word_idx, atom) in validated[..full_words].iter().enumerate() {
            let mut w = atom.load(Ordering::Relaxed);
            let base = word_idx << 6;
            if w == !0u64 {
                filtered_views.extend_from_slice(&view_slice[base..base + 64]);
            } else if w == 0 {
                filtered_views.push_n(BinaryView::default(), 64);
            } else {
                let dst_base = filtered_views.len();
                let dst = &mut filtered_views.spare_capacity_mut()[..64];
                for (i, slot) in dst.iter_mut().enumerate() {
                    slot.write(if (w & 1) != 0 {
                        view_slice[base + i]
                    } else {
                        BinaryView::default()
                    });
                    w >>= 1;
                }
                // SAFETY: all 64 slots initialized above.
                unsafe { filtered_views.set_len(dst_base + 64) };
            }
        }
        if rem_bits > 0 {
            let mut w = validated[full_words].load(Ordering::Relaxed);
            let base = full_words << 6;
            for i in 0..rem_bits {
                filtered_views.push(if (w & 1) != 0 {
                    view_slice[base + i]
                } else {
                    BinaryView::default()
                });
                w >>= 1;
            }
        }
        // SAFETY: every retained view passed UTF-8 validation and unvalidated slots hold `""`.
        Ok(unsafe {
            VarBinViewArray::new_unchecked(
                filtered_views.freeze(),
                Arc::clone(backing),
                utf8_dt,
                Validity::NonNullable,
            )
        }
        .into_array())
    }

    /// Consumes a decoded dictionary, validating any deferred UTF-8 entries.
    pub fn into_eager_array(self) -> VortexResult<ArrayRef> {
        match self {
            Self::Ready { array, .. } => Ok(array),
            Self::DeferredUtf8 {
                raw_bytes,
                backing,
                views,
                bulk_state,
                cached_utf8,
                ..
            } => {
                if let Some(cached) = cached_utf8.into_inner() {
                    return Ok(cached);
                }
                let dict_len = views.len();
                let utf8_dt = DType::Utf8(Nullability::NonNullable);
                if dict_len == 0 {
                    return Ok(Self::empty_utf8_dummy(utf8_dt));
                }
                if bulk_state.load(Ordering::Acquire) != UTF8_BULK_ALL_VALID {
                    PlainDecoder::validate_plain_utf8(&raw_bytes, dict_len)?;
                }
                // SAFETY: all `dict_len` entries validated above.
                Ok(unsafe {
                    VarBinViewArray::new_unchecked(views, backing, utf8_dt, Validity::NonNullable)
                }
                .into_array())
            }
        }
    }
}

/// Native Parquet dictionary & `RLE_DICTIONARY` -> Vortex `DictArray` decoder.
#[derive(Debug, Default)]
pub struct ParquetDictDecoder;

impl ParquetDictDecoder {
    /// Decodes a decompressed `Page::DictionaryPage` directly into [`DecodedDictValues`].
    ///
    /// Note: Legacy writers sometimes tag dictionary headers with `Encoding::PLAIN_DICTIONARY`,
    /// even though dictionary value payloads are always `Encoding::PLAIN`.
    pub fn decode_dictionary_page(
        dict_page: &Page,
        descr: &ColumnDescPtr,
        target_dtype: &DType,
    ) -> VortexResult<DecodedDictValues> {
        let (buf, dict_len) = Self::dictionary_payload(dict_page)?;
        let non_null_dt = target_dtype.as_nonnullable();

        if descr.physical_type() == PhysicalType::BYTE_ARRAY && non_null_dt.is_utf8() {
            let mut views = BufferMut::<BinaryView>::with_capacity(dict_len);
            PlainDecoder::append_plain_views_fused(
                buf,
                &PageValidity::NonNullable(dict_len),
                0,
                false,
                &mut views,
            )?;
            let backing: Arc<[ByteBuffer]> = Arc::from([ByteBuffer::from(buf.clone())]);
            let validated = (0..dict_len.div_ceil(64))
                .map(|_| AtomicU64::new(0))
                .collect();
            return Ok(DecodedDictValues::DeferredUtf8 {
                raw_bytes: buf.clone(),
                backing,
                views: views.freeze(),
                validated,
                bulk_state: AtomicU8::new(UTF8_BULK_UNCHECKED),
                cached_utf8: OnceLock::new(),
            });
        }

        Ok(DecodedDictValues::Ready {
            array: Self::decode_values(buf, dict_len, descr, &non_null_dt)?,
            logical_len: dict_len,
        })
    }

    /// Standalone values leaves require every entry. Build and validate string
    /// views in one pass without allocating the deferred decoder's span table.
    pub(super) fn decode_eager_values(
        page: &Page,
        descr: &ColumnDescPtr,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        let (buf, len) = Self::dictionary_payload(page)?;
        Self::decode_values(buf, len, descr, &dtype.as_nonnullable())
    }

    pub(super) fn dictionary_payload(dict_page: &Page) -> VortexResult<(&Bytes, usize)> {
        let Page::DictionaryPage {
            buf,
            num_values,
            encoding,
            ..
        } = dict_page
        else {
            vortex_bail!(
                "Expected Page::DictionaryPage, got {:?}",
                dict_page.page_type()
            );
        };
        #[allow(deprecated)]
        // parquet-rs also accepts writers that label the dictionary with its data-page encoding.
        let valid_enc = matches!(
            encoding,
            Encoding::PLAIN | Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY
        );
        vortex_ensure!(
            valid_enc,
            "Unsupported Parquet dictionary page encoding {encoding:?}"
        );

        let dict_len = usize::try_from(*num_values)
            .map_err(|e| vortex_err!("Dictionary num_values overflow: {e}"))?;
        Ok((buf, dict_len))
    }

    fn decode_values(
        buf: &Bytes,
        dict_len: usize,
        descr: &ColumnDescPtr,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        if dict_len == 0 {
            // All-null pages still need a valid slot for the placeholder code.
            return Self::one_zero_value_array(descr, dtype);
        }
        PlainDecoder::decode_present_values(
            Encoding::PLAIN,
            descr.physical_type(),
            descr.type_length(),
            buf,
            dict_len,
            dtype,
        )
    }

    /// Decodes a dictionary-encoded data page (`RLE_DICTIONARY` or `PLAIN_DICTIONARY`) directly into
    /// a native Vortex [`DictArray`] (`ArrayRef`).
    pub fn decode_data_page(
        data_page: &Page,
        descr: &ColumnDescPtr,
        dict: &DecodedDictValues,
        target_dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        #[allow(deprecated)]
        let is_dict_enc = matches!(
            data_page.encoding(),
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
        );
        vortex_ensure!(
            is_dict_enc,
            "Expected dictionary-encoded data page, got {:?}",
            data_page.encoding()
        );

        let (encoded_codes, page_valid) =
            DefLevelSplitter::split_flat_page(data_page, descr.max_def_level())?;
        let present = page_valid.present_count();
        let present_codes: Buffer<u32> = if present == 0 {
            Buffer::empty()
        } else {
            let (&bit_width, code_stream) = encoded_codes.split_first().ok_or_else(|| {
                vortex_err!("Empty Parquet dictionary code stream (missing bit_width)")
            })?;
            HybridRleDecoder::decode_u32_checked(code_stream, bit_width, present, Some(dict.len()))?
        };

        let values = dict.resolve_values_for_codes(present_codes.as_slice())?;
        let validity = page_valid.to_vortex_validity(target_dtype.is_nullable());
        let codes_buf = match &page_valid {
            PageValidity::NonNullable(_) | PageValidity::AllValid(_) => present_codes,
            PageValidity::Nullable {
                valid,
                present_count,
            } => {
                if *present_count == valid.len() {
                    present_codes
                } else {
                    PlainDecoder::scatter_slice(present_codes.as_slice(), &page_valid)
                }
            }
        };
        let codes_arr = PrimitiveArray::new(codes_buf, validity).into_array();
        Ok(DictArray::try_new(codes_arr, values)?.into_array())
    }

    /// Decodes a single page into `u32` codes without materializing dictionary values.
    pub fn decode_codes_only(
        data_page: &Page,
        descr: &ColumnDescPtr,
        dict_len: Option<usize>,
        nullable_codes: bool,
    ) -> VortexResult<ArrayRef> {
        let (encoded_codes, page_valid) =
            DefLevelSplitter::split_flat_page(data_page, descr.max_def_level())?;
        let present = page_valid.present_count();
        let present_codes: Buffer<u32> = if present == 0 {
            Buffer::empty()
        } else {
            let (&bit_width, code_stream) = encoded_codes
                .split_first()
                .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
            HybridRleDecoder::decode_u32_checked(code_stream, bit_width, present, dict_len)?
        };
        let validity = page_valid.to_vortex_validity(nullable_codes);
        let codes_buf = PlainDecoder::scatter_slice(present_codes.as_slice(), &page_valid);
        Ok(PrimitiveArray::new(codes_buf, validity).into_array())
    }

    fn one_zero_value_array(descr: &ColumnDescPtr, non_null_dt: &DType) -> VortexResult<ArrayRef> {
        if descr.physical_type() == PhysicalType::FIXED_LEN_BYTE_ARRAY
            && matches!(non_null_dt, DType::Binary(_))
        {
            let width = usize::try_from(descr.type_length()).unwrap_or(16).max(1);
            let zero_vec = Bytes::from(vec![0u8; width]);
            return PlainDecoder::decode_present_values(
                Encoding::PLAIN,
                PhysicalType::FIXED_LEN_BYTE_ARRAY,
                descr.type_length(),
                &zero_vec,
                1,
                non_null_dt,
            );
        }
        let scalar = vortex_array::scalar::Scalar::default_value(non_null_dt);
        Ok(vortex_array::arrays::ConstantArray::new(scalar, 1).into_array())
    }
}
