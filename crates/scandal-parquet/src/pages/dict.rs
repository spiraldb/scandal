//! Native Parquet `DICTIONARY_PAGE` + `RLE_DICTIONARY` / `PLAIN_DICTIONARY` -> Vortex `DictArray`
//! decoder, with lazy UTF-8 validation **only** on dictionary entries referenced by surviving
//! non-null codes (`#151`, `#152`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::page::Page;
use parquet::schema::types::ColumnDescPtr;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{DictArray, PrimitiveArray, VarBinView, VarBinViewArray};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{Buffer, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use super::hybrid_codes::{DefLevelSplitter, HybridRleDecoder, PageValidity};
use super::plain::PlainDecoder;

/// Decoded Parquet dictionary value table for a single ColumnChunk, shared across data pages.
///
/// For `DType::Utf8`, holds the raw zero-copy `ByteBuffer` + `Buffer<BinaryView>` without eagerly
/// validating UTF-8 on unreferenced dictionary entries!
#[derive(Debug)]
pub enum DecodedDictValues {
    /// Non-Utf8 dictionary values (or empty dictionary dummy slot) already in canonical Vortex form.
    Ready { array: ArrayRef, logical_len: usize },
    /// Deferred-UTF-8 `BYTE_ARRAY` dictionary: `views` borrow `backing` (`buffer_index = 0`).
    /// When `all_utf8_validated` becomes `true`, all entries are known valid UTF-8 and can share
    /// `cached_utf8` across pages without re-checking!
    DeferredUtf8 {
        raw_bytes: Bytes,
        backing: Arc<[ByteBuffer]>,
        views: Buffer<BinaryView>,
        slices: Vec<std::ops::Range<usize>>,
        all_utf8_validated: AtomicBool,
    },
}

impl DecodedDictValues {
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

    /// Borrows the canonical non-UTF8 dictionary `ArrayRef` when in `Self::Ready` state.
    #[inline]
    #[must_use]
    pub const fn ready_array(&self) -> Option<&ArrayRef> {
        match self {
            Self::Ready { array, .. } => Some(array),
            Self::DeferredUtf8 { .. } => None,
        }
    }

    /// Returns `true` iff [`Self::resolve_values_for_codes`] requires the list of referenced
    /// `present_codes` (`DeferredUtf8` whose entries have not yet all passed UTF-8 validation).
    #[inline]
    #[must_use]
    pub fn needs_present_codes_for_validation(&self) -> bool {
        match self {
            Self::Ready { .. } => false,
            Self::DeferredUtf8 {
                views,
                all_utf8_validated,
                ..
            } => !views.is_empty() && !all_utf8_validated.load(Ordering::Acquire),
        }
    }

    /// Returns `(views, optional_backing_buffer_0)` when all dictionary entries are valid
    /// `BinaryView`s (covering both validated `DeferredUtf8` and `Ready` `DType::Binary`
    /// `VarBinViewArray`s with `<= 1` host backing buffer).
    #[must_use]
    pub fn try_all_valid_views(&self) -> Option<(Buffer<BinaryView>, Option<ByteBuffer>)> {
        match self {
            Self::Ready { array, logical_len } => {
                let vbv = array.as_opt::<VarBinView>()?;
                let bufs = vbv.data_buffers();
                if bufs.len() > 1 {
                    return None;
                }
                let backing_0 = match bufs.first() {
                    Some(h) => Some(h.as_host_opt()?.clone()),
                    None => None,
                };
                let views = vbv.views();
                if *logical_len > views.len() {
                    return None;
                }
                Some((Buffer::copy_from(&views[..*logical_len]), backing_0))
            }
            Self::DeferredUtf8 {
                raw_bytes,
                backing,
                views,
                all_utf8_validated,
                ..
            } => {
                let dict_len = views.len();
                if dict_len == 0 {
                    return Some((views.clone(), backing.first().cloned()));
                }
                if all_utf8_validated.load(Ordering::Acquire) {
                    return Some((views.clone(), backing.first().cloned()));
                }
                if PlainDecoder::validate_plain_utf8(raw_bytes, dict_len).is_ok() {
                    all_utf8_validated.store(true, Ordering::Release);
                    Some((views.clone(), backing.first().cloned()))
                } else {
                    None
                }
            }
        }
    }

    /// Returns `(views, backing)` when all dictionary entries are valid UTF-8 (validating once and
    /// caching `all_utf8_validated`), or `None` if an unreferenced entry contains invalid UTF-8 so
    /// the caller can fall back to per-code validation.
    #[must_use]
    pub fn try_all_valid_utf8_views(&self) -> Option<(&[BinaryView], &Arc<[ByteBuffer]>)> {
        match self {
            Self::Ready { .. } => None,
            Self::DeferredUtf8 {
                raw_bytes,
                backing,
                views,
                all_utf8_validated,
                ..
            } => {
                let dict_len = views.len();
                if dict_len == 0 {
                    return Some((views.as_slice(), backing));
                }
                if all_utf8_validated.load(Ordering::Acquire) {
                    return Some((views.as_slice(), backing));
                }
                if PlainDecoder::validate_plain_utf8(raw_bytes, dict_len).is_ok() {
                    all_utf8_validated.store(true, Ordering::Release);
                    Some((views.as_slice(), backing))
                } else {
                    None
                }
            }
        }
    }

    /// Resolves a Vortex `ArrayRef` of `DType` (non-nullable) suitable for `DictArray::try_new(codes, values)`
    /// given the `present_codes` referenced by a page or `RowSet`-filtered batch!
    ///
    /// - For `DeferredUtf8`:
    ///   - If `all_utf8_validated` is already `true`, constructs `VarBinViewArray` (`Utf8`) in $O(1)$!
    ///   - If `present_codes.len() * 2 >= dict_len` (dense reference), bulk-validates the entire
    ///     `PLAIN` buffer once (`PlainDecoder::validate_plain_utf8`) and sets `all_utf8_validated = true`!
    ///   - Otherwise (sparse / selective `RowSet`!), validates UTF-8 **only** on the dictionary
    ///     indices actually appearing in `present_codes`, masking unreferenced entries to `""`
    ///     (`BinaryView::default()`) so unreferenced invalid-UTF-8 entries never fail or cost CPU!
    pub fn resolve_values_for_codes(&self, present_codes: &[u32]) -> VortexResult<ArrayRef> {
        match self {
            Self::Ready { array, .. } => Ok(array.clone()),
            Self::DeferredUtf8 {
                raw_bytes,
                backing,
                views,
                slices,
                all_utf8_validated,
            } => {
                let dict_len = views.len();
                let utf8_dt = DType::Utf8(Nullability::NonNullable);
                if dict_len == 0 {
                    // Empty dict (only valid when `present_codes.is_empty()`): emit 1-element dummy `""`
                    // so `DictArray` stays non-empty if nullable null-only codes reference slot 0.
                    let mut dummy = BufferMut::<BinaryView>::with_capacity(1);
                    dummy.push(BinaryView::default());
                    // SAFETY: empty ASCII view is valid UTF-8.
                    return Ok(unsafe {
                        VarBinViewArray::new_unchecked(
                            dummy.freeze(),
                            Arc::from([] as [ByteBuffer; 0]),
                            utf8_dt,
                            Validity::NonNullable,
                        )
                    }
                    .into_array());
                }

                if all_utf8_validated.load(Ordering::Acquire) {
                    // SAFETY: all views in `self.views` were validated as UTF-8.
                    return Ok(unsafe {
                        VarBinViewArray::new_unchecked(
                            views.clone(),
                            Arc::clone(backing),
                            utf8_dt,
                            Validity::NonNullable,
                        )
                    }
                    .into_array());
                }

                // Dense fast path: validate entire PLAIN buffer in bulk if >= 50% of dict size is probed,
                // falling back to exact referenced-code check only if an unreferenced entry has bad UTF-8!
                if present_codes.len().saturating_mul(2) >= dict_len
                    && PlainDecoder::validate_plain_utf8(raw_bytes, dict_len).is_ok()
                {
                    all_utf8_validated.store(true, Ordering::Release);
                    // SAFETY: `validate_plain_utf8` verified all `dict_len` entries are valid UTF-8.
                    return Ok(unsafe {
                        VarBinViewArray::new_unchecked(
                            views.clone(),
                            Arc::clone(backing),
                            utf8_dt,
                            Validity::NonNullable,
                        )
                    }
                    .into_array());
                }

                // Sparse / selective UTF-8 validation: check ONLY referenced dictionary codes!
                let mut referenced = vec![false; dict_len];
                for &code in present_codes {
                    let idx = usize::try_from(code).unwrap_or(usize::MAX);
                    if let Some(flag) = referenced.get_mut(idx)
                        && !*flag
                    {
                        *flag = true;
                        let span = &slices[idx];
                        vortex_ensure!(
                            PlainDecoder::is_valid_utf8_slice(&raw_bytes[span.clone()]),
                            "Invalid UTF-8 in referenced Parquet dictionary entry {idx}"
                        );
                    }
                }

                // Build a view buffer retaining validated views and zeroing unreferenced ones so
                // `VarBinViewArray` (`Utf8`) strictly upholds Vortex's UTF-8 invariant on all slots!
                let view_slice = views.as_slice();
                let mut filtered_views = BufferMut::<BinaryView>::with_capacity(dict_len);
                for (idx, &is_ref) in referenced.iter().enumerate() {
                    if is_ref {
                        filtered_views.push(view_slice[idx]);
                    } else {
                        filtered_views.push(BinaryView::default());
                    }
                }
                // SAFETY: every `is_ref` view passed `std::str::from_utf8`, and unreferenced slots
                // hold `BinaryView::default()` (`""`).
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
        }
    }

    /// Forces full UTF-8 validation on all dictionary entries (used by standalone `Plan::Dict::values`
    /// when codes are decoded separately in `Plan::Dict::codes`).
    pub fn into_eager_array(self) -> VortexResult<ArrayRef> {
        match self {
            Self::Ready { array, .. } => Ok(array),
            Self::DeferredUtf8 {
                raw_bytes,
                backing,
                views,
                all_utf8_validated,
                ..
            } => {
                let dict_len = views.len();
                let utf8_dt = DType::Utf8(Nullability::NonNullable);
                if dict_len == 0 {
                    let mut dummy = BufferMut::<BinaryView>::with_capacity(1);
                    dummy.push(BinaryView::default());
                    // SAFETY: empty ASCII view is valid UTF-8.
                    return Ok(unsafe {
                        VarBinViewArray::new_unchecked(
                            dummy.freeze(),
                            Arc::from([] as [ByteBuffer; 0]),
                            utf8_dt,
                            Validity::NonNullable,
                        )
                    }
                    .into_array());
                }
                if !all_utf8_validated.load(Ordering::Acquire) {
                    PlainDecoder::validate_plain_utf8(&raw_bytes, dict_len)?;
                    all_utf8_validated.store(true, Ordering::Release);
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
        let valid_enc = matches!(encoding, Encoding::PLAIN | Encoding::PLAIN_DICTIONARY);
        vortex_ensure!(
            valid_enc,
            "Unsupported Parquet dictionary page encoding {encoding:?}"
        );

        let dict_len = usize::try_from(*num_values)
            .map_err(|e| vortex_err!("Dictionary num_values overflow: {e}"))?;
        let non_null_dt = target_dtype.as_nonnullable();

        if descr.physical_type() == PhysicalType::BYTE_ARRAY && non_null_dt.is_utf8() {
            let (views, slices) = Self::parse_plain_byte_views_and_spans(buf, dict_len)?;
            let backing: Arc<[ByteBuffer]> = Arc::from([ByteBuffer::from(buf.clone())]);
            return Ok(DecodedDictValues::DeferredUtf8 {
                raw_bytes: buf.clone(),
                backing,
                views,
                slices,
                all_utf8_validated: AtomicBool::new(false),
            });
        }

        if dict_len == 0 {
            // Create 1 dummy zero entry so all-null pages (`codes = [0], validity = [false]`) can still
            // form a valid Vortex `DictArray` without out-of-bounds code checks!
            let dummy = Self::one_zero_value_array(descr, &non_null_dt)?;
            return Ok(DecodedDictValues::Ready {
                array: dummy,
                logical_len: 0,
            });
        }

        let array = PlainDecoder::decode_values_with_validity(
            Encoding::PLAIN,
            descr.physical_type(),
            descr.type_length(),
            buf,
            &PageValidity::NonNullable(dict_len),
            &non_null_dt,
        )?;
        Ok(DecodedDictValues::Ready {
            array,
            logical_len: dict_len,
        })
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

    /// Decodes **only** the `u32` dictionary codes (`PrimitiveArray`) of a dictionary-encoded data page,
    /// used by `Plan::Dict::codes` (`ParquetDictCodesLeaf`) without materializing dictionary values!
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

    fn parse_plain_byte_views_and_spans(
        buffer: &[u8],
        count: usize,
    ) -> VortexResult<(Buffer<BinaryView>, Vec<std::ops::Range<usize>>)> {
        let mut views = BufferMut::<BinaryView>::with_capacity(count);
        let mut spans = Vec::with_capacity(count);
        let mut cursor = 0usize;
        for _ in 0..count {
            let Some(len_bytes) = buffer.get(cursor..cursor + 4) else {
                vortex_bail!("Truncated BYTE_ARRAY dictionary length at {cursor}");
            };
            let raw_len =
                u32::from_le_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]]);
            let size = usize::try_from(raw_len)
                .map_err(|e| vortex_err!("Dictionary item length overflow: {e}"))?;
            let start = cursor + 4;
            let end = start
                .checked_add(size)
                .ok_or_else(|| vortex_err!("Dictionary item end overflow"))?;
            vortex_ensure!(
                end <= buffer.len(),
                "Truncated BYTE_ARRAY dictionary payload at {start}..{end}"
            );
            vortex_ensure!(u32::try_from(start).is_ok(), "Dictionary offset > u32::MAX");
            views.push(PlainDecoder::make_binary_view_inline(
                buffer, start, size, raw_len, 0,
            ));
            spans.push(start..end);
            cursor = end;
        }
        Ok((views.freeze(), spans))
    }

    fn one_zero_value_array(descr: &ColumnDescPtr, non_null_dt: &DType) -> VortexResult<ArrayRef> {
        if descr.physical_type() == PhysicalType::FIXED_LEN_BYTE_ARRAY {
            let width = usize::try_from(descr.type_length()).unwrap_or(16).max(1);
            let zero_vec = Bytes::from(vec![0u8; width]);
            return PlainDecoder::decode_values_with_validity(
                Encoding::PLAIN,
                PhysicalType::FIXED_LEN_BYTE_ARRAY,
                descr.type_length(),
                &zero_vec,
                &PageValidity::NonNullable(1),
                non_null_dt,
            );
        }
        let zero_bytes = Bytes::from_static(&[0u8; 32]);
        match non_null_dt {
            DType::Bool(_) => PlainDecoder::decode_values_with_validity(
                Encoding::PLAIN,
                PhysicalType::BOOLEAN,
                0,
                &zero_bytes,
                &PageValidity::NonNullable(1),
                non_null_dt,
            ),
            DType::Primitive(p, _) => {
                let phys = match p {
                    vortex_array::dtype::PType::F32 => PhysicalType::FLOAT,
                    vortex_array::dtype::PType::F64 => PhysicalType::DOUBLE,
                    other if other.byte_width() == 8 => PhysicalType::INT64,
                    _ => PhysicalType::INT32,
                };
                PlainDecoder::decode_values_with_validity(
                    Encoding::PLAIN,
                    phys,
                    0,
                    &zero_bytes,
                    &PageValidity::NonNullable(1),
                    non_null_dt,
                )
            }
            DType::Decimal(..) => PlainDecoder::decode_values_with_validity(
                Encoding::PLAIN,
                PhysicalType::FIXED_LEN_BYTE_ARRAY,
                16,
                &zero_bytes,
                &PageValidity::NonNullable(1),
                non_null_dt,
            ),
            DType::Binary(_) | DType::Utf8(_) => PlainDecoder::decode_values_with_validity(
                Encoding::PLAIN,
                PhysicalType::BYTE_ARRAY,
                0,
                &zero_bytes,
                &PageValidity::NonNullable(1),
                non_null_dt,
            ),
            DType::Extension(ext) => {
                let inner = Self::one_zero_value_array(descr, ext.storage_dtype())?;
                Ok(vortex_array::arrays::ExtensionArray::try_new(ext.clone(), inner)?.into_array())
            }
            other => vortex_bail!("Unsupported empty dictionary value DType {other}"),
        }
    }
}
