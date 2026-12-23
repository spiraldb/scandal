//! Sorted lookup over encoded pages. Probe comparisons borrow dictionary values.
use std::cmp::Ordering;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::page::Page;
use parquet::file::page_index::offset_index::PageLocation;
use scandal::kernel::{CompressedProbe, ParsedProbeKeys, SortOrder};
use scandal::plan::{KeySlice, ReadBuffers, RowSet};
use scandal::{NullsOrder, SortDirection};
use vortex_array::arrays::extension::{Extension, ExtensionArrayExt};
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_temporal::datetime::AnyTemporal;

use super::{ParquetColumnChunk, slice_range_pairs_from_read_buffers};
use crate::pages::decompress::SequentialPageStream;
use crate::pages::{
    DecodedDictValues, DefLevelSplitter, HybridRleDecoder, PageStream, PageValidity,
    ParquetDictDecoder, PlainDecoder, SparseChunkReader,
};

enum ProbeKeysRef<'a> {
    Signed(&'a [i64]),
    Unsigned(&'a [u64]),
    Float(&'a [f64]),
    Bytes(&'a [&'a [u8]]),
}

impl<'a> ProbeKeysRef<'a> {
    fn from_parsed(keys: &'a ParsedProbeKeys<'a>) -> Self {
        match keys {
            ParsedProbeKeys::Signed(k) => Self::Signed(k.as_slice()),
            ParsedProbeKeys::Unsigned(k) => Self::Unsigned(k.as_slice()),
            ParsedProbeKeys::Float(k) => Self::Float(k.as_slice()),
            ParsedProbeKeys::Bytes(k) => Self::Bytes(k.as_slice()),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Signed(k) => k.len(),
            Self::Unsigned(k) => k.len(),
            Self::Float(k) => k.len(),
            Self::Bytes(k) => k.len(),
        }
    }

    #[inline]
    fn slice(&self, range: Range<usize>) -> Self {
        match self {
            Self::Signed(k) => Self::Signed(&k[range]),
            Self::Unsigned(k) => Self::Unsigned(&k[range]),
            Self::Float(k) => Self::Float(&k[range]),
            Self::Bytes(k) => Self::Bytes(&k[range]),
        }
    }

    fn to_owned(&self) -> ParsedProbeKeys<'a> {
        match self {
            Self::Signed(k) => ParsedProbeKeys::Signed(k.to_vec()),
            Self::Unsigned(k) => ParsedProbeKeys::Unsigned(k.to_vec()),
            Self::Float(k) => ParsedProbeKeys::Float(k.to_vec()),
            Self::Bytes(k) => ParsedProbeKeys::Bytes(k.to_vec()),
        }
    }
}

enum PageKeyRange {
    AllNull,
    Unknown,
    Bounded {
        /// Keys strictly `<= v_first` (may match in pages `< mid`).
        left_end: usize,
        /// Keys in `[v_first ..= v_last]` (may match in page `mid`).
        mid_range: Range<usize>,
        /// Keys `>= v_last` (may match in pages `> mid`).
        right_start: usize,
    },
}

#[inline]
fn apply_dir(ord: Ordering, dir: SortDirection) -> Ordering {
    match dir {
        SortDirection::Ascending => ord,
        SortDirection::Descending => ord.reverse(),
    }
}

#[inline]
fn cmp_f64_ordered(a: f64, b: f64, dir: SortDirection) -> Ordering {
    let na = if a == 0.0 { 0.0 } else { a };
    let nb = if b == 0.0 { 0.0 } else { b };
    apply_dir(na.total_cmp(&nb), dir)
}

fn partition_ord<T: Ord + ?Sized>(
    keys: &[&T],
    first: &T,
    last: &T,
    dir: SortDirection,
) -> PageKeyRange {
    if apply_dir(first.cmp(last), dir) == Ordering::Greater {
        return PageKeyRange::Unknown;
    }
    let first_ge = keys.partition_point(|k| apply_dir((*k).cmp(first), dir) == Ordering::Less);
    let left_end = keys.partition_point(|k| apply_dir((*k).cmp(first), dir) != Ordering::Greater);
    let right_start = keys.partition_point(|k| apply_dir((*k).cmp(last), dir) == Ordering::Less);
    let mid_end = keys.partition_point(|k| apply_dir((*k).cmp(last), dir) != Ordering::Greater);
    PageKeyRange::Bounded {
        left_end,
        mid_range: first_ge..mid_end,
        right_start,
    }
}

fn partition_ord_copy<T: Ord + Copy>(
    keys: &[T],
    first: T,
    last: T,
    dir: SortDirection,
) -> PageKeyRange {
    if apply_dir(first.cmp(&last), dir) == Ordering::Greater {
        return PageKeyRange::Unknown;
    }
    let first_ge = keys.partition_point(|&k| apply_dir(k.cmp(&first), dir) == Ordering::Less);
    let left_end = keys.partition_point(|&k| apply_dir(k.cmp(&first), dir) != Ordering::Greater);
    let right_start = keys.partition_point(|&k| apply_dir(k.cmp(&last), dir) == Ordering::Less);
    let mid_end = keys.partition_point(|&k| apply_dir(k.cmp(&last), dir) != Ordering::Greater);
    PageKeyRange::Bounded {
        left_end,
        mid_range: first_ge..mid_end,
        right_start,
    }
}

fn partition_f64(keys: &[f64], first: f64, last: f64, dir: SortDirection) -> PageKeyRange {
    if first.is_nan() || last.is_nan() || cmp_f64_ordered(first, last, dir) == Ordering::Greater {
        return PageKeyRange::Unknown;
    }
    let first_ge = keys.partition_point(|&k| cmp_f64_ordered(k, first, dir) == Ordering::Less);
    let left_end = keys.partition_point(|&k| cmp_f64_ordered(k, first, dir) != Ordering::Greater);
    let right_start = keys.partition_point(|&k| cmp_f64_ordered(k, last, dir) == Ordering::Less);
    let mid_end = keys.partition_point(|&k| cmp_f64_ordered(k, last, dir) != Ordering::Greater);
    PageKeyRange::Bounded {
        left_end,
        mid_range: first_ge..mid_end,
        right_start,
    }
}

impl ParquetColumnChunk {
    pub(super) fn probe_window(
        &self,
        keys: &KeySlice<'_>,
        order: &SortOrder,
        bufs: &ReadBuffers,
    ) -> Option<VortexResult<RowSet>> {
        if self.col_descr.physical_type() == PhysicalType::INT96 {
            return None;
        }
        let storage_dtype = probe_storage_dtype(&self.dtype)?;
        let win_len = self
            .window_range
            .end
            .saturating_sub(self.window_range.start);
        if (keys.len == 0 && keys.data.is_empty()) || win_len == 0 {
            return Some(Ok(RowSet::empty()));
        }
        // The page kernels search complete pages. The input promises order
        // only within the logical window, so both edges must be page cuts.
        if self.window_range != (0..self.rg_rows) {
            let locs = self.page_locations.as_deref()?;
            for edge in [self.window_range.start, self.window_range.end] {
                if edge != 0
                    && edge != self.rg_rows
                    && locs
                        .binary_search_by_key(&i64::try_from(edge).ok()?, |p| p.first_row_index)
                        .is_err()
                {
                    return None;
                }
            }
        }
        Some(self.probe_sorted_inner(storage_dtype, keys, *order, win_len, bufs))
    }
}

impl ParquetColumnChunk {
    fn probe_sorted_inner(
        &self,
        storage_dtype: &DType,
        keys: &KeySlice<'_>,
        order: SortOrder,
        win_len: u64,
        bufs: &ReadBuffers,
    ) -> VortexResult<RowSet> {
        let parsed_keys = ParsedProbeKeys::parse(storage_dtype, keys)?;
        let keys_ref = ProbeKeysRef::from_parsed(&parsed_keys);
        if keys_ref.len() == 0 {
            return Ok(RowSet::empty());
        }
        let full_window = RowSet::from_range(0..win_len);
        let needed = self.planned_ranges(&full_window)?;
        let slices = slice_range_pairs_from_read_buffers(self.object_id, &needed, bufs)?;

        let reader = Arc::new(SparseChunkReader::from_slices(self.file_len, &slices)?);
        let sound_locs = self.page_locations.as_deref();

        let mut window_runs: Vec<Range<u64>> = Vec::new();
        let mut local_dict: Option<Arc<DecodedDictValues>> = self.state.values.get().cloned();

        if let Some(locs) = sound_locs {
            let first_p = locs
                .partition_point(|l| {
                    u64::try_from(l.first_row_index).unwrap_or(0) <= self.window_range.start
                })
                .saturating_sub(1);
            let mut window_pages: Vec<(&PageLocation, u64)> = Vec::new();
            for (off_i, loc) in locs[first_p..].iter().enumerate() {
                let p_idx = first_p + off_i;
                let p_start = u64::try_from(loc.first_row_index).unwrap_or(0);
                if p_start >= self.window_range.end {
                    break;
                }
                let p_end = locs
                    .get(p_idx + 1)
                    .and_then(|n| u64::try_from(n.first_row_index).ok())
                    .unwrap_or(self.rg_rows);
                if p_end <= self.window_range.start {
                    continue;
                }
                window_pages.push((loc, p_start));
            }

            if window_pages.len() >= 4 && keys_ref.len() < window_pages.len() {
                // Binary-search / divide-and-conquer across sorted indexed pages so sparse key
                // waves decompress O(min(P, K log P)) pages instead of O(P)!
                self.probe_indexed_pages_bisect(
                    &window_pages,
                    &keys_ref,
                    0..keys_ref.len(),
                    storage_dtype,
                    order,
                    &reader,
                    &mut local_dict,
                    &mut window_runs,
                )?;
            } else {
                for &(loc, p_start) in &window_pages {
                    let page = PageStream::indexed_page(
                        &reader,
                        &self.col_meta,
                        self.rg_rows,
                        loc,
                        self.boundary_page_cache.as_deref(),
                    )?;
                    let page_matched = self.probe_single_data_page(
                        &page,
                        storage_dtype,
                        &keys_ref,
                        order,
                        &reader,
                        &mut local_dict,
                    )?;
                    append_clipped_page_runs(
                        &page_matched,
                        p_start,
                        &self.window_range,
                        &mut window_runs,
                    );
                }
            }
        } else {
            let mut stream =
                SequentialPageStream::try_new(Arc::clone(&reader), &self.col_meta, self.rg_rows)?;
            let mut page_row_cursor = 0u64;

            while let Some(peek) = stream.peek_next()? {
                if peek.is_dictionary {
                    if local_dict.is_some() {
                        stream.skip_next()?;
                        continue;
                    }
                    let Some(dict_page) = stream.next_page()? else {
                        break;
                    };
                    let decoded = Arc::new(ParquetDictDecoder::decode_dictionary_page(
                        &dict_page,
                        &self.col_descr,
                        &self.dtype,
                    )?);
                    let _ = self.state.values.set(Arc::clone(&decoded));
                    local_dict = Some(decoded);
                    continue;
                }
                if page_row_cursor >= self.window_range.end {
                    break;
                }
                let p_start = page_row_cursor;
                let p_end = p_start.saturating_add(peek.num_rows);
                page_row_cursor = p_end;

                if p_end <= self.window_range.start {
                    stream.skip_next()?;
                    continue;
                }
                let Some(page) = stream.next_page()? else {
                    break;
                };
                let page_matched = self.probe_single_data_page(
                    &page,
                    storage_dtype,
                    &keys_ref,
                    order,
                    &reader,
                    &mut local_dict,
                )?;
                append_clipped_page_runs(
                    &page_matched,
                    p_start,
                    &self.window_range,
                    &mut window_runs,
                );
            }
        }

        Ok(RowSet::from_ranges(window_runs))
    }

    #[expect(clippy::too_many_arguments)]
    fn probe_indexed_pages_bisect(
        &self,
        pages: &[(&PageLocation, u64)],
        all_keys: &ProbeKeysRef<'_>,
        key_range: Range<usize>,
        storage_dtype: &DType,
        order: SortOrder,
        reader: &Arc<SparseChunkReader>,
        local_dict: &mut Option<Arc<DecodedDictValues>>,
        window_runs: &mut Vec<Range<u64>>,
    ) -> VortexResult<()> {
        if pages.is_empty() || key_range.is_empty() {
            return Ok(());
        }
        let mid = pages.len() / 2;
        let (loc, p_start) = pages[mid];
        let page = PageStream::indexed_page(
            reader,
            &self.col_meta,
            self.rg_rows,
            loc,
            self.boundary_page_cache.as_deref(),
        )?;
        let sub_keys = all_keys.slice(key_range.clone());
        let (val_bytes, page_valid) =
            DefLevelSplitter::split_flat_page(&page, self.col_descr.max_def_level())?;
        let present = page_valid.present_count();

        let partition = if present == 0 {
            PageKeyRange::AllNull
        } else {
            self.partition_keys_against_page(
                page.encoding(),
                &val_bytes,
                present,
                &sub_keys,
                order,
                reader,
                local_dict,
            )?
        };

        match partition {
            PageKeyRange::AllNull => match order.nulls {
                NullsOrder::First => {
                    self.probe_indexed_pages_bisect(
                        &pages[mid + 1..],
                        all_keys,
                        key_range,
                        storage_dtype,
                        order,
                        reader,
                        local_dict,
                        window_runs,
                    )?;
                }
                NullsOrder::Last => {
                    self.probe_indexed_pages_bisect(
                        &pages[..mid],
                        all_keys,
                        key_range,
                        storage_dtype,
                        order,
                        reader,
                        local_dict,
                        window_runs,
                    )?;
                }
            },
            PageKeyRange::Unknown => {
                self.probe_indexed_pages_bisect(
                    &pages[..mid],
                    all_keys,
                    key_range.clone(),
                    storage_dtype,
                    order,
                    reader,
                    local_dict,
                    window_runs,
                )?;
                let matched = self.probe_split_data_page(
                    page.encoding(),
                    &val_bytes,
                    page_valid,
                    storage_dtype,
                    &sub_keys,
                    order,
                    reader,
                    local_dict,
                )?;
                append_clipped_page_runs(&matched, p_start, &self.window_range, window_runs);
                self.probe_indexed_pages_bisect(
                    &pages[mid + 1..],
                    all_keys,
                    key_range,
                    storage_dtype,
                    order,
                    reader,
                    local_dict,
                    window_runs,
                )?;
            }
            PageKeyRange::Bounded {
                left_end,
                mid_range,
                right_start,
            } => {
                if left_end > 0 {
                    self.probe_indexed_pages_bisect(
                        &pages[..mid],
                        all_keys,
                        key_range.start..key_range.start + left_end,
                        storage_dtype,
                        order,
                        reader,
                        local_dict,
                        window_runs,
                    )?;
                }
                if !mid_range.is_empty() {
                    let mid_keys = sub_keys.slice(mid_range);
                    let matched = self.probe_split_data_page(
                        page.encoding(),
                        &val_bytes,
                        page_valid,
                        storage_dtype,
                        &mid_keys,
                        order,
                        reader,
                        local_dict,
                    )?;
                    append_clipped_page_runs(&matched, p_start, &self.window_range, window_runs);
                }
                if right_start < sub_keys.len() {
                    self.probe_indexed_pages_bisect(
                        &pages[mid + 1..],
                        all_keys,
                        key_range.start + right_start..key_range.end,
                        storage_dtype,
                        order,
                        reader,
                        local_dict,
                        window_runs,
                    )?;
                }
            }
        }
        Ok(())
    }

    #[expect(clippy::too_many_arguments)]
    fn partition_keys_against_page(
        &self,
        enc: Encoding,
        val_bytes: &Bytes,
        present: usize,
        keys: &ProbeKeysRef<'_>,
        order: SortOrder,
        reader: &Arc<SparseChunkReader>,
        local_dict: &mut Option<Arc<DecodedDictValues>>,
    ) -> VortexResult<PageKeyRange> {
        let dir = order.direction;
        if enc == Encoding::PLAIN {
            let phys = self.col_descr.physical_type();
            macro_rules! plain_bounds {
                ($ty:ty, $k:expr, $part:ident) => {{
                    let (values, _) = val_bytes.as_chunks::<{ size_of::<$ty>() }>();
                    vortex_ensure!(values.len() >= present, "Truncated PLAIN {phys:?} page");
                    let first = <$ty>::from_le_bytes(values[0]).into();
                    let last = <$ty>::from_le_bytes(values[present - 1]).into();
                    return Ok($part($k, first, last, dir));
                }};
            }
            match (phys, keys) {
                (PhysicalType::INT32, ProbeKeysRef::Signed(k)) => {
                    plain_bounds!(i32, k, partition_ord_copy)
                }
                (PhysicalType::INT32, ProbeKeysRef::Unsigned(k)) => {
                    plain_bounds!(u32, k, partition_ord_copy)
                }
                (PhysicalType::INT64, ProbeKeysRef::Signed(k)) => {
                    plain_bounds!(i64, k, partition_ord_copy)
                }
                (PhysicalType::INT64, ProbeKeysRef::Unsigned(k)) => {
                    plain_bounds!(u64, k, partition_ord_copy)
                }
                (PhysicalType::FLOAT, ProbeKeysRef::Float(k)) => {
                    plain_bounds!(f32, k, partition_f64)
                }
                (PhysicalType::DOUBLE, ProbeKeysRef::Float(k)) => {
                    plain_bounds!(f64, k, partition_f64)
                }
                (PhysicalType::FIXED_LEN_BYTE_ARRAY, ProbeKeysRef::Bytes(k)) => {
                    let width = usize::try_from(self.col_descr.type_length()).map_err(|e| {
                        vortex_err!(
                            "Invalid FIXED_LEN_BYTE_ARRAY length {}: {e}",
                            self.col_descr.type_length()
                        )
                    })?;
                    let need = present.checked_mul(width).ok_or_else(|| {
                        vortex_err!("PLAIN FIXED_LEN_BYTE_ARRAY byte len overflow")
                    })?;
                    vortex_ensure!(
                        val_bytes.len() >= need,
                        "Truncated PLAIN FIXED_LEN_BYTE_ARRAY page"
                    );
                    let first = &val_bytes[..width];
                    let last = &val_bytes[(present - 1) * width..present * width];
                    return Ok(partition_ord(k, first, last, dir));
                }
                _ => return Ok(PageKeyRange::Unknown),
            }
        }
        #[allow(deprecated)]
        if matches!(enc, Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY) {
            let dict = self.ensure_probe_dict(reader, local_dict)?;
            let (&bit_width, code_stream) = val_bytes.split_first().ok_or_else(|| {
                vortex_err!("Empty Parquet dictionary code stream (missing bit_width)")
            })?;
            let codes_buf = HybridRleDecoder::decode_u32_checked(
                code_stream,
                bit_width,
                present,
                Some(dict.len()),
            )?;
            let codes = codes_buf.as_slice();
            let first_idx = codes[0] as usize;
            let last_idx = codes[present - 1] as usize;
            return match (dict.as_ref(), keys) {
                (
                    DecodedDictValues::DeferredUtf8 {
                        raw_bytes, views, ..
                    },
                    ProbeKeysRef::Bytes(k),
                ) => {
                    let vs = views.as_slice();
                    let first = DecodedDictValues::view_bytes(&vs[first_idx], raw_bytes);
                    let last = DecodedDictValues::view_bytes(&vs[last_idx], raw_bytes);
                    Ok(partition_ord(k, first, last, dir))
                }
                (DecodedDictValues::Ready { array, .. }, _) => {
                    let ext = array.as_opt::<Extension>();
                    let storage = ext.as_ref().map_or(array, |e| e.storage_array());
                    if let Some(prim) = storage.as_opt::<vortex_array::arrays::Primitive>() {
                        match (prim.ptype(), keys) {
                            (vortex_array::dtype::PType::I8, ProbeKeysRef::Signed(k)) => {
                                let s = prim.as_slice::<i8>();
                                Ok(partition_ord_copy(
                                    k,
                                    i64::from(s[first_idx]),
                                    i64::from(s[last_idx]),
                                    dir,
                                ))
                            }
                            (vortex_array::dtype::PType::I16, ProbeKeysRef::Signed(k)) => {
                                let s = prim.as_slice::<i16>();
                                Ok(partition_ord_copy(
                                    k,
                                    i64::from(s[first_idx]),
                                    i64::from(s[last_idx]),
                                    dir,
                                ))
                            }
                            (vortex_array::dtype::PType::I32, ProbeKeysRef::Signed(k)) => {
                                let s = prim.as_slice::<i32>();
                                Ok(partition_ord_copy(
                                    k,
                                    i64::from(s[first_idx]),
                                    i64::from(s[last_idx]),
                                    dir,
                                ))
                            }
                            (vortex_array::dtype::PType::I64, ProbeKeysRef::Signed(k)) => {
                                let s = prim.as_slice::<i64>();
                                Ok(partition_ord_copy(k, s[first_idx], s[last_idx], dir))
                            }
                            (vortex_array::dtype::PType::U8, ProbeKeysRef::Unsigned(k)) => {
                                let s = prim.as_slice::<u8>();
                                Ok(partition_ord_copy(
                                    k,
                                    u64::from(s[first_idx]),
                                    u64::from(s[last_idx]),
                                    dir,
                                ))
                            }
                            (vortex_array::dtype::PType::U16, ProbeKeysRef::Unsigned(k)) => {
                                let s = prim.as_slice::<u16>();
                                Ok(partition_ord_copy(
                                    k,
                                    u64::from(s[first_idx]),
                                    u64::from(s[last_idx]),
                                    dir,
                                ))
                            }
                            (vortex_array::dtype::PType::U32, ProbeKeysRef::Unsigned(k)) => {
                                let s = prim.as_slice::<u32>();
                                Ok(partition_ord_copy(
                                    k,
                                    u64::from(s[first_idx]),
                                    u64::from(s[last_idx]),
                                    dir,
                                ))
                            }
                            (vortex_array::dtype::PType::U64, ProbeKeysRef::Unsigned(k)) => {
                                let s = prim.as_slice::<u64>();
                                Ok(partition_ord_copy(k, s[first_idx], s[last_idx], dir))
                            }
                            (vortex_array::dtype::PType::F32, ProbeKeysRef::Float(k)) => {
                                let s = prim.as_slice::<f32>();
                                Ok(partition_f64(
                                    k,
                                    f64::from(s[first_idx]),
                                    f64::from(s[last_idx]),
                                    dir,
                                ))
                            }
                            (vortex_array::dtype::PType::F64, ProbeKeysRef::Float(k)) => {
                                let s = prim.as_slice::<f64>();
                                Ok(partition_f64(k, s[first_idx], s[last_idx], dir))
                            }
                            _ => Ok(PageKeyRange::Unknown),
                        }
                    } else {
                        Ok(PageKeyRange::Unknown)
                    }
                }
                _ => Ok(PageKeyRange::Unknown),
            };
        }
        Ok(PageKeyRange::Unknown)
    }

    fn ensure_probe_dict(
        &self,
        reader: &Arc<SparseChunkReader>,
        local_dict: &mut Option<Arc<DecodedDictValues>>,
    ) -> VortexResult<Arc<DecodedDictValues>> {
        if let Some(d) = local_dict {
            return Ok(Arc::clone(d));
        }
        if let Some(d) = self.state.values.get() {
            *local_dict = Some(Arc::clone(d));
            return Ok(Arc::clone(d));
        }

        if let Some(cached_page) = self.state.page.get() {
            let decoded = Arc::new(ParquetDictDecoder::decode_dictionary_page(
                cached_page,
                &self.col_descr,
                &self.dtype,
            )?);
            let _ = self.state.values.set(Arc::clone(&decoded));
            *local_dict = Some(Arc::clone(&decoded));
            return Ok(decoded);
        }

        let first = self
            .page_locations
            .as_deref()
            .and_then(|pages| pages.first())
            .ok_or_else(|| vortex_err!("Missing dictionary before sequential data page"))?;
        let dict_page = PageStream::decode_dictionary_only(
            Arc::clone(reader),
            &self.col_meta,
            self.rg_rows,
            first.clone(),
        )?
        .ok_or_else(|| vortex_err!("Missing dictionary before indexed data page"))?;
        let decoded = Arc::new(ParquetDictDecoder::decode_dictionary_page(
            &dict_page,
            &self.col_descr,
            &self.dtype,
        )?);
        let _ = self.state.values.set(Arc::clone(&decoded));
        let _ = self.state.page.set(dict_page);
        *local_dict = Some(Arc::clone(&decoded));
        Ok(decoded)
    }

    fn probe_single_data_page(
        &self,
        page: &Page,
        storage_dtype: &DType,
        keys: &ProbeKeysRef<'_>,
        order: SortOrder,
        reader: &Arc<SparseChunkReader>,
        local_dict: &mut Option<Arc<DecodedDictValues>>,
    ) -> VortexResult<Vec<Range<u64>>> {
        let (val_bytes, page_valid) =
            DefLevelSplitter::split_flat_page(page, self.col_descr.max_def_level())?;
        self.probe_split_data_page(
            page.encoding(),
            &val_bytes,
            page_valid,
            storage_dtype,
            keys,
            order,
            reader,
            local_dict,
        )
    }

    #[allow(deprecated)]
    #[expect(clippy::too_many_arguments)]
    fn probe_split_data_page(
        &self,
        enc: Encoding,
        val_bytes: &Bytes,
        page_valid: PageValidity,
        storage_dtype: &DType,
        keys: &ProbeKeysRef<'_>,
        order: SortOrder,
        reader: &Arc<SparseChunkReader>,
        local_dict: &mut Option<Arc<DecodedDictValues>>,
    ) -> VortexResult<Vec<Range<u64>>> {
        let present = page_valid.present_count();
        if present == 0 || keys.len() == 0 {
            return Ok(Vec::new());
        }

        let present_matched = match enc {
            Encoding::PLAIN => probe_plain_present_values(
                self.col_descr.physical_type(),
                self.col_descr.type_length(),
                val_bytes,
                present,
                keys,
                order,
            )?,
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => {
                let dict = self.ensure_probe_dict(reader, local_dict)?;
                probe_dict_present_values(val_bytes, present, &dict, keys, order)?
            }
            _ => {
                let non_null_dt = storage_dtype.as_nonnullable();
                let decoded_present = PlainDecoder::decode_present_values(
                    enc,
                    self.col_descr.physical_type(),
                    self.col_descr.type_length(),
                    val_bytes,
                    present,
                    &non_null_dt,
                )?;
                let owned_keys = keys.to_owned();
                owned_keys.probe_present(&decoded_present, decoded_present.len(), |i| i, order)?
            }
        };

        Ok(match page_valid {
            PageValidity::Nullable {
                valid,
                present_count,
            } => CompressedProbe::expand_present(present_matched, &valid, present_count),
            _ => present_matched,
        })
    }
}

fn probe_storage_dtype(dtype: &DType) -> Option<&DType> {
    let storage = match dtype {
        // Temporal values sort by the signed integer in their declared unit.
        DType::Extension(ext) if ext.metadata_opt::<AnyTemporal>().is_some() => ext.storage_dtype(),
        other => other,
    };
    ParsedProbeKeys::supports(storage).then_some(storage)
}

fn probe_plain_present_values(
    phys: PhysicalType,
    fixed_type_len: i32,
    val_bytes: &Bytes,
    present: usize,
    keys: &ProbeKeysRef<'_>,
    order: SortOrder,
) -> VortexResult<Vec<Range<u64>>> {
    // Borrow fixed-width chunks directly, including unaligned payloads.
    // Only pivots touched during the search are decoded.
    macro_rules! fixed {
        ($ty:ty, $keys:expr, $kernel:ident) => {{
            let (values, _) = val_bytes.as_chunks::<{ size_of::<$ty>() }>();
            vortex_ensure!(values.len() >= present, "Truncated PLAIN {phys:?} page");
            Ok(CompressedProbe::$kernel(
                0..present,
                |i| <$ty>::from_le_bytes(values[i]).into(),
                $keys,
                order,
            ))
        }};
    }
    match (phys, keys) {
        (PhysicalType::INT32, ProbeKeysRef::Signed(k)) => fixed!(i32, k, gallop_ord),
        (PhysicalType::INT32, ProbeKeysRef::Unsigned(k)) => fixed!(u32, k, gallop_ord),
        (PhysicalType::INT64, ProbeKeysRef::Signed(k)) => fixed!(i64, k, gallop_ord),
        (PhysicalType::INT64, ProbeKeysRef::Unsigned(k)) => fixed!(u64, k, gallop_ord),
        (PhysicalType::FLOAT, ProbeKeysRef::Float(k)) => fixed!(f32, k, gallop_float),
        (PhysicalType::DOUBLE, ProbeKeysRef::Float(k)) => fixed!(f64, k, gallop_float),
        (PhysicalType::FIXED_LEN_BYTE_ARRAY, ProbeKeysRef::Bytes(b_keys)) => {
            let width = usize::try_from(fixed_type_len).map_err(|e| {
                vortex_err!("Invalid FIXED_LEN_BYTE_ARRAY length {fixed_type_len}: {e}")
            })?;
            let need = present
                .checked_mul(width)
                .ok_or_else(|| vortex_err!("PLAIN FIXED_LEN_BYTE_ARRAY byte len overflow"))?;
            vortex_ensure!(
                val_bytes.len() >= need,
                "Truncated PLAIN FIXED_LEN_BYTE_ARRAY page"
            );
            let raw = &val_bytes[..need];
            Ok(CompressedProbe::gallop_ord(
                0..present,
                |idx| &raw[idx * width..(idx + 1) * width],
                b_keys,
                order,
            ))
        }
        (PhysicalType::BYTE_ARRAY, ProbeKeysRef::Bytes(b_keys)) => {
            // Store compact 4B `u32` header start offsets instead of 16B `Range<usize>` per row.
            let raw = val_bytes.as_ref();
            vortex_ensure!(
                u32::try_from(raw.len()).is_ok(),
                "PLAIN BYTE_ARRAY page exceeds 4 GiB"
            );
            let mut offsets: Vec<u32> = Vec::with_capacity(present);
            let mut pos = 0usize;
            for _ in 0..present {
                let Some(hdr) = raw.get(pos..pos + 4) else {
                    vortex_bail!("Truncated PLAIN BYTE_ARRAY length header at {pos}");
                };
                let len = usize::try_from(u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]))
                    .map_err(|e| vortex_err!("PLAIN BYTE_ARRAY len overflow: {e}"))?;
                let payload_start = pos + 4;
                let end = payload_start
                    .checked_add(len)
                    .ok_or_else(|| vortex_err!("PLAIN BYTE_ARRAY end overflow"))?;
                vortex_ensure!(end <= raw.len(), "Truncated PLAIN BYTE_ARRAY payload");
                offsets.push(
                    u32::try_from(pos)
                        .map_err(|_| vortex_err!("PLAIN BYTE_ARRAY page exceeds 4 GiB"))?,
                );
                pos = end;
            }
            Ok(CompressedProbe::gallop_ord(
                0..present,
                |idx| {
                    let off = offsets[idx] as usize;
                    let len =
                        u32::from_le_bytes([raw[off], raw[off + 1], raw[off + 2], raw[off + 3]])
                            as usize;
                    &raw[off + 4..off + 4 + len]
                },
                b_keys,
                order,
            ))
        }
        _ => vortex_bail!(
            "Incompatible physical type {phys:?} and probe key domain in probe_plain_present_values"
        ),
    }
}

fn probe_dict_present_values(
    encoded_codes: &Bytes,
    present: usize,
    dict: &DecodedDictValues,
    keys: &ProbeKeysRef<'_>,
    order: SortOrder,
) -> VortexResult<Vec<Range<u64>>> {
    if present == 0 {
        return Ok(Vec::new());
    }
    let (&bit_width, code_stream) = encoded_codes
        .split_first()
        .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream (missing bit_width)"))?;
    let codes_buf =
        HybridRleDecoder::decode_u32_checked(code_stream, bit_width, present, Some(dict.len()))?;
    let codes = codes_buf.as_slice();
    // Codes were checked against dict.len(). Search the ordered page
    // through them directly, regardless of the dictionary's physical order.
    let index = |row: usize| codes[row] as usize;
    match (dict, keys) {
        (
            DecodedDictValues::DeferredUtf8 {
                raw_bytes, views, ..
            },
            ProbeKeysRef::Bytes(keys),
        ) => {
            let view_slice = views.as_slice();
            Ok(CompressedProbe::gallop_ord(
                0..present,
                |row| DecodedDictValues::view_bytes(&view_slice[index(row)], raw_bytes),
                keys,
                order,
            ))
        }
        (DecodedDictValues::Ready { array, .. }, _) => {
            // probe_storage_dtype admits only order-preserving temporal extensions.
            // Projection still needs the logical dictionary held in the cache.
            let extension = array.as_opt::<Extension>();
            let storage = extension.as_ref().map_or(array, |ext| ext.storage_array());
            let owned_keys = keys.to_owned();
            owned_keys.probe_present(storage, present, index, order)
        }
        _ => vortex_bail!("Incompatible dictionary and probe key domain"),
    }
}

fn append_clipped_page_runs(
    page_matched: &[Range<u64>],
    page_rg_start: u64,
    window_range: &Range<u64>,
    out_window_runs: &mut Vec<Range<u64>>,
) {
    if page_matched.is_empty() {
        return;
    }
    for local in page_matched {
        let rg_lo = page_rg_start.saturating_add(local.start);
        let rg_hi = page_rg_start.saturating_add(local.end);
        let clip_lo = rg_lo.max(window_range.start);
        let clip_hi = rg_hi.min(window_range.end);
        if clip_lo < clip_hi {
            let win_lo = clip_lo - window_range.start;
            let win_hi = clip_hi - window_range.start;
            if let Some(last) = out_window_runs.last_mut()
                && last.end == win_lo
            {
                last.end = win_hi;
            } else {
                out_window_runs.push(win_lo..win_hi);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{PageKeyRange, SortDirection, partition_f64, partition_ord, partition_ord_copy};

    #[test]
    fn partition_unsorted_or_nan_endpoints_return_unknown_without_panic() {
        let int_keys = [1i64, 5, 10, 20, 30];
        assert!(matches!(
            partition_ord_copy(&int_keys, 25, 5, SortDirection::Ascending),
            PageKeyRange::Unknown
        ));
        let desc_keys = [30i64, 20, 10, 5, 1];
        assert!(matches!(
            partition_ord_copy(&desc_keys, 5, 25, SortDirection::Descending),
            PageKeyRange::Unknown
        ));
        assert!(matches!(
            partition_ord_copy(&int_keys, 5, 25, SortDirection::Ascending),
            PageKeyRange::Bounded { ref mid_range, .. } if *mid_range == (1..4)
        ));

        let str_keys = ["a", "d", "m", "z"];
        assert!(matches!(
            partition_ord(&str_keys, "z", "a", SortDirection::Ascending),
            PageKeyRange::Unknown
        ));
        let desc_str = ["z", "m", "d", "a"];
        assert!(matches!(
            partition_ord(&desc_str, "a", "z", SortDirection::Descending),
            PageKeyRange::Unknown
        ));

        let f_keys = [-10.0f64, -0.0, 0.0, 5.0, 10.0];
        assert!(matches!(
            partition_f64(&f_keys, 10.0, -10.0, SortDirection::Ascending),
            PageKeyRange::Unknown
        ));
        assert!(matches!(
            partition_f64(&f_keys, f64::NAN, 10.0, SortDirection::Ascending),
            PageKeyRange::Unknown
        ));
        assert!(matches!(
            partition_f64(&f_keys, -10.0, f64::NAN, SortDirection::Ascending),
            PageKeyRange::Unknown
        ));
        let desc_f = [10.0f64, 5.0, 0.0, -10.0];
        assert!(matches!(
            partition_f64(&desc_f, -10.0, 10.0, SortDirection::Descending),
            PageKeyRange::Unknown
        ));
    }
}
