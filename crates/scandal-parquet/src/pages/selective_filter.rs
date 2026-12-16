//! Fused filter-during-decode over PLAIN-encoded primitive Parquet pages.

use super::decompress::decompress_page_payload;
use crate::chunk::{ParquetColumnChunk, slice_range_pairs_from_read_buffers};
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::data_type::AsBytes;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::format::{PageHeader, PageType};
use scandal::plan::{
    BoundExpression, CompareOperator, LeafFilterPredicate, ReadBuffers, RowSet,
    match_leaf_filter_predicate,
};
use std::io::Cursor;
use thrift::protocol::{TCompactInputProtocol, TSerializable};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

#[derive(Debug, Clone, Copy)]
enum PrimitiveOp {
    I32(CmpOp<i32>),
    I64(CmpOp<i64>),
    F32(CmpOp<f32>),
    F64(CmpOp<f64>),
    IsNull,
    IsNotNull,
}

#[derive(Debug, Clone, Copy)]
enum CmpOp<T> {
    Eq(T),
    NotEq(T),
    Lt(T),
    Lte(T),
    Gt(T),
    Gte(T),
    Between {
        low: T,
        low_strict: bool,
        high: T,
        high_strict: bool,
    },
}

trait PrimitiveEval: Copy {
    fn from_le_slice(bytes: &[u8]) -> Option<Self>;
    fn eval_cmp(self, op: CmpOp<Self>) -> bool;
}

impl PrimitiveEval for i32 {
    #[inline]
    fn from_le_slice(bytes: &[u8]) -> Option<Self> {
        let arr: [u8; 4] = bytes.try_into().ok()?;
        Some(Self::from_le_bytes(arr))
    }

    #[inline]
    fn eval_cmp(self, op: CmpOp<Self>) -> bool {
        match op {
            CmpOp::Eq(v) => self == v,
            CmpOp::NotEq(v) => self != v,
            CmpOp::Lt(v) => self < v,
            CmpOp::Lte(v) => self <= v,
            CmpOp::Gt(v) => self > v,
            CmpOp::Gte(v) => self >= v,
            CmpOp::Between {
                low,
                low_strict,
                high,
                high_strict,
            } => {
                let lo_ok = if low_strict { self > low } else { self >= low };
                let hi_ok = if high_strict {
                    self < high
                } else {
                    self <= high
                };
                lo_ok && hi_ok
            }
        }
    }
}

impl PrimitiveEval for i64 {
    #[inline]
    fn from_le_slice(bytes: &[u8]) -> Option<Self> {
        let arr: [u8; 8] = bytes.try_into().ok()?;
        Some(Self::from_le_bytes(arr))
    }

    #[inline]
    fn eval_cmp(self, op: CmpOp<Self>) -> bool {
        match op {
            CmpOp::Eq(v) => self == v,
            CmpOp::NotEq(v) => self != v,
            CmpOp::Lt(v) => self < v,
            CmpOp::Lte(v) => self <= v,
            CmpOp::Gt(v) => self > v,
            CmpOp::Gte(v) => self >= v,
            CmpOp::Between {
                low,
                low_strict,
                high,
                high_strict,
            } => {
                let lo_ok = if low_strict { self > low } else { self >= low };
                let hi_ok = if high_strict {
                    self < high
                } else {
                    self <= high
                };
                lo_ok && hi_ok
            }
        }
    }
}

impl PrimitiveEval for f32 {
    #[inline]
    fn from_le_slice(bytes: &[u8]) -> Option<Self> {
        let arr: [u8; 4] = bytes.try_into().ok()?;
        Some(Self::from_le_bytes(arr))
    }

    #[inline]
    fn eval_cmp(self, op: CmpOp<Self>) -> bool {
        // IEEE-754 / SQL 3VL: any comparison with NaN is false except `!=` which is true.
        match op {
            CmpOp::Eq(v) => self == v,
            CmpOp::NotEq(v) => self != v,
            CmpOp::Lt(v) => self < v,
            CmpOp::Lte(v) => self <= v,
            CmpOp::Gt(v) => self > v,
            CmpOp::Gte(v) => self >= v,
            CmpOp::Between {
                low,
                low_strict,
                high,
                high_strict,
            } => {
                let lo_ok = if low_strict { self > low } else { self >= low };
                let hi_ok = if high_strict {
                    self < high
                } else {
                    self <= high
                };
                lo_ok && hi_ok
            }
        }
    }
}

impl PrimitiveEval for f64 {
    #[inline]
    fn from_le_slice(bytes: &[u8]) -> Option<Self> {
        let arr: [u8; 8] = bytes.try_into().ok()?;
        Some(Self::from_le_bytes(arr))
    }

    #[inline]
    fn eval_cmp(self, op: CmpOp<Self>) -> bool {
        match op {
            CmpOp::Eq(v) => self == v,
            CmpOp::NotEq(v) => self != v,
            CmpOp::Lt(v) => self < v,
            CmpOp::Lte(v) => self <= v,
            CmpOp::Gt(v) => self > v,
            CmpOp::Gte(v) => self >= v,
            CmpOp::Between {
                low,
                low_strict,
                high,
                high_strict,
            } => {
                let lo_ok = if low_strict { self > low } else { self >= low };
                let hi_ok = if high_strict {
                    self < high
                } else {
                    self <= high
                };
                lo_ok && hi_ok
            }
        }
    }
}

fn scalar_to_i32(s: &Scalar) -> Option<i32> {
    if s.is_null() {
        return None;
    }
    s.as_primitive_opt()?.as_::<i32>()
}

fn scalar_to_i64(s: &Scalar) -> Option<i64> {
    if s.is_null() {
        return None;
    }
    s.as_primitive_opt()?.as_::<i64>()
}

fn scalar_to_f32(s: &Scalar) -> Option<f32> {
    if s.is_null() {
        return None;
    }
    s.as_primitive_opt()?.as_::<f32>()
}

fn scalar_to_f64(s: &Scalar) -> Option<f64> {
    if s.is_null() {
        return None;
    }
    s.as_primitive_opt()?.as_::<f64>()
}

fn build_cmp_op<T: Copy>(
    pred: &LeafFilterPredicate,
    extract: impl Fn(&Scalar) -> Option<T>,
) -> Option<CmpOp<T>> {
    match pred {
        LeafFilterPredicate::Compare { op, literal } => {
            let v = extract(literal)?;
            Some(match op {
                CompareOperator::Eq => CmpOp::Eq(v),
                CompareOperator::NotEq => CmpOp::NotEq(v),
                CompareOperator::Lt => CmpOp::Lt(v),
                CompareOperator::Lte => CmpOp::Lte(v),
                CompareOperator::Gt => CmpOp::Gt(v),
                CompareOperator::Gte => CmpOp::Gte(v),
            })
        }
        LeafFilterPredicate::Between {
            low,
            low_strict,
            high,
            high_strict,
        } => Some(CmpOp::Between {
            low: extract(low)?,
            low_strict: *low_strict,
            high: extract(high)?,
            high_strict: *high_strict,
        }),
        LeafFilterPredicate::IsNull | LeafFilterPredicate::IsNotNull => None,
    }
}

fn compile_primitive_op(
    phys_type: PhysicalType,
    pred: &LeafFilterPredicate,
) -> Option<PrimitiveOp> {
    match pred {
        LeafFilterPredicate::IsNull => return Some(PrimitiveOp::IsNull),
        LeafFilterPredicate::IsNotNull => return Some(PrimitiveOp::IsNotNull),
        _ => {}
    }
    match phys_type {
        PhysicalType::INT32 => Some(PrimitiveOp::I32(build_cmp_op(pred, scalar_to_i32)?)),
        PhysicalType::INT64 => Some(PrimitiveOp::I64(build_cmp_op(pred, scalar_to_i64)?)),
        PhysicalType::FLOAT => Some(PrimitiveOp::F32(build_cmp_op(pred, scalar_to_f32)?)),
        PhysicalType::DOUBLE => Some(PrimitiveOp::F64(build_cmp_op(pred, scalar_to_f64)?)),
        _ => None,
    }
}

/// Evaluates `predicate` directly over PLAIN-encoded primitive pages of `chunk`.
///
/// Returns `None` for any unsupported physical type, nested column, non-PLAIN encoding,
/// or unsupported predicate shape so the caller can fall back to `decode`.
pub(crate) fn try_eval_filter_on_chunk(
    chunk: &ParquetColumnChunk,
    rows: &RowSet,
    predicate: &BoundExpression,
    bufs: &ReadBuffers,
) -> Option<VortexResult<RowSet>> {
    if chunk.col_descr.max_rep_level() != 0 || chunk.col_descr.max_def_level() > 1 {
        return None;
    }
    let phys_type = chunk.col_descr.physical_type();
    if !matches!(
        phys_type,
        PhysicalType::INT32 | PhysicalType::INT64 | PhysicalType::FLOAT | PhysicalType::DOUBLE
    ) {
        return None;
    }

    let pred = match_leaf_filter_predicate(predicate)?;
    let op = compile_primitive_op(phys_type, &pred)?;

    if rows.is_empty() {
        return Some(Ok(RowSet::empty()));
    }

    let needed = match chunk.planned_ranges(rows) {
        Ok(r) => r,
        Err(e) => return Some(Err(e)),
    };
    let slices = match slice_range_pairs_from_read_buffers(chunk.object_id, &needed, bufs) {
        Ok(s) => s,
        Err(e) => return Some(Err(e)),
    };

    let page_locations = chunk.page_locations.as_deref()?;
    eval_pages(chunk, rows, page_locations, &slices, op)
}

fn eval_pages(
    chunk: &ParquetColumnChunk,
    rows: &RowSet,
    page_locations: &[PageLocation],
    slices: &[(u64, bytes::Bytes)],
    op: PrimitiveOp,
) -> Option<VortexResult<RowSet>> {
    let win_start = chunk.window_range.start;
    let win_end = chunk.window_range.end;
    let has_def = chunk.col_descr.max_def_level() == 1;
    let codec = chunk.col_meta.compression();
    let mut surviving: Vec<u64> = Vec::new();

    for (idx, loc) in page_locations.iter().enumerate() {
        let page_start = u64::try_from(loc.first_row_index).ok()?;
        let page_end = page_locations
            .get(idx + 1)
            .and_then(|next| u64::try_from(next.first_row_index).ok())
            .unwrap_or(chunk.rg_rows);
        if page_end <= win_start || page_start >= win_end {
            continue;
        }
        let local_start = page_start.saturating_sub(win_start);
        let local_end = page_end.min(win_end).saturating_sub(win_start);
        if !rows.intersects_range(local_start..local_end) {
            continue;
        }

        let offset = u64::try_from(loc.offset).ok()?;
        let (_, page_bytes) = slices
            .iter()
            .find(|(start, b)| *start <= offset && offset < *start + b.len() as u64)?;
        let rel = usize::try_from(offset - slices.iter().find(|(s, _)| *s <= offset)?.0).ok()?;
        let mut cursor = Cursor::new(&page_bytes.as_bytes()[rel..]);
        let mut proto = TCompactInputProtocol::new(&mut cursor);
        let header = match PageHeader::read_from_in_protocol(&mut proto) {
            Ok(h) => h,
            Err(e) => return Some(Err(e.into())),
        };
        if header.type_ != PageType::DATA_PAGE {
            return None;
        }
        let dph = header.data_page_header?;
        if dph.encoding != parquet::format::Encoding::PLAIN {
            return None;
        }
        let header_len = usize::try_from(cursor.position()).ok()?;
        let compressed_len = usize::try_from(header.compressed_page_size).ok()?;
        let uncompressed_len = usize::try_from(header.uncompressed_page_size).ok()?;
        let payload = page_bytes
            .as_bytes()
            .get(rel + header_len..rel + header_len + compressed_len)?;
        let decompressed = match decompress_page_payload(codec, payload, uncompressed_len) {
            Ok(d) => d,
            Err(e) => return Some(Err(e)),
        };

        let num_values = usize::try_from(dph.num_values).ok()?;
        let (def_levels, values_bytes) = if has_def {
            let def_len = u32::from_le_bytes(decompressed.get(..4)?.try_into().ok()?);
            let def_len = usize::try_from(def_len).ok()?;
            let def_end = 4 + def_len;
            let def_slice = decompressed.get(4..def_end)?;
            let vals = decompressed.get(def_end..)?;
            (Some(decode_rle_def_levels(def_slice, num_values)?), vals)
        } else {
            (None, decompressed.as_slice())
        };

        eval_plain_page(
            page_start,
            win_start,
            num_values,
            rows,
            def_levels.as_deref(),
            values_bytes,
            op,
            &mut surviving,
        )?;
    }

    Some(Ok(RowSet::from_sorted_indices(surviving)))
}

fn decode_rle_def_levels(src: &[u8], num_values: usize) -> Option<Vec<bool>> {
    let mut decoder = parquet::encodings::rle::RleDecoder::new(1);
    decoder.set_data(bytes::Bytes::copy_from_slice(src));
    let mut buf = vec![0i32; num_values];
    let read = decoder.get_batch(&mut buf).ok()?;
    if read != num_values {
        return None;
    }
    Some(buf.into_iter().map(|v| v != 0).collect())
}

#[expect(clippy::too_many_arguments)]
fn eval_plain_page(
    page_start: u64,
    win_start: u64,
    num_values: usize,
    rows: &RowSet,
    def_levels: Option<&[bool]>,
    values_bytes: &[u8],
    op: PrimitiveOp,
    surviving: &mut Vec<u64>,
) -> Option<()> {
    let mut val_idx = 0usize;
    for i in 0..num_values {
        let is_valid = def_levels.is_none_or(|d| d[i]);
        let global_row = page_start + i as u64;
        let in_window = global_row >= win_start;
        let local_row = global_row.saturating_sub(win_start);
        let selected = in_window && rows.contains(local_row);

        if !is_valid {
            if selected && matches!(op, PrimitiveOp::IsNull) {
                surviving.push(local_row);
            }
            continue;
        }

        let elem_idx = val_idx;
        val_idx += 1;
        if !selected {
            continue;
        }

        let matched = match op {
            PrimitiveOp::IsNull => false,
            PrimitiveOp::IsNotNull => true,
            PrimitiveOp::I32(c) => {
                let off = elem_idx * 4;
                i32::from_le_slice(values_bytes.get(off..off + 4)?)?.eval_cmp(c)
            }
            PrimitiveOp::I64(c) => {
                let off = elem_idx * 8;
                i64::from_le_slice(values_bytes.get(off..off + 8)?)?.eval_cmp(c)
            }
            PrimitiveOp::F32(c) => {
                let off = elem_idx * 4;
                f32::from_le_slice(values_bytes.get(off..off + 4)?)?.eval_cmp(c)
            }
            PrimitiveOp::F64(c) => {
                let off = elem_idx * 8;
                f64::from_le_slice(values_bytes.get(off..off + 8)?)?.eval_cmp(c)
            }
        };
        if matched {
            surviving.push(local_row);
        }
    }
    Some(())
}
