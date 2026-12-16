//! Fused filter-during-decode over PLAIN-encoded primitive Parquet pages.

use super::decompress::{PageRangePlanner, PageStream, SparseChunkReader};
use super::hybrid_codes::{DefLevelSplitter, PageValidity};
use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::page::Page;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::schema::types::ColumnDescriptor;
use scandal::plan::{
    BoundExpression, CompareOperator, LeafFilterPredicate, RowSet, match_leaf_filter_predicate,
};
use std::ops::Range;
use std::sync::Arc;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

#[derive(Debug, Clone, Copy)]
enum PrimitiveOp {
    I32(CmpOp<i32>),
    U32(CmpOp<u32>),
    I64(CmpOp<i64>),
    U64(CmpOp<u64>),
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

macro_rules! impl_primitive_eval {
    ($ty:ty, $width:expr) => {
        impl PrimitiveEval for $ty {
            #[inline]
            fn from_le_slice(bytes: &[u8]) -> Option<Self> {
                let arr: [u8; $width] = bytes.try_into().ok()?;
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
    };
}

impl_primitive_eval!(i32, 4);
impl_primitive_eval!(u32, 4);
impl_primitive_eval!(i64, 8);
impl_primitive_eval!(u64, 8);
impl_primitive_eval!(f32, 4);
impl_primitive_eval!(f64, 8);

fn scalar_to_i32(s: &Scalar) -> Option<i32> {
    if s.is_null() {
        return None;
    }
    s.as_primitive_opt()?.as_::<i32>()
}

fn scalar_to_u32(s: &Scalar) -> Option<u32> {
    if s.is_null() {
        return None;
    }
    s.as_primitive_opt()?.as_::<u32>()
}

fn scalar_to_i64(s: &Scalar) -> Option<i64> {
    if s.is_null() {
        return None;
    }
    s.as_primitive_opt()?.as_::<i64>()
}

fn scalar_to_u64(s: &Scalar) -> Option<u64> {
    if s.is_null() {
        return None;
    }
    s.as_primitive_opt()?.as_::<u64>()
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
    dtype: &DType,
    pred: &LeafFilterPredicate,
) -> Option<PrimitiveOp> {
    let DType::Primitive(ptype, _) = dtype else {
        return None;
    };
    match (phys_type, ptype) {
        (PhysicalType::INT32, PType::I32)
        | (PhysicalType::INT32, PType::U32)
        | (PhysicalType::INT64, PType::I64)
        | (PhysicalType::INT64, PType::U64)
        | (PhysicalType::FLOAT, PType::F32)
        | (PhysicalType::DOUBLE, PType::F64) => {}
        _ => return None,
    }
    match pred {
        LeafFilterPredicate::IsNull => return Some(PrimitiveOp::IsNull),
        LeafFilterPredicate::IsNotNull => return Some(PrimitiveOp::IsNotNull),
        _ => {}
    }
    match ptype {
        PType::I32 => Some(PrimitiveOp::I32(build_cmp_op(pred, scalar_to_i32)?)),
        PType::U32 => Some(PrimitiveOp::U32(build_cmp_op(pred, scalar_to_u32)?)),
        PType::I64 => Some(PrimitiveOp::I64(build_cmp_op(pred, scalar_to_i64)?)),
        PType::U64 => Some(PrimitiveOp::U64(build_cmp_op(pred, scalar_to_u64)?)),
        PType::F32 => Some(PrimitiveOp::F32(build_cmp_op(pred, scalar_to_f32)?)),
        PType::F64 => Some(PrimitiveOp::F64(build_cmp_op(pred, scalar_to_f64)?)),
        _ => None,
    }
}

/// Evaluates `predicate` directly over PLAIN-encoded primitive pages of a Parquet column chunk.
///
/// Returns `None` for any unsupported physical/logical type, nested column, non-PLAIN encoding,
/// or unsupported predicate shape so the caller can fall back to `decode`.
#[expect(clippy::too_many_arguments)]
pub(crate) fn try_eval_filter_on_chunk(
    col_meta: &ColumnChunkMetaData,
    col_descr: &ColumnDescriptor,
    file_len: u64,
    rg_rows: u64,
    window_range: Range<u64>,
    page_locations: Option<&[PageLocation]>,
    dtype: &DType,
    rows: &RowSet,
    predicate: &BoundExpression,
    slices: Vec<(Range<u64>, Bytes)>,
) -> Option<VortexResult<RowSet>> {
    if col_descr.max_rep_level() != 0 || col_descr.max_def_level() > 1 {
        return None;
    }
    let phys_type = col_descr.physical_type();
    let pred = match_leaf_filter_predicate(predicate)?;
    let op = compile_primitive_op(phys_type, dtype, &pred)?;

    let chunk_range = match PageRangePlanner::validate_chunk_bounds(col_meta, file_len) {
        Ok(r) => r,
        Err(e) => return Some(Err(e)),
    };
    let sound_locations = page_locations
        .filter(|locs| PageRangePlanner::offset_index_is_sound(locs, &chunk_range, rg_rows));
    let reader = match SparseChunkReader::from_slices(file_len, slices) {
        Ok(r) => Arc::new(r),
        Err(e) => return Some(Err(e)),
    };
    let mut stream = match PageStream::try_new(reader, col_meta, rg_rows, sound_locations) {
        Ok(s) => s,
        Err(e) => return Some(Err(e)),
    };

    let rg_runs = PageRangePlanner::to_rg_row_runs(rows, &window_range, rg_rows);
    let mut surviving: Vec<u64> = Vec::new();
    let mut rg_row_cursor = 0u64;

    loop {
        let page = match stream.next_page() {
            Ok(Some(p)) => p,
            Ok(None) => break,
            Err(e) => return Some(Err(e)),
        };
        let (num_values, encoding) = match &page {
            Page::DataPage {
                num_values,
                encoding,
                ..
            }
            | Page::DataPageV2 {
                num_values,
                encoding,
                ..
            } => (*num_values as u64, *encoding),
            Page::DictionaryPage { .. } => return None,
        };
        if encoding != Encoding::PLAIN {
            return None;
        }
        let page_start = rg_row_cursor;
        let page_end = page_start + num_values;
        rg_row_cursor = page_end;

        if !rg_runs
            .iter()
            .any(|r| r.start < page_end && r.end > page_start)
        {
            continue;
        }

        let (validity, values_bytes) =
            match DefLevelSplitter::split_flat_page(page, col_descr.max_def_level()) {
                Ok(split) => split,
                Err(e) => return Some(Err(e)),
            };

        eval_plain_page(
            page_start,
            page_end,
            &window_range,
            &rg_runs,
            &validity,
            values_bytes.as_ref(),
            op,
            &mut surviving,
        )?;
    }

    Some(RowSet::from_indices(surviving))
}

#[expect(clippy::too_many_arguments)]
fn eval_plain_page(
    page_start: u64,
    page_end: u64,
    window_range: &Range<u64>,
    rg_runs: &[Range<u64>],
    validity: &PageValidity,
    values_bytes: &[u8],
    op: PrimitiveOp,
    surviving: &mut Vec<u64>,
) -> Option<()> {
    let win_start = window_range.start;
    let mut elem_idx = 0usize;
    let mut prev_rg_row = page_start;

    for run in rg_runs {
        if run.end <= page_start || run.start >= page_end {
            continue;
        }
        let lo = run.start.max(page_start);
        let hi = run.end.min(page_end);
        for rg_row in lo..hi {
            while prev_rg_row < rg_row {
                let page_idx = usize::try_from(prev_rg_row - page_start).ok()?;
                if validity.is_valid(page_idx) {
                    elem_idx += 1;
                }
                prev_rg_row += 1;
            }
            let page_idx = usize::try_from(rg_row - page_start).ok()?;
            let is_valid = validity.is_valid(page_idx);
            let local_row = rg_row.saturating_sub(win_start);
            if !is_valid {
                if matches!(op, PrimitiveOp::IsNull) {
                    surviving.push(local_row);
                }
                prev_rg_row = rg_row + 1;
                continue;
            }

            let cur_elem = elem_idx;
            elem_idx += 1;
            prev_rg_row = rg_row + 1;

            let matched = match op {
                PrimitiveOp::IsNull => false,
                PrimitiveOp::IsNotNull => true,
                PrimitiveOp::I32(c) => {
                    let off = cur_elem * 4;
                    i32::from_le_slice(values_bytes.get(off..off + 4)?)?.eval_cmp(c)
                }
                PrimitiveOp::U32(c) => {
                    let off = cur_elem * 4;
                    u32::from_le_slice(values_bytes.get(off..off + 4)?)?.eval_cmp(c)
                }
                PrimitiveOp::I64(c) => {
                    let off = cur_elem * 8;
                    i64::from_le_slice(values_bytes.get(off..off + 8)?)?.eval_cmp(c)
                }
                PrimitiveOp::U64(c) => {
                    let off = cur_elem * 8;
                    u64::from_le_slice(values_bytes.get(off..off + 8)?)?.eval_cmp(c)
                }
                PrimitiveOp::F32(c) => {
                    let off = cur_elem * 4;
                    f32::from_le_slice(values_bytes.get(off..off + 4)?)?.eval_cmp(c)
                }
                PrimitiveOp::F64(c) => {
                    let off = cur_elem * 8;
                    f64::from_le_slice(values_bytes.get(off..off + 8)?)?.eval_cmp(c)
                }
            };
            if matched {
                surviving.push(local_row);
            }
        }
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex_array::dtype::Nullability;
    use vortex_expr::{bound, gt, is_not_null, is_null, lit, root};

    #[test]
    fn compile_primitive_op_checks_logical_type_parity() {
        let pred_i32 = bound(
            &gt(root(), lit(5i32)),
            &DType::Primitive(PType::I32, Nullability::Nullable),
        )
        .ok();
        assert!(pred_i32.is_some());
        if let Some(p) = pred_i32
            && let Some(parsed) = match_leaf_filter_predicate(&p)
        {
            assert!(
                compile_primitive_op(
                    PhysicalType::INT32,
                    &DType::Primitive(PType::I32, Nullability::Nullable),
                    &parsed
                )
                .is_some()
            );
            assert!(
                compile_primitive_op(
                    PhysicalType::INT32,
                    &DType::Primitive(PType::U32, Nullability::Nullable),
                    &parsed
                )
                .is_none()
            );
        }

        let pred_null = bound(
            &is_null(root()),
            &DType::Primitive(PType::F64, Nullability::Nullable),
        )
        .ok();
        if let Some(p) = pred_null
            && let Some(parsed) = match_leaf_filter_predicate(&p)
        {
            assert!(matches!(
                compile_primitive_op(
                    PhysicalType::DOUBLE,
                    &DType::Primitive(PType::F64, Nullability::Nullable),
                    &parsed
                ),
                Some(PrimitiveOp::IsNull)
            ));
        }

        let pred_not_null = bound(
            &is_not_null(root()),
            &DType::Primitive(PType::I64, Nullability::Nullable),
        )
        .ok();
        if let Some(p) = pred_not_null
            && let Some(parsed) = match_leaf_filter_predicate(&p)
        {
            assert!(matches!(
                compile_primitive_op(
                    PhysicalType::INT64,
                    &DType::Primitive(PType::I64, Nullability::Nullable),
                    &parsed
                ),
                Some(PrimitiveOp::IsNotNull)
            ));
        }
    }

    #[test]
    fn ieee754_nan_semantics_match_sql_3vl() {
        assert!(!f64::NAN.eval_cmp(CmpOp::Eq(1.0)));
        assert!(!f64::NAN.eval_cmp(CmpOp::Lt(1.0)));
        assert!(!f64::NAN.eval_cmp(CmpOp::Gt(1.0)));
        assert!(f64::NAN.eval_cmp(CmpOp::NotEq(1.0)));
        assert!(f64::NAN.eval_cmp(CmpOp::NotEq(f64::NAN)));
        assert!(!f64::NAN.eval_cmp(CmpOp::Between {
            low: 0.0,
            low_strict: false,
            high: 10.0,
            high_strict: false,
        }));
    }
}
