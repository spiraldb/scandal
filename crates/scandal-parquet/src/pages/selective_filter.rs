//! Fused filter-during-decode for PLAIN-encoded Parquet primitive pages.

use std::ops::Range;

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::page::Page;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::schema::types::ColumnDescPtr;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_error::VortexResult;
use vortex_functions::between::StrictComparison;

use scandal::plan::{RowSet, SimpleColumnPredicate};

use super::decompress::PageStream;
use super::hybrid_codes::{DefLevelSplitter, PageValidity};

#[derive(Copy, Clone)]
enum TypedPredicate {
    I32(CmpOp<i32>),
    U32(CmpOp<u32>),
    I64(CmpOp<i64>),
    U64(CmpOp<u64>),
    F32(CmpOp<f32>),
    F64(CmpOp<f64>),
    IsNull,
    IsNotNull,
}

#[derive(Copy, Clone)]
enum CmpOp<T> {
    Eq(T),
    NotEq(T),
    Lt(T),
    Lte(T),
    Gt(T),
    Gte(T),
    Between {
        lo: T,
        hi: T,
        lo_strict: StrictComparison,
        hi_strict: StrictComparison,
    },
}

impl<T: PartialOrd + PartialEq + Copy> CmpOp<T> {
    #[inline]
    fn matches(self, v: T) -> bool {
        match self {
            Self::Eq(rhs) => v == rhs,
            Self::NotEq(rhs) => v != rhs,
            Self::Lt(rhs) => v < rhs,
            Self::Lte(rhs) => v <= rhs,
            Self::Gt(rhs) => v > rhs,
            Self::Gte(rhs) => v >= rhs,
            Self::Between {
                lo,
                hi,
                lo_strict,
                hi_strict,
            } => {
                let lo_ok = match lo_strict {
                    StrictComparison::Strict => v > lo,
                    StrictComparison::NonStrict => v >= lo,
                };
                let hi_ok = match hi_strict {
                    StrictComparison::Strict => v < hi,
                    StrictComparison::NonStrict => v <= hi,
                };
                lo_ok && hi_ok
            }
        }
    }
}

fn build_cmp_op<T: Copy>(
    op: CompareOperator,
    val: Option<T>,
) -> Option<CmpOp<T>> {
    let v = val?;
    Some(match op {
        CompareOperator::Eq => CmpOp::Eq(v),
        CompareOperator::NotEq => CmpOp::NotEq(v),
        CompareOperator::Lt => CmpOp::Lt(v),
        CompareOperator::Lte => CmpOp::Lte(v),
        CompareOperator::Gt => CmpOp::Gt(v),
        CompareOperator::Gte => CmpOp::Gte(v),
    })
}

fn compile_predicate(
    phys: PhysicalType,
    dtype: &DType,
    pred: &SimpleColumnPredicate,
) -> Option<TypedPredicate> {
    let DType::Primitive(ptype, _) = dtype else {
        return None;
    };
    match pred {
        SimpleColumnPredicate::IsNull => return Some(TypedPredicate::IsNull),
        SimpleColumnPredicate::IsNotNull => return Some(TypedPredicate::IsNotNull),
        _ => {}
    }

    match (phys, ptype) {
        (PhysicalType::INT32, PType::I32) => match pred {
            SimpleColumnPredicate::Compare { op, value } => {
                let v = value.as_primitive_opt()?.as_::<i32>();
                Some(TypedPredicate::I32(build_cmp_op(*op, v)?))
            }
            SimpleColumnPredicate::Between {
                lower,
                upper,
                lower_strict,
                upper_strict,
            } => Some(TypedPredicate::I32(CmpOp::Between {
                lo: lower.as_primitive_opt()?.as_::<i32>()?,
                hi: upper.as_primitive_opt()?.as_::<i32>()?,
                lo_strict: *lower_strict,
                hi_strict: *upper_strict,
            })),
            _ => None,
        },
        (PhysicalType::INT32, PType::U32) => match pred {
            SimpleColumnPredicate::Compare { op, value } => {
                let v = value.as_primitive_opt()?.as_::<u32>();
                Some(TypedPredicate::U32(build_cmp_op(*op, v)?))
            }
            SimpleColumnPredicate::Between {
                lower,
                upper,
                lower_strict,
                upper_strict,
            } => Some(TypedPredicate::U32(CmpOp::Between {
                lo: lower.as_primitive_opt()?.as_::<u32>()?,
                hi: upper.as_primitive_opt()?.as_::<u32>()?,
                lo_strict: *lower_strict,
                hi_strict: *upper_strict,
            })),
            _ => None,
        },
        (PhysicalType::INT64, PType::I64) => match pred {
            SimpleColumnPredicate::Compare { op, value } => {
                let v = value.as_primitive_opt()?.as_::<i64>();
                Some(TypedPredicate::I64(build_cmp_op(*op, v)?))
            }
            SimpleColumnPredicate::Between {
                lower,
                upper,
                lower_strict,
                upper_strict,
            } => Some(TypedPredicate::I64(CmpOp::Between {
                lo: lower.as_primitive_opt()?.as_::<i64>()?,
                hi: upper.as_primitive_opt()?.as_::<i64>()?,
                lo_strict: *lower_strict,
                hi_strict: *upper_strict,
            })),
            _ => None,
        },
        (PhysicalType::INT64, PType::U64) => match pred {
            SimpleColumnPredicate::Compare { op, value } => {
                let v = value.as_primitive_opt()?.as_::<u64>();
                Some(TypedPredicate::U64(build_cmp_op(*op, v)?))
            }
            SimpleColumnPredicate::Between {
                lower,
                upper,
                lower_strict,
                upper_strict,
            } => Some(TypedPredicate::U64(CmpOp::Between {
                lo: lower.as_primitive_opt()?.as_::<u64>()?,
                hi: upper.as_primitive_opt()?.as_::<u64>()?,
                lo_strict: *lower_strict,
                hi_strict: *upper_strict,
            })),
            _ => None,
        },
        (PhysicalType::FLOAT, PType::F32) => match pred {
            SimpleColumnPredicate::Compare { op, value } => {
                let v = value.as_primitive_opt()?.as_::<f32>();
                Some(TypedPredicate::F32(build_cmp_op(*op, v)?))
            }
            SimpleColumnPredicate::Between {
                lower,
                upper,
                lower_strict,
                upper_strict,
            } => Some(TypedPredicate::F32(CmpOp::Between {
                lo: lower.as_primitive_opt()?.as_::<f32>()?,
                hi: upper.as_primitive_opt()?.as_::<f32>()?,
                lo_strict: *lower_strict,
                hi_strict: *upper_strict,
            })),
            _ => None,
        },
        (PhysicalType::DOUBLE, PType::F64) => match pred {
            SimpleColumnPredicate::Compare { op, value } => {
                let v = value.as_primitive_opt()?.as_::<f64>();
                Some(TypedPredicate::F64(build_cmp_op(*op, v)?))
            }
            SimpleColumnPredicate::Between {
                lower,
                upper,
                lower_strict,
                upper_strict,
            } => Some(TypedPredicate::F64(CmpOp::Between {
                lo: lower.as_primitive_opt()?.as_::<f64>()?,
                hi: upper.as_primitive_opt()?.as_::<f64>()?,
                lo_strict: *lower_strict,
                hi_strict: *upper_strict,
            })),
            _ => None,
        },
        _ => None,
    }
}

/// Evaluates `predicate` directly over PLAIN-encoded primitive pages without materializing
/// an `ArrayRef`. Returns `Ok(None)` if any page is non-PLAIN or the column/predicate is
/// unsupported so the caller can fall back to `decode` + eval.
#[expect(clippy::too_many_arguments)]
pub(crate) fn try_eval_plain_primitive_filter(
    col_meta: &ColumnChunkMetaData,
    col_descr: &ColumnDescPtr,
    dtype: &DType,
    file_len: u64,
    rg_rows: u64,
    page_locations: Option<&[PageLocation]>,
    window_range: &Range<u64>,
    rows: &RowSet,
    slices: &[(Range<u64>, Bytes)],
    predicate: &SimpleColumnPredicate,
) -> VortexResult<Option<RowSet>> {
    if col_descr.max_rep_level() != 0 || col_descr.max_def_level() > 1 {
        return Ok(None);
    }
    let Some(typed_pred) = compile_predicate(col_descr.physical_type(), dtype, predicate) else {
        return Ok(None);
    };
    if rows.is_empty() {
        return Ok(Some(RowSet::empty()));
    }

    let mut stream = PageStream::from_slices(
        slices,
        col_meta,
        col_descr,
        page_locations,
        file_len,
        rg_rows,
        window_range,
        rows,
    )?;

    let mut surviving = Vec::new();
    while let Some(item) = stream.next_page()? {
        let page = item.page;
        if page.encoding() != Encoding::PLAIN {
            return Ok(None);
        }
        let num_values = page.num_values();
        let page_start_row = item.start_row;

        let (validity, values_bytes): (Option<PageValidity>, &[u8]) = match &page {
            Page::DataPage {
                buf,
                def_level_encoding,
                ..
            } => {
                if col_descr.max_def_level() == 0 {
                    (None, buf.as_ref())
                } else {
                    let (val, rest) = DefLevelSplitter::split_v1(
                        buf.as_ref(),
                        num_values,
                        *def_level_encoding,
                    )?;
                    (Some(val), rest)
                }
            }
            Page::DataPageV2 {
                buf,
                def_levels_byte_len,
                ..
            } => {
                if col_descr.max_def_level() == 0 {
                    (None, buf.as_ref())
                } else {
                    let def_len = *def_levels_byte_len as usize;
                    let (val, rest) = DefLevelSplitter::split_v2(buf.as_ref(), num_values, def_len)?;
                    (Some(val), rest)
                }
            }
            Page::DictionaryPage { .. } => continue,
        };

        let elem_size = match col_descr.physical_type() {
            PhysicalType::INT32 | PhysicalType::FLOAT => 4usize,
            PhysicalType::INT64 | PhysicalType::DOUBLE => 8usize,
            _ => return Ok(None),
        };

        let page_end_row = page_start_row + num_values as u64;
        let mut val_idx = 0usize;
        let mut prev_local = 0usize;

        for global_row in rows.iter_in_range(page_start_row..page_end_row) {
            let local_row = (global_row - page_start_row) as usize;
            if let Some(ref val) = validity {
                // Advance value index past skipped valid rows.
                for r in prev_local..local_row {
                    if val.is_valid(r) {
                        val_idx += 1;
                    }
                }
                prev_local = local_row + 1;
                if !val.is_valid(local_row) {
                    if matches!(typed_pred, TypedPredicate::IsNull) {
                        surviving.push(global_row);
                    }
                    continue;
                }
                let cur_val_idx = val_idx;
                val_idx += 1;
                if eval_one_value(typed_pred, values_bytes, cur_val_idx, elem_size) {
                    surviving.push(global_row);
                }
            } else if eval_one_value(typed_pred, values_bytes, local_row, elem_size) {
                surviving.push(global_row);
            }
        }
    }

    Ok(Some(RowSet::from_sorted_ordinals(surviving)))
}

#[inline]
fn eval_one_value(
    pred: TypedPredicate,
    bytes: &[u8],
    val_idx: usize,
    elem_size: usize,
) -> bool {
    match pred {
        TypedPredicate::IsNull => false,
        TypedPredicate::IsNotNull => true,
        TypedPredicate::I32(op) => {
            let off = val_idx * elem_size;
            let v = i32::from_le_bytes([bytes[off], bytes[off + 1], bytes[off + 2], bytes[off + 3]]);
            op.matches(v)
        }
        TypedPredicate::U32(op) => {
            let off = val_idx * elem_size;
            let v = u32::from_le_bytes([bytes[off], bytes[off + 1], bytes[off + 2], bytes[off + 3]]);
            op.matches(v)
        }
        TypedPredicate::I64(op) => {
            let off = val_idx * elem_size;
            let v = i64::from_le_bytes([
                bytes[off],
                bytes[off + 1],
                bytes[off + 2],
                bytes[off + 3],
                bytes[off + 4],
                bytes[off + 5],
                bytes[off + 6],
                bytes[off + 7],
            ]);
            op.matches(v)
        }
        TypedPredicate::U64(op) => {
            let off = val_idx * elem_size;
            let v = u64::from_le_bytes([
                bytes[off],
                bytes[off + 1],
                bytes[off + 2],
                bytes[off + 3],
                bytes[off + 4],
                bytes[off + 5],
                bytes[off + 6],
                bytes[off + 7],
            ]);
            op.matches(v)
        }
        TypedPredicate::F32(op) => {
            let off = val_idx * elem_size;
            let v = f32::from_le_bytes([bytes[off], bytes[off + 1], bytes[off + 2], bytes[off + 3]]);
            op.matches(v)
        }
        TypedPredicate::F64(op) => {
            let off = val_idx * elem_size;
            let v = f64::from_le_bytes([
                bytes[off],
                bytes[off + 1],
                bytes[off + 2],
                bytes[off + 3],
                bytes[off + 4],
                bytes[off + 5],
                bytes[off + 6],
                bytes[off + 7],
            ]);
            op.matches(v)
        }
    }
}
