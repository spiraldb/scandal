//! Zone pruning, sorted-primary `LeafNode::probe_sorted` narrowing, and `DynamicValue` composite
//! key matching for [`super::RandomProbe`].

use crate::morsel::CanonicalSlots;
use std::cmp::Ordering;
use std::ops::Range;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, match_each_native_ptype};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail};
use vortex_mask::Mask;

use crate::kernel::{SortDirection, SortOrder};
use crate::plan::{ColMask, FieldId, KeySlice, RowSet};
use crate::probe::projection::{ReadyProjection, logical_keys};
use crate::probe::random::batch::CompositeKey;
use crate::probe::search::Search;

use super::{ChunkDesc, KeyChunkTask, KeySchema, Payload};

mod zones;
pub(super) use zones::WaveIndex;

impl KeySchema {
    pub(super) fn evaluate_key_tasks(
        &self,
        tasks: &[KeyChunkTask],
        mut wave: ReadyProjection,
        slots: &CanonicalSlots,
        columns: &ColMask,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Payload> {
        let mut payload = Payload::default();

        for task in tasks {
            let id = task.projection_id;
            let primary_col = self.key_cols[0];

            if let Some(sort_order) = self.primary_sort
                && let Some(search) = wave.search(id, primary_col)?
                && let Some(bounded) = try_probe_sorted_primary(&search, task, sort_order)?
            {
                if bounded.is_empty() {
                    continue;
                }
                wave.narrow(id, &bounded)?;
            }

            let batch = wave.decode(id, slots, ctx)?;
            let decoded_key_cols =
                logical_keys(batch, wave.plan(id), self.key_cols.iter().copied(), ctx)?;

            let local_ordinals = expand_row_set_ordinals(wave.rows(id));
            if local_ordinals.is_empty() {
                continue;
            }

            let matches_in_chunk = match_decoded_keys_to_requests(
                &decoded_key_cols,
                &local_ordinals,
                task,
                self.primary_sort.unwrap_or_else(SortOrder::ascending_sql),
                ctx,
            )?;
            if matches_in_chunk.is_empty() {
                continue;
            }

            let mut unique_rows = Vec::with_capacity(matches_in_chunk.len());
            for &(local_r, _) in &matches_in_chunk {
                if unique_rows.last().copied() != Some(local_r) {
                    unique_rows.push(local_r);
                }
            }
            unique_rows.sort_unstable();
            unique_rows.dedup();

            payload.push(
                wave.plan(id),
                RowSet::from_sorted_unique_indices(unique_rows),
                matches_in_chunk,
                columns,
            )?;
        }

        payload.wave.reuse(wave.into_buffers());
        Ok(payload)
    }
}

fn try_probe_sorted_primary(
    search: &Search<'_>,
    task: &KeyChunkTask,
    order: SortOrder,
) -> VortexResult<Option<RowSet>> {
    let mut scalar_keys: Vec<&Scalar> = Vec::with_capacity(task.candidates.len());
    for &idx in &task.candidates {
        let ck = &task.keys[idx as usize];
        let Some(first) = ck.fields().first() else {
            return Ok(None);
        };
        if first.is_null() {
            return Ok(None);
        }
        scalar_keys.push(first);
    }
    scalar_keys.sort_by(|a, b| cmp_probe_scalars(a, b, order));
    scalar_keys.dedup();

    let mut encoded = Vec::with_capacity(scalar_keys.len() * 8);
    let mut encoded_count = 0usize;
    for s in scalar_keys {
        if !encode_scalar_key_le(s, search.plan.dtype(), &mut encoded) {
            return Ok(None);
        }
        encoded_count += 1;
    }
    if encoded_count == 0 {
        return Ok(Some(RowSet::empty()));
    }

    let key_slice = KeySlice {
        data: &encoded,
        len: encoded_count,
    };
    search.probe(&key_slice, &order)
}

fn cmp_probe_scalars(a: &Scalar, b: &Scalar, order: SortOrder) -> Ordering {
    let (Some(da), Some(db)) = (DynamicValue::from_scalar(a), DynamicValue::from_scalar(b)) else {
        return Ordering::Equal;
    };
    if let (DynamicValue::F64Bits(a), DynamicValue::F64Bits(b)) = (&da, &db) {
        return order.cmp_f64_order(f64::from_bits(*a), f64::from_bits(*b));
    }
    if let Some(ord) = da.partial_cmp_value(&db) {
        return match order.direction {
            SortDirection::Ascending => ord,
            SortDirection::Descending => ord.reverse(),
        };
    }
    Ordering::Equal
}

fn encode_scalar_key_le(s: &Scalar, leaf_dtype: &DType, out: &mut Vec<u8>) -> bool {
    if let DType::Primitive(pt, _) = leaf_dtype
        && let Some(ps) = s.as_primitive_opt()
        && let Some(pv) = ps.pvalue()
    {
        match (pt, pv) {
            (PType::I32, PValue::I32(v)) => {
                out.extend_from_slice(&v.to_le_bytes());
                return true;
            }
            (PType::I32, PValue::I64(v)) => {
                if let Ok(v32) = i32::try_from(v) {
                    out.extend_from_slice(&v32.to_le_bytes());
                    return true;
                }
            }
            (PType::I64, PValue::I64(v)) => {
                out.extend_from_slice(&v.to_le_bytes());
                return true;
            }
            (PType::I64, PValue::I32(v)) => {
                out.extend_from_slice(&i64::from(v).to_le_bytes());
                return true;
            }
            (PType::U32, PValue::U32(v)) => {
                out.extend_from_slice(&v.to_le_bytes());
                return true;
            }
            (PType::U64, PValue::U64(v)) => {
                out.extend_from_slice(&v.to_le_bytes());
                return true;
            }
            (PType::F64, PValue::F64(v)) => {
                out.extend_from_slice(&v.to_le_bytes());
                return true;
            }
            (PType::F32, PValue::F32(v)) => {
                out.extend_from_slice(&v.to_le_bytes());
                return true;
            }
            _ => return false,
        }
    }
    if matches!(leaf_dtype, DType::Utf8(_))
        && let Some(u) = s.as_utf8_opt()
        && let Some(val) = u.value()
    {
        let bytes = val.as_bytes();
        let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(bytes);
        return true;
    }
    if matches!(leaf_dtype, DType::Binary(_))
        && let Some(b) = s.as_binary_opt()
        && let Some(val) = b.value()
    {
        let bytes = val.as_slice();
        let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(bytes);
        return true;
    }
    false
}

fn match_decoded_keys_to_requests(
    decoded_cols: &[ArrayRef],
    local_ordinals: &[u64],
    task: &KeyChunkTask,
    primary: SortOrder,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<(u64, u32)>> {
    let nrows = local_ordinals.len();
    let ncols = decoded_cols.len();
    if nrows == 0 || ncols == 0 {
        return Ok(Vec::new());
    }

    let mut columns = Vec::with_capacity(ncols);
    for col in decoded_cols {
        if col.len() != nrows {
            vortex_bail!("decoded point keys have a different length than their selection");
        }
        let array = col.clone().execute::<Canonical>(ctx)?;
        let valid = array
            .clone()
            .into_array()
            .validity()?
            .execute_mask(nrows, ctx)?;
        columns.push(KeyColumn { array, valid });
    }

    // Hash the entire tuple. A popular leading field must not force a
    // linear scan of every request for each matching physical row.
    type Tuple = SmallVec<[DynamicValue; 2]>;
    let mut index: FxHashMap<Tuple, SmallVec<[u32; 1]>> = FxHashMap::default();
    let equality = |pos| {
        if pos == 0 {
            primary
        } else {
            SortOrder::ascending_sql()
        }
    };
    for &idx in &task.candidates {
        let key = &task.keys[idx as usize];
        let tuple = key
            .fields()
            .iter()
            .enumerate()
            .map(|(pos, value)| DynamicValue::key(value, equality(pos)))
            .collect::<Option<Tuple>>();
        if let Some(tuple) = tuple {
            index.entry(tuple).or_default().push(idx);
        }
    }
    let mut out = Vec::new();
    if index.is_empty() {
        return Ok(out);
    }
    let mut tuple = Tuple::with_capacity(ncols);
    'rows: for (row, &local) in local_ordinals.iter().enumerate() {
        tuple.clear();
        for (pos, col) in columns.iter().enumerate() {
            let Some(value) = col.key(row, equality(pos), ctx)? else {
                continue 'rows;
            };
            tuple.push(value);
        }
        if let Some(requests) = index.get(&tuple) {
            out.extend(requests.iter().map(|&idx| (local, idx)));
        }
    }
    Ok(out)
}

struct KeyColumn {
    array: Canonical,
    valid: Mask,
}

impl KeyColumn {
    fn key(
        &self,
        row: usize,
        order: SortOrder,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<DynamicValue>> {
        if !self.valid.value(row) {
            return Ok(order.null_eq.then_some(DynamicValue::Null));
        }
        let value = match &self.array {
            Canonical::Primitive(array) => match_each_native_ptype!(array.ptype(), |T| {
                DynamicValue::primitive(PValue::from(array.as_slice::<T>()[row]))
            }),
            Canonical::Bool(array) => DynamicValue::Bool(array.to_bit_buffer().value(row)),
            Canonical::VarBinView(array) => {
                if matches!(array.dtype(), DType::Utf8(_)) {
                    DynamicValue::Utf8(array.bytes_at(row))
                } else {
                    DynamicValue::Bytes(array.bytes_at(row))
                }
            }
            other => {
                return Ok(DynamicValue::key(
                    &other.clone().into_array().execute_scalar(row, ctx)?,
                    order,
                ));
            }
        };
        Ok(value.normalize(order))
    }
}

pub(super) fn expand_row_set_ordinals(rows: &RowSet) -> Vec<u64> {
    let mut out = Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(0));
    for r in rows.to_runs_vec() {
        out.extend(r);
    }
    out
}

#[inline]
pub(super) fn shift_row_set_right(rows: &RowSet, offset: u64) -> RowSet {
    if offset == 0 {
        return rows.clone();
    }
    let runs: Vec<Range<u64>> = rows
        .to_runs_vec()
        .into_iter()
        .filter_map(|r| {
            let s = r.start.saturating_add(offset);
            let e = r.end.saturating_add(offset);
            (s < e).then_some(s..e)
        })
        .collect();
    RowSet::from_sorted_disjoint_runs(runs)
}

pub(super) fn shift_row_set_left(rows: &RowSet, offset: u64) -> RowSet {
    if offset == 0 {
        return rows.clone();
    }
    let runs: Vec<Range<u64>> = rows
        .to_runs_vec()
        .into_iter()
        .filter_map(|r| {
            let s = r.start.saturating_sub(offset);
            let e = r.end.saturating_sub(offset);
            (s < e).then_some(s..e)
        })
        .collect();
    RowSet::from_sorted_disjoint_runs(runs)
}

/// The comparison domains supported by DynamicValue. A null-only column
/// does not constrain the type used by non-null partitions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum KeyType {
    Null,
    Signed,
    Unsigned,
    Float,
    Bool,
    Utf8,
    Binary,
}

impl KeyType {
    pub(super) fn check(self, dtype: &DType) -> VortexResult<Self> {
        let actual = match dtype {
            DType::Null => return Ok(self),
            DType::Primitive(PType::I8 | PType::I16 | PType::I32 | PType::I64, _) => Self::Signed,
            DType::Primitive(PType::U8 | PType::U16 | PType::U32 | PType::U64, _) => Self::Unsigned,
            DType::Primitive(PType::F16 | PType::F32 | PType::F64, _) => Self::Float,
            DType::Bool(_) => Self::Bool,
            DType::Utf8(_) => Self::Utf8,
            DType::Binary(_) => Self::Binary,
            _ => vortex_bail!("unsupported point key type {dtype}"),
        };
        if self != Self::Null && self != actual {
            vortex_bail!("expected {self:?} point key, got {dtype}");
        }
        Ok(actual)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum DynamicValue {
    Null,
    I64(i64),
    U64(u64),
    F64Bits(u64),
    Bool(bool),
    Utf8(ByteBuffer),
    Bytes(ByteBuffer),
}

impl DynamicValue {
    fn key(s: &Scalar, order: SortOrder) -> Option<Self> {
        if s.is_null() {
            return order.null_eq.then_some(Self::Null);
        }
        Self::from_scalar(s)?.normalize(order)
    }

    fn normalize(self, order: SortOrder) -> Option<Self> {
        match self {
            Self::F64Bits(bits) if f64::from_bits(bits).is_nan() => {
                order.nan_eq.then_some(Self::F64Bits(f64::NAN.to_bits()))
            }
            value => Some(value),
        }
    }

    fn from_scalar(s: &Scalar) -> Option<Self> {
        if s.is_null() {
            return None;
        }
        if let Some(p) = s.as_primitive_opt() {
            return Some(Self::primitive(p.pvalue()?));
        }
        if let Some(b) = s.as_bool_opt() {
            return b.value().map(Self::Bool);
        }
        if let Some(u) = s.as_utf8_opt() {
            return u.value().map(|bs| Self::Utf8(bs.inner().clone()));
        }
        if let Some(bin) = s.as_binary_opt() {
            return bin.value().map(|b| Self::Bytes(b.clone()));
        }
        None
    }

    fn primitive(value: PValue) -> Self {
        match value {
            PValue::I8(v) => Self::I64(i64::from(v)),
            PValue::I16(v) => Self::I64(i64::from(v)),
            PValue::I32(v) => Self::I64(i64::from(v)),
            PValue::I64(v) => Self::I64(v),
            PValue::U8(v) => Self::U64(u64::from(v)),
            PValue::U16(v) => Self::U64(u64::from(v)),
            PValue::U32(v) => Self::U64(u64::from(v)),
            PValue::U64(v) => Self::U64(v),
            PValue::F16(v) => {
                let f = f64::from(v.to_f32());
                Self::F64Bits(if f == 0.0 {
                    0.0_f64.to_bits()
                } else {
                    f.to_bits()
                })
            }
            PValue::F32(v) => {
                let f = f64::from(v);
                Self::F64Bits(if f == 0.0 {
                    0.0_f64.to_bits()
                } else {
                    f.to_bits()
                })
            }
            PValue::F64(v) => Self::F64Bits(if v == 0.0 {
                0.0_f64.to_bits()
            } else {
                v.to_bits()
            }),
        }
    }

    fn partial_cmp_value(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::I64(a), Self::I64(b)) => Some(a.cmp(b)),
            (Self::U64(a), Self::U64(b)) => Some(a.cmp(b)),
            (Self::F64Bits(a), Self::F64Bits(b)) => {
                f64::from_bits(*a).partial_cmp(&f64::from_bits(*b))
            }
            (Self::Bool(a), Self::Bool(b)) => Some(a.cmp(b)),
            (Self::Utf8(a), Self::Utf8(b)) => Some(a.cmp(b)),
            (Self::Bytes(a), Self::Bytes(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }
}
