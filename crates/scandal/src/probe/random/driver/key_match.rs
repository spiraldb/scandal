//! Zone pruning, sorted-primary `LeafNode::probe_sorted` narrowing, and zero-alloc borrowed
//! `DynamicValueRef` composite key matching for [`super::RandomProbe`].

use std::cmp::Ordering;
use std::ops::Range;

use smallvec::SmallVec;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::half::f16;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::BitBufferView;
use vortex_error::{VortexResult, vortex_bail};
use vortex_mask::Mask;

use crate::kernel::probe::dynamic_key::{DynamicValue, DynamicValueRef, WaveKeyMap};
use crate::kernel::probe::vbv_bytes;
use crate::kernel::{SortDirection, SortOrder};
use crate::morsel::CanonicalSlots;
use crate::plan::{FieldOrdinal, KeySlice, RowSet};
use crate::probe::projection::{ProbeOutput, ReadyProjection, logical_keys};
use crate::probe::random::batch::CompositeKey;
use crate::probe::search::Search;

use super::{ChunkDesc, KeyChunkTask, KeySchema, Payload};

mod zones;
pub(super) use zones::{ChunkCandidates, WaveIndex};

impl KeySchema {
    pub(super) fn evaluate_key_tasks(
        &self,
        tasks: &[KeyChunkTask],
        mut wave: ReadyProjection,
        slots: &CanonicalSlots,
        columns: &ProbeOutput,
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
                RowSet::from_indices(unique_rows)?,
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
    // Check unordered keys (nulls / NaNs / cross-domain). Nulls or non-NaN unordered values
    // fall back to full decode; NaNs are placed at the end (Ascending) or start (Descending).
    let mut nan_sample: Option<&DynamicValue> = None;
    for &id in &task.candidates.unordered_ids {
        let Some(first) = task.wave.primary_value(id) else {
            return Ok(None);
        };
        if !first.is_nan() {
            return Ok(None);
        }
        nan_sample = Some(first);
    }

    let leaf_dtype = search.plan.dtype();
    let ordered_ids = &task.candidates.ordered_ids;
    let mut encoded =
        Vec::with_capacity((ordered_ids.len() + usize::from(nan_sample.is_some())) * 8);
    let mut encoded_count = 0usize;

    if order.direction == SortDirection::Descending
        && let Some(nan) = nan_sample
    {
        if !nan.encode_le_for_dtype(leaf_dtype, &mut encoded) {
            return Ok(None);
        }
        encoded_count += 1;
    }

    // `ordered_ids` is already sorted in ascending primary-key order by `WaveIndex::prune`.
    let mut prev: Option<&DynamicValue> = None;
    let mut encode_one = |id: u32| -> bool {
        let Some(val) = task.wave.primary_value(id) else {
            return false;
        };
        if prev == Some(val) {
            return true;
        }
        prev = Some(val);
        if !val.encode_le_for_dtype(leaf_dtype, &mut encoded) {
            return false;
        }
        encoded_count += 1;
        true
    };
    match order.direction {
        SortDirection::Ascending => {
            for &id in ordered_ids {
                if !encode_one(id) {
                    return Ok(None);
                }
            }
        }
        SortDirection::Descending => {
            for &id in ordered_ids.iter().rev() {
                if !encode_one(id) {
                    return Ok(None);
                }
            }
        }
    }

    if order.direction == SortDirection::Ascending
        && let Some(nan) = nan_sample
    {
        if !nan.encode_le_for_dtype(leaf_dtype, &mut encoded) {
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

fn match_decoded_keys_to_requests(
    decoded_cols: &[ArrayRef],
    local_ordinals: &[u64],
    task: &KeyChunkTask,
    primary: SortOrder,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<(u64, u32)>> {
    let nrows = local_ordinals.len();
    let ncols = decoded_cols.len();
    let index = task.wave.hash_index();
    if nrows == 0 || ncols == 0 || index.is_empty() {
        return Ok(Vec::new());
    }

    let mut owned_cols = Vec::with_capacity(ncols);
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
        let all_valid = valid.all_true();
        let data = match array {
            Canonical::Primitive(prim) => KeyColumnOwned::Primitive(prim),
            Canonical::Bool(b) => KeyColumnOwned::Bool(b),
            Canonical::VarBinView(vbv) => KeyColumnOwned::VarBinView {
                is_utf8: matches!(vbv.dtype(), DType::Utf8(_)),
                array: vbv,
            },
            other => KeyColumnOwned::Other(other.into_array()),
        };
        owned_cols.push(PreparedKeyColumn {
            data,
            valid,
            all_valid,
        });
    }

    let views: Vec<KeyColumnView<'_>> = owned_cols.iter().map(PreparedKeyColumn::view).collect();
    let tail_order = SortOrder::ascending_sql();
    let mut out = Vec::new();

    // Fast path: all columns are natively borrowable (zero scalar allocations per row).
    let has_other = views
        .iter()
        .any(|v| matches!(v.kind, KeyColumnKind::Other(_)));

    if !has_other {
        let mut tuple: SmallVec<[DynamicValueRef<'_>; 2]> = SmallVec::with_capacity(ncols);
        'rows: for (row, &local) in local_ordinals.iter().enumerate() {
            tuple.clear();
            for (pos, col) in views.iter().enumerate() {
                let order = if pos == 0 { primary } else { tail_order };
                let Some(val) = col.borrow_native(row, order) else {
                    continue 'rows;
                };
                tuple.push(val);
            }
            if let Some(requests) = index.get(&tuple) {
                for &idx in requests {
                    if task.candidates.contains(idx) {
                        out.push((local, idx));
                    }
                }
            }
        }
        return Ok(out);
    }

    let mut scratch_owned: SmallVec<[DynamicValue; 1]> = SmallVec::new();
    'rows_fallback: for (row, &local) in local_ordinals.iter().enumerate() {
        scratch_owned.clear();
        let mut owned_slots: SmallVec<[Option<usize>; 2]> = SmallVec::with_capacity(ncols);
        let mut native_vals: SmallVec<[DynamicValueRef<'_>; 2]> = SmallVec::with_capacity(ncols);
        for (pos, col) in views.iter().enumerate() {
            let order = if pos == 0 { primary } else { tail_order };
            if !col.all_valid && !col.valid.value(row) {
                if order.null_eq {
                    owned_slots.push(None);
                    native_vals.push(DynamicValueRef::Null);
                    continue;
                }
                continue 'rows_fallback;
            }
            match col.kind {
                KeyColumnKind::Other(arr) => {
                    let Some(val) = DynamicValue::key(&arr.execute_scalar(row, ctx)?, order) else {
                        continue 'rows_fallback;
                    };
                    let slot = scratch_owned.len();
                    scratch_owned.push(val);
                    owned_slots.push(Some(slot));
                    native_vals.push(DynamicValueRef::Null);
                }
                _ => {
                    let Some(val) = col.borrow_native(row, order) else {
                        continue 'rows_fallback;
                    };
                    owned_slots.push(None);
                    native_vals.push(val);
                }
            }
        }
        let mut tuple: SmallVec<[DynamicValueRef<'_>; 2]> = SmallVec::with_capacity(ncols);
        for (slot, native) in owned_slots.into_iter().zip(native_vals) {
            tuple.push(match slot {
                Some(i) => scratch_owned[i].as_ref(),
                None => native,
            });
        }
        if let Some(requests) = index.get(&tuple) {
            for &idx in requests {
                if task.candidates.contains(idx) {
                    out.push((local, idx));
                }
            }
        }
    }
    Ok(out)
}

enum KeyColumnOwned {
    Primitive(PrimitiveArray),
    Bool(BoolArray),
    VarBinView {
        is_utf8: bool,
        array: VarBinViewArray,
    },
    Other(ArrayRef),
}

struct PreparedKeyColumn {
    data: KeyColumnOwned,
    valid: Mask,
    all_valid: bool,
}

impl PreparedKeyColumn {
    fn view(&self) -> KeyColumnView<'_> {
        let kind = match &self.data {
            KeyColumnOwned::Primitive(array) => match array.ptype() {
                PType::I8 => KeyColumnKind::I8(array.as_slice::<i8>()),
                PType::I16 => KeyColumnKind::I16(array.as_slice::<i16>()),
                PType::I32 => KeyColumnKind::I32(array.as_slice::<i32>()),
                PType::I64 => KeyColumnKind::I64(array.as_slice::<i64>()),
                PType::U8 => KeyColumnKind::U8(array.as_slice::<u8>()),
                PType::U16 => KeyColumnKind::U16(array.as_slice::<u16>()),
                PType::U32 => KeyColumnKind::U32(array.as_slice::<u32>()),
                PType::U64 => KeyColumnKind::U64(array.as_slice::<u64>()),
                PType::F16 => KeyColumnKind::F16(array.as_slice::<f16>()),
                PType::F32 => KeyColumnKind::F32(array.as_slice::<f32>()),
                PType::F64 => KeyColumnKind::F64(array.as_slice::<f64>()),
            },
            KeyColumnOwned::Bool(array) => KeyColumnKind::Bool(array.bit_buffer_view()),
            KeyColumnOwned::VarBinView { is_utf8, array } => {
                if *is_utf8 {
                    KeyColumnKind::Utf8(array)
                } else {
                    KeyColumnKind::Binary(array)
                }
            }
            KeyColumnOwned::Other(array) => KeyColumnKind::Other(array),
        };
        KeyColumnView {
            kind,
            valid: &self.valid,
            all_valid: self.all_valid,
        }
    }
}

enum KeyColumnKind<'a> {
    I8(&'a [i8]),
    I16(&'a [i16]),
    I32(&'a [i32]),
    I64(&'a [i64]),
    U8(&'a [u8]),
    U16(&'a [u16]),
    U32(&'a [u32]),
    U64(&'a [u64]),
    F16(&'a [f16]),
    F32(&'a [f32]),
    F64(&'a [f64]),
    Bool(BitBufferView<'a>),
    Utf8(&'a VarBinViewArray),
    Binary(&'a VarBinViewArray),
    Other(&'a ArrayRef),
}

struct KeyColumnView<'a> {
    kind: KeyColumnKind<'a>,
    valid: &'a Mask,
    all_valid: bool,
}

impl<'a> KeyColumnView<'a> {
    #[inline]
    fn borrow_native(&self, row: usize, order: SortOrder) -> Option<DynamicValueRef<'a>> {
        if !self.all_valid && !self.valid.value(row) {
            return order.null_eq.then_some(DynamicValueRef::Null);
        }
        let value = match &self.kind {
            KeyColumnKind::I8(s) => DynamicValueRef::I64(i64::from(s[row])),
            KeyColumnKind::I16(s) => DynamicValueRef::I64(i64::from(s[row])),
            KeyColumnKind::I32(s) => DynamicValueRef::I64(i64::from(s[row])),
            KeyColumnKind::I64(s) => DynamicValueRef::I64(s[row]),
            KeyColumnKind::U8(s) => DynamicValueRef::U64(u64::from(s[row])),
            KeyColumnKind::U16(s) => DynamicValueRef::U64(u64::from(s[row])),
            KeyColumnKind::U32(s) => DynamicValueRef::U64(u64::from(s[row])),
            KeyColumnKind::U64(s) => DynamicValueRef::U64(s[row]),
            KeyColumnKind::F16(s) => DynamicValueRef::from_f16(s[row]),
            KeyColumnKind::F32(s) => DynamicValueRef::from_f32(s[row]),
            KeyColumnKind::F64(s) => DynamicValueRef::from_f64(s[row]),
            KeyColumnKind::Bool(bits) => DynamicValueRef::Bool(bits.value(row)),
            KeyColumnKind::Utf8(vbv) => DynamicValueRef::Utf8(vbv_bytes(vbv, row)),
            KeyColumnKind::Binary(vbv) => DynamicValueRef::Bytes(vbv_bytes(vbv, row)),
            KeyColumnKind::Other(_) => return None,
        };
        value.normalize(order)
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
    RowSet::from_ranges(runs)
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
    RowSet::from_ranges(runs)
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
