//! Zone pruning, sorted-primary `LeafNode::probe_sorted` narrowing, and `DynamicValue` composite
//! key matching for [`RandomProbe`].

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail};

use crate::kernel::{SortDirection, SortOrder};
use crate::plan::{FieldId, KeySlice, RowSet};
use crate::probe::projection::{ProjectionBatch, logical_keys};
use crate::probe::random::batch::CompositeKey;
use crate::probe::search::Search;

use super::{ChunkDesc, KeyChunkTask, MatchedKeyChunk, RandomProbe};

type KeyCandidateBucket = Vec<(u32, Vec<DynamicValue>)>;

impl RandomProbe {
    pub(super) fn evaluate_key_tasks(
        &mut self,
        tasks: &[KeyChunkTask],
        wave: &mut ProjectionBatch,
    ) -> VortexResult<Vec<MatchedKeyChunk>> {
        let Some(ks) = self.key_schema.clone() else {
            vortex_bail!("missing KeySchema");
        };
        let mut matched_chunks = Vec::new();

        for task in tasks {
            let chunk_plan = Arc::clone(&self.files[task.file_idx].chunks[task.chunk_idx].plan);
            let primary_col = ks.key_cols[0];

            let mut narrowed_rows = task.candidate_rows.clone();
            if let Some(sort_order) = ks.primary_sort
                && let Some(search) = wave.search(task.projection_id, primary_col)?
                && let Some(bounded) =
                    try_probe_sorted_primary(&search, &task.candidates, sort_order)?
            {
                if bounded.is_empty() {
                    continue;
                }
                if wave.narrow(task.projection_id, &bounded)? {
                    narrowed_rows = bounded;
                }
            }

            let batch = wave.decode(
                task.projection_id,
                &self.canonical_slots,
                &mut self.exec_ctx,
            )?;
            let decoded_key_cols = logical_keys(
                batch,
                &chunk_plan,
                ks.key_cols.iter().copied(),
                &mut self.exec_ctx,
            )?;

            let local_ordinals = expand_row_set_ordinals(&narrowed_rows);
            if local_ordinals.is_empty() {
                continue;
            }

            let matches_in_chunk = match_decoded_keys_to_requests(
                &decoded_key_cols,
                &local_ordinals,
                &task.candidates,
                ks.primary_sort.unwrap_or_else(SortOrder::ascending_sql),
                &mut self.exec_ctx,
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

            matched_chunks.push(MatchedKeyChunk {
                file_idx: task.file_idx,
                chunk_idx: task.chunk_idx,
                unique_local_rows: RowSet::from_sorted_unique_indices(unique_rows),
                req_mappings: matches_in_chunk,
            });
        }

        Ok(matched_chunks)
    }
}

pub(super) fn prune_chunk_zones_for_keys(
    chunk: &ChunkDesc,
    chunk_rows: u64,
    key_cols: &[FieldId],
    keys: &[CompositeKey],
) -> (Vec<(u32, CompositeKey)>, RowSet, u64, u64) {
    let Some((z_src, z_delta)) = chunk.zones.last() else {
        let all_cands: Vec<(u32, CompositeKey)> = keys
            .iter()
            .enumerate()
            .map(|(i, k)| (u32::try_from(i).unwrap_or(u32::MAX), k.clone()))
            .collect();
        return (all_cands, RowSet::from_range(0..chunk_rows), 0, 1);
    };

    let bounds = z_src.zone_bounds();
    let nzones = bounds.len();
    if nzones == 0 {
        return (Vec::new(), RowSet::empty(), 0, 0);
    }

    let chunk_in_src_start = *z_delta;
    let chunk_in_src_end = z_delta.saturating_add(chunk_rows);

    let mut zone_has_match = vec![false; nzones];
    let mut surviving_cands: Vec<(u32, CompositeKey)> = Vec::new();

    for (req_i, key) in keys.iter().enumerate() {
        let mut any_zone_for_key = false;
        for (z, z_matched) in zone_has_match.iter_mut().enumerate() {
            if let Some(zr) = bounds.range(z)
                && (zr.end <= chunk_in_src_start || zr.start >= chunk_in_src_end)
            {
                continue;
            }
            if key_might_exist_in_zone(chunk, z, key_cols, key) {
                *z_matched = true;
                any_zone_for_key = true;
            }
        }
        if any_zone_for_key {
            surviving_cands.push((u32::try_from(req_i).unwrap_or(u32::MAX), key.clone()));
        }
    }

    let mut runs = Vec::new();
    let mut pruned = 0_u64;
    let mut touched = 0_u64;
    for (z, &hit) in zone_has_match.iter().enumerate() {
        let Some(zr) = bounds.range(z) else {
            continue;
        };
        if zr.end <= chunk_in_src_start || zr.start >= chunk_in_src_end {
            continue;
        }
        if hit {
            touched += 1;
            let ov_start = zr.start.max(chunk_in_src_start) - chunk_in_src_start;
            let ov_end = (zr.end.min(chunk_in_src_end) - chunk_in_src_start).min(chunk_rows);
            if ov_start < ov_end {
                runs.push(ov_start..ov_end);
            }
        } else {
            pruned += 1;
        }
    }

    (surviving_cands, RowSet::from_ranges(runs), pruned, touched)
}

fn key_might_exist_in_zone(
    chunk: &ChunkDesc,
    zone_idx: usize,
    key_cols: &[FieldId],
    key: &CompositeKey,
) -> bool {
    for (pos, &col_id) in key_cols.iter().enumerate() {
        let Some(k_scalar) = key.fields().get(pos) else {
            continue;
        };
        let Some(k_dyn) = DynamicValue::from_scalar(k_scalar) else {
            continue;
        };
        if let Some(z_bounds) = chunk.cached_col_bounds.get(&col_id)
            && let Some((min_opt, max_opt)) = z_bounds.get(zone_idx)
        {
            if let Some(lo_s) = min_opt
                && let Some(lo_dyn) = DynamicValue::from_scalar(lo_s)
                && k_dyn.partial_cmp_value(&lo_dyn) == Some(Ordering::Less)
            {
                return false;
            }
            if let Some(hi_s) = max_opt
                && let Some(hi_dyn) = DynamicValue::from_scalar(hi_s)
                && k_dyn.partial_cmp_value(&hi_dyn) == Some(Ordering::Greater)
            {
                return false;
            }
        }
    }
    true
}

fn try_probe_sorted_primary(
    search: &Search<'_>,
    candidates: &[(u32, CompositeKey)],
    order: SortOrder,
) -> VortexResult<Option<RowSet>> {
    let mut scalar_keys: Vec<&Scalar> = Vec::with_capacity(candidates.len());
    for (_, ck) in candidates {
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
    candidates: &[(u32, CompositeKey)],
    primary: SortOrder,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<(u64, u32)>> {
    let nrows = local_ordinals.len();
    let ncols = decoded_cols.len();
    if nrows == 0 || ncols == 0 {
        return Ok(Vec::new());
    }

    let mut canon_cols = Vec::with_capacity(ncols);
    for col in decoded_cols {
        canon_cols.push(col.clone().execute::<Canonical>(ctx)?.into_array());
    }

    let mut key_index: FxHashMap<DynamicValue, KeyCandidateBucket> = FxHashMap::default();
    for (req_idx, ck) in candidates {
        let mut dyn_fields = Vec::with_capacity(ncols);
        let mut valid_key = true;
        for (pos, f) in ck.fields().iter().enumerate() {
            let equality = if pos == 0 {
                primary
            } else {
                SortOrder::ascending_sql()
            };
            if let Some(dv) = DynamicValue::key(f, equality) {
                dyn_fields.push(dv);
            } else {
                valid_key = false;
                break;
            }
        }
        if !valid_key || dyn_fields.len() != ncols {
            continue;
        }
        let head = dyn_fields[0].clone();
        key_index
            .entry(head)
            .or_default()
            .push((*req_idx, dyn_fields));
    }
    if key_index.is_empty() {
        return Ok(Vec::new());
    }

    let mut out = Vec::new();
    for (row_pos, &local_ord) in local_ordinals.iter().enumerate() {
        let s0 = canon_cols[0].execute_scalar(row_pos, ctx)?;
        let Some(dv0) = DynamicValue::key(&s0, primary) else {
            continue;
        };
        let Some(bucket) = key_index.get(&dv0) else {
            continue;
        };

        let mut row_tail: Option<Vec<DynamicValue>> = None;
        for (req_idx, target_fields) in bucket {
            if ncols == 1 {
                out.push((local_ord, *req_idx));
                continue;
            }
            if row_tail.is_none() {
                let mut tail = Vec::with_capacity(ncols - 1);
                let mut all_non_null = true;
                for c in &canon_cols[1..] {
                    let sc = c.execute_scalar(row_pos, ctx)?;
                    if let Some(dv) = DynamicValue::key(&sc, SortOrder::ascending_sql()) {
                        tail.push(dv);
                    } else {
                        all_non_null = false;
                        break;
                    }
                }
                if !all_non_null {
                    break;
                }
                row_tail = Some(tail);
            }
            if let Some(rt) = &row_tail
                && rt.as_slice() == &target_fields[1..]
            {
                out.push((local_ord, *req_idx));
            }
        }
    }

    Ok(out)
}

pub(super) fn expand_row_set_ordinals(rows: &RowSet) -> Vec<u64> {
    let mut out = Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(0));
    for r in rows.to_runs_vec() {
        out.extend(r);
    }
    out
}

#[inline]
pub(super) fn surviving_arg_from(rows: RowSet) -> RowSet {
    rows
}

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
    Utf8(String),
    Bytes(Vec<u8>),
}

impl DynamicValue {
    fn key(s: &Scalar, order: SortOrder) -> Option<Self> {
        if s.is_null() {
            return order.null_eq.then_some(Self::Null);
        }
        match Self::from_scalar(s)? {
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
            return match p.pvalue()? {
                PValue::I8(v) => Some(Self::I64(i64::from(v))),
                PValue::I16(v) => Some(Self::I64(i64::from(v))),
                PValue::I32(v) => Some(Self::I64(i64::from(v))),
                PValue::I64(v) => Some(Self::I64(v)),
                PValue::U8(v) => Some(Self::U64(u64::from(v))),
                PValue::U16(v) => Some(Self::U64(u64::from(v))),
                PValue::U32(v) => Some(Self::U64(u64::from(v))),
                PValue::U64(v) => Some(Self::U64(v)),
                PValue::F16(v) => {
                    let f = f64::from(v.to_f32());
                    Some(Self::F64Bits(if f == 0.0 {
                        0.0_f64.to_bits()
                    } else {
                        f.to_bits()
                    }))
                }
                PValue::F32(v) => {
                    let f = f64::from(v);
                    Some(Self::F64Bits(if f == 0.0 {
                        0.0_f64.to_bits()
                    } else {
                        f.to_bits()
                    }))
                }
                PValue::F64(v) => Some(Self::F64Bits(if v == 0.0 {
                    0.0_f64.to_bits()
                } else {
                    v.to_bits()
                })),
            };
        }
        if let Some(b) = s.as_bool_opt() {
            return b.value().map(Self::Bool);
        }
        if let Some(u) = s.as_utf8_opt() {
            return u.value().map(|bs| Self::Utf8(bs.as_str().to_owned()));
        }
        if let Some(bin) = s.as_binary_opt() {
            return bin.value().map(|b| Self::Bytes(b.as_slice().to_vec()));
        }
        None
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
