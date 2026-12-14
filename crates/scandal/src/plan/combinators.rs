//! Reusable zero-variant schema-evolution, partition-column, and virtual-column combinators.
//!
//! Provides composable [`LeafNode`], [`ZoneSource`], and [`FieldTable`] building blocks without
//! adding any new [`Plan`] enum variants:
//! - [`ConstantLeaf`] & [`ConstantEvidenceSource`]: zero-I/O partition/default columns (`dt = '2025-01-01'`,
//!   `_file_name`, missing `NULL`, Iceberg v3 `initial-default`) with 0-I/O `falsify` pruning
//!   and `satisfy` filter elision.
//! - [`RowIdLeaf`]: zero-I/O virtual lineage / Iceberg v3 `_row_id` (`base_row_id + row_ordinal`),
//!   exact across zone pruning, `Plan::Deleted`, and `Plan::RowSequence` work-stealing.
//! - [`CastLeaf`] & [`RemapFieldTable`]: `O(K)` table-to-file schema evolution (field-ID remapping,
//!   type widening `Int32 -> Int64` / `Float32 -> Float64`, missing defaults, and `_row_id` injection).

mod projection;

use std::sync::Arc;

use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use rustc_hash::FxHashMap;
use vortex_array::arrays::{ConstantArray, PrimitiveArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{Buffer, BufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::compile::ZoneStats;

pub(crate) use projection::SchemaProjection;

use super::Plan;
use super::traits::{
    AggRequest, AggregateFnRef, BoundExpression, Field, FieldId, FieldMask, FieldMaskOps,
    FieldPath, FieldTable, IoRequest, LeafDecodeContext, LeafNode, NodeIo, ReadBuffers,
    ReadPreview, RowSet, SeekGranularity, ZoneBounds, ZoneSelection, ZoneSource,
};

// ============================================================================
// 1. ConstantLeaf & ConstantEvidenceSource
// ============================================================================

/// Zero-I/O [`LeafNode`] materializing `ConstantArray::new(value, rows.len())` in $O(1)$ memory.
///
/// Used for Hive partition columns (`dt = '2025-01-01'`), `_file_name` metadata columns, missing
/// schema-evolution `NULL` columns, and Iceberg v3 `initial-default` values.
#[derive(Clone, Debug)]
pub struct ConstantLeaf {
    value: Scalar,
    row_count: u64,
}

impl ConstantLeaf {
    /// Creates a zero-I/O [`ConstantLeaf`] repeating `value` across `row_count` logical rows.
    #[must_use]
    pub const fn new(value: Scalar, row_count: u64) -> Self {
        Self { value, row_count }
    }

    /// Creates a zero-I/O [`ConstantLeaf`] of typed `NULL`s (`dtype` forced nullable).
    #[must_use]
    pub fn null(dtype: DType, row_count: u64) -> Self {
        Self {
            value: Scalar::null(dtype.as_nullable()),
            row_count,
        }
    }

    /// Returns the constant [`Scalar`] value.
    #[must_use]
    pub const fn value(&self) -> &Scalar {
        &self.value
    }

    /// Wraps this leaf in `Arc<Plan::Leaf(...)>`.
    #[must_use]
    pub fn into_plan(self) -> Arc<Plan> {
        Arc::new(Plan::Leaf(Arc::new(self)))
    }
}

impl LeafNode for ConstantLeaf {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        self.value.dtype()
    }

    fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}

    fn decode(
        &self,
        rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut LeafDecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let len = usize::try_from(rows.len())
            .map_err(|_| vortex_err!("ConstantLeaf RowSet length overflow: {}", rows.len()))?;
        Ok(ConstantArray::new(self.value.clone(), len).into_array())
    }
}

/// Zero-I/O [`ZoneSource`] exposing exact `ZoneStats` for one or more constant columns over
/// `[0..row_count)`.
///
/// Pairing [`ConstantEvidenceSource`] with [`ConstantLeaf`] allows predicates like
/// `WHERE dt = '2025-01-01'` to:
/// 1. Prune non-matching partitions (`dt = '2025-01-02'`) in **0 I/O** via `falsify`, and
/// 2. Elide the filter completely on matching partitions (`dt = '2025-01-01'`) in **0 I/O** via
///    `satisfy`!
#[derive(Clone, Debug)]
pub struct ConstantEvidenceSource {
    dtype: DType,
    row_count: u64,
    cols: FxHashMap<FieldId, (Scalar, ZoneStats)>,
}

impl ConstantEvidenceSource {
    /// Bind constant columns to the field ordinals and row domain of `data`.
    #[must_use]
    pub fn new(data: &Plan, columns: impl IntoIterator<Item = (FieldId, Scalar)>) -> Self {
        let row_count = data.estimated_physical_rows();
        let mut cols = FxHashMap::default();
        for (id, val) in columns {
            let stats = scalar_to_exact_zone_stats(&val, row_count);
            cols.insert(id, (val, stats));
        }
        Self {
            dtype: data.dtype().clone(),
            row_count,
            cols,
        }
    }

    /// Wraps `data` in `Plan::Zoned` with a [`ConstantEvidenceSource`] over `data.estimated_physical_rows()`.
    #[must_use]
    pub fn wrap(
        data: Arc<Plan>,
        columns: impl IntoIterator<Item = (FieldId, Scalar)>,
    ) -> Arc<Plan> {
        let evidence = Arc::new(Self::new(&data, columns));
        Arc::new(Plan::Zoned {
            data,
            zones: evidence,
        })
    }

    /// Looks up the precomputed [`ZoneStats`] for `col`, if registered.
    #[must_use]
    pub fn stats_for(&self, col: FieldId) -> Option<&ZoneStats> {
        self.cols.get(&col).map(|(_, st)| st)
    }
}

impl ZoneSource for ConstantEvidenceSource {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: self.row_count.max(1),
            row_count: self.row_count,
        }
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut NodeIo<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        if self.row_count == 0 {
            return ready(Ok(None)).boxed();
        }
        let Some(col) = FieldMaskOps::physical_field(input, &self.dtype) else {
            return ready(Ok(None)).boxed();
        };
        let Some((val, st)) = self.cols.get(&col) else {
            return ready(Ok(None)).boxed();
        };
        if !val.dtype().eq_ignore_nullability(input.dtype()) {
            return ready(Ok(None)).boxed();
        }
        let bounds = self.zone_bounds();
        let res = ZoneStats::bind_stat_array(
            std::slice::from_ref(&Some(st.clone())),
            &bounds,
            val.dtype(),
            agg,
            stat_dtype,
        );
        ready(res).boxed()
    }

    fn eval_aggregate(
        &self,
        req: &AggRequest,
        live_zones: &ZoneSelection,
        _io: &mut NodeIo<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        if live_zones.zone_count() != self.zone_bounds().len() || !live_zones.contains(0) {
            return ready(Ok(vec![None; live_zones.selected_count()])).boxed();
        }
        if req.is_row_count() {
            let cnt = req.try_satisfy_from_zone_stats(None, self.row_count, None);
            return ready(Ok(vec![cnt])).boxed();
        }
        let partial = req.physical_field(&self.dtype).and_then(|col| {
            let (val, st) = self.cols.get(&col)?;
            if !val
                .dtype()
                .eq_ignore_nullability(req.input.as_ref()?.dtype())
            {
                return None;
            }
            req.try_satisfy_from_zone_stats(Some(st), self.row_count, Some(val.dtype()))
        });
        ready(Ok(vec![partial])).boxed()
    }
}

fn scalar_to_exact_zone_stats(val: &Scalar, row_count: u64) -> ZoneStats {
    if val.is_null() {
        return ZoneStats {
            min: None,
            max: None,
            null_count: Some(row_count),
            nan_count: Some(0),
            is_exact: true,
        };
    }
    if is_float_nan(val) {
        return ZoneStats {
            min: None,
            max: None,
            null_count: Some(0),
            nan_count: Some(row_count),
            is_exact: false,
        };
    }
    ZoneStats {
        min: Some(val.clone()),
        max: Some(val.clone()),
        null_count: Some(0),
        nan_count: Some(0),
        is_exact: true,
    }
}

pub(crate) fn is_float_nan(s: &Scalar) -> bool {
    let Some(prim) = s.as_primitive_opt() else {
        return false;
    };
    match prim.pvalue() {
        Some(PValue::F16(v)) => v.is_nan(),
        Some(PValue::F32(v)) => v.is_nan(),
        Some(PValue::F64(v)) => v.is_nan(),
        _ => false,
    }
}

// ============================================================================
// 2. RowIdLeaf (Virtual Lineage / Iceberg v3 `_row_id`)
// ============================================================================

/// Zero-I/O [`LeafNode`] emitting `base_row_id + row_ordinal` directly from `rows: &RowSet`.
///
/// Because `Plan::Zoned`, `Plan::Deleted`, and late-materialization filters preserve uncompacted
/// file-local `[0..row_count)` row ordinals inside `RowSet`, `RowIdLeaf` produces exact row
/// lineage across zone pruning, deletion vectors, and `Plan::RowSequence` work-stealing.
#[derive(Clone, Debug)]
pub struct RowIdLeaf {
    base_row_id: u64,
    row_count: u64,
    dtype: DType,
}

impl RowIdLeaf {
    /// Creates a non-nullable `UInt64` [`RowIdLeaf`] anchored at `base_row_id`.
    #[must_use]
    pub const fn new(base_row_id: u64, row_count: u64) -> Self {
        Self {
            base_row_id,
            row_count,
            dtype: DType::Primitive(PType::U64, Nullability::NonNullable),
        }
    }

    /// Creates a non-nullable `Int64` [`RowIdLeaf`] anchored at `base_row_id` (Iceberg v3 SQL `_row_id`).
    #[must_use]
    pub const fn new_i64(base_row_id: u64, row_count: u64) -> Self {
        Self {
            base_row_id,
            row_count,
            dtype: DType::Primitive(PType::I64, Nullability::NonNullable),
        }
    }

    /// Creates a [`RowIdLeaf`] with explicit `UInt64` or `Int64` [`DType`] (nullable or non-nullable).
    pub fn with_dtype(base_row_id: u64, row_count: u64, dtype: DType) -> VortexResult<Self> {
        match dtype {
            DType::Primitive(PType::U64 | PType::I64, _) => Ok(Self {
                base_row_id,
                row_count,
                dtype,
            }),
            other => vortex_bail!(
                "RowIdLeaf requires UInt64 or Int64 Primitive DType, got {:?}",
                other
            ),
        }
    }

    /// Starting row ID added to file-local ordinal `0`.
    #[must_use]
    pub const fn base_row_id(&self) -> u64 {
        self.base_row_id
    }

    /// Wraps this leaf in `Arc<Plan::Leaf(...)>`.
    #[must_use]
    pub fn into_plan(self) -> Arc<Plan> {
        Arc::new(Plan::Leaf(Arc::new(self)))
    }
}

impl LeafNode for RowIdLeaf {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}

    fn decode(
        &self,
        rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut LeafDecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let len = usize::try_from(rows.len())
            .map_err(|_| vortex_err!("RowIdLeaf RowSet length overflow: {}", rows.len()))?;
        let validity = match self.dtype.nullability() {
            Nullability::NonNullable => Validity::NonNullable,
            Nullability::Nullable => Validity::AllValid,
        };
        let base = self.base_row_id;

        match &self.dtype {
            DType::Primitive(PType::U64, _) => {
                let buf: Buffer<u64> = match rows {
                    RowSet::Empty => Buffer::empty(),
                    RowSet::Range(r) => Buffer::from_iter(r.clone().map(|o| base + o)),
                    RowSet::Indices(idx) => Buffer::from_iter(idx.iter().map(|&o| base + o)),
                    other => {
                        let mut out = BufferMut::<u64>::with_capacity(len);
                        for run in other.to_runs_vec() {
                            out.extend(run.map(|o| base + o));
                        }
                        out.freeze()
                    }
                };
                Ok(PrimitiveArray::new(buf, validity).into_array())
            }
            DType::Primitive(PType::I64, _) => {
                let buf: Buffer<i64> = match rows {
                    RowSet::Empty => Buffer::empty(),
                    RowSet::Range(r) => {
                        let max_id =
                            base.checked_add(r.end.saturating_sub(1)).ok_or_else(|| {
                                vortex_err!("RowIdLeaf i64 overflow at base={base}, end={}", r.end)
                            })?;
                        let _ = i64::try_from(max_id).map_err(|_| {
                            vortex_err!("RowIdLeaf value {max_id} exceeds i64::MAX")
                        })?;
                        #[allow(clippy::cast_possible_wrap)]
                        let b = Buffer::from_iter(r.clone().map(|o| (base + o) as i64));
                        b
                    }
                    RowSet::Indices(idx) => {
                        let mut out = BufferMut::<i64>::with_capacity(len);
                        for &o in idx.iter() {
                            let v = i64::try_from(base.saturating_add(o))
                                .map_err(|_| vortex_err!("RowIdLeaf ordinal overflow for i64"))?;
                            out.push(v);
                        }
                        out.freeze()
                    }
                    other => {
                        let mut out = BufferMut::<i64>::with_capacity(len);
                        for run in other.to_runs_vec() {
                            for o in run {
                                let v = i64::try_from(base.saturating_add(o)).map_err(|_| {
                                    vortex_err!("RowIdLeaf ordinal overflow for i64")
                                })?;
                                out.push(v);
                            }
                        }
                        out.freeze()
                    }
                };
                Ok(PrimitiveArray::new(buf, validity).into_array())
            }
            other => vortex_bail!("unsupported RowIdLeaf dtype: {other:?}"),
        }
    }
}

// ============================================================================
// 3. CastLeaf & RemapFieldTable (Schema Evolution)
// ============================================================================

/// Zero-copy-read [`LeafNode`] wrapper casting decoded leaf arrays to `target_dtype`
/// (e.g., Iceberg / Parquet schema-evolution type promotion `Int32 -> Int64`, `Float32 -> Float64`,
/// or `NonNullable -> Nullable`).
#[derive(Clone, Debug)]
pub struct CastLeaf {
    input: Arc<dyn LeafNode>,
    target_dtype: DType,
}

impl CastLeaf {
    /// Wraps `input` to cast decoded arrays into `target_dtype`.
    #[must_use]
    pub fn new(input: Arc<dyn LeafNode>, target_dtype: DType) -> Self {
        Self {
            input,
            target_dtype,
        }
    }

    /// Recursively adapts `plan` to `target_dtype` without introducing new [`Plan`] variants:
    /// - Returns `Arc::clone(plan)` unchanged when a [`Plan::Leaf`] already matches `target_dtype`.
    /// - Pushes the cast onto `values` inside [`Plan::Dict`] (casting $D$ dictionary entries
    ///   instead of $N$ row codes!).
    /// - Keeps partition and deletion coordinates. Evidence expressed in the old type
    ///   cannot be used to prove predicates on the cast result.
    pub fn wrap_plan(plan: &Arc<Plan>, target_dtype: DType) -> VortexResult<Arc<Plan>> {
        if plan.dtype() == &target_dtype {
            return Ok(Arc::clone(plan));
        }
        SchemaProjection::cast(plan.dtype(), target_dtype).apply(plan)
    }
}

impl LeafNode for CastLeaf {
    fn row_count(&self) -> u64 {
        self.input.row_count()
    }

    fn dtype(&self) -> &DType {
        &self.target_dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        self.input.seekable_granularity()
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        self.input.reads(rows, out);
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut LeafDecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let arr = self.input.decode(rows, bufs, cx)?;
        if arr.dtype() == &self.target_dtype {
            Ok(arr)
        } else {
            arr.cast(self.target_dtype.clone())
        }
    }
}

/// Resolution rule for a single table-schema column in [`RemapFieldTable`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FieldMapping {
    /// Resolves to `file_col` in the underlying file [`FieldTable`], automatically inserting
    /// [`CastLeaf`] when the file column's [`DType`] differs from the table column's [`DType`].
    Physical(FieldId),
    /// Missing or partition column filled in 0 I/O via [`ConstantLeaf`] (`NULL`, Hive key, or
    /// Iceberg v3 `initial-default`).
    Constant(Scalar),
    /// Virtual lineage / Iceberg v3 `_row_id` column (`base_row_id + row_ordinal`) via [`RowIdLeaf`].
    RowId { base_row_id: u64 },
}

/// `O(K)` schema-evolution [`FieldTable`] wrapper mapping table-level [`FieldId`]s onto a physical
/// file [`FieldTable`], injecting [`ConstantLeaf`], [`RowIdLeaf`], and [`CastLeaf`] widening on
/// demand for ONLY projected/filtered columns.
#[derive(Clone, Debug)]
pub struct RemapFieldTable {
    physical_fields: Arc<dyn FieldTable>,
    row_count: u64,
    table_dtype: DType,
    mappings: Arc<[FieldMapping]>,
}

impl RemapFieldTable {
    /// Creates a [`RemapFieldTable`] for `table_dtype` (`DType::Struct`) and per-field `mappings`.
    pub fn new(
        physical_fields: Arc<dyn FieldTable>,
        row_count: u64,
        table_dtype: DType,
        mappings: Vec<FieldMapping>,
    ) -> VortexResult<Self> {
        let DType::Struct(fields, _) = &table_dtype else {
            vortex_bail!(
                "RemapFieldTable requires DType::Struct table_dtype, got {:?}",
                table_dtype
            );
        };
        if mappings.len() != fields.nfields() {
            vortex_bail!(
                "RemapFieldTable mappings length {} != struct field count {}",
                mappings.len(),
                fields.nfields()
            );
        }
        Ok(Self {
            physical_fields,
            row_count,
            table_dtype,
            mappings: Arc::from(mappings),
        })
    }

    /// Translate the leading field name only. A wildcard covers the table's
    /// physical columns, which may be a strict subset of the file.
    fn physical_masks(&self, masks: &[FieldMask], requested: &[usize]) -> Vec<FieldMask> {
        if masks.iter().any(FieldMask::matches_all) {
            let indices = requested
                .iter()
                .filter_map(|&idx| match self.mappings[idx] {
                    FieldMapping::Physical(id) => Some(id.0),
                    _ => None,
                })
                .collect::<Vec<_>>();
            return FieldMaskOps::from_field_indices(self.physical_fields.dtype(), &indices);
        }
        masks
            .iter()
            .filter_map(|mask| {
                let (FieldMask::Exact(path) | FieldMask::Prefix(path)) = mask else {
                    return None;
                };
                let (Field::Name(name), tail) = path.parts().split_first()? else {
                    return None;
                };
                let idx = self.table_dtype.as_struct_fields_opt()?.find(name)?;
                let FieldMapping::Physical(id) = self.mappings[idx] else {
                    return None;
                };
                let physical = self
                    .physical_fields
                    .dtype()
                    .as_struct_fields_opt()?
                    .field_name(id.0)?;
                if physical == name {
                    return Some(mask.clone());
                }
                let mut parts = Vec::with_capacity(path.parts().len());
                parts.push(Field::Name(physical.clone()));
                parts.extend_from_slice(tail);
                let path = FieldPath::from(parts);
                Some(if matches!(mask, FieldMask::Exact(_)) {
                    FieldMask::Exact(path)
                } else {
                    FieldMask::Prefix(path)
                })
            })
            .collect()
    }

    /// Wraps this [`RemapFieldTable`] into `Arc<Plan::Struct { row_count, fields }>`.
    #[must_use]
    pub fn into_plan(self) -> Arc<Plan> {
        let row_count = self.row_count;
        Arc::new(Plan::Struct {
            row_count,
            fields: Arc::new(self),
        })
    }
}

impl FieldTable for RemapFieldTable {
    fn dtype(&self) -> &DType {
        &self.table_dtype
    }

    fn preview_reads(&self, field: FieldId, row_count: u64, rows: &RowSet) -> Option<ReadPreview> {
        if row_count != self.row_count {
            return None;
        }
        match self.mappings.get(field.0)? {
            // A cast changes the decoded values, but reads the same physical rows.
            FieldMapping::Physical(id) => self.physical_fields.preview_reads(*id, row_count, rows),
            FieldMapping::Constant(_) | FieldMapping::RowId { .. } => {
                Some(ReadPreview::Exact(Vec::new()))
            }
        }
    }

    fn fields(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let DType::Struct(struct_fields, _) = &self.table_dtype else {
            vortex_bail!("RemapFieldTable table_dtype is not Struct");
        };
        let requested = FieldMaskOps::resolve_struct_indices(&self.table_dtype, masks);

        let physical_masks = self.physical_masks(masks, &requested);
        let phys_plans: FxHashMap<usize, Arc<Plan>> = if physical_masks.is_empty() {
            FxHashMap::default()
        } else {
            self.physical_fields
                .fields(&physical_masks)?
                .into_iter()
                .collect()
        };

        let mut out = Vec::with_capacity(requested.len());
        for t_idx in requested {
            let target_dt = struct_fields
                .field_by_index(t_idx)
                .ok_or_else(|| vortex_err!("missing struct field {t_idx}"))?;
            let plan = match &self.mappings[t_idx] {
                FieldMapping::Physical(src_id) => {
                    let src_plan = phys_plans.get(&src_id.0).ok_or_else(|| {
                        vortex_err!("RemapFieldTable missing physical field {:?}", src_id)
                    })?;
                    // A format can lower only the requested nested subfields. Keep
                    // that projected type when the declared field is unchanged.
                    if target_dt.is_nested()
                        && self
                            .physical_fields
                            .dtype()
                            .as_struct_fields_opt()
                            .and_then(|fields| fields.field_by_index(src_id.0))
                            .is_some_and(|source| source == target_dt)
                    {
                        Arc::clone(src_plan)
                    } else {
                        CastLeaf::wrap_plan(src_plan, target_dt)?
                    }
                }
                FieldMapping::Constant(val) => {
                    let cast_val = if val.dtype() == &target_dt {
                        val.clone()
                    } else {
                        val.cast(&target_dt)?
                    };
                    ConstantLeaf::new(cast_val, self.row_count).into_plan()
                }
                FieldMapping::RowId { base_row_id } => {
                    RowIdLeaf::with_dtype(*base_row_id, self.row_count, target_dt)?.into_plan()
                }
            };
            out.push((t_idx, plan));
        }

        Ok(out)
    }

    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        self.physical_fields.validity()
    }

    fn object_ids(&self) -> Option<Vec<crate::io::ObjectId>> {
        self.physical_fields.object_ids()
    }

    fn seek_granularity(&self) -> Option<SeekGranularity> {
        self.physical_fields.seek_granularity()
    }
}
