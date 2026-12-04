//! Reusable zero-variant schema-evolution, partition-column, and virtual-column combinators.
//!
//! Provides composable [`LeafNode`], [`ZoneSource`], and [`FieldTable`] building blocks without
//! adding any new [`Plan`] enum variants:
//! - [`ConstantLeaf`] & [`ConstantZoneSource`]: zero-I/O partition/default columns (`dt = '2025-01-01'`,
//!   `_file_name`, missing `NULL`, Iceberg v3 `initial-default`) with 0-I/O `FalsifyExpr` pruning
//!   and `SatisfyExpr` filter elision.
//! - [`RowIdLeaf`]: zero-I/O virtual lineage / Iceberg v3 `_row_id` (`base_row_id + row_ordinal`),
//!   exact across zone pruning, `Plan::Deleted`, and `Plan::Concat` work-stealing.
//! - [`CastLeaf`] & [`RemapFieldTable`]: `O(K)` table-to-file schema evolution (field-ID remapping,
//!   type widening `Int32 -> Int64` / `Float32 -> Float64`, missing defaults, and `_row_id` injection).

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

use super::Plan;
use super::traits::{
    AggOp, AggSpec, ColMask, EvalCx, FieldId, FieldTable, IoCx, IoRequest, LeafNode, ReadBuffers,
    RowSet, SeekGranularity, StatExpr, Summary, ZoneBounds, ZoneMask, ZoneSource,
};

// ============================================================================
// 1. ConstantLeaf & ConstantZoneSource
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
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        let len = usize::try_from(rows.len())
            .map_err(|_| vortex_err!("ConstantLeaf RowSet length overflow: {}", rows.len()))?;
        Ok(ConstantArray::new(self.value.clone(), len).into_array())
    }
}

/// Zero-I/O [`ZoneSource`] exposing exact `ZoneStats` for one or more constant columns over
/// `[0..row_count)`.
///
/// Pairing [`ConstantZoneSource`] with [`ConstantLeaf`] allows predicates like
/// `WHERE dt = '2025-01-01'` to:
/// 1. Prune non-matching partitions (`dt = '2025-01-02'`) in **0 I/O** via `FalsifyExpr`, and
/// 2. Elide the filter completely on matching partitions (`dt = '2025-01-01'`) in **0 I/O** via
///    `SatisfyExpr`!
#[derive(Clone, Debug)]
pub struct ConstantZoneSource {
    row_count: u64,
    cols: FxHashMap<FieldId, (Scalar, ZoneStats)>,
}

impl ConstantZoneSource {
    /// Creates a [`ConstantZoneSource`] over `row_count` rows for the given `(FieldId, Scalar)` pairs.
    #[must_use]
    pub fn new(row_count: u64, columns: impl IntoIterator<Item = (FieldId, Scalar)>) -> Self {
        let mut cols = FxHashMap::default();
        for (id, val) in columns {
            let stats = scalar_to_exact_zone_stats(&val, row_count);
            cols.insert(id, (val, stats));
        }
        Self { row_count, cols }
    }

    /// Wraps `data` in `Plan::Zoned` with a [`ConstantZoneSource`] over `data.row_count()`.
    #[must_use]
    pub fn wrap(
        data: Arc<Plan>,
        columns: impl IntoIterator<Item = (FieldId, Scalar)>,
    ) -> Arc<Plan> {
        let zones = Arc::new(Self::new(data.row_count(), columns));
        Arc::new(Plan::Zoned { data, zones })
    }

    /// Looks up the precomputed [`ZoneStats`] for `col`, if registered.
    #[must_use]
    pub fn stats_for(&self, col: FieldId) -> Option<&ZoneStats> {
        self.cols.get(&col).map(|(_, st)| st)
    }
}

impl ZoneSource for ConstantZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.row_count.max(1),
            row_count: self.row_count,
        }
    }

    fn zone_stats(&self, zone_idx: usize, col: FieldId) -> Option<&ZoneStats> {
        if zone_idx == 0 && self.row_count > 0 {
            self.stats_for(col)
        } else {
            None
        }
    }

    fn eval_stat_expr(
        &self,
        _expr: &StatExpr,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<ZoneMask>> {
        let n = self.zone_bounds().len();
        ready(Ok(ZoneMask {
            live: vec![true; n],
        }))
        .boxed()
    }

    fn eval_aggregate(
        &self,
        agg: &AggSpec,
        live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Summary>>> {
        let n = self.zone_bounds().len();
        if n == 0 {
            return ready(Ok(Vec::new())).boxed();
        }
        let is_live = live_zones.live.first().copied().unwrap_or(false);
        if !is_live {
            return ready(Ok(vec![Summary::Fallback])).boxed();
        }
        let summary = match (agg.op, agg.column) {
            (AggOp::Count, None) => Summary::ExactCount(self.row_count),
            (AggOp::Count, Some(col)) => match self.cols.get(&col) {
                Some((val, _)) => {
                    if val.is_null() {
                        Summary::ExactCount(0)
                    } else {
                        Summary::ExactCount(self.row_count)
                    }
                }
                None => Summary::Fallback,
            },
            (AggOp::Min | AggOp::Max, Some(col)) => match self.cols.get(&col) {
                Some((val, st)) if st.is_exact_constant() => scalar_to_exact_f64(val)
                    .map_or(Summary::Fallback, |v| Summary::Scalar(Scalar::from(v))),
                _ => Summary::Fallback,
            },
            _ => Summary::Fallback,
        };
        ready(Ok(vec![summary])).boxed()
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

fn is_float_nan(s: &Scalar) -> bool {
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

fn scalar_to_exact_f64(s: &Scalar) -> Option<f64> {
    let pv = s.as_primitive_opt()?.pvalue()?;
    match pv {
        PValue::I8(v) => Some(f64::from(v)),
        PValue::I16(v) => Some(f64::from(v)),
        PValue::I32(v) => Some(f64::from(v)),
        PValue::I64(v) => {
            #[allow(clippy::cast_precision_loss)]
            let f = v as f64;
            (v.unsigned_abs() <= (1_u64 << 53)).then_some(f)
        }
        PValue::U8(v) => Some(f64::from(v)),
        PValue::U16(v) => Some(f64::from(v)),
        PValue::U32(v) => Some(f64::from(v)),
        PValue::U64(v) => {
            #[allow(clippy::cast_precision_loss)]
            let f = v as f64;
            (v <= (1_u64 << 53)).then_some(f)
        }
        PValue::F16(v) => (!v.is_nan()).then(|| f64::from(v.to_f32())),
        PValue::F32(v) => (!v.is_nan()).then(|| f64::from(v)),
        PValue::F64(v) => (!v.is_nan()).then_some(v),
    }
}

// ============================================================================
// 2. RowIdLeaf (Virtual Lineage / Iceberg v3 `_row_id`)
// ============================================================================

/// Zero-I/O [`LeafNode`] emitting `base_row_id + row_ordinal` directly from `rows: &RowSet`.
///
/// Because `Plan::Zoned`, `Plan::Deleted`, and late-materialization filters preserve uncompacted
/// file-local `[0..row_count)` row ordinals inside `RowSet`, `RowIdLeaf` produces exact row
/// lineage across zone pruning, deletion vectors, and `Plan::Concat` work-stealing.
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
        _cx: &mut EvalCx<'_>,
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
    inner: Arc<dyn LeafNode>,
    target_dtype: DType,
}

impl CastLeaf {
    /// Wraps `inner` to cast decoded arrays into `target_dtype`.
    #[must_use]
    pub fn new(inner: Arc<dyn LeafNode>, target_dtype: DType) -> Self {
        Self {
            inner,
            target_dtype,
        }
    }

    /// Recursively adapts `plan` to `target_dtype` without introducing new [`Plan`] variants:
    /// - Returns `Arc::clone(plan)` unchanged when a [`Plan::Leaf`] already matches `target_dtype`.
    /// - Pushes the cast onto `values` inside [`Plan::Dict`] (casting $D$ dictionary entries
    ///   instead of $N$ row codes!).
    /// - Preserves [`Plan::Zoned`], [`Plan::Deleted`], and [`Plan::Concat`] wrappers transparently.
    pub fn wrap_plan(plan: &Arc<Plan>, target_dtype: DType) -> VortexResult<Arc<Plan>> {
        match plan.as_ref() {
            Plan::Leaf(leaf) => {
                if leaf.dtype() == &target_dtype {
                    Ok(Arc::clone(plan))
                } else {
                    Ok(Arc::new(Plan::Leaf(Arc::new(Self::new(
                        Arc::clone(leaf),
                        target_dtype,
                    )))))
                }
            }
            Plan::Dict {
                codes,
                values,
                all_values_referenced,
                share_id,
            } => {
                let cast_values = Self::wrap_plan(values, target_dtype)?;
                Ok(Arc::new(Plan::Dict {
                    codes: Arc::clone(codes),
                    values: cast_values,
                    all_values_referenced: *all_values_referenced,
                    share_id: *share_id,
                }))
            }
            Plan::Zoned { data, zones } => Ok(Arc::new(Plan::Zoned {
                data: Self::wrap_plan(data, target_dtype)?,
                zones: Arc::clone(zones),
            })),
            Plan::Deleted { data, deletes } => Ok(Arc::new(Plan::Deleted {
                data: Self::wrap_plan(data, target_dtype)?,
                deletes: Arc::clone(deletes),
            })),
            Plan::Concat {
                row_count,
                children,
                ..
            } => {
                let mut new_children = Vec::with_capacity(children.len());
                for c in children {
                    new_children.push(Self::wrap_plan(c, target_dtype.clone())?);
                }
                Ok(Arc::new(Plan::Concat {
                    row_count: *row_count,
                    dtype: target_dtype,
                    children: new_children,
                }))
            }
            Plan::Struct { fields, .. } if fields.dtype() == &target_dtype => Ok(Arc::clone(plan)),
            Plan::Nested(node) if node.dtype() == &target_dtype => Ok(Arc::clone(plan)),
            Plan::Lazy(node) if node.dtype() == &target_dtype => Ok(Arc::clone(plan)),
            other => vortex_bail!(
                "CastLeaf::wrap_plan requires scalar/dict/zoned/concat column plan, got {:?}",
                other
            ),
        }
    }
}

impl LeafNode for CastLeaf {
    fn row_count(&self) -> u64 {
        self.inner.row_count()
    }

    fn dtype(&self) -> &DType {
        &self.target_dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        self.inner.seekable_granularity()
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        self.inner.reads(rows, out);
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        let arr = self.inner.decode(rows, bufs, cx)?;
        if arr.dtype() == &self.target_dtype {
            Ok(arr)
        } else {
            arr.cast(self.target_dtype.clone())
        }
    }
}

/// Resolution rule for a single table-schema column in [`RemapFieldTable`].
#[derive(Clone, Debug, PartialEq)]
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
    inner: Arc<dyn FieldTable>,
    row_count: u64,
    table_dtype: DType,
    mappings: Arc<[FieldMapping]>,
}

impl RemapFieldTable {
    /// Creates a [`RemapFieldTable`] for `table_dtype` (`DType::Struct`) and per-field `mappings`.
    pub fn new(
        inner: Arc<dyn FieldTable>,
        row_count: u64,
        table_dtype: DType,
        mappings: Vec<FieldMapping>,
    ) -> VortexResult<Self> {
        let DType::Struct(ref fields, _) = table_dtype else {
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
            inner,
            row_count,
            table_dtype,
            mappings: Arc::from(mappings),
        })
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

    fn fields(&self, cols: &ColMask) -> VortexResult<Vec<(FieldId, Arc<Plan>)>> {
        let DType::Struct(ref struct_fields, _) = self.table_dtype else {
            vortex_bail!("RemapFieldTable table_dtype is not Struct");
        };
        let nfields = struct_fields.nfields();

        let requested: Vec<FieldId> = match cols.indices() {
            Some(ids) => ids.iter().copied().filter(|id| id.0 < nfields).collect(),
            None => (0..nfields).map(FieldId).collect(),
        };

        // Batch all required physical file `FieldId`s into ONE `O(K)` call to `self.inner.fields`.
        let mut phys_ids = Vec::with_capacity(requested.len());
        for &tid in &requested {
            if let FieldMapping::Physical(src_id) = self.mappings[tid.0] {
                phys_ids.push(src_id);
            }
        }
        let phys_plans: FxHashMap<FieldId, Arc<Plan>> = if phys_ids.is_empty() {
            FxHashMap::default()
        } else {
            self.inner
                .fields(&ColMask::from_indices(phys_ids))?
                .into_iter()
                .collect()
        };

        let mut out = Vec::with_capacity(requested.len());
        for tid in requested {
            let target_dt = struct_fields
                .field_by_index(tid.0)
                .ok_or_else(|| vortex_err!("missing struct field {}", tid.0))?;
            let plan = match &self.mappings[tid.0] {
                FieldMapping::Physical(src_id) => {
                    let src_plan = phys_plans.get(src_id).ok_or_else(|| {
                        vortex_err!(
                            "RemapFieldTable inner FieldTable missing physical {:?}",
                            src_id
                        )
                    })?;
                    CastLeaf::wrap_plan(src_plan, target_dt)?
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
            out.push((tid, plan));
        }

        Ok(out)
    }

    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        self.inner.validity()
    }
}
