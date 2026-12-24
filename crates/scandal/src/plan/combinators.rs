//! Reusable zero-variant schema-evolution, partition-column, and virtual-column combinators.
//!
//! Provides composable [`LeafNode`], [`ZoneSource`], and [`FieldSource`] building blocks without
//! adding any new [`Plan`] enum variants:
//! - [`ConstantLeaf`] & [`ConstantEvidenceSource`]: zero-I/O partition/default columns (`dt = '2025-01-01'`,
//!   `_file_name`, missing `NULL`, Iceberg v3 `initial-default`) with 0-I/O `falsify` pruning
//!   and `satisfy` filter elision.
//! - [`RowIdLeaf`]: zero-I/O virtual lineage / Iceberg v3 `_row_id` (`base_row_id + row_ordinal`),
//!   exact across zone pruning, `Plan::Deleted`, and `Plan::Concat` work-stealing.
//! - [`CastLeaf`] & [`RemapFieldSource`]: `O(K)` table-to-file schema evolution (field-ID remapping,
//!   type widening `Int32 -> Int64` / `Float32 -> Float64`, missing defaults, and `_row_id` injection).

mod lineage;
mod projection;
mod schema_evolution;

pub use schema_evolution::*;

use std::ops::Range;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use vortex_array::arrays::primitive::PrimitiveArrayExt;
use vortex_array::arrays::{ConstantArray, PrimitiveArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::BufferMut;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::compile::ZoneStats;
use crate::compile::evidence::ZoneFacts;

use crate::plan::MetadataRequest;

pub(crate) use projection::{OrderingMapping, SchemaProjection};

use super::Plan;
use super::traits::{
    BoundExpression, BoundFieldExt, DecodeContext, Field, FieldMask, FieldMaskExt, FieldOrdinal,
    FieldPath, FieldSource, IoRequest, LeafNode, ReadBuffers, ReadDiscovery, ReadPreview, RowSet,
    SeekGranularity, ZoneBounds, ZoneSource, masks_for_indices,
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
    fn has_fixed_inputs(&self) -> bool {
        true
    }

    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        self.value.dtype()
    }

    fn reads(
        &self,
        _rows: &RowSet,
        _buffers: &ReadBuffers,
        _out: &mut Vec<IoRequest>,
    ) -> VortexResult<ReadDiscovery> {
        Ok(ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let len = usize::try_from(rows.len())
            .map_err(|_| vortex_err!("ConstantLeaf RowSet length overflow: {}", rows.len()))?;
        Ok(ConstantArray::new(self.value.clone(), len).into_array())
    }
}

#[derive(Clone, Debug)]
enum ConstantEvidenceMode {
    Struct {
        dtype: DType,
        cols: FxHashMap<FieldOrdinal, (Scalar, ZoneStats)>,
    },
    Scalar {
        value: Scalar,
        stats: Box<ZoneStats>,
    },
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
    row_count: u64,
    mode: ConstantEvidenceMode,
}

impl ConstantEvidenceSource {
    /// Bind constant columns to the field ordinals and row domain of `data`.
    #[must_use]
    pub fn new(data: &Plan, columns: impl IntoIterator<Item = (FieldOrdinal, Scalar)>) -> Self {
        let row_count = data.row_domain().estimated_rows();
        let mut cols = FxHashMap::default();
        for (id, val) in columns {
            let stats = scalar_to_exact_zone_stats(&val, row_count);
            cols.insert(id, (val, stats));
        }
        Self {
            row_count,
            mode: ConstantEvidenceMode::Struct {
                dtype: data.dtype().clone(),
                cols,
            },
        }
    }

    /// Creates a [`ConstantEvidenceSource`] for a single constant column on a struct `dtype`.
    #[must_use]
    pub fn for_field(dtype: DType, row_count: u64, col: FieldOrdinal, val: Scalar) -> Self {
        let mut cols = FxHashMap::default();
        let stats = scalar_to_exact_zone_stats(&val, row_count);
        cols.insert(col, (val, stats));
        Self {
            row_count,
            mode: ConstantEvidenceMode::Struct { dtype, cols },
        }
    }

    /// Creates a scalar-root [`ConstantEvidenceSource`] matching `BoundExpression::new_root(dtype)`
    /// (the contract required by [`FieldSource::field_zones`]).
    #[must_use]
    pub fn for_scalar(row_count: u64, val: Scalar) -> Self {
        let stats = Box::new(scalar_to_exact_zone_stats(&val, row_count));
        Self {
            row_count,
            mode: ConstantEvidenceMode::Scalar { value: val, stats },
        }
    }

    /// Wraps `data` in `Plan::Zoned` with a [`ConstantEvidenceSource`] over `data.row_domain().estimated_rows()`.
    #[must_use]
    pub fn wrap(
        data: Arc<Plan>,
        columns: impl IntoIterator<Item = (FieldOrdinal, Scalar)>,
    ) -> Arc<Plan> {
        let evidence = Arc::new(Self::new(&data, columns));
        Arc::new(Plan::zoned(data, evidence))
    }

    /// Looks up the precomputed [`ZoneStats`] for `col`, if registered.
    #[must_use]
    pub fn stats_for(&self, col: FieldOrdinal) -> Option<&ZoneStats> {
        match &self.mode {
            ConstantEvidenceMode::Struct { cols, .. } => cols.get(&col).map(|(_, st)| st),
            ConstantEvidenceMode::Scalar { stats, .. } => (col == FieldOrdinal(0)).then_some(stats),
        }
    }

    fn lookup_input(&self, input: &BoundExpression) -> Option<(&Scalar, &ZoneStats)> {
        match &self.mode {
            ConstantEvidenceMode::Struct { dtype, cols } => {
                let col = input.physical_field(dtype)?;
                let (value, stats) = cols.get(&col)?;
                Some((value, stats))
            }
            ConstantEvidenceMode::Scalar { value, stats } => {
                input.is_root().then_some((value, stats))
            }
        }
    }
}

impl ZoneSource for ConstantEvidenceSource {
    fn resident_snapshot(&self) -> Option<Arc<dyn ZoneSource>> {
        Some(Arc::new(self.clone()))
    }

    fn resident_aggregates(
        self: Arc<Self>,
        requests: &[crate::plan::AggRequest],
        live: &crate::plan::ZoneSelection,
    ) -> Option<crate::plan::ResidentAggregates> {
        Some(ZoneFacts::aggregate_job(self, requests, live))
    }

    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        Some(self.zone_bounds())
    }

    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: self.row_count.max(1),
            row_count: self.row_count,
        }
    }

    fn window(&self, rows: Range<u64>) -> Option<Arc<dyn ZoneSource>> {
        if rows.start > rows.end || rows.end > self.row_count {
            return None;
        }
        let new_count = rows.end - rows.start;
        let mode = match &self.mode {
            ConstantEvidenceMode::Struct { dtype, cols } => {
                let cols = cols
                    .iter()
                    .map(|(&id, (val, _))| {
                        let stats = scalar_to_exact_zone_stats(val, new_count);
                        (id, (val.clone(), stats))
                    })
                    .collect();
                ConstantEvidenceMode::Struct {
                    dtype: dtype.clone(),
                    cols,
                }
            }
            ConstantEvidenceMode::Scalar { value, .. } => ConstantEvidenceMode::Scalar {
                value: value.clone(),
                stats: Box::new(scalar_to_exact_zone_stats(value, new_count)),
            },
        };
        Some(Arc::new(Self {
            row_count: new_count,
            mode,
        }))
    }

    fn resident_proof_column(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<crate::compile::evidence::ProofColumn>> {
        let Some(input) = input else {
            return Ok(Some(crate::compile::evidence::ProofColumn::Facts(
                Arc::new(ZoneFacts::rows(self.zone_bounds())),
            )));
        };
        let Some((value, stats)) = self.lookup_input(input) else {
            return Ok(None);
        };
        if self.row_count == 0 || !value.dtype().eq_ignore_nullability(input.dtype()) {
            return Ok(None);
        }
        ZoneFacts::column(self.zone_bounds(), input.clone(), vec![Some(stats.clone())]).map(
            |facts| {
                Some(crate::compile::evidence::ProofColumn::Facts(Arc::new(
                    facts,
                )))
            },
        )
    }

    fn zone_ranking_hints(
        &self,
        req: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        let input = req.input()?;
        let (value, stats) = self.lookup_input(input)?;
        if self.row_count == 0 || !value.dtype().eq_ignore_nullability(input.dtype()) {
            return None;
        }
        let bounds = self.zone_bounds();
        req.zone_ranking_hints(&bounds, zones, |z| (z == 0).then_some(stats))
    }
}

pub(super) fn scalar_to_exact_zone_stats(val: &Scalar, row_count: u64) -> ZoneStats {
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

impl RowSet {
    /// The last selected ordinal bounds every ID, including sparse selections.
    pub(crate) fn row_ids(&self, base: u64, validity: Validity) -> VortexResult<PrimitiveArray> {
        if let Some(bounds) = self.bounds() {
            base.checked_add(bounds.end - 1)
                .ok_or_else(|| vortex_err!("row index overflow"))?;
        }
        let mut ids = BufferMut::<u64>::with_capacity(usize::try_from(self.len())?);
        self.visit_runs(|run| ids.extend(run.map(|row| base + row)));
        Ok(PrimitiveArray::new(ids.freeze(), validity))
    }
}

impl LeafNode for RowIdLeaf {
    fn has_fixed_inputs(&self) -> bool {
        true
    }

    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn reads(
        &self,
        _rows: &RowSet,
        _buffers: &ReadBuffers,
        _out: &mut Vec<IoRequest>,
    ) -> VortexResult<ReadDiscovery> {
        Ok(ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let validity = match self.dtype.nullability() {
            Nullability::NonNullable => Validity::NonNullable,
            Nullability::Nullable => Validity::AllValid,
        };
        match &self.dtype {
            DType::Primitive(PType::U64, _) => {
                Ok(rows.row_ids(self.base_row_id, validity)?.into_array())
            }
            DType::Primitive(PType::I64, _) => {
                let ids = rows.row_ids(self.base_row_id, validity)?;
                if ids
                    .as_slice::<u64>()
                    .last()
                    .is_some_and(|&id| id > i64::MAX as u64)
                {
                    vortex_bail!("RowIdLeaf value exceeds i64::MAX");
                }
                Ok(ids
                    .reinterpret_cast(vortex_array::dtype::PType::I64)
                    .into_array())
            }
            other => vortex_bail!("unsupported RowIdLeaf dtype: {other:?}"),
        }
    }
}

// ============================================================================
// 3. CastLeaf & RemapFieldSource (Schema Evolution)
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
    fn has_fixed_inputs(&self) -> bool {
        self.input.has_fixed_inputs()
    }

    fn row_count(&self) -> u64 {
        self.input.row_count()
    }

    fn dtype(&self) -> &DType {
        &self.target_dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        self.input.seekable_granularity()
    }

    fn split_advice(&self) -> crate::plan::SplitAdvice {
        self.input.split_advice()
    }

    fn slice_window(&self, rows: Range<u64>) -> Option<Arc<dyn LeafNode>> {
        let sliced = self.input.slice_window(rows)?;
        Some(Arc::new(Self::new(sliced, self.target_dtype.clone())))
    }

    fn prefers_full_span_eval(&self) -> bool {
        self.input.prefers_full_span_eval()
    }

    fn reads(
        &self,
        rows: &RowSet,
        buffers: &ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<ReadDiscovery> {
        self.input.reads(rows, buffers, out)
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let arr = self.input.decode(rows, bufs, cx)?;
        if arr.dtype() == &self.target_dtype {
            Ok(arr)
        } else {
            arr.cast(self.target_dtype.clone())
        }
    }
}

/// Resolution rule for a single table-schema column in [`RemapFieldSource`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FieldMapping {
    /// Resolves to `file_col` in the underlying file [`FieldSource`], automatically inserting
    /// [`CastLeaf`] when the file column's [`DType`] differs from the table column's [`DType`].
    Physical(FieldOrdinal),
    /// Preserve stored values and replace missing or null values in file coordinates.
    FileDefault {
        source: Option<FieldOrdinal>,
        default: FileDefault,
    },
    /// Missing or partition column filled in 0 I/O via [`ConstantLeaf`] (`NULL`, Hive key, or
    /// Iceberg v3 `initial-default`).
    Constant(Scalar),
    /// Virtual lineage / Iceberg v3 `_row_id` column (`base_row_id + row_ordinal`) via [`RowIdLeaf`].
    RowId { base_row_id: u64 },
}

/// Retain nested paths while translating their top-level field into the file schema.
fn translate_masks(
    table: &DType,
    physical: &DType,
    mappings: &[FieldMapping],
    masks: &[FieldMask],
    include_flat_inputs: bool,
) -> Vec<FieldMask> {
    // Flat inputs contribute to physical demand and split hints, but are lowered
    // separately so a dictionary plan need never be built and discarded.
    let ordinal = |mapping: &FieldMapping| match mapping {
        FieldMapping::Physical(id) => Some(*id),
        FieldMapping::FileDefault { source, .. } if include_flat_inputs => *source,
        _ => None,
    };
    // Wildcards select table fields, not all columns of a wider physical file.
    if masks.iter().any(FieldMask::matches_all) {
        let indices = mappings
            .iter()
            .filter_map(ordinal)
            .map(|id| id.0)
            .collect::<Vec<_>>();
        return masks_for_indices(physical, &indices);
    }
    masks
        .iter()
        .filter_map(|mask| {
            let (FieldMask::Exact(path) | FieldMask::Prefix(path)) = mask else {
                return Some(mask.clone());
            };
            let Some((Field::Name(name), tail)) = path.parts().split_first() else {
                return Some(mask.clone());
            };
            let idx = table.as_struct_fields_opt()?.find(name)?;
            let id = ordinal(&mappings[idx])?;
            let physical = physical.as_struct_fields_opt()?.field_name(id.0)?;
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

/// `O(K)` schema-evolution [`FieldSource`] wrapper mapping table-level [`FieldOrdinal`]s onto a physical
/// file [`FieldSource`], injecting [`ConstantLeaf`], [`RowIdLeaf`], and [`CastLeaf`] widening on
/// demand for ONLY projected/filtered columns.
#[derive(Clone, Debug)]
pub struct RemapFieldSource {
    physical_fields: Arc<dyn FieldSource>,
    row_count: u64,
    table_dtype: DType,
    mappings: Arc<[FieldMapping]>,
}

impl RemapFieldSource {
    /// Creates a [`RemapFieldSource`] for `table_dtype` (`DType::Struct`) and per-field `mappings`.
    pub fn new(
        physical_fields: Arc<dyn FieldSource>,
        row_count: u64,
        table_dtype: DType,
        mappings: Vec<FieldMapping>,
    ) -> VortexResult<Self> {
        let DType::Struct(fields, _) = &table_dtype else {
            vortex_bail!(
                "RemapFieldSource requires DType::Struct table_dtype, got {:?}",
                table_dtype
            );
        };
        if mappings.len() != fields.nfields() {
            vortex_bail!(
                "RemapFieldSource mappings length {} != struct field count {}",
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

    /// Wraps this [`RemapFieldSource`] into `Arc<Plan::Struct { row_count, fields }>`.
    #[must_use]
    pub fn into_plan(self) -> Arc<Plan> {
        let row_count = self.row_count;
        Arc::new(Plan::Struct {
            row_count,
            fields: Arc::new(self),
        })
    }
}

impl FieldSource for RemapFieldSource {
    fn file_row_offset(&self) -> Option<u64> {
        self.physical_fields.file_row_offset()
    }

    fn flat_field_leaf(&self, field: FieldOrdinal) -> VortexResult<Option<Arc<dyn LeafNode>>> {
        if self.table_dtype.is_nullable() || self.physical_fields.dtype().is_nullable() {
            return Ok(None);
        }
        let Some(FieldMapping::Physical(phys_id)) = self.mappings.get(field.0) else {
            return Ok(None);
        };
        let table_dt = self
            .table_dtype
            .as_struct_fields_opt()
            .and_then(|sf| sf.field_by_index(field.0));
        let phys_dt = self
            .physical_fields
            .dtype()
            .as_struct_fields_opt()
            .and_then(|sf| sf.field_by_index(phys_id.0));
        if table_dt.is_none() || table_dt != phys_dt {
            return Ok(None);
        }
        self.physical_fields.flat_field_leaf(*phys_id)
    }

    fn dtype(&self) -> &DType {
        &self.table_dtype
    }

    fn may_have_field_index(&self, field: FieldOrdinal) -> bool {
        match self.mappings.get(field.0) {
            Some(FieldMapping::Physical(id)) => self.physical_fields.may_have_field_index(*id),
            Some(
                FieldMapping::Constant(_)
                | FieldMapping::FileDefault { .. }
                | FieldMapping::RowId { .. },
            )
            | None => false,
        }
    }

    fn field_zones(&self, input: &BoundExpression, rows: u64) -> Option<Arc<dyn ZoneSource>> {
        let field = input.physical_field(&self.table_dtype)?;
        match self.mappings.get(field.0)? {
            FieldMapping::Physical(id) => {
                let dtype = self.physical_fields.dtype();
                let physical = id.bind_input(dtype).ok()?;
                if rows != self.row_count
                    || dtype.is_nullable()
                    || physical.dtype() != input.dtype()
                {
                    return None;
                }
                self.physical_fields.field_zones(&physical, rows)
            }
            FieldMapping::Constant(val) => {
                if rows != self.row_count
                    || self.table_dtype.is_nullable()
                    || self.physical_fields.dtype().is_nullable()
                {
                    return None;
                }
                let val = if val.dtype() == input.dtype() {
                    val.clone()
                } else {
                    val.cast(input.dtype()).ok()?
                };
                Some(Arc::new(ConstantEvidenceSource::for_scalar(
                    self.row_count,
                    val,
                )))
            }
            FieldMapping::FileDefault {
                source: None,
                default: FileDefault::Constant(v),
            } => {
                if rows != self.row_count
                    || self.table_dtype.is_nullable()
                    || self.physical_fields.dtype().is_nullable()
                {
                    return None;
                }
                let val = Scalar::from(*v).cast(input.dtype()).ok()?;
                Some(Arc::new(ConstantEvidenceSource::for_scalar(
                    self.row_count,
                    val,
                )))
            }
            FieldMapping::RowId { .. } | FieldMapping::FileDefault { .. } => None,
        }
    }

    fn preview_reads(
        &self,
        field: FieldOrdinal,
        row_count: u64,
        rows: &RowSet,
    ) -> Option<ReadPreview> {
        if row_count != self.row_count {
            return None;
        }
        match self.mappings.get(field.0)? {
            // A cast changes the decoded values, but reads the same physical rows.
            FieldMapping::Physical(id)
            | FieldMapping::FileDefault {
                source: Some(id), ..
            } => self.physical_fields.preview_reads(*id, row_count, rows),
            FieldMapping::FileDefault { source: None, .. }
            | FieldMapping::Constant(_)
            | FieldMapping::RowId { .. } => Some(ReadPreview::Exact(Vec::new())),
        }
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let DType::Struct(struct_fields, _) = &self.table_dtype else {
            vortex_bail!("RemapFieldSource table_dtype is not Struct");
        };
        let requested = masks.resolve_struct_indices(&self.table_dtype);

        let physical_masks = translate_masks(
            &self.table_dtype,
            self.physical_fields.dtype(),
            &self.mappings,
            masks,
            false,
        );
        let phys_plans: FxHashMap<usize, Arc<Plan>> = if physical_masks.is_empty() {
            FxHashMap::default()
        } else {
            self.physical_fields
                .field_plans(&physical_masks)?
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
                        vortex_err!("RemapFieldSource missing physical field {:?}", src_id)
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
                FieldMapping::FileDefault { source, default } => {
                    self.file_default(*source, *default, target_dt)?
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

    fn split_advice(&self, masks: &[FieldMask]) -> Option<crate::plan::SplitAdvice> {
        let physical = translate_masks(
            &self.table_dtype,
            self.physical_fields.dtype(),
            &self.mappings,
            masks,
            true,
        );
        if physical.is_empty() {
            return None;
        }
        self.physical_fields.split_advice(&physical)
    }

    fn seek_granularity(&self) -> Option<SeekGranularity> {
        self.physical_fields.seek_granularity()
    }
}
