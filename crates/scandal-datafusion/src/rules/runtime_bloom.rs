//! [`RuntimeBloomFilterPushdown`], [`RuntimeBloomAttachment`], and [`VortexZoneBloomIndex`]:
//! runtime discrete-set (`IN`-list) and `HashJoinExec` build-side Bloom filter pushdown into
//! [`ScandalExec`]'s [`EvidenceSource::eval_index`] pipeline (Parquet Split-Block Bloom Filters
//! via [`ParquetBloomStore`] and Vortex per-zone SBBF secondary indexes), gated by ScanDAL's
//! two-factor Bloom I/O ROI check.
//!
//! Non-monotonic join keys (UUIDs, SHA-256 / xxHash64 IDs) typically span the entire domain
//! `[0000..., ffff...]` in every zone, causing min-max zone maps to prune **0** zones. Forwarding
//! discrete runtime build keys into `EvidenceSource::eval_index` prunes dead Parquet RowGroups and
//! Vortex zones mid-flight in zero leaf I/O.

use std::any::Any;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll};

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, FixedSizeBinaryArray, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray,
    LargeStringArray, RecordBatch, StringArray, StringViewArray, UInt8Array, UInt16Array,
    UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, JoinType, NullEquality, Result as DFResult};
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::Stream;
use futures::future::BoxFuture;
use parking_lot::{Mutex, RwLock};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::basic::{LogicalType, Type as PhysicalType};
use parquet::bloom_filter::Sbbf;
use parquet::file::metadata::ParquetMetaData;
use parquet::schema::types::ColumnDescriptor;
use rustc_hash::{FxHashMap, FxHashSet};
use scandal::ScanQuery;
use scandal::io::{IoScheduler, ObjectId, Priority};
use scandal::plan::{
    AggRequest, AggregateFnRef, BooleanOperator, BoundExpression, CompareOperator, EvidenceCost,
    EvidenceSource, FieldId, FieldMaskOps, FloatOrder, IndexEvidence, IoCx, Plan, PlanSequence,
    RowSet, ScalarCompareMode, ZoneBounds, ZoneMask, dynamic_expression, get_item, lit, root,
};
use scandal_parquet::{ParquetMetadataLoader, ParquetRangeSlicer, ParquetSchemaMap};
use vortex::functions::dynamic_expression::{DynamicExpressionSource, input_field_name};
use vortex::functions::expr::in_list_of_with_mode;
use vortex::functions::list_contains::{InList, ListContains, PreparedSet};
use vortex::mask::Mask;
use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_array::scalar::{DecimalValue, PValue, Scalar};
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::exec::ScandalExec;
use crate::expr::{PushedPredicate, extract_dynamic_field_ids};
use crate::provider::{CachedFileMetadata, ScandalFormat};

/// Default maximum number of distinct build-side join keys collected into a runtime discrete
/// `IN`-list predicate for secondary-index (`Sbbf`) zone pruning.
pub const DEFAULT_RUNTIME_BLOOM_MAX_KEYS: usize = 4_096;

/// Snapshot of runtime Bloom secondary-index (`EvidenceSource::eval_index`) probes and pruned zones.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct RuntimeBloomTelemetry {
    /// Total `EvidenceSource::eval_index` probes that passed ScanDAL's two-factor I/O ROI gate.
    pub index_probes: u64,
    /// Total RowGroups or Vortex zones definitively falsified by SBBF secondary-index probes.
    pub zones_pruned_by_index: u64,
}

#[derive(Debug, Default)]
struct AtomicBloomCounters {
    index_probes: AtomicU64,
    zones_pruned_by_index: AtomicU64,
}

impl AtomicBloomCounters {
    fn snapshot(&self) -> RuntimeBloomTelemetry {
        RuntimeBloomTelemetry {
            index_probes: self.index_probes.load(Ordering::Acquire),
            zones_pruned_by_index: self.zones_pruned_by_index.load(Ordering::Acquire),
        }
    }
}

/// Runtime Bloom secondary-index attachment carried by [`ScandalExec`].
#[derive(Debug)]
pub struct RuntimeBloomAttachment {
    monitored_cols: Vec<FieldId>,
    build_collectors: Vec<Arc<RuntimeDiscreteKeyCollector>>,
    counters: Arc<AtomicBloomCounters>,
}

impl RuntimeBloomAttachment {
    /// Creates a [`RuntimeBloomAttachment`] monitoring `monitored_cols` for `DynamicFilterPhysicalExpr`
    /// or static `IN`-list predicates.
    #[must_use]
    pub fn new(mut monitored_cols: Vec<FieldId>) -> Self {
        monitored_cols.sort_unstable();
        monitored_cols.dedup();
        Self {
            monitored_cols,
            build_collectors: Vec::new(),
            counters: Arc::new(AtomicBloomCounters::default()),
        }
    }

    fn with_collector(mut self, collector: Arc<RuntimeDiscreteKeyCollector>) -> Self {
        if !self.monitored_cols.contains(&collector.probe_col) {
            self.monitored_cols.push(collector.probe_col);
            self.monitored_cols.sort_unstable();
            self.monitored_cols.dedup();
        }
        self.build_collectors.push(collector);
        self
    }

    fn merged(
        &self,
        extra_cols: &[FieldId],
        extra_collector: Option<Arc<RuntimeDiscreteKeyCollector>>,
    ) -> Self {
        let mut cols = self.monitored_cols.clone();
        for &c in extra_cols {
            if !cols.contains(&c) {
                cols.push(c);
            }
        }
        let mut collectors = self.build_collectors.clone();
        if let Some(coll) = extra_collector {
            if !cols.contains(&coll.probe_col) {
                cols.push(coll.probe_col);
            }
            collectors.push(coll);
        }
        cols.sort_unstable();
        cols.dedup();
        Self {
            monitored_cols: cols,
            build_collectors: collectors,
            counters: Arc::clone(&self.counters),
        }
    }

    /// Returns a live [`RuntimeBloomTelemetry`] snapshot of secondary-index probes and pruned zones.
    #[must_use]
    pub fn telemetry(&self) -> RuntimeBloomTelemetry {
        self.counters.snapshot()
    }

    pub(crate) fn monitored_cols(&self) -> Vec<FieldId> {
        self.monitored_cols.clone()
    }

    pub(crate) fn build_dynamic_predicates(
        &self,
        table_schema: &SchemaRef,
        _session: &VortexSession,
    ) -> Vec<PushedPredicate> {
        let mut out = Vec::with_capacity(self.build_collectors.len());
        for coll in &self.build_collectors {
            if let Some(pred) = coll.to_pushed_predicate(table_schema) {
                out.push(pred);
            }
        }
        out
    }
}

/// Physical optimizer rule enabling runtime Bloom secondary-index pruning on [`ScandalExec`]
/// for discrete-set (`IN`-list) dynamic filters and `HashJoinExec` probe scans over non-monotonic
/// join keys (UUIDs, hashes, arbitrary strings/integers).
#[derive(Debug, Clone)]
pub struct RuntimeBloomFilterPushdown {
    max_discrete_keys: usize,
}

impl Default for RuntimeBloomFilterPushdown {
    fn default() -> Self {
        Self::new()
    }
}

impl RuntimeBloomFilterPushdown {
    /// Creates a [`RuntimeBloomFilterPushdown`] rule with [`DEFAULT_RUNTIME_BLOOM_MAX_KEYS`] (`4096`).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_discrete_keys: DEFAULT_RUNTIME_BLOOM_MAX_KEYS,
        }
    }

    /// Overrides the maximum number of distinct build-side join keys forwarded as a discrete
    /// runtime `IN`-list predicate into `EvidenceSource::eval_index`.
    #[must_use]
    pub const fn with_max_discrete_keys(mut self, max_discrete_keys: usize) -> Self {
        self.max_discrete_keys = max_discrete_keys;
        self
    }
}

impl PhysicalOptimizerRule for RuntimeBloomFilterPushdown {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let max_keys = self.max_discrete_keys;
        let after_joins = plan.transform_up(|node| {
            if let Some(hj) = downcast_plan::<HashJoinExec>(&node)
                && let Some(rewritten) = try_rewrite_hash_join_bloom(&node, hj, max_keys)?
            {
                return Ok(Transformed::yes(rewritten));
            }
            Ok(Transformed::no(node))
        })?;

        let after_scans = after_joins.data.transform_up(|node| {
            if let Some(scandal) = downcast_plan::<ScandalExec>(&node)
                && let Some(rewritten) = try_attach_standalone_bloom(scandal)
            {
                return Ok(Transformed::yes(rewritten));
            }
            Ok(Transformed::no(node))
        })?;

        Ok(after_scans.data)
    }

    fn name(&self) -> &'static str {
        "scandal_runtime_bloom_filter_pushdown"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn downcast_plan<T: 'static>(plan: &Arc<dyn ExecutionPlan>) -> Option<&T> {
    (plan.as_ref() as &dyn Any).downcast_ref::<T>()
}

fn supports_bloom_format(scandal: &ScandalExec) -> bool {
    match scandal.format() {
        ScandalFormat::Parquet => scandal.cached_metadata().is_some(),
        ScandalFormat::Vortex => scandal.config().vortex_bloom_index.is_some(),
        _ => false,
    }
}

fn has_bloom_index_for_col(scandal: &ScandalExec, col: FieldId) -> bool {
    match scandal.format() {
        ScandalFormat::Parquet => {
            let Some(cached_files) = scandal.cached_metadata() else {
                return false;
            };
            cached_files.iter().any(|item| {
                let CachedFileMetadata::Parquet {
                    metadata,
                    schema_map,
                } = item
                else {
                    return false;
                };
                let Some(leaf_r) = schema_map.leaf_range(col) else {
                    return false;
                };
                if leaf_r.len() != 1 {
                    return false;
                }
                let leaf_idx = leaf_r.start;
                (0..metadata.num_row_groups()).any(|rg_idx| {
                    metadata
                        .row_groups()
                        .get(rg_idx)
                        .and_then(|rg| rg.columns().get(leaf_idx))
                        .is_some_and(|col_meta| col_meta.bloom_filter_offset().is_some())
                })
            })
        }
        ScandalFormat::Vortex => scandal
            .config()
            .vortex_bloom_index
            .as_ref()
            .is_some_and(|idx| idx.files.iter().any(|f| f.columns.contains_key(&col))),
        _ => false,
    }
}

fn is_bloom_eligible_arrow_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
    )
}

fn try_attach_standalone_bloom(scandal: &ScandalExec) -> Option<Arc<dyn ExecutionPlan>> {
    if !supports_bloom_format(scandal) {
        return None;
    }
    let mut cols = extract_dynamic_field_ids(
        scandal.dynamic_filters(),
        scandal.projection(),
        scandal.table_schema().as_ref(),
    );
    let table_dtype = scandal
        .vortex_session()
        .arrow()
        .from_arrow_schema(scandal.table_schema().as_ref())
        .ok();
    if let Some(ref root_dt) = table_dtype {
        for pred in scandal.pushed_predicates() {
            if let Ok(bound) = pred.bind(root_dt) {
                let mut clauses = Vec::new();
                extract_eq_clauses(&bound, &mut clauses);
                for c in clauses {
                    if !cols.contains(&c.col) {
                        cols.push(c.col);
                    }
                }
            }
        }
    }
    cols.retain(|c| {
        scandal
            .table_schema()
            .fields()
            .get(c.0)
            .is_some_and(|f| is_bloom_eligible_arrow_type(f.data_type()))
            && has_bloom_index_for_col(scandal, *c)
    });
    if cols.is_empty() {
        return None;
    }
    if let Some(existing) = scandal.runtime_bloom() {
        let cur = existing.monitored_cols();
        if cols.iter().all(|c| cur.contains(c)) {
            return None;
        }
        let next = existing.merged(&cols, None);
        return Some(Arc::new(scandal.clone_with_runtime_bloom(Arc::new(next))));
    }
    let attachment = Arc::new(RuntimeBloomAttachment::new(cols));
    Some(Arc::new(scandal.clone_with_runtime_bloom(attachment)))
}

fn try_rewrite_hash_join_bloom(
    join_node: &Arc<dyn ExecutionPlan>,
    hj: &HashJoinExec,
    max_keys: usize,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    if max_keys == 0 {
        return Ok(None);
    }
    // `IS NOT DISTINCT FROM` matches NULL keys; skipping NULLs in the build collector would
    // falsely prune NULL probe zones/rows.
    if hj.null_equality() == NullEquality::NullEqualsNull {
        return Ok(None);
    }
    // Probe (`right`) rows may only be pruned when unmatched `right` rows are discarded by the
    // join (`Right` / `Full` outer joins must preserve unmatched `right` rows with NULL left cols).
    if !matches!(
        hj.join_type(),
        JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::RightSemi
    ) {
        return Ok(None);
    }
    // `PartitionMode::Auto` has not yet committed whether build partitions are shared or
    // hash-partitioned; `CollectLeft` and `Partitioned` (when probe is not hash-repartitioned across
    // distinct build shards, or when single-partition) share the complete build-side key domain!
    match hj.mode {
        PartitionMode::CollectLeft => {}
        PartitionMode::Partitioned => {
            if hj.left().properties().partitioning.partition_count() > 1 {
                return Ok(None);
            }
        }
        PartitionMode::Auto => return Ok(None),
    }

    if hj.on().is_empty() {
        return Ok(None);
    }

    let mut build_plan = Arc::clone(hj.left());
    let mut probe_plan = Arc::clone(hj.right());
    let mut any_attached = false;

    for (left_key, right_key) in hj.on() {
        let Some(left_col) = (left_key.as_ref() as &dyn Any).downcast_ref::<Column>() else {
            continue;
        };
        let Some(right_col) = (right_key.as_ref() as &dyn Any).downcast_ref::<Column>() else {
            continue;
        };
        let Some(probe_target) = resolve_probe_scandal_column(&probe_plan, right_col.index())
        else {
            continue;
        };
        let Some(build_field) = build_plan.schema().fields().get(left_col.index()).cloned() else {
            continue;
        };
        let Some(probe_field) = probe_target
            .table_schema
            .fields()
            .get(probe_target.table_col.0)
            .cloned()
        else {
            continue;
        };
        if !is_bloom_eligible_arrow_type(build_field.data_type())
            || !is_bloom_eligible_arrow_type(probe_field.data_type())
        {
            continue;
        }
        if already_tapped_column(&build_plan, left_col.index()) {
            continue;
        }

        let build_partitions = build_plan
            .properties()
            .partitioning
            .partition_count()
            .max(1);
        let collector = Arc::new(RuntimeDiscreteKeyCollector::new(
            probe_target.table_col,
            probe_field,
            max_keys,
            build_partitions,
        ));
        let Some(updated_probe) =
            attach_collector_to_probe_plan(&probe_plan, right_col.index(), Arc::clone(&collector))?
        else {
            continue;
        };
        build_plan = Arc::new(ScandalBloomBuildTapExec::new(
            build_plan,
            left_col.index(),
            collector,
        ));
        probe_plan = updated_probe;
        any_attached = true;
    }

    if !any_attached {
        return Ok(None);
    }

    let updated_join = Arc::clone(join_node).replace_children(
        vec![build_plan, probe_plan],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    Ok(Some(updated_join))
}

struct ProbeColumnTarget {
    table_col: FieldId,
    table_schema: SchemaRef,
}

fn resolve_probe_scandal_column(
    plan: &Arc<dyn ExecutionPlan>,
    output_col_idx: usize,
) -> Option<ProbeColumnTarget> {
    if let Some(scandal) = downcast_plan::<ScandalExec>(plan) {
        if !supports_bloom_format(scandal) {
            return None;
        }
        let &tbl_idx = scandal.projection().get(output_col_idx)?;
        let table_col = FieldId(tbl_idx);
        if !has_bloom_index_for_col(scandal, table_col) {
            return None;
        }
        return Some(ProbeColumnTarget {
            table_col,
            table_schema: Arc::clone(scandal.table_schema()),
        });
    }
    if let Some(proj) = downcast_plan::<ProjectionExec>(plan) {
        let proj_expr = proj.expr().get(output_col_idx)?;
        let col = (proj_expr.expr.as_ref() as &dyn Any).downcast_ref::<Column>()?;
        return resolve_probe_scandal_column(proj.input(), col.index());
    }
    if let Some(filt) = downcast_plan::<FilterExec>(plan) {
        let child_col_idx = match filt.projection() {
            Some(p) => *p.get(output_col_idx)?,
            None => output_col_idx,
        };
        return resolve_probe_scandal_column(filt.input(), child_col_idx);
    }
    if downcast_plan::<CoalescePartitionsExec>(plan).is_some()
        || downcast_plan::<RepartitionExec>(plan).is_some()
        || (matches!(
            plan.name(),
            "CoalesceBatchesExec" | "CooperativeExec" | "BufferExec"
        ) && plan.children().len() == 1)
    {
        let children = plan.children();
        let child = children.first()?;
        return resolve_probe_scandal_column(child, output_col_idx);
    }
    None
}

fn attach_collector_to_probe_plan(
    plan: &Arc<dyn ExecutionPlan>,
    output_col_idx: usize,
    collector: Arc<RuntimeDiscreteKeyCollector>,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(scandal) = downcast_plan::<ScandalExec>(plan) {
        if !supports_bloom_format(scandal) {
            return Ok(None);
        }
        let Some(&tbl_idx) = scandal.projection().get(output_col_idx) else {
            return Ok(None);
        };
        let table_col = FieldId(tbl_idx);
        if table_col != collector.probe_col || !has_bloom_index_for_col(scandal, table_col) {
            return Ok(None);
        }
        let attachment = match scandal.runtime_bloom() {
            Some(existing) => Arc::new(existing.merged(&[], Some(collector))),
            None => Arc::new(
                RuntimeBloomAttachment::new(vec![FieldId(tbl_idx)]).with_collector(collector),
            ),
        };
        return Ok(Some(Arc::new(scandal.clone_with_runtime_bloom(attachment))));
    }
    if let Some(proj) = downcast_plan::<ProjectionExec>(plan) {
        let Some(proj_expr) = proj.expr().get(output_col_idx) else {
            return Ok(None);
        };
        let Some(col) = (proj_expr.expr.as_ref() as &dyn Any).downcast_ref::<Column>() else {
            return Ok(None);
        };
        let Some(new_child) = attach_collector_to_probe_plan(proj.input(), col.index(), collector)?
        else {
            return Ok(None);
        };
        return Arc::clone(plan)
            .replace_children(
                vec![new_child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .map(Some);
    }
    if let Some(filt) = downcast_plan::<FilterExec>(plan) {
        let child_col_idx = match filt.projection() {
            Some(p) => {
                let Some(&idx) = p.get(output_col_idx) else {
                    return Ok(None);
                };
                idx
            }
            None => output_col_idx,
        };
        let Some(new_child) =
            attach_collector_to_probe_plan(filt.input(), child_col_idx, collector)?
        else {
            return Ok(None);
        };
        return Arc::clone(plan)
            .replace_children(
                vec![new_child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .map(Some);
    }
    if downcast_plan::<CoalescePartitionsExec>(plan).is_some()
        || downcast_plan::<RepartitionExec>(plan).is_some()
        || (matches!(
            plan.name(),
            "CoalesceBatchesExec" | "CooperativeExec" | "BufferExec"
        ) && plan.children().len() == 1)
    {
        let children = plan.children();
        let Some(child) = children.first() else {
            return Ok(None);
        };
        let Some(new_child) = attach_collector_to_probe_plan(child, output_col_idx, collector)?
        else {
            return Ok(None);
        };
        return Arc::clone(plan)
            .replace_children(
                vec![new_child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .map(Some);
    }
    Ok(None)
}

fn already_tapped_column(plan: &Arc<dyn ExecutionPlan>, col_idx: usize) -> bool {
    if let Some(tap) = downcast_plan::<ScandalBloomBuildTapExec>(plan) {
        if tap.key_col_idx == col_idx {
            return true;
        }
        return already_tapped_column(&tap.input, col_idx);
    }
    false
}

// ---------------------------------------------------------------------------
// Build-side zero-copy key tap & DynamicExpressionSource
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum DiscreteKey {
    Bool(bool),
    I64(i64),
    U64(u64),
    F32Bits(u32),
    F64Bits(u64),
    Utf8(Arc<str>),
    Bytes(Bytes),
}

impl DiscreteKey {
    fn to_vortex_scalar(&self, probe_field: &Field, elem_dtype: &DType) -> Option<Scalar> {
        let non_null = elem_dtype.as_nonnullable();
        let raw = match (self, &non_null) {
            (Self::Bool(v), DType::Bool(_)) => Scalar::from(*v),
            (Self::I64(v), DType::Primitive(pt, _)) => match pt {
                vortex_array::dtype::PType::I8 => Scalar::from(i8::try_from(*v).ok()?),
                vortex_array::dtype::PType::I16 => Scalar::from(i16::try_from(*v).ok()?),
                vortex_array::dtype::PType::I32 => Scalar::from(i32::try_from(*v).ok()?),
                vortex_array::dtype::PType::I64 => Scalar::from(*v),
                vortex_array::dtype::PType::U8 => Scalar::from(u8::try_from(*v).ok()?),
                vortex_array::dtype::PType::U16 => Scalar::from(u16::try_from(*v).ok()?),
                vortex_array::dtype::PType::U32 => Scalar::from(u32::try_from(*v).ok()?),
                vortex_array::dtype::PType::U64 => Scalar::from(u64::try_from(*v).ok()?),
                _ => return None,
            },
            (Self::U64(v), DType::Primitive(pt, _)) => match pt {
                vortex_array::dtype::PType::U8 => Scalar::from(u8::try_from(*v).ok()?),
                vortex_array::dtype::PType::U16 => Scalar::from(u16::try_from(*v).ok()?),
                vortex_array::dtype::PType::U32 => Scalar::from(u32::try_from(*v).ok()?),
                vortex_array::dtype::PType::U64 => Scalar::from(*v),
                vortex_array::dtype::PType::I8 => Scalar::from(i8::try_from(*v).ok()?),
                vortex_array::dtype::PType::I16 => Scalar::from(i16::try_from(*v).ok()?),
                vortex_array::dtype::PType::I32 => Scalar::from(i32::try_from(*v).ok()?),
                vortex_array::dtype::PType::I64 => Scalar::from(i64::try_from(*v).ok()?),
                _ => return None,
            },
            (Self::F32Bits(bits), DType::Primitive(vortex_array::dtype::PType::F32, _)) => {
                let f = f32::from_bits(*bits);
                if f.is_nan() {
                    return None;
                }
                Scalar::from(f)
            }
            (Self::F64Bits(bits), DType::Primitive(vortex_array::dtype::PType::F64, _)) => {
                let f = f64::from_bits(*bits);
                if f.is_nan() {
                    return None;
                }
                Scalar::from(f)
            }
            (Self::Utf8(s), DType::Utf8(_)) => Scalar::utf8(s.as_ref(), non_null.nullability()),
            (Self::Bytes(b), DType::Binary(_)) => {
                if let DataType::FixedSizeBinary(w) = probe_field.data_type()
                    && usize::try_from(*w).ok() != Some(b.len())
                {
                    return None;
                }
                Scalar::binary(ByteBuffer::copy_from(b.as_ref()), non_null.nullability())
            }
            (Self::Bytes(b), DType::Extension(ext_dt)) => {
                let storage = ext_dt.storage_dtype();
                let inner = match storage {
                    DType::Binary(n) => Scalar::binary(ByteBuffer::copy_from(b.as_ref()), *n),
                    DType::FixedSizeBinary(sz, n) => {
                        if usize::try_from(*sz).ok() != Some(b.len()) {
                            return None;
                        }
                        Scalar::fixed_size_binary(ByteBuffer::copy_from(b.as_ref()), *n)
                    }
                    DType::FixedSizeList(elem_dt, sz, n)
                        if matches!(
                            elem_dt.as_ref(),
                            DType::Primitive(vortex_array::dtype::PType::U8, _)
                        ) =>
                    {
                        if usize::try_from(*sz).ok() != Some(b.len()) {
                            return None;
                        }
                        let elem_nullability = elem_dt.nullability();
                        let children: Vec<Scalar> = b
                            .iter()
                            .map(|&byte| Scalar::primitive(byte, elem_nullability))
                            .collect();
                        Scalar::fixed_size_list(elem_dt.as_ref().clone(), children, *n)
                    }
                    _ => return None,
                };
                Scalar::try_extension_ref(ext_dt.clone(), inner).ok()?
            }
            (Self::Bytes(b), DType::FixedSizeBinary(sz, _)) => {
                if usize::try_from(*sz).ok() != Some(b.len()) {
                    return None;
                }
                Scalar::fixed_size_binary(ByteBuffer::copy_from(b.as_ref()), non_null.nullability())
            }
            _ => return None,
        };
        if raw.dtype() == &non_null {
            Some(raw)
        } else {
            raw.cast(&non_null).ok()
        }
    }
}

#[derive(Debug)]
struct CollectorAccumulator {
    seen: FxHashSet<DiscreteKey>,
    aborted: bool,
    published_keys: Option<Arc<[DiscreteKey]>>,
    saw_empty_build: bool,
    expected_partitions: usize,
    started_partitions: usize,
    finished_partitions: usize,
}

#[derive(Debug)]
struct RuntimeDiscreteKeyCollector {
    probe_col: FieldId,
    probe_field: Arc<Field>,
    max_keys: usize,
    generation: AtomicU64,
    acc: Mutex<CollectorAccumulator>,
}

impl RuntimeDiscreteKeyCollector {
    fn new(
        probe_col: FieldId,
        probe_field: Arc<Field>,
        max_keys: usize,
        expected_partitions: usize,
    ) -> Self {
        Self {
            probe_col,
            probe_field,
            max_keys,
            generation: AtomicU64::new(0),
            acc: Mutex::new(CollectorAccumulator {
                seen: FxHashSet::default(),
                aborted: false,
                published_keys: None,
                saw_empty_build: false,
                expected_partitions: expected_partitions.max(1),
                started_partitions: 0,
                finished_partitions: 0,
            }),
        }
    }

    fn set_expected_partitions(&self, expected_partitions: usize) {
        let mut guard = self.acc.lock();
        guard.expected_partitions = expected_partitions.max(1);
    }

    fn reset_for_new_execution(&self) {
        let mut guard = self.acc.lock();
        guard.finished_partitions = 0;
        guard.started_partitions = 0;
        guard.seen.clear();
        guard.aborted = false;
        guard.published_keys = None;
        guard.saw_empty_build = false;
        self.generation.store(0, Ordering::Release);
    }

    fn on_partition_start(&self) {
        let mut guard = self.acc.lock();
        if guard.started_partitions >= guard.expected_partitions {
            // Re-execution of the plan: reset state cleanly under lock before accumulating batches.
            guard.finished_partitions = 0;
            guard.started_partitions = 1;
            guard.seen.clear();
            guard.aborted = false;
            guard.published_keys = None;
            guard.saw_empty_build = false;
            self.generation.store(0, Ordering::Release);
        } else {
            guard.started_partitions += 1;
        }
    }

    fn observe_batch(&self, col_arr: &dyn Array) {
        let mut guard = self.acc.lock();
        if guard.aborted {
            return;
        }
        if !ingest_arrow_keys(col_arr, self.max_keys, &mut guard.seen) {
            guard.aborted = true;
            guard.seen.clear();
        }
    }

    fn finish_partition(&self) {
        let mut guard = self.acc.lock();
        guard.finished_partitions += 1;
        if guard.finished_partitions == guard.expected_partitions && !guard.aborted {
            if guard.seen.is_empty() {
                guard.saw_empty_build = true;
            } else {
                let keys: Vec<DiscreteKey> = guard.seen.drain().collect();
                guard.published_keys = Some(Arc::from(keys));
            }
            self.generation.fetch_add(1, Ordering::Release);
        }
    }

    fn to_pushed_predicate(self: &Arc<Self>, table_schema: &SchemaRef) -> Option<PushedPredicate> {
        let field_name = table_schema.fields().get(self.probe_col.0)?.name().clone();
        let source = RuntimeDiscreteKeySource {
            collector: Arc::clone(self),
        };
        let input_expr = get_item(field_name.as_str(), root());
        let vx_expr = dynamic_expression(Arc::new(source), [input_expr]);
        Some(PushedPredicate::new(vx_expr, vec![self.probe_col]))
    }
}

struct RuntimeDiscreteKeySource {
    collector: Arc<RuntimeDiscreteKeyCollector>,
}

impl fmt::Debug for RuntimeDiscreteKeySource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "RuntimeDiscreteKeySource(col={})",
            self.collector.probe_field.name()
        )
    }
}

impl fmt::Display for RuntimeDiscreteKeySource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "runtime_bloom_in_list({})",
            self.collector.probe_field.name()
        )
    }
}

impl DynamicExpressionSource for RuntimeDiscreteKeySource {
    fn generation(&self) -> u64 {
        self.collector.generation.load(Ordering::Acquire)
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        let (empty_build, keys_opt) = {
            let guard = self.collector.acc.lock();
            (guard.saw_empty_build, guard.published_keys.clone())
        };
        if empty_build {
            return lit(false).bind(scope);
        }
        let Some(keys) = keys_opt else {
            return lit(true).bind(scope);
        };
        let Some(actual_col_dt) = scope
            .as_struct_fields_opt()
            .and_then(|sf| sf.field_by_index(0))
        else {
            return lit(true).bind(scope);
        };
        let elem_dt = actual_col_dt.as_nonnullable();
        let mut scalars = Vec::with_capacity(keys.len());
        for k in keys.iter() {
            let Some(sc) = k.to_vortex_scalar(self.collector.probe_field.as_ref(), &elem_dt) else {
                return lit(true).bind(scope);
            };
            scalars.push(sc);
        }
        if scalars.is_empty() {
            return lit(true).bind(scope);
        }
        let needle = get_item(input_field_name(0), root());
        let Ok(in_expr) = in_list_of_with_mode(
            needle,
            elem_dt,
            scalars,
            ScalarCompareMode::new(FloatOrder::ZerosEqual),
        ) else {
            return lit(true).bind(scope);
        };
        in_expr.bind(scope)
    }
}

fn ingest_arrow_keys(arr: &dyn Array, max_keys: usize, out: &mut FxHashSet<DiscreteKey>) -> bool {
    let len = arr.len();
    if len == 0 {
        return true;
    }
    match arr.data_type() {
        DataType::Boolean => {
            let Some(a) = arr.as_any().downcast_ref::<BooleanArray>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) && !insert_bounded(out, DiscreteKey::Bool(a.value(i)), max_keys) {
                    return false;
                }
            }
            true
        }
        DataType::Int8 => {
            let Some(a) = arr.as_any().downcast_ref::<Int8Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i)
                    && !insert_bounded(out, DiscreteKey::I64(i64::from(a.value(i))), max_keys)
                {
                    return false;
                }
            }
            true
        }
        DataType::Int16 => {
            let Some(a) = arr.as_any().downcast_ref::<Int16Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i)
                    && !insert_bounded(out, DiscreteKey::I64(i64::from(a.value(i))), max_keys)
                {
                    return false;
                }
            }
            true
        }
        DataType::Int32 => {
            let Some(a) = arr.as_any().downcast_ref::<Int32Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i)
                    && !insert_bounded(out, DiscreteKey::I64(i64::from(a.value(i))), max_keys)
                {
                    return false;
                }
            }
            true
        }
        DataType::Int64 => {
            let Some(a) = arr.as_any().downcast_ref::<Int64Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) && !insert_bounded(out, DiscreteKey::I64(a.value(i)), max_keys) {
                    return false;
                }
            }
            true
        }
        DataType::UInt8 => {
            let Some(a) = arr.as_any().downcast_ref::<UInt8Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i)
                    && !insert_bounded(out, DiscreteKey::U64(u64::from(a.value(i))), max_keys)
                {
                    return false;
                }
            }
            true
        }
        DataType::UInt16 => {
            let Some(a) = arr.as_any().downcast_ref::<UInt16Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i)
                    && !insert_bounded(out, DiscreteKey::U64(u64::from(a.value(i))), max_keys)
                {
                    return false;
                }
            }
            true
        }
        DataType::UInt32 => {
            let Some(a) = arr.as_any().downcast_ref::<UInt32Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i)
                    && !insert_bounded(out, DiscreteKey::U64(u64::from(a.value(i))), max_keys)
                {
                    return false;
                }
            }
            true
        }
        DataType::UInt64 => {
            let Some(a) = arr.as_any().downcast_ref::<UInt64Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) && !insert_bounded(out, DiscreteKey::U64(a.value(i)), max_keys) {
                    return false;
                }
            }
            true
        }
        DataType::Float32 => {
            let Some(a) = arr.as_any().downcast_ref::<Float32Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    let v = a.value(i);
                    if v.is_nan() {
                        return false;
                    }
                    let canonical = if v == 0.0 { 0.0_f32 } else { v };
                    if !insert_bounded(out, DiscreteKey::F32Bits(canonical.to_bits()), max_keys) {
                        return false;
                    }
                }
            }
            true
        }
        DataType::Float64 => {
            let Some(a) = arr.as_any().downcast_ref::<Float64Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    let v = a.value(i);
                    if v.is_nan() {
                        return false;
                    }
                    let canonical = if v == 0.0 { 0.0_f64 } else { v };
                    if !insert_bounded(out, DiscreteKey::F64Bits(canonical.to_bits()), max_keys) {
                        return false;
                    }
                }
            }
            true
        }
        DataType::Utf8 => {
            let Some(a) = arr.as_any().downcast_ref::<StringArray>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i)
                    && !insert_bounded(out, DiscreteKey::Utf8(Arc::from(a.value(i))), max_keys)
                {
                    return false;
                }
            }
            true
        }
        DataType::LargeUtf8 => {
            let Some(a) = arr.as_any().downcast_ref::<LargeStringArray>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i)
                    && !insert_bounded(out, DiscreteKey::Utf8(Arc::from(a.value(i))), max_keys)
                {
                    return false;
                }
            }
            true
        }
        DataType::Utf8View => {
            let Some(a) = arr.as_any().downcast_ref::<StringViewArray>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i)
                    && !insert_bounded(out, DiscreteKey::Utf8(Arc::from(a.value(i))), max_keys)
                {
                    return false;
                }
            }
            true
        }
        DataType::Binary => {
            let Some(a) = arr.as_any().downcast_ref::<BinaryArray>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i)
                    && !insert_bounded(
                        out,
                        DiscreteKey::Bytes(Bytes::copy_from_slice(a.value(i))),
                        max_keys,
                    )
                {
                    return false;
                }
            }
            true
        }
        DataType::LargeBinary => {
            let Some(a) = arr.as_any().downcast_ref::<LargeBinaryArray>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i)
                    && !insert_bounded(
                        out,
                        DiscreteKey::Bytes(Bytes::copy_from_slice(a.value(i))),
                        max_keys,
                    )
                {
                    return false;
                }
            }
            true
        }
        DataType::BinaryView => {
            let Some(a) = arr.as_any().downcast_ref::<BinaryViewArray>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i)
                    && !insert_bounded(
                        out,
                        DiscreteKey::Bytes(Bytes::copy_from_slice(a.value(i))),
                        max_keys,
                    )
                {
                    return false;
                }
            }
            true
        }
        DataType::FixedSizeBinary(_) => {
            let Some(a) = arr.as_any().downcast_ref::<FixedSizeBinaryArray>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i)
                    && !insert_bounded(
                        out,
                        DiscreteKey::Bytes(Bytes::copy_from_slice(a.value(i))),
                        max_keys,
                    )
                {
                    return false;
                }
            }
            true
        }
        _ => false,
    }
}

#[inline]
fn insert_bounded(set: &mut FxHashSet<DiscreteKey>, key: DiscreteKey, max_keys: usize) -> bool {
    if set.contains(&key) {
        return true;
    }
    if set.len() >= max_keys {
        return false;
    }
    set.insert(key);
    true
}

/// Zero-copy passthrough `ExecutionPlan` wrapping `HashJoinExec`'s build-side child to tap
/// distinct non-null join keys into a [`RuntimeDiscreteKeyCollector`].
#[derive(Debug)]
struct ScandalBloomBuildTapExec {
    input: Arc<dyn ExecutionPlan>,
    key_col_idx: usize,
    collector: Arc<RuntimeDiscreteKeyCollector>,
}

impl ScandalBloomBuildTapExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        key_col_idx: usize,
        collector: Arc<RuntimeDiscreteKeyCollector>,
    ) -> Self {
        Self {
            input,
            key_col_idx,
            collector,
        }
    }
}

impl DisplayAs for ScandalBloomBuildTapExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalBloomBuildTapExec: key_col=#{}, max_keys={}",
            self.key_col_idx, self.collector.max_keys
        )
    }
}

impl ExecutionPlan for ScandalBloomBuildTapExec {
    fn name(&self) -> &'static str {
        "ScandalBloomBuildTapExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(
                "ScandalBloomBuildTapExec expects exactly 1 child".to_string(),
            ));
        }
        let child = children.remove(0);
        let expected = child.properties().partitioning.partition_count().max(1);
        // Preserve the shared collector Arc so probe-side ScandalExec stays linked after rewrites.
        self.collector.set_expected_partitions(expected);
        Ok(Arc::new(Self::new(
            child,
            self.key_col_idx,
            Arc::clone(&self.collector),
        )))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn reset_state(self: Arc<Self>) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.collector.reset_for_new_execution();
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let inner = self.input.execute(partition, context)?;
        self.collector.on_partition_start();
        Ok(Box::pin(BloomTapStream {
            schema: inner.schema(),
            inner,
            key_col_idx: self.key_col_idx,
            collector: Arc::clone(&self.collector),
            completed: AtomicBool::new(false),
        }))
    }
}

struct BloomTapStream {
    schema: SchemaRef,
    inner: SendableRecordBatchStream,
    key_col_idx: usize,
    collector: Arc<RuntimeDiscreteKeyCollector>,
    completed: AtomicBool,
}

impl Stream for BloomTapStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        match self.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                if let Some(col) = batch.columns().get(self.key_col_idx) {
                    self.collector.observe_batch(col.as_ref());
                }
                Poll::Ready(Some(Ok(batch)))
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => {
                if !self.completed.swap(true, Ordering::AcqRel) {
                    self.collector.finish_partition();
                }
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl RecordBatchStream for BloomTapStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

// ---------------------------------------------------------------------------
// Parquet Split-Block Bloom Filter (`ParquetBloomStore`) EvidenceSource wrapper
// ---------------------------------------------------------------------------

type SbbfSlotMap = FxHashMap<(usize, usize), Option<Arc<Sbbf>>>;

#[derive(Debug)]
struct LazyParquetMetaCache {
    object_id: ObjectId,
    session: VortexSession,
    loaded: RwLock<Option<(Arc<ParquetMetaData>, ParquetSchemaMap)>>,
    sbbf_cache: RwLock<SbbfSlotMap>,
}

impl LazyParquetMetaCache {
    fn from_cached(
        object_id: ObjectId,
        session: VortexSession,
        cached_item: Option<&CachedFileMetadata>,
    ) -> Self {
        let preloaded = match cached_item {
            Some(CachedFileMetadata::Parquet {
                metadata,
                schema_map,
            }) => Some((Arc::clone(metadata), schema_map.clone())),
            _ => None,
        };
        Self {
            object_id,
            session,
            loaded: RwLock::new(preloaded),
            sbbf_cache: RwLock::new(FxHashMap::default()),
        }
    }

    fn get_sync(&self) -> Option<(Arc<ParquetMetaData>, ParquetSchemaMap)> {
        self.loaded.read().clone()
    }

    async fn get_or_load_with_scheduler(
        &self,
        scheduler: &Arc<IoScheduler>,
    ) -> VortexResult<(Arc<ParquetMetaData>, ParquetSchemaMap)> {
        if let Some(existing) = self.loaded.read().clone() {
            return Ok(existing);
        }
        let file_len = scheduler
            .registration(self.object_id)
            .and_then(|s| s.len)
            .unwrap_or(0);
        let scope = scheduler.scope();
        let mut io_sess = scheduler.session(&scope);
        let mut io_cx = IoCx::new(scheduler, &mut io_sess, Some(&scope));
        let loader = ParquetMetadataLoader::new(self.object_id, file_len);
        let meta = loader.load_footer(&mut io_cx).await?;
        let schema_map =
            ParquetSchemaMap::try_new(&meta, ArrowReaderOptions::new(), &self.session)?;
        let mut guard = self.loaded.write();
        let entry = guard.get_or_insert_with(|| (meta, schema_map));
        Ok(entry.clone())
    }

    async fn get_or_load_sbbf(
        &self,
        metadata: &ParquetMetaData,
        rg_idx: usize,
        leaf_idx: usize,
        scheduler: &Arc<IoScheduler>,
    ) -> VortexResult<Option<Arc<Sbbf>>> {
        let key = (rg_idx, leaf_idx);
        if let Some(cached) = self.sbbf_cache.read().get(&key).cloned() {
            return Ok(cached);
        }
        let col_meta = metadata
            .row_groups()
            .get(rg_idx)
            .and_then(|rg| rg.columns().get(leaf_idx))
            .ok_or_else(|| vortex_err!("column chunk ({rg_idx}, {leaf_idx}) out of bounds"))?;
        let Some(offset_i64) = col_meta.bloom_filter_offset() else {
            self.sbbf_cache.write().insert(key, None);
            return Ok(None);
        };
        let offset = u64::try_from(offset_i64)
            .map_err(|_| vortex_err!("negative bloom_filter_offset"))?;
        let scope = scheduler.scope();
        let mut io_sess = scheduler.session(&scope);
        let sbbf = if let Some(len_i32) = col_meta.bloom_filter_length() {
            let len = u64::try_from(len_i32)
                .map_err(|_| vortex_err!("negative bloom_filter_length"))?;
            let bufs = ParquetRangeSlicer::fetch_ranges(
                self.object_id,
                &[offset..offset.saturating_add(len)],
                Priority::Demand,
                scheduler,
                &mut io_sess,
                Some(&scope),
            )
            .await?;
            let Some(buf) = bufs.first() else {
                self.sbbf_cache.write().insert(key, None);
                return Ok(None);
            };
            Arc::new(Sbbf::from_bytes(buf.as_ref()).map_err(|e| vortex_err!("{e}"))?)
        } else {
            const HEADER_ESTIMATE: u64 = 20;
            let header_bufs = ParquetRangeSlicer::fetch_ranges(
                self.object_id,
                &[offset..offset.saturating_add(HEADER_ESTIMATE)],
                Priority::Demand,
                scheduler,
                &mut io_sess,
                Some(&scope),
            )
            .await?;
            let Some(header_buf) = header_bufs.first() else {
                self.sbbf_cache.write().insert(key, None);
                return Ok(None);
            };
            let Some((header_len, num_bytes)) =
                scandal_parquet::bloom::parse_bloom_header_bounds(header_buf.as_ref())
            else {
                self.sbbf_cache.write().insert(key, None);
                return Ok(None);
            };
            let total_len = header_len.saturating_add(num_bytes);
            if total_len <= header_buf.len() as u64 {
                let slice = &header_buf.as_ref()[..usize::try_from(total_len).unwrap_or(0)];
                Arc::new(Sbbf::from_bytes(slice).map_err(|e| vortex_err!("{e}"))?)
            } else {
                let bitset_start = offset.saturating_add(header_len);
                let bitset_end = bitset_start.saturating_add(num_bytes);
                let bitset_bufs = ParquetRangeSlicer::fetch_ranges(
                    self.object_id,
                    &[bitset_start..bitset_end],
                    Priority::Demand,
                    scheduler,
                    &mut io_sess,
                    Some(&scope),
                )
                .await?;
                let Some(bitset_buf) = bitset_bufs.first() else {
                    self.sbbf_cache.write().insert(key, None);
                    return Ok(None);
                };
                let mut combined =
                    Vec::with_capacity(usize::try_from(total_len).unwrap_or(bitset_buf.len()));
                combined.extend_from_slice(
                    &header_buf.as_ref()[..usize::try_from(header_len).unwrap_or(0)],
                );
                combined.extend_from_slice(bitset_buf.as_ref());
                Arc::new(Sbbf::from_bytes(&combined).map_err(|e| vortex_err!("{e}"))?)
            }
        };
        let mut guard = self.sbbf_cache.write();
        let entry = guard.entry(key).or_insert_with(|| Some(Arc::clone(&sbbf)));
        Ok(entry.clone())
    }
}

pub(crate) fn wrap_parquet_plan_with_sbbf_index(
    plan: Arc<Plan>,
    object_id: ObjectId,
    cached_item: Option<&CachedFileMetadata>,
    attachment: &Arc<RuntimeBloomAttachment>,
) -> Arc<Plan> {
    let plan_total_rows = plan.row_count();
    // Guard against misaligned RowGroup indices when static pruning dropped leading RowGroups
    // before wrapping (same invariant as `wrap_vortex_plan_with_bloom_index`).
    if let Some(CachedFileMetadata::Parquet { metadata, .. }) = cached_item {
        let file_total_rows: u64 = (0..metadata.num_row_groups())
            .map(|rg| u64::try_from(metadata.row_group(rg).num_rows()).unwrap_or(0))
            .sum();
        if plan_total_rows != file_total_rows {
            return plan;
        }
    }
    let meta_cache = Arc::new(LazyParquetMetaCache::from_cached(
        object_id,
        crate::provider::default_scandal_session(),
        cached_item,
    ));
    let mut base_row = 0_u64;
    wrap_parquet_node(
        plan,
        &meta_cache,
        &attachment.counters,
        plan_total_rows,
        &mut base_row,
    )
}

fn wrap_parquet_node(
    plan: Arc<Plan>,
    meta_cache: &Arc<LazyParquetMetaCache>,
    counters: &Arc<AtomicBloomCounters>,
    plan_total_rows: u64,
    base_row: &mut u64,
) -> Arc<Plan> {
    match plan.as_ref() {
        Plan::Concat {
            row_count,
            dtype,
            children,
        } => {
            let mut wrapped = Vec::with_capacity(children.len());
            for child in children {
                wrapped.push(wrap_parquet_node(
                    Arc::clone(child),
                    meta_cache,
                    counters,
                    plan_total_rows,
                    base_row,
                ));
            }
            Arc::new(Plan::Concat {
                row_count: *row_count,
                dtype: dtype.clone(),
                children: wrapped,
            })
        }
        Plan::Deleted { data, deletes } => {
            let mut sub_base = *base_row;
            let wrapped_data = wrap_parquet_node(
                Arc::clone(data),
                meta_cache,
                counters,
                plan_total_rows,
                &mut sub_base,
            );
            *base_row = sub_base;
            Arc::new(Plan::Deleted {
                data: wrapped_data,
                deletes: Arc::clone(deletes),
            })
        }
        Plan::Indexed { data, evidence } => {
            let win_rows = data.row_count();
            let file_row_start = *base_row;
            *base_row = base_row.saturating_add(win_rows);
            Arc::new(Plan::Indexed {
                data: Arc::clone(data),
                evidence: Arc::new(ParquetSbbfEvidenceSource {
                    inner: Arc::clone(evidence),
                    meta_cache: Arc::clone(meta_cache),
                    file_row_start,
                    win_rows,
                    plan_total_rows,
                    counters: Arc::clone(counters),
                }),
            })
        }
        _ => {
            *base_row = base_row.saturating_add(plan.row_count());
            plan
        }
    }
}

#[derive(Debug)]
struct ParquetSbbfEvidenceSource {
    inner: Arc<dyn EvidenceSource>,
    meta_cache: Arc<LazyParquetMetaCache>,
    file_row_start: u64,
    win_rows: u64,
    plan_total_rows: u64,
    counters: Arc<AtomicBloomCounters>,
}

impl ParquetSbbfEvidenceSource {
    fn resolve_row_group_idx(&self, metadata: &ParquetMetaData) -> Option<usize> {
        let file_total_rows: u64 = (0..metadata.num_row_groups())
            .map(|rg| u64::try_from(metadata.row_group(rg).num_rows()).unwrap_or(0))
            .sum();
        if self.plan_total_rows != file_total_rows {
            return None;
        }
        let mut cursor = 0_u64;
        for rg_idx in 0..metadata.num_row_groups() {
            let rg_rows = u64::try_from(metadata.row_group(rg_idx).num_rows()).unwrap_or(0);
            let rg_end = cursor.saturating_add(rg_rows);
            if self.file_row_start >= cursor && self.file_row_start < rg_end {
                return Some(rg_idx);
            }
            cursor = rg_end;
        }
        (metadata.num_row_groups() == 1).then_some(0)
    }
}

impl EvidenceSource for ParquetSbbfEvidenceSource {
    fn zone_bounds(&self) -> ZoneBounds {
        self.inner.zone_bounds()
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        self.inner.bind_zone_stat(input, agg, stat_dtype, io)
    }

    fn try_cached_proof(&self, proof: &BoundExpression, bounds: &ZoneBounds) -> Option<Mask> {
        self.inner.try_cached_proof(proof, bounds)
    }

    fn eval_proof_cached<'a>(
        &'a self,
        proof: &'a BoundExpression,
        bounds: &'a ZoneBounds,
        io: &'a mut IoCx<'_>,
        ctx: &'a mut vortex_array::ExecutionCtx,
    ) -> Option<BoxFuture<'a, VortexResult<Option<Mask>>>> {
        self.inner.eval_proof_cached(proof, bounds, io, ctx)
    }

    fn eval_aggregate(
        &self,
        req: &AggRequest,
        live_zones: &ZoneMask,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        self.inner.eval_aggregate(req, live_zones, io)
    }

    fn zone_stat_cost(&self) -> EvidenceCost {
        self.inner.zone_stat_cost()
    }

    fn index_cost(&self, predicate: &BoundExpression) -> Option<EvidenceCost> {
        let mut clauses = Vec::new();
        extract_eq_clauses(predicate, &mut clauses);
        if clauses.is_empty() {
            return None;
        }
        if let Some((meta, schema_map)) = self.meta_cache.get_sync() {
            let rg_idx = self.resolve_row_group_idx(&meta)?;
            let mut total_bytes = 0_usize;
            let mut any_bloom = false;
            for clause in &clauses {
                let Some(leaf_r) = schema_map.leaf_range(clause.col) else {
                    continue;
                };
                if leaf_r.len() != 1 {
                    continue;
                }
                if let Some(col_meta) = meta
                    .row_groups()
                    .get(rg_idx)
                    .and_then(|rg| rg.columns().get(leaf_r.start))
                    && col_meta.bloom_filter_offset().is_some()
                {
                    any_bloom = true;
                    let est = col_meta
                        .bloom_filter_length()
                        .and_then(|l| usize::try_from(l).ok())
                        .unwrap_or(2_048);
                    total_bytes = total_bytes.saturating_add(est);
                }
            }
            return any_bloom.then_some(EvidenceCost::IoIndex {
                estimated_bytes: total_bytes,
            });
        }
        // When metadata was opened lazily without `CachedFileMetadata`, advertise a conservative
        // default SBBF header/bitset footprint (2 KiB) so the two-factor ROI gate still guards tiny leaves.
        Some(EvidenceCost::IoIndex {
            estimated_bytes: 2_048,
        })
    }

    fn eval_index(
        &self,
        conjunct: &BoundExpression,
        _row_range: Range<u64>,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<IndexEvidence>> {
        let mut clauses = Vec::new();
        extract_eq_clauses(conjunct, &mut clauses);
        if clauses.is_empty() || self.win_rows == 0 {
            return Box::pin(async { Ok(IndexEvidence::Unknown) });
        }
        let scheduler = Arc::clone(io.scheduler());
        let meta_cache = Arc::clone(&self.meta_cache);
        let counters = Arc::clone(&self.counters);
        let file_row_start = self.file_row_start;
        let nzones = u64::try_from(self.inner.zone_bounds().len().max(1)).unwrap_or(1);

        Box::pin(async move {
            let (meta, schema_map) = meta_cache.get_or_load_with_scheduler(&scheduler).await?;
            let Some(rg_idx) = ({
                let mut cursor = 0_u64;
                let mut found = None;
                for idx in 0..meta.num_row_groups() {
                    let rg_rows = u64::try_from(meta.row_group(idx).num_rows()).unwrap_or(0);
                    let rg_end = cursor.saturating_add(rg_rows);
                    if file_row_start >= cursor && file_row_start < rg_end {
                        found = Some(idx);
                        break;
                    }
                    cursor = rg_end;
                }
                found.or_else(|| (meta.num_row_groups() == 1).then_some(0))
            }) else {
                return Ok(IndexEvidence::Unknown);
            };

            counters.index_probes.fetch_add(1, Ordering::Relaxed);
            let parquet_schema = meta.file_metadata().schema_descr();
            for clause in &clauses {
                let Some(leaf_r) = schema_map.leaf_range(clause.col) else {
                    continue;
                };
                if leaf_r.len() != 1 {
                    continue;
                }
                let leaf_idx = leaf_r.start;
                let col_descr = parquet_schema.column(leaf_idx);
                if col_descr.max_rep_level() > 0 {
                    continue;
                }
                let Some(sbbf) = meta_cache
                    .get_or_load_sbbf(&meta, rg_idx, leaf_idx, &scheduler)
                    .await?
                else {
                    continue;
                };
                if all_parquet_scalars_absent(
                    &sbbf,
                    col_descr.as_ref(),
                    &clause.literals,
                    clause.float_order,
                ) {
                    counters
                        .zones_pruned_by_index
                        .fetch_add(nzones, Ordering::Relaxed);
                    return Ok(IndexEvidence::Candidates(RowSet::empty()));
                }
            }
            Ok(IndexEvidence::Unknown)
        })
    }
}

// ---------------------------------------------------------------------------
// Vortex Per-Zone Split-Block Bloom Filter Secondary Index (`VortexZoneBloomIndex`)
// ---------------------------------------------------------------------------

/// Per-zone Split-Block Bloom Filter (`Sbbf`) secondary index for Vortex files, enabling
/// [`RuntimeBloomFilterPushdown`] (`EvidenceSource::eval_index` + two-factor I/O ROI gate) to prune
/// dead Vortex zones on non-monotonic equality / `IN`-list / hash-join predicates where min-max
/// zone maps span the entire key domain.
#[derive(Debug)]
pub struct VortexZoneBloomIndex {
    zone_rows: u64,
    files: Vec<VortexFileBloomFilters>,
    simulated_io_cost: bool,
}

#[derive(Debug)]
struct VortexFileBloomFilters {
    total_rows: u64,
    columns: FxHashMap<FieldId, Vec<Option<Arc<Sbbf>>>>,
    bytes_per_zone: FxHashMap<FieldId, u64>,
}

impl VortexZoneBloomIndex {
    /// Builds a [`VortexZoneBloomIndex`] across `file_batches` (one `&[RecordBatch]` slice per file
    /// in table order) for `indexed_cols` at `zone_rows` granularity (`8_192` rows in standard
    /// Vortex `ZonedLayout`) and target false-positive probability `fpp` (e.g. `0.01`).
    pub fn try_from_file_batches(
        schema: &Schema,
        file_batches: &[Vec<RecordBatch>],
        indexed_cols: &[usize],
        zone_rows: u64,
        fpp: f64,
    ) -> DFResult<Self> {
        let z_rows = zone_rows.max(1);
        let z_rows_usize = usize::try_from(z_rows).unwrap_or(8_192);
        let clamped_fpp = fpp.clamp(0.000_1, 0.25);
        let mut files = Vec::with_capacity(file_batches.len());

        for batches in file_batches {
            let total_rows: u64 = batches
                .iter()
                .map(|b| u64::try_from(b.num_rows()).unwrap_or(0))
                .sum();
            let num_zones = usize::try_from(total_rows.div_ceil(z_rows)).unwrap_or(0);
            let mut columns: FxHashMap<FieldId, Vec<Option<Arc<Sbbf>>>> = FxHashMap::default();
            let mut bytes_per_zone: FxHashMap<FieldId, u64> = FxHashMap::default();

            if num_zones > 0 {
                let merged_opt = if batches.len() == 1 {
                    Some(batches[0].clone())
                } else if batches.is_empty() {
                    None
                } else {
                    Some(
                        arrow_select::concat::concat_batches(&Arc::new(schema.clone()), batches)
                            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?,
                    )
                };

                if let Some(full_batch) = merged_opt {
                    for &col_idx in indexed_cols {
                        if col_idx >= full_batch.num_columns() || col_idx >= schema.fields().len() {
                            continue;
                        }
                        let col_arr = full_batch.column(col_idx);
                        let mut zone_filters = Vec::with_capacity(num_zones);
                        let mut max_filter_bytes = 0_u64;
                        for z in 0..num_zones {
                            let start = z.saturating_mul(z_rows_usize);
                            if start >= full_batch.num_rows() {
                                zone_filters.push(None);
                                continue;
                            }
                            let len = z_rows_usize.min(full_batch.num_rows() - start);
                            let slice = col_arr.slice(start, len);
                            let ndv = u64::try_from(len.max(8)).unwrap_or(8);
                            let mut sbbf = Sbbf::new_with_ndv_fpp(ndv, clamped_fpp)
                                .map_err(|e| DataFusionError::External(Box::new(e)))?;
                            if populate_sbbf_from_arrow(slice.as_ref(), &mut sbbf) {
                                let mut serialized = Vec::new();
                                let byte_len = match sbbf.write(&mut serialized) {
                                    Ok(()) => u64::try_from(serialized.len()).unwrap_or(32).max(32),
                                    Err(_) => 256,
                                };
                                max_filter_bytes = max_filter_bytes.max(byte_len);
                                zone_filters.push(Some(Arc::new(sbbf)));
                            } else {
                                zone_filters.push(None);
                            }
                        }
                        if zone_filters.iter().any(Option::is_some) {
                            columns.insert(FieldId(col_idx), zone_filters);
                            bytes_per_zone.insert(FieldId(col_idx), max_filter_bytes);
                        }
                    }
                }
            }

            files.push(VortexFileBloomFilters {
                total_rows,
                columns,
                bytes_per_zone,
            });
        }

        Ok(Self {
            zone_rows: z_rows,
            files,
            simulated_io_cost: true,
        })
    }

    /// Configures whether this index reports [`EvidenceCost::IoIndex`] (`true`, the default, so
    /// ScanDAL's 20% two-factor Bloom I/O ROI gate is enforced identically to on-disk indexes) or
    /// [`EvidenceCost::InMemory`] (`false`).
    #[must_use]
    pub const fn with_io_roi_gate(mut self, enabled: bool) -> Self {
        self.simulated_io_cost = enabled;
        self
    }

    /// Configured zone row length.
    #[must_use]
    pub const fn zone_rows(&self) -> u64 {
        self.zone_rows
    }
}

fn populate_sbbf_from_arrow(arr: &dyn Array, sbbf: &mut Sbbf) -> bool {
    let len = arr.len();
    match arr.data_type() {
        DataType::Boolean => {
            let Some(a) = arr.as_any().downcast_ref::<BooleanArray>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    sbbf.insert(&a.value(i));
                }
            }
            true
        }
        DataType::Int8 => {
            let Some(a) = arr.as_any().downcast_ref::<Int8Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    sbbf.insert(&i32::from(a.value(i)));
                }
            }
            true
        }
        DataType::Int16 => {
            let Some(a) = arr.as_any().downcast_ref::<Int16Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    sbbf.insert(&i32::from(a.value(i)));
                }
            }
            true
        }
        DataType::Int32 => {
            let Some(a) = arr.as_any().downcast_ref::<Int32Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    sbbf.insert(&a.value(i));
                }
            }
            true
        }
        DataType::Int64 => {
            let Some(a) = arr.as_any().downcast_ref::<Int64Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    sbbf.insert(&a.value(i));
                }
            }
            true
        }
        DataType::UInt8 => {
            let Some(a) = arr.as_any().downcast_ref::<UInt8Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    let u = u32::from(a.value(i));
                    sbbf.insert(&i32::from_ne_bytes(u.to_ne_bytes()));
                }
            }
            true
        }
        DataType::UInt16 => {
            let Some(a) = arr.as_any().downcast_ref::<UInt16Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    let u = u32::from(a.value(i));
                    sbbf.insert(&i32::from_ne_bytes(u.to_ne_bytes()));
                }
            }
            true
        }
        DataType::UInt32 => {
            let Some(a) = arr.as_any().downcast_ref::<UInt32Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    let u = a.value(i);
                    sbbf.insert(&i32::from_ne_bytes(u.to_ne_bytes()));
                }
            }
            true
        }
        DataType::UInt64 => {
            let Some(a) = arr.as_any().downcast_ref::<UInt64Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    let u = a.value(i);
                    sbbf.insert(&i64::from_ne_bytes(u.to_ne_bytes()));
                }
            }
            true
        }
        DataType::Float32 => {
            let Some(a) = arr.as_any().downcast_ref::<Float32Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    let v = a.value(i);
                    if !v.is_nan() {
                        sbbf.insert(&v);
                    }
                }
            }
            true
        }
        DataType::Float64 => {
            let Some(a) = arr.as_any().downcast_ref::<Float64Array>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    let v = a.value(i);
                    if !v.is_nan() {
                        sbbf.insert(&v);
                    }
                }
            }
            true
        }
        DataType::Utf8 => {
            let Some(a) = arr.as_any().downcast_ref::<StringArray>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    sbbf.insert(a.value(i).as_bytes());
                }
            }
            true
        }
        DataType::LargeUtf8 => {
            let Some(a) = arr.as_any().downcast_ref::<LargeStringArray>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    sbbf.insert(a.value(i).as_bytes());
                }
            }
            true
        }
        DataType::Utf8View => {
            let Some(a) = arr.as_any().downcast_ref::<StringViewArray>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    sbbf.insert(a.value(i).as_bytes());
                }
            }
            true
        }
        DataType::Binary => {
            let Some(a) = arr.as_any().downcast_ref::<BinaryArray>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    sbbf.insert(a.value(i));
                }
            }
            true
        }
        DataType::LargeBinary => {
            let Some(a) = arr.as_any().downcast_ref::<LargeBinaryArray>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    sbbf.insert(a.value(i));
                }
            }
            true
        }
        DataType::BinaryView => {
            let Some(a) = arr.as_any().downcast_ref::<BinaryViewArray>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    sbbf.insert(a.value(i));
                }
            }
            true
        }
        DataType::FixedSizeBinary(_) => {
            let Some(a) = arr.as_any().downcast_ref::<FixedSizeBinaryArray>() else {
                return false;
            };
            for i in 0..len {
                if !a.is_null(i) {
                    sbbf.insert(a.value(i));
                }
            }
            true
        }
        _ => false,
    }
}

pub(crate) fn wrap_vortex_plan_with_bloom_index(
    plan: Arc<Plan>,
    file_idx: usize,
    index: Option<&Arc<VortexZoneBloomIndex>>,
    attachment: Option<&RuntimeBloomAttachment>,
) -> Arc<Plan> {
    let Some(idx) = index else {
        return plan;
    };
    if file_idx >= idx.files.len() {
        return plan;
    }
    if idx.files[file_idx].columns.is_empty() {
        return plan;
    }
    // Only wrap uncompressed full-file or unfiltered zone windows whose cumulative row offsets
    // align directly with `0..total_rows`.
    if plan.row_count() != idx.files[file_idx].total_rows {
        return plan;
    }
    let counters = attachment.map_or_else(
        || Arc::new(AtomicBloomCounters::default()),
        |att| Arc::clone(&att.counters),
    );
    let mut base_row = 0_u64;
    wrap_vortex_node(plan, file_idx, idx, &counters, &mut base_row)
}

fn wrap_vortex_node(
    plan: Arc<Plan>,
    file_idx: usize,
    index: &Arc<VortexZoneBloomIndex>,
    counters: &Arc<AtomicBloomCounters>,
    base_row: &mut u64,
) -> Arc<Plan> {
    match plan.as_ref() {
        Plan::Concat {
            row_count,
            dtype,
            children,
        } => {
            let mut wrapped = Vec::with_capacity(children.len());
            for child in children {
                wrapped.push(wrap_vortex_node(
                    Arc::clone(child),
                    file_idx,
                    index,
                    counters,
                    base_row,
                ));
            }
            Arc::new(Plan::Concat {
                row_count: *row_count,
                dtype: dtype.clone(),
                children: wrapped,
            })
        }
        Plan::Sequence(seq) => {
            let seq_base = *base_row;
            *base_row = base_row.saturating_add(seq.row_count());
            Arc::new(Plan::Sequence(Arc::new(VortexBloomSequence {
                inner: Arc::clone(seq),
                file_idx,
                base_row: seq_base,
                index: Arc::clone(index),
                counters: Arc::clone(counters),
            })))
        }
        Plan::Deleted { data, deletes } => {
            let mut sub_base = *base_row;
            let wrapped =
                wrap_vortex_node(Arc::clone(data), file_idx, index, counters, &mut sub_base);
            *base_row = sub_base;
            Arc::new(Plan::Deleted {
                data: wrapped,
                deletes: Arc::clone(deletes),
            })
        }
        Plan::Indexed { data, evidence } => {
            let win_rows = data.row_count();
            let start = *base_row;
            *base_row = base_row.saturating_add(win_rows);
            Arc::new(Plan::Indexed {
                data: Arc::clone(data),
                evidence: Arc::new(VortexBloomEvidenceSource {
                    inner: Some(Arc::clone(evidence)),
                    fallback_bounds: evidence.zone_bounds(),
                    index: Arc::clone(index),
                    file_idx,
                    file_row_start: start,
                    win_rows,
                    counters: Arc::clone(counters),
                }),
            })
        }
        Plan::Struct { row_count, .. } => {
            let win_rows = *row_count;
            let start = *base_row;
            *base_row = base_row.saturating_add(win_rows);
            let bounds = ZoneBounds::Fixed {
                zone_len: index.zone_rows,
                row_count: win_rows,
            };
            Arc::new(Plan::Indexed {
                data: Arc::clone(&plan),
                evidence: Arc::new(VortexBloomEvidenceSource {
                    inner: None,
                    fallback_bounds: bounds,
                    index: Arc::clone(index),
                    file_idx,
                    file_row_start: start,
                    win_rows,
                    counters: Arc::clone(counters),
                }),
            })
        }
        _ => {
            *base_row = base_row.saturating_add(plan.row_count());
            plan
        }
    }
}

#[derive(Debug)]
struct VortexBloomSequence {
    inner: Arc<dyn PlanSequence>,
    file_idx: usize,
    base_row: u64,
    index: Arc<VortexZoneBloomIndex>,
    counters: Arc<AtomicBloomCounters>,
}

impl PlanSequence for VortexBloomSequence {
    fn len(&self) -> usize {
        self.inner.len()
    }

    fn row_count(&self) -> u64 {
        self.inner.row_count()
    }

    fn dtype(&self) -> &DType {
        self.inner.dtype()
    }

    fn child_row_range(&self, idx: usize) -> Range<u64> {
        self.inner.child_row_range(idx)
    }

    fn materialize(&self, idx: usize, query: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        let r = self.inner.child_row_range(idx);
        let child = self.inner.materialize(idx, query)?;
        let mut child_base = self.base_row.saturating_add(r.start);
        Ok(wrap_vortex_node(
            child,
            self.file_idx,
            &self.index,
            &self.counters,
            &mut child_base,
        ))
    }
}

#[derive(Debug)]
struct VortexBloomEvidenceSource {
    inner: Option<Arc<dyn EvidenceSource>>,
    fallback_bounds: ZoneBounds,
    index: Arc<VortexZoneBloomIndex>,
    file_idx: usize,
    file_row_start: u64,
    win_rows: u64,
    counters: Arc<AtomicBloomCounters>,
}

impl EvidenceSource for VortexBloomEvidenceSource {
    fn zone_bounds(&self) -> ZoneBounds {
        match &self.inner {
            Some(src) => src.zone_bounds(),
            None => self.fallback_bounds.clone(),
        }
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        match &self.inner {
            Some(src) => src.bind_zone_stat(input, agg, stat_dtype, io),
            None => Box::pin(async { Ok(None) }),
        }
    }

    fn try_cached_proof(&self, proof: &BoundExpression, bounds: &ZoneBounds) -> Option<Mask> {
        self.inner
            .as_ref()
            .and_then(|src| src.try_cached_proof(proof, bounds))
    }

    fn eval_proof_cached<'a>(
        &'a self,
        proof: &'a BoundExpression,
        bounds: &'a ZoneBounds,
        io: &'a mut IoCx<'_>,
        ctx: &'a mut vortex_array::ExecutionCtx,
    ) -> Option<BoxFuture<'a, VortexResult<Option<Mask>>>> {
        self.inner
            .as_ref()
            .and_then(|src| src.eval_proof_cached(proof, bounds, io, ctx))
    }

    fn eval_aggregate(
        &self,
        req: &AggRequest,
        live_zones: &ZoneMask,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        match &self.inner {
            Some(src) => src.eval_aggregate(req, live_zones, io),
            None => {
                let n = live_zones.live.len();
                Box::pin(async move { Ok(vec![None; n]) })
            }
        }
    }

    fn zone_stat_cost(&self) -> EvidenceCost {
        self.inner
            .as_ref()
            .map_or(EvidenceCost::InMemory, |s| s.zone_stat_cost())
    }

    fn index_cost(&self, predicate: &BoundExpression) -> Option<EvidenceCost> {
        let file_bloom = self.index.files.get(self.file_idx)?;
        let mut clauses = Vec::new();
        extract_eq_clauses(predicate, &mut clauses);
        if clauses.is_empty() {
            return None;
        }
        let z_rows = self.index.zone_rows;
        let first_z = self.file_row_start / z_rows;
        let last_z = self
            .file_row_start
            .saturating_add(self.win_rows.saturating_sub(1))
            / z_rows;
        let touched_zones = last_z.saturating_sub(first_z).saturating_add(1).max(1);

        let mut total_bytes = 0_u64;
        let mut any_col = false;
        for clause in &clauses {
            if let Some(&per_z) = file_bloom.bytes_per_zone.get(&clause.col) {
                any_col = true;
                total_bytes = total_bytes.saturating_add(per_z.saturating_mul(touched_zones));
            }
        }
        if !any_col {
            return None;
        }
        if self.index.simulated_io_cost {
            Some(EvidenceCost::IoIndex {
                estimated_bytes: usize::try_from(total_bytes).unwrap_or(usize::MAX),
            })
        } else {
            Some(EvidenceCost::InMemory)
        }
    }

    fn eval_index(
        &self,
        conjunct: &BoundExpression,
        _row_range: Range<u64>,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<IndexEvidence>> {
        let Some(file_bloom) = self.index.files.get(self.file_idx) else {
            return Box::pin(async { Ok(IndexEvidence::Unknown) });
        };
        let mut clauses = Vec::new();
        extract_eq_clauses(conjunct, &mut clauses);
        if clauses.is_empty() || self.win_rows == 0 {
            return Box::pin(async { Ok(IndexEvidence::Unknown) });
        }

        self.counters.index_probes.fetch_add(1, Ordering::Relaxed);
        let z_rows = self.index.zone_rows;
        let win_start = self.file_row_start;
        let win_end = win_start.saturating_add(self.win_rows);
        let first_z = usize::try_from(win_start / z_rows).unwrap_or(0);
        let last_z = usize::try_from(win_end.saturating_sub(1) / z_rows).unwrap_or(0);

        let mut surviving_local_ranges: Vec<Range<u64>> = Vec::new();
        let mut pruned_zones = 0_u64;
        let mut any_pruned = false;

        for z_idx in first_z..=last_z {
            let z_file_start = u64::try_from(z_idx).unwrap_or(0).saturating_mul(z_rows);
            let z_file_end = z_file_start.saturating_add(z_rows).min(win_end);
            let local_start = z_file_start.max(win_start).saturating_sub(win_start);
            let local_end = z_file_end.min(win_end).saturating_sub(win_start);
            if local_start >= local_end {
                continue;
            }

            let mut zone_falsified = false;
            for clause in &clauses {
                let Some(col_filters) = file_bloom.columns.get(&clause.col) else {
                    continue;
                };
                let Some(Some(sbbf)) = col_filters.get(z_idx) else {
                    continue;
                };
                if all_vortex_scalars_absent(sbbf, &clause.literals, clause.float_order) {
                    zone_falsified = true;
                    break;
                }
            }

            if zone_falsified {
                any_pruned = true;
                pruned_zones += 1;
            } else {
                surviving_local_ranges.push(local_start..local_end);
            }
        }

        if pruned_zones > 0 {
            self.counters
                .zones_pruned_by_index
                .fetch_add(pruned_zones, Ordering::Relaxed);
        }

        let evidence = if any_pruned {
            IndexEvidence::Candidates(RowSet::from_ranges(surviving_local_ranges))
        } else {
            IndexEvidence::Unknown
        };
        Box::pin(async move { Ok(evidence) })
    }
}

// ---------------------------------------------------------------------------
// Equality / InList / ListContains / Or-of-Eq clause extraction & SBBF probing
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct BloomEqClause {
    col: FieldId,
    float_order: FloatOrder,
    literals: Vec<Scalar>,
}

fn extract_eq_clauses(pred: &BoundExpression, out: &mut Vec<BloomEqClause>) {
    if let Some(clause) = extract_single_eq_clause(pred) {
        out.push(clause);
        return;
    }
    match pred.as_opt::<Boolean>() {
        Some(BooleanOperator::And) if pred.children().len() == 2 => {
            extract_eq_clauses(pred.child(0), out);
            extract_eq_clauses(pred.child(1), out);
        }
        Some(BooleanOperator::Or) if pred.children().len() == 2 => {
            if let Some(clause) = extract_same_col_or_clause(pred.child(0), pred.child(1)) {
                out.push(clause);
            }
        }
        _ => {}
    }
}

fn extract_single_eq_clause(expr: &BoundExpression) -> Option<BloomEqClause> {
    if let Some(cmp) = expr.as_opt::<Compare>()
        && cmp.operator() == CompareOperator::Eq
        && expr.children().len() == 2
    {
        let float_order = cmp.compare_mode().float_order();
        for (col_side, lit_side) in [
            (expr.child(0), expr.child(1)),
            (expr.child(1), expr.child(0)),
        ] {
            if FieldMaskOps::pure_field_path(col_side).is_some_and(|fp| fp.parts().len() <= 1)
                && let Some(col) = FieldMaskOps::top_field_id(col_side)
                && let Some(lit_val) = lit_side.as_opt::<Literal>()
                && !lit_val.is_null()
            {
                return Some(BloomEqClause {
                    col,
                    float_order,
                    literals: vec![lit_val.clone()],
                });
            }
        }
    }
    let membership = expr
        .as_opt::<ListContains>()
        .filter(|_| expr.children().len() == 2)
        .map(|mode| (*mode, expr.child(0), expr.child(1)))
        .or_else(|| {
            expr.as_opt::<InList>()
                .filter(|_| expr.children().len() == 2)
                .map(|mode| (*mode, expr.child(1), expr.child(0)))
        });
    if let Some((compare_mode, list_child, needle_child)) = membership
        && let Some(list_lit) = list_child
            .as_opt::<Literal>()
            .or_else(|| list_child.as_opt::<PreparedSet>().map(|set| set.list()))
        && let Some(list_sc) = list_lit.as_list_opt()
        && let Some(elems) = list_sc.elements()
        && !elems.is_empty()
        && elems.iter().all(|s| !s.is_null())
        && FieldMaskOps::pure_field_path(needle_child).is_some_and(|fp| fp.parts().len() <= 1)
        && let Some(col) = FieldMaskOps::top_field_id(needle_child)
    {
        return Some(BloomEqClause {
            col,
            float_order: compare_mode.float_order(),
            literals: elems,
        });
    }
    None
}

fn extract_same_col_or_clause(
    lhs: &BoundExpression,
    rhs: &BoundExpression,
) -> Option<BloomEqClause> {
    let mut lits = Vec::new();
    let mut target: Option<(FieldId, FloatOrder)> = None;
    collect_or_eq_leaves(lhs, &mut target, &mut lits)?;
    collect_or_eq_leaves(rhs, &mut target, &mut lits)?;
    let (col, float_order) = target?;
    Some(BloomEqClause {
        col,
        float_order,
        literals: lits,
    })
}

fn collect_or_eq_leaves(
    expr: &BoundExpression,
    target: &mut Option<(FieldId, FloatOrder)>,
    lits: &mut Vec<Scalar>,
) -> Option<()> {
    if let Some(clause) = extract_single_eq_clause(expr) {
        match *target {
            None => *target = Some((clause.col, clause.float_order)),
            Some((c, fo)) if c == clause.col && fo == clause.float_order => {}
            Some(_) => return None,
        }
        lits.extend(clause.literals);
        return Some(());
    }
    if expr.as_opt::<Boolean>() == Some(&BooleanOperator::Or) && expr.children().len() == 2 {
        collect_or_eq_leaves(expr.child(0), target, lits)?;
        return collect_or_eq_leaves(expr.child(1), target, lits);
    }
    None
}

fn all_parquet_scalars_absent(
    sbbf: &Sbbf,
    col_descr: &ColumnDescriptor,
    literals: &[Scalar],
    float_order: FloatOrder,
) -> bool {
    if literals.is_empty() {
        return false;
    }
    for lit_sc in literals {
        if lit_sc.is_null() {
            return false;
        }
        let Some(might_contain) = probe_parquet_scalar(sbbf, col_descr, lit_sc, float_order) else {
            return false;
        };
        if might_contain {
            return false;
        }
    }
    true
}

fn probe_parquet_scalar(
    sbbf: &Sbbf,
    col_descr: &ColumnDescriptor,
    scalar: &Scalar,
    float_order: FloatOrder,
) -> Option<bool> {
    let storage = match scalar.as_extension_opt() {
        Some(ext) => ext.to_storage_scalar(),
        None => scalar.clone(),
    };
    let is_unsigned = matches!(
        col_descr.logical_type_ref(),
        Some(LogicalType::Integer(int_ty)) if !int_ty.is_signed
    );
    match col_descr.physical_type() {
        PhysicalType::BOOLEAN => Some(sbbf.check(&storage.as_bool_opt()?.value()?)),
        PhysicalType::INT32 => {
            let pval = storage.as_primitive_opt()?.pvalue()?;
            let phys = if is_unsigned {
                let u: u32 = match pval {
                    PValue::U8(v) => u32::from(v),
                    PValue::U16(v) => u32::from(v),
                    PValue::U32(v) => v,
                    PValue::U64(v) => u32::try_from(v).ok()?,
                    PValue::I8(v) => u32::try_from(v).ok()?,
                    PValue::I16(v) => u32::try_from(v).ok()?,
                    PValue::I32(v) => u32::try_from(v).ok()?,
                    PValue::I64(v) => u32::try_from(v).ok()?,
                    _ => return None,
                };
                i32::from_ne_bytes(u.to_ne_bytes())
            } else {
                match pval {
                    PValue::I8(v) => i32::from(v),
                    PValue::I16(v) => i32::from(v),
                    PValue::I32(v) => v,
                    PValue::I64(v) => i32::try_from(v).ok()?,
                    PValue::U8(v) => i32::from(v),
                    PValue::U16(v) => i32::from(v),
                    PValue::U32(v) => i32::try_from(v).ok()?,
                    PValue::U64(v) => i32::try_from(v).ok()?,
                    _ => return None,
                }
            };
            Some(sbbf.check(&phys))
        }
        PhysicalType::INT64 => {
            let pval = storage.as_primitive_opt()?.pvalue()?;
            let phys = if is_unsigned {
                let u: u64 = match pval {
                    PValue::U8(v) => u64::from(v),
                    PValue::U16(v) => u64::from(v),
                    PValue::U32(v) => u64::from(v),
                    PValue::U64(v) => v,
                    PValue::I8(v) => u64::try_from(v).ok()?,
                    PValue::I16(v) => u64::try_from(v).ok()?,
                    PValue::I32(v) => u64::try_from(v).ok()?,
                    PValue::I64(v) => u64::try_from(v).ok()?,
                    _ => return None,
                };
                i64::from_ne_bytes(u.to_ne_bytes())
            } else {
                match pval {
                    PValue::I8(v) => i64::from(v),
                    PValue::I16(v) => i64::from(v),
                    PValue::I32(v) => i64::from(v),
                    PValue::I64(v) => v,
                    PValue::U8(v) => i64::from(v),
                    PValue::U16(v) => i64::from(v),
                    PValue::U32(v) => i64::from(v),
                    PValue::U64(v) => i64::try_from(v).ok()?,
                    _ => return None,
                }
            };
            Some(sbbf.check(&phys))
        }
        PhysicalType::FLOAT => probe_vortex_scalar(sbbf, &storage, float_order),
        PhysicalType::DOUBLE => probe_vortex_scalar(sbbf, &storage, float_order),
        PhysicalType::BYTE_ARRAY => probe_vortex_scalar(sbbf, &storage, float_order),
        PhysicalType::FIXED_LEN_BYTE_ARRAY => {
            let type_len = usize::try_from(col_descr.type_length()).ok()?;
            if let Some(b) = storage.as_binary_opt() {
                let val = b.value()?;
                if val.len() != type_len {
                    return None;
                }
                return Some(sbbf.check(val.as_slice()));
            }
            if let Some(bytes) = extract_fixed_u8_list_bytes(&storage) {
                if bytes.len() != type_len {
                    return None;
                }
                return Some(sbbf.check(bytes.as_slice()));
            }
            None
        }
        PhysicalType::INT96 => None,
    }
}

fn all_vortex_scalars_absent(sbbf: &Sbbf, literals: &[Scalar], float_order: FloatOrder) -> bool {
    if literals.is_empty() {
        return false;
    }
    for lit_sc in literals {
        if lit_sc.is_null() {
            return false;
        }
        let Some(might_contain) = probe_vortex_scalar(sbbf, lit_sc, float_order) else {
            return false;
        };
        if might_contain {
            return false;
        }
    }
    true
}

fn probe_vortex_scalar(sbbf: &Sbbf, scalar: &Scalar, float_order: FloatOrder) -> Option<bool> {
    let storage = match scalar.as_extension_opt() {
        Some(ext) => ext.to_storage_scalar(),
        None => scalar.clone(),
    };
    if let Some(b) = storage.as_bool_opt() {
        let v = b.value()?;
        return Some(sbbf.check(&v));
    }
    if let Some(p) = storage.as_primitive_opt() {
        return match p.pvalue()? {
            PValue::I8(v) => Some(sbbf.check(&i32::from(v))),
            PValue::I16(v) => Some(sbbf.check(&i32::from(v))),
            PValue::I32(v) => Some(sbbf.check(&v)),
            PValue::I64(v) => Some(sbbf.check(&v)),
            PValue::U8(v) => {
                let u = u32::from(v);
                Some(sbbf.check(&i32::from_ne_bytes(u.to_ne_bytes())))
            }
            PValue::U16(v) => {
                let u = u32::from(v);
                Some(sbbf.check(&i32::from_ne_bytes(u.to_ne_bytes())))
            }
            PValue::U32(v) => Some(sbbf.check(&i32::from_ne_bytes(v.to_ne_bytes()))),
            PValue::U64(v) => Some(sbbf.check(&i64::from_ne_bytes(v.to_ne_bytes()))),
            PValue::F16(_) => None,
            PValue::F32(v) => {
                if v.is_nan() {
                    return None;
                }
                if float_order != FloatOrder::TotalOrder && v == 0.0 {
                    Some(sbbf.check(&0.0_f32) || sbbf.check(&(-0.0_f32)))
                } else {
                    Some(sbbf.check(&v))
                }
            }
            PValue::F64(v) => {
                if v.is_nan() {
                    return None;
                }
                if float_order != FloatOrder::TotalOrder && v == 0.0 {
                    Some(sbbf.check(&0.0_f64) || sbbf.check(&(-0.0_f64)))
                } else {
                    Some(sbbf.check(&v))
                }
            }
        };
    }
    if let Some(u) = storage.as_utf8_opt() {
        let val = u.value()?;
        return Some(sbbf.check(val.as_bytes()));
    }
    if let Some(b) = storage.as_binary_opt() {
        let val = b.value()?;
        return Some(sbbf.check(val.as_slice()));
    }
    if let Some(bytes) = extract_fixed_u8_list_bytes(&storage) {
        return Some(sbbf.check(bytes.as_slice()));
    }
    if let Some(dec) = storage.as_decimal_opt() {
        let v = match dec.decimal_value()? {
            DecimalValue::I8(x) => i128::from(x),
            DecimalValue::I16(x) => i128::from(x),
            DecimalValue::I32(x) => i128::from(x),
            DecimalValue::I64(x) => i128::from(x),
            DecimalValue::I128(x) => x,
            DecimalValue::I256(_) => return None,
        };
        return Some(sbbf.check(v.to_be_bytes().as_slice()));
    }
    None
}

fn extract_fixed_u8_list_bytes(storage: &Scalar) -> Option<Vec<u8>> {
    if !storage.dtype().is_fixed_size_list() {
        return None;
    }
    let elems = storage.as_list_opt()?.elements()?;
    let mut bytes = Vec::with_capacity(elems.len());
    for elem in elems {
        let PValue::U8(b) = elem.as_primitive_opt()?.pvalue()? else {
            return None;
        };
        bytes.push(b);
    }
    Some(bytes)
}
