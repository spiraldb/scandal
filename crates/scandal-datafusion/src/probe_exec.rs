//! DataFusion 56 [`ExecutionPlan`] (`ScandalSortedProbeExec`, `#[cfg(feature = "probe")]`)
//! executing `LeftSemi` / `RightSemi` (`MatchMode::Include`) and `LeftAnti` / `RightAnti`
//! (`MatchMode::Exclude`) joins against a sorted [`ScandalExec`] via [`SortedProbe`].

use std::collections::VecDeque;
use std::fmt;
use std::future::poll_fn;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Float64Type, Int32Type, Int64Type, UInt64Type};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result as DFResult, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{
    Boundedness, ChildrenPropertiesMode, EmissionType, ReplaceChildrenOptions,
};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, execute_input_stream,
};
use futures::TryStreamExt;
use futures::future::try_join_all;
use parking_lot::Mutex;
use scandal::host::SharedIoPump;
use scandal::io::{IoLimits, IoScheduler, Priority, ReadBatchBuilder, ReadBatchStep};
use scandal::kernel::{ProbeKey, SortDirection, SortOrder, ZoneKeySpan};
use scandal::plan::{ColMask, FieldId, IoCx, Plan};
use scandal::probe::sorted::{
    MatchMode, SortedProbe, SortedProbeOrderMode, SortedProbeProgress, SortedProbeStats,
};
use scandal_parquet::ParquetPlanBuilder;
use scandal_vortex::{VortexPlanBuilder, VortexSemiJoinZones, VortexSortedProbeExt};
use tokio::sync::OnceCell;
use vortex_array::VortexSessionExecute;
use vortex_array::buffer::BufferHandle;
use vortex_arrow::{ArrowExportOptions, ExecuteArrowExt};
use vortex_session::VortexSession;

use crate::exec::{ScandalExec, UnreachableVortexSegSource, reconcile_batch};
use crate::provider::{
    CachedFileMetadata, ScandalFormat, drive_with_pump, register_storage_objects, vortex_to_df_err,
};

/// Telemetry snapshot recorded by [`ScandalSortedProbeExec`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct ScandalSortedProbeTelemetry {
    /// Total zones skipped in 0 leaf I/O by `ZoneGallop`.
    pub zones_skipped: u64,
    /// Total candidate zones probed.
    pub zones_probed: u64,
    /// Total key-column I/O requests issued.
    pub key_io_requests: u64,
    /// Total payload-column I/O requests issued.
    pub payload_io_requests: u64,
    /// Total physical GETs issued by `SharedIoPump`.
    pub physical_gets: u64,
}

#[derive(Debug)]
struct SharedProbeCounters {
    zones_skipped: AtomicU64,
    zones_probed: AtomicU64,
    key_io_requests: AtomicU64,
    payload_io_requests: AtomicU64,
    physical_gets: AtomicU64,
    m_skipped: Count,
    m_probed: Count,
    m_gets: Count,
}

impl SharedProbeCounters {
    fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            zones_skipped: AtomicU64::new(0),
            zones_probed: AtomicU64::new(0),
            key_io_requests: AtomicU64::new(0),
            payload_io_requests: AtomicU64::new(0),
            physical_gets: AtomicU64::new(0),
            m_skipped: MetricBuilder::new(metrics).global_counter("zones_skipped_gallop"),
            m_probed: MetricBuilder::new(metrics).global_counter("zones_probed"),
            m_gets: MetricBuilder::new(metrics).global_counter("io_physical_gets"),
        }
    }

    fn record_partition(&self, stats: SortedProbeStats, total_pump_gets: u64) {
        let skipped = u64::try_from(stats.zones_skipped).unwrap_or(u64::MAX);
        let probed = u64::try_from(stats.zones_probed).unwrap_or(u64::MAX);
        let key_io = u64::try_from(stats.key_io_requests).unwrap_or(u64::MAX);
        let pay_io = u64::try_from(stats.payload_io_requests).unwrap_or(u64::MAX);
        self.zones_skipped.fetch_add(skipped, Ordering::AcqRel);
        self.zones_probed.fetch_add(probed, Ordering::AcqRel);
        self.key_io_requests.fetch_add(key_io, Ordering::AcqRel);
        self.payload_io_requests.fetch_add(pay_io, Ordering::AcqRel);
        self.m_skipped.add(stats.zones_skipped);
        self.m_probed.add(stats.zones_probed);

        let mut prev = self.physical_gets.load(Ordering::Acquire);
        while total_pump_gets > prev {
            match self.physical_gets.compare_exchange_weak(
                prev,
                total_pump_gets,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    let delta = usize::try_from(total_pump_gets - prev).unwrap_or(usize::MAX);
                    self.m_gets.add(delta);
                    break;
                }
                Err(actual) => prev = actual,
            }
        }
    }

    fn snapshot(&self) -> ScandalSortedProbeTelemetry {
        ScandalSortedProbeTelemetry {
            zones_skipped: self.zones_skipped.load(Ordering::Acquire),
            zones_probed: self.zones_probed.load(Ordering::Acquire),
            key_io_requests: self.key_io_requests.load(Ordering::Acquire),
            payload_io_requests: self.payload_io_requests.load(Ordering::Acquire),
            physical_gets: self.physical_gets.load(Ordering::Acquire),
        }
    }
}

#[derive(Debug)]
struct TypedPreparedProbe<K: ProbeKey> {
    keys: Arc<[K]>,
    pump: Arc<SharedIoPump>,
    partition_probes: Vec<Mutex<VecDeque<SortedProbe<K>>>>,
}

#[derive(Debug)]
enum PreparedProbe {
    Empty,
    I64(TypedPreparedProbe<i64>),
    I32(TypedPreparedProbe<i32>),
    U64(TypedPreparedProbe<u64>),
    F64(TypedPreparedProbe<f64>),
    Bytes(TypedPreparedProbe<Vec<u8>>),
}

/// DataFusion 56 [`ExecutionPlan`] executing semi/anti-joins over a sorted [`ScandalExec`] via [`SortedProbe`].
#[derive(Debug)]
pub struct ScandalSortedProbeExec {
    key_input: Arc<dyn ExecutionPlan>,
    key_expr: Arc<dyn PhysicalExpr>,
    probe_source: Arc<ScandalExec>,
    probe_key_col: FieldId,
    sort_order: SortOrder,
    match_mode: MatchMode,
    null_aware: bool,
    final_table_projection: Vec<usize>,
    col_perm: Arc<[usize]>,
    is_identity_perm: bool,
    output_schema: SchemaRef,
    output_partitions: usize,
    cache: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    counters: Arc<SharedProbeCounters>,
    shared_state: Arc<OnceCell<PreparedProbe>>,
}

impl ScandalSortedProbeExec {
    /// Creates a new [`ScandalSortedProbeExec`].
    #[expect(clippy::too_many_arguments)]
    pub fn try_new(
        key_input: Arc<dyn ExecutionPlan>,
        key_expr: Arc<dyn PhysicalExpr>,
        probe_source: Arc<ScandalExec>,
        probe_key_col: FieldId,
        sort_order: SortOrder,
        match_mode: MatchMode,
        null_aware: bool,
        final_table_projection: Vec<usize>,
        output_schema: SchemaRef,
        output_partitions: usize,
    ) -> DFResult<Self> {
        let mut sorted_unique = final_table_projection.clone();
        sorted_unique.sort_unstable();
        sorted_unique.dedup();
        let mut perm_vec = Vec::with_capacity(final_table_projection.len());
        for &idx in &final_table_projection {
            let pos = sorted_unique.binary_search(&idx).unwrap_or(0);
            perm_vec.push(pos);
        }
        let is_identity_perm = final_table_projection.len() == sorted_unique.len()
            && perm_vec.iter().enumerate().all(|(i, &p)| i == p);
        let partitions = output_partitions.max(1);
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&output_schema)),
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let metrics = ExecutionPlanMetricsSet::new();
        let counters = Arc::new(SharedProbeCounters::new(&metrics));
        Ok(Self {
            key_input,
            key_expr,
            probe_source,
            probe_key_col,
            sort_order,
            match_mode,
            null_aware,
            final_table_projection,
            col_perm: Arc::from(perm_vec),
            is_identity_perm,
            output_schema,
            output_partitions: partitions,
            cache,
            metrics,
            counters,
            shared_state: Arc::new(OnceCell::new()),
        })
    }

    /// Returns whether a key column Arrow [`DataType`] is supported by [`ScandalSortedProbeExec`].
    #[must_use]
    pub const fn supports_key_type(dt: &DataType) -> bool {
        matches!(
            dt,
            DataType::Int64
                | DataType::Int32
                | DataType::Date32
                | DataType::UInt64
                | DataType::Float64
                | DataType::Utf8
                | DataType::Utf8View
        )
    }

    /// Configured [`MatchMode`] (`Include` semi-join vs `Exclude` anti-join).
    #[must_use]
    pub const fn match_mode(&self) -> MatchMode {
        self.match_mode
    }

    /// Live [`ScandalSortedProbeTelemetry`] snapshot.
    #[must_use]
    pub fn telemetry(&self) -> ScandalSortedProbeTelemetry {
        self.counters.snapshot()
    }

    async fn init_shared_probe(&self, context: Arc<TaskContext>) -> DFResult<PreparedProbe> {
        let key_batches = collect_all_partitions(&self.key_input, &context).await?;
        let key_dt = self
            .probe_source
            .table_schema()
            .fields()
            .get(self.probe_key_col.0)
            .ok_or_else(|| DataFusionError::Internal("probe_key_col out of bounds".to_string()))?
            .data_type()
            .clone();

        match key_dt {
            DataType::Int64 => {
                let (keys, has_null) = extract_sorted_keys_i64(
                    &key_batches,
                    &self.key_expr,
                    self.sort_order.direction,
                )?;
                Ok(self
                    .prepare_typed_probe::<i64>(keys, has_null)
                    .await?
                    .map_or(PreparedProbe::Empty, PreparedProbe::I64))
            }
            DataType::Int32 | DataType::Date32 => {
                let (keys, has_null) = extract_sorted_keys_i32(
                    &key_batches,
                    &self.key_expr,
                    self.sort_order.direction,
                )?;
                Ok(self
                    .prepare_typed_probe::<i32>(keys, has_null)
                    .await?
                    .map_or(PreparedProbe::Empty, PreparedProbe::I32))
            }
            DataType::UInt64 => {
                let (keys, has_null) = extract_sorted_keys_u64(
                    &key_batches,
                    &self.key_expr,
                    self.sort_order.direction,
                )?;
                Ok(self
                    .prepare_typed_probe::<u64>(keys, has_null)
                    .await?
                    .map_or(PreparedProbe::Empty, PreparedProbe::U64))
            }
            DataType::Float64 => {
                let (keys, has_null) = extract_sorted_keys_f64(
                    &key_batches,
                    &self.key_expr,
                    self.sort_order.direction,
                )?;
                Ok(self
                    .prepare_typed_probe::<f64>(keys, has_null)
                    .await?
                    .map_or(PreparedProbe::Empty, PreparedProbe::F64))
            }
            DataType::Utf8 | DataType::Utf8View => {
                let (keys, has_null) = extract_sorted_keys_bytes(
                    &key_batches,
                    &self.key_expr,
                    self.sort_order.direction,
                )?;
                Ok(self
                    .prepare_typed_probe::<Vec<u8>>(keys, has_null)
                    .await?
                    .map_or(PreparedProbe::Empty, PreparedProbe::Bytes))
            }
            other => Err(DataFusionError::Plan(format!(
                "Unsupported SortedProbe key DataType: {other:?}"
            ))),
        }
    }

    async fn prepare_typed_probe<K: ProbeKey + 'static>(
        &self,
        sorted_keys: Vec<K>,
        build_has_null: bool,
    ) -> DFResult<Option<TypedPreparedProbe<K>>> {
        // SQL `NOT IN` (`MatchMode::Exclude` + `null_aware`): any NULL in the right-hand subquery
        // makes `x NOT IN (..., NULL)` evaluate to UNKNOWN -> 0 surviving rows globally!
        if self.match_mode == MatchMode::Exclude && self.null_aware && build_has_null {
            return Ok(None);
        }
        // Empty key set on `Include` semi-join matches 0 rows in 0 I/O!
        if self.match_mode == MatchMode::Include && sorted_keys.is_empty() {
            return Ok(None);
        }

        let src_cfg = self.probe_source.config();
        let storage = self.probe_source.storage();
        let effective_limits = if src_cfg.io_limits != IoLimits::default() {
            src_cfg.io_limits
        } else if storage.is_local() {
            IoLimits::unlimited()
        } else {
            let nfiles = storage.num_files().max(1);
            if nfiles > 1 {
                let bdp_bytes = (nfiles.min(32) * 32 * 1024 * 1024).max(128 * 1024 * 1024);
                IoLimits::new(bdp_bytes, 192)
            } else {
                src_cfg.io_limits
            }
        };
        let scheduler = Arc::new(IoScheduler::new(effective_limits, src_cfg.build_budget()));
        let coalesce = src_cfg.effective_coalesce(storage);
        let (io_driver, obj_specs) =
            register_storage_objects(storage, &scheduler, coalesce).map_err(vortex_to_df_err)?;
        let pump = SharedIoPump::new(Arc::clone(&scheduler), io_driver, src_cfg.io_pump_mode);

        // When final projection is empty (e.g. `SELECT COUNT(*) FROM sorted_fact WHERE k IN (...)`),
        // project `probe_key_col` inside `SortedProbe` so batch row counts are preserved, and
        // `reconcile_batch` projects down to 0 columns with `RecordBatchOptions::with_row_count`.
        let proj_ids: Vec<FieldId> = if self.final_table_projection.is_empty() {
            vec![self.probe_key_col]
        } else {
            self.final_table_projection
                .iter()
                .copied()
                .map(FieldId)
                .collect()
        };
        let proj_mask = ColMask::from_indices(proj_ids);
        let session = self.probe_source.vortex_session();
        let target_parts = self.output_partitions.max(1);
        let splits_per_file = target_parts.div_ceil(obj_specs.len().max(1)).max(1);

        let mut all_probes: Vec<SortedProbe<K>> = Vec::with_capacity(target_parts);

        for (file_idx, &(obj_id, file_len, ref obj_ident)) in obj_specs.iter().enumerate() {
            let cached_item = self
                .probe_source
                .cached_metadata()
                .and_then(|arr| arr.get(file_idx).cloned());
            match self.probe_source.format() {
                ScandalFormat::Parquet => {
                    let len = file_len.unwrap_or(0);
                    if let Some(CachedFileMetadata::Parquet {
                        metadata,
                        schema_map,
                    }) = cached_item
                    {
                        let num_rgs = metadata.num_row_groups();
                        if num_rgs == 0 {
                            continue;
                        }
                        let file_splits = splits_per_file.min(num_rgs).max(1);
                        for s in 0..file_splits {
                            let rg_lo = s * num_rgs / file_splits;
                            let rg_hi = (s + 1) * num_rgs / file_splits;
                            if rg_lo >= rg_hi {
                                continue;
                            }
                            let probe = ParquetPlanBuilder::new(session.clone(), obj_id)
                                .with_object_identity(obj_ident.clone())
                                .with_file_len(len)
                                .with_sorted_key_col(self.probe_key_col)
                                .with_surviving_row_groups((rg_lo..rg_hi).collect())
                                .build_semi_join_with_schema_map::<K>(
                                    Arc::clone(&metadata),
                                    schema_map.clone(),
                                    self.probe_key_col,
                                    proj_mask.clone(),
                                    self.sort_order,
                                    SortedProbeOrderMode::Unordered,
                                    Arc::clone(&scheduler),
                                )
                                .map_err(vortex_to_df_err)?
                                .with_match_mode(self.match_mode);
                            all_probes.push(probe);
                        }
                    } else {
                        let builder = ParquetPlanBuilder::new(session.clone(), obj_id)
                            .with_object_identity(obj_ident.clone())
                            .with_file_len(len)
                            .with_sorted_key_col(self.probe_key_col);
                        let io_scope = scheduler.scope();
                        let mut io_sess = scheduler.session(&io_scope);
                        let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&io_scope));
                        let probe = drive_with_pump(
                            builder.open_semi_join::<K>(
                                len,
                                self.probe_key_col,
                                proj_mask.clone(),
                                self.sort_order,
                                SortedProbeOrderMode::Unordered,
                                Arc::clone(&scheduler),
                                &mut io_cx,
                            ),
                            &pump,
                        )
                        .await
                        .map_err(vortex_to_df_err)?
                        .with_match_mode(self.match_mode);
                        all_probes.push(probe);
                    }
                }
                ScandalFormat::Vortex => {
                    let (footer, plan, preloaded_zones) =
                        if let Some(CachedFileMetadata::Vortex {
                            footer,
                            zone_segments,
                            ..
                        }) = cached_item
                        {
                            let zone_target = src_cfg.target_morsel_rows.or_else(|| {
                                VortexSemiJoinZones::resolve_spec(
                                    &footer,
                                    self.probe_key_col,
                                    obj_id,
                                    session,
                                )
                                .ok()
                                .flatten()
                                .map(|s| s.zone_len)
                            });
                            let plan = VortexPlanBuilder::new(session.clone(), obj_id)
                                .with_object_identity(obj_ident.clone())
                                .with_target_morsel_rows(zone_target)
                                .build(
                                    footer.layout(),
                                    Arc::new(UnreachableVortexSegSource),
                                    Arc::clone(footer.segment_map()),
                                )
                                .map_err(vortex_to_df_err)?;
                            (footer, plan, Some(zone_segments))
                        } else {
                            let io_scope = scheduler.scope();
                            let mut io_sess = scheduler.session(&io_scope);
                            let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&io_scope));
                            let builder = VortexPlanBuilder::new(session.clone(), obj_id)
                                .with_object_identity(obj_ident.clone())
                                .with_target_morsel_rows(src_cfg.target_morsel_rows);
                            let (footer, default_plan) =
                                drive_with_pump(builder.open_sans_io(file_len, &mut io_cx), &pump)
                                    .await
                                    .map_err(vortex_to_df_err)?;
                            let plan = if src_cfg.target_morsel_rows.is_none()
                                && let Ok(Some(spec)) = VortexSemiJoinZones::resolve_spec(
                                    &footer,
                                    self.probe_key_col,
                                    obj_id,
                                    session,
                                ) {
                                VortexPlanBuilder::new(session.clone(), obj_id)
                                    .with_object_identity(obj_ident.clone())
                                    .with_target_morsel_rows(Some(spec.zone_len))
                                    .build(
                                        footer.layout(),
                                        Arc::new(UnreachableVortexSegSource),
                                        Arc::clone(footer.segment_map()),
                                    )
                                    .map_err(vortex_to_df_err)?
                            } else {
                                default_plan
                            };
                            (footer, plan, None)
                        };

                    let resolved_spans = resolve_vortex_zone_spans::<K>(
                        &footer,
                        preloaded_zones.as_deref(),
                        self.probe_key_col,
                        obj_id,
                        session,
                        self.sort_order,
                        &scheduler,
                        &pump,
                    )
                    .await?;

                    if splits_per_file > 1
                        && let Plan::Concat {
                            dtype, children, ..
                        } = plan.as_ref()
                        && children.len() > 1
                    {
                        let num_z = children.len();
                        let file_splits = splits_per_file.min(num_z).max(1);
                        let mut row_offsets = Vec::with_capacity(num_z + 1);
                        let mut cur_row = 0u64;
                        row_offsets.push(0);
                        for ch in children {
                            cur_row = cur_row.saturating_add(ch.row_count());
                            row_offsets.push(cur_row);
                        }
                        for s in 0..file_splits {
                            let z_lo = s * num_z / file_splits;
                            let z_hi = (s + 1) * num_z / file_splits;
                            if z_lo >= z_hi {
                                continue;
                            }
                            let row_lo = row_offsets[z_lo];
                            let row_hi = row_offsets[z_hi];
                            let sub_rows = row_hi.saturating_sub(row_lo);
                            if sub_rows == 0 {
                                continue;
                            }
                            let mut sub_children = children[z_lo..z_hi].to_vec();
                            let sub_plan = if sub_children.len() == 1
                                && let Some(only) = sub_children.pop()
                            {
                                only
                            } else {
                                Arc::new(Plan::Concat {
                                    row_count: sub_rows,
                                    dtype: dtype.clone(),
                                    children: sub_children,
                                })
                            };
                            let sub_spans = resolved_spans
                                .as_ref()
                                .map(|sp| slice_and_rebase_spans(sp, row_lo..row_hi));
                            let probe = SortedProbe::<K>::open_runs(
                                vec![(sub_plan, sub_spans)],
                                self.probe_key_col,
                                proj_mask.clone(),
                                self.sort_order,
                                SortedProbeOrderMode::Unordered,
                                Arc::clone(&scheduler),
                            )
                            .with_match_mode(self.match_mode);
                            all_probes.push(probe);
                        }
                    } else if let Some(spans) = resolved_spans {
                        let probe = SortedProbe::<K>::open_runs(
                            vec![(plan, Some(spans))],
                            self.probe_key_col,
                            proj_mask.clone(),
                            self.sort_order,
                            SortedProbeOrderMode::Unordered,
                            Arc::clone(&scheduler),
                        )
                        .with_match_mode(self.match_mode);
                        all_probes.push(probe);
                    } else {
                        let probe = SortedProbe::<K>::open_vortex(
                            &footer,
                            plan,
                            obj_id,
                            session,
                            self.probe_key_col,
                            proj_mask.clone(),
                            self.sort_order,
                            SortedProbeOrderMode::Unordered,
                            Arc::clone(&scheduler),
                        )
                        .map_err(vortex_to_df_err)?
                        .with_match_mode(self.match_mode);
                        all_probes.push(probe);
                    }
                }
                other => {
                    return Err(DataFusionError::Plan(format!(
                        "Unsupported SortedProbe format: {other:?}"
                    )));
                }
            }
        }

        let mut queues: Vec<VecDeque<SortedProbe<K>>> =
            (0..target_parts).map(|_| VecDeque::new()).collect();
        let total_probes = all_probes.len();
        for (idx, probe) in all_probes.into_iter().enumerate() {
            let p = if total_probes <= target_parts {
                idx
            } else {
                idx * target_parts / total_probes
            };
            queues[p.min(target_parts - 1)].push_back(probe);
        }

        self.counters
            .record_partition(SortedProbeStats::default(), pump.metrics().physical_gets);

        Ok(Some(TypedPreparedProbe {
            keys: Arc::from(sorted_keys),
            pump,
            partition_probes: queues.into_iter().map(Mutex::new).collect(),
        }))
    }
}

impl DisplayAs for ScandalSortedProbeExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let key_name = self
            .probe_source
            .table_schema()
            .fields()
            .get(self.probe_key_col.0)
            .map_or("?", |fl| fl.name().as_str());
        write!(
            f,
            "ScandalSortedProbeExec: format={:?}, mode={:?}, key={key_name}({:?})",
            self.probe_source.format(),
            self.match_mode,
            self.sort_order.direction
        )
    }
}

impl ExecutionPlan for ScandalSortedProbeExec {
    fn name(&self) -> &'static str {
        "ScandalSortedProbeExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.key_input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        f(&self.key_expr)
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(format!(
                "ScandalSortedProbeExec expects 1 child (key_input), got {}",
                children.len()
            )));
        }
        let next_key_input = children.remove(0);
        Ok(Arc::new(Self::try_new(
            next_key_input,
            Arc::clone(&self.key_expr),
            Arc::clone(&self.probe_source),
            self.probe_key_col,
            self.sort_order,
            self.match_mode,
            self.null_aware,
            self.final_table_projection.clone(),
            Arc::clone(&self.output_schema),
            self.output_partitions,
        )?))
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
        let reset_child = Arc::clone(&self.key_input).reset_state()?;
        Ok(Arc::new(Self::try_new(
            reset_child,
            Arc::clone(&self.key_expr),
            Arc::clone(&self.probe_source),
            self.probe_key_col,
            self.sort_order,
            self.match_mode,
            self.null_aware,
            self.final_table_projection.clone(),
            Arc::clone(&self.output_schema),
            self.output_partitions,
        )?))
    }

    fn repartitioned(
        &self,
        target_partitions: usize,
        _config: &ConfigOptions,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        let next_p = target_partitions.max(1);
        if next_p == self.output_partitions {
            return Ok(None);
        }
        Ok(Some(Arc::new(Self::try_new(
            Arc::clone(&self.key_input),
            Arc::clone(&self.key_expr),
            Arc::clone(&self.probe_source),
            self.probe_key_col,
            self.sort_order,
            self.match_mode,
            self.null_aware,
            self.final_table_projection.clone(),
            Arc::clone(&self.output_schema),
            next_p,
        )?)))
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.output_schema)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition >= self.output_partitions {
            return Err(DataFusionError::Internal(format!(
                "Partition {partition} out of range for ScandalSortedProbeExec with {} partitions",
                self.output_partitions
            )));
        }
        let out_schema = Arc::clone(&self.output_schema);
        let exec_clone = Self {
            key_input: Arc::clone(&self.key_input),
            key_expr: Arc::clone(&self.key_expr),
            probe_source: Arc::clone(&self.probe_source),
            probe_key_col: self.probe_key_col,
            sort_order: self.sort_order,
            match_mode: self.match_mode,
            null_aware: self.null_aware,
            final_table_projection: self.final_table_projection.clone(),
            col_perm: Arc::clone(&self.col_perm),
            is_identity_perm: self.is_identity_perm,
            output_schema: Arc::clone(&self.output_schema),
            output_partitions: self.output_partitions,
            cache: Arc::clone(&self.cache),
            metrics: self.metrics.clone(),
            counters: Arc::clone(&self.counters),
            shared_state: Arc::clone(&self.shared_state),
        };
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let stream_fut = async move {
            let prepared = exec_clone
                .shared_state
                .get_or_try_init(|| exec_clone.init_shared_probe(Arc::clone(&context)))
                .await?;
            let session = exec_clone.probe_source.vortex_session().clone();
            let out_schema_inner = Arc::clone(&exec_clone.output_schema);
            let col_perm = Arc::clone(&exec_clone.col_perm);
            let is_id = exec_clone.is_identity_perm;
            let counters = Arc::clone(&exec_clone.counters);

            let s: SendableRecordBatchStream = match prepared {
                PreparedProbe::Empty => {
                    baseline.done();
                    Box::pin(RecordBatchStreamAdapter::new(
                        out_schema_inner,
                        futures::stream::empty(),
                    ))
                }
                PreparedProbe::I64(tp) => build_partition_probe_stream(
                    tp,
                    partition,
                    session,
                    out_schema_inner,
                    col_perm,
                    is_id,
                    counters,
                    baseline,
                ),
                PreparedProbe::I32(tp) => build_partition_probe_stream(
                    tp,
                    partition,
                    session,
                    out_schema_inner,
                    col_perm,
                    is_id,
                    counters,
                    baseline,
                ),
                PreparedProbe::U64(tp) => build_partition_probe_stream(
                    tp,
                    partition,
                    session,
                    out_schema_inner,
                    col_perm,
                    is_id,
                    counters,
                    baseline,
                ),
                PreparedProbe::F64(tp) => build_partition_probe_stream(
                    tp,
                    partition,
                    session,
                    out_schema_inner,
                    col_perm,
                    is_id,
                    counters,
                    baseline,
                ),
                PreparedProbe::Bytes(tp) => build_partition_probe_stream(
                    tp,
                    partition,
                    session,
                    out_schema_inner,
                    col_perm,
                    is_id,
                    counters,
                    baseline,
                ),
            };
            Ok::<_, DataFusionError>(s)
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            out_schema,
            futures::stream::once(stream_fut).try_flatten(),
        )))
    }
}

struct PartitionStreamState<K: ProbeKey> {
    keys: Arc<[K]>,
    pump: Arc<SharedIoPump>,
    queue: VecDeque<SortedProbe<K>>,
    active: Option<(SortedProbe<K>, bool)>,
    exec_ctx: vortex_array::ExecutionCtx,
    export_opts: ArrowExportOptions,
    out_schema: SchemaRef,
    col_perm: Arc<[usize]>,
    is_identity_perm: bool,
    counters: Arc<SharedProbeCounters>,
    baseline: BaselineMetrics,
    agg_stats: SortedProbeStats,
}

#[expect(clippy::too_many_arguments)]
fn build_partition_probe_stream<K: ProbeKey + Send + Sync + 'static>(
    tp: &TypedPreparedProbe<K>,
    partition: usize,
    session: VortexSession,
    out_schema: SchemaRef,
    col_perm: Arc<[usize]>,
    is_identity_perm: bool,
    counters: Arc<SharedProbeCounters>,
    baseline: BaselineMetrics,
) -> SendableRecordBatchStream {
    let queue = tp
        .partition_probes
        .get(partition)
        .map_or_else(VecDeque::new, |m| std::mem::take(&mut *m.lock()));
    if queue.is_empty() {
        baseline.done();
        return Box::pin(RecordBatchStreamAdapter::new(
            out_schema,
            futures::stream::empty(),
        ));
    }
    let state = PartitionStreamState {
        keys: Arc::clone(&tp.keys),
        pump: Arc::clone(&tp.pump),
        queue,
        active: None,
        exec_ctx: session.create_execution_ctx(),
        export_opts: ArrowExportOptions::default(),
        out_schema: Arc::clone(&out_schema),
        col_perm,
        is_identity_perm,
        counters,
        baseline,
        agg_stats: SortedProbeStats::default(),
    };
    let stream = futures::stream::try_unfold(state, |mut st| async move {
        loop {
            if st.active.is_none() {
                if let Some(next_probe) = st.queue.pop_front() {
                    st.active = Some((next_probe, false));
                } else {
                    st.counters
                        .record_partition(st.agg_stats, st.pump.metrics().physical_gets);
                    st.baseline.done();
                    return Ok(None);
                }
            }

            let Some((ref mut probe, ref mut pushed)) = st.active else {
                continue;
            };
            let pmp = &st.pump;
            let step = poll_fn(|cx| match probe.step() {
                Ok(SortedProbeProgress::Blocked(waiter)) => {
                    pmp.kick();
                    if waiter.register(cx.waker().clone()) {
                        cx.waker().wake_by_ref();
                    }
                    Poll::Pending
                }
                other => Poll::Ready(other),
            })
            .await
            .map_err(vortex_to_df_err)?;

            match step {
                SortedProbeProgress::NeedKeys { .. } => {
                    if !*pushed {
                        if !st.keys.is_empty() {
                            probe.push_keys(&st.keys).map_err(vortex_to_df_err)?;
                        }
                        probe.finish_keys();
                        *pushed = true;
                    } else {
                        if let Some((done_p, _)) = st.active.take() {
                            let s = done_p.stats();
                            st.agg_stats.zones_skipped += s.zones_skipped;
                            st.agg_stats.zones_probed += s.zones_probed;
                            st.agg_stats.key_io_requests += s.key_io_requests;
                            st.agg_stats.payload_io_requests += s.payload_io_requests;
                            st.agg_stats.rows_matched += s.rows_matched;
                        }
                    }
                }
                SortedProbeProgress::Yield | SortedProbeProgress::Blocked(_) => {}
                SortedProbeProgress::Done => {
                    if let Some((done_p, _)) = st.active.take() {
                        let s = done_p.stats();
                        st.agg_stats.zones_skipped += s.zones_skipped;
                        st.agg_stats.zones_probed += s.zones_probed;
                        st.agg_stats.key_io_requests += s.key_io_requests;
                        st.agg_stats.payload_io_requests += s.payload_io_requests;
                        st.agg_stats.rows_matched += s.rows_matched;
                    }
                }
                SortedProbeProgress::Batch(arr) => {
                    if arr.is_empty() {
                        continue;
                    }
                    let is_struct = arr.dtype().is_struct();
                    let arrow_arr = arr
                        .execute_arrow_with_options(None, &st.export_opts, &mut st.exec_ctx)
                        .map_err(vortex_to_df_err)?;
                    let raw_rb = if is_struct {
                        RecordBatch::from(arrow_arr.as_struct().clone())
                    } else {
                        let fld = Field::new(
                            "value",
                            arrow_arr.data_type().clone(),
                            arrow_arr.is_nullable(),
                        );
                        RecordBatch::try_new(Arc::new(Schema::new(vec![fld])), vec![arrow_arr])
                            .map_err(DataFusionError::from)?
                    };
                    let reconciled =
                        reconcile_batch(raw_rb, &st.out_schema, &st.col_perm, st.is_identity_perm)?;
                    st.baseline.record_output(reconciled.num_rows());
                    return Ok(Some((reconciled, st)));
                }
            }
        }
    });
    Box::pin(RecordBatchStreamAdapter::new(out_schema, stream))
}

#[expect(clippy::too_many_arguments)]
async fn resolve_vortex_zone_spans<K: ProbeKey>(
    footer: &vortex_file::Footer,
    preloaded_zones: Option<&rustc_hash::FxHashMap<u32, BufferHandle>>,
    key_col: FieldId,
    object_id: scandal::io::ObjectId,
    session: &VortexSession,
    order: SortOrder,
    scheduler: &Arc<IoScheduler>,
    pump: &Arc<SharedIoPump>,
) -> DFResult<Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>> {
    let Some(specs) = VortexSemiJoinZones::resolve_specs(footer, key_col, object_id, session)
        .map_err(vortex_to_df_err)?
    else {
        return Ok(None);
    };
    let mut out = Vec::new();
    for spec in specs {
        let cached_handle = preloaded_zones.and_then(|map| {
            let seg_ids = spec.stats_layout.segment_ids();
            let seg_id = seg_ids.first()?;
            map.get(&(**seg_id)).cloned()
        });
        let handle = if let Some(h) = cached_handle {
            h
        } else {
            let scope = scheduler.scope();
            let mut io_sess = scheduler.session(&scope);
            let mut builder = ReadBatchBuilder::with_capacity(1);
            builder.add_fetch(spec.target);
            let batch = io_sess.submit_batch(builder, Priority::Pioneer);
            scheduler.flush(&mut io_sess, Some(&scope));
            let mut handles = poll_fn(|cx| match batch.poll() {
                ReadBatchStep::Ready(res) => Poll::Ready(res),
                ReadBatchStep::Blocked(waiter) => {
                    pump.kick();
                    if waiter.register(cx.waker().clone()) {
                        cx.waker().wake_by_ref();
                    }
                    Poll::Pending
                }
            })
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let Some(h) = handles.pop() else {
                return Ok(None);
            };
            h
        };
        let Some(part) = VortexSemiJoinZones::decode_spec::<K>(&spec, handle, order)
            .map_err(vortex_to_df_err)?
        else {
            return Ok(None);
        };
        out.extend(part);
    }
    Ok(Some(out))
}

fn slice_and_rebase_spans<K: ProbeKey>(
    spans: &[(Range<u64>, ZoneKeySpan<K>)],
    window: Range<u64>,
) -> Vec<(Range<u64>, ZoneKeySpan<K>)> {
    let start_idx = spans.partition_point(|(r, _)| r.end <= window.start);
    let mut out = Vec::new();
    for (r, sp) in &spans[start_idx..] {
        if r.start >= window.end {
            break;
        }
        let lo = r.start.max(window.start) - window.start;
        let hi = r.end.min(window.end) - window.start;
        if lo < hi {
            out.push((lo..hi, sp.clone()));
        }
    }
    out
}

async fn collect_all_partitions(
    plan: &Arc<dyn ExecutionPlan>,
    context: &Arc<TaskContext>,
) -> DFResult<Vec<RecordBatch>> {
    let p_count = plan.properties().partitioning.partition_count();
    let futs = (0..p_count).map(|p| {
        let plan_c = Arc::clone(plan);
        let ctx_c = Arc::clone(context);
        async move {
            let mut stream = execute_input_stream(Arc::clone(&plan_c), plan_c.schema(), p, ctx_c)?;
            let mut part_batches = Vec::new();
            while let Some(batch) = stream.try_next().await? {
                if batch.num_rows() > 0 {
                    part_batches.push(batch);
                }
            }
            Ok::<Vec<RecordBatch>, DataFusionError>(part_batches)
        }
    });
    let per_part = try_join_all(futs).await?;
    Ok(per_part.into_iter().flatten().collect())
}

fn eval_key_array(
    batch: &RecordBatch,
    expr: &Arc<dyn PhysicalExpr>,
) -> DFResult<arrow_array::ArrayRef> {
    let cv = expr.evaluate(batch)?;
    cv.into_array(batch.num_rows())
}

fn sort_and_dedup<K: ProbeKey + Ord>(keys: &mut Vec<K>, dir: SortDirection) {
    keys.sort_by(|a, b| match dir {
        SortDirection::Ascending => a.cmp(b),
        SortDirection::Descending => b.cmp(a),
    });
    keys.dedup();
}

fn extract_sorted_keys_i64(
    batches: &[RecordBatch],
    expr: &Arc<dyn PhysicalExpr>,
    dir: SortDirection,
) -> DFResult<(Vec<i64>, bool)> {
    let mut keys = Vec::new();
    let mut has_null = false;
    for b in batches {
        let raw = eval_key_array(b, expr)?;
        let arr = if raw.data_type() == &DataType::Int64 {
            raw
        } else {
            arrow_cast::cast(raw.as_ref(), &DataType::Int64).map_err(DataFusionError::from)?
        };
        if arr.null_count() > 0 {
            has_null = true;
        }
        let prim = arr.as_primitive::<Int64Type>();
        for i in 0..prim.len() {
            if prim.is_valid(i) {
                keys.push(prim.value(i));
            }
        }
    }
    sort_and_dedup(&mut keys, dir);
    Ok((keys, has_null))
}

fn extract_sorted_keys_i32(
    batches: &[RecordBatch],
    expr: &Arc<dyn PhysicalExpr>,
    dir: SortDirection,
) -> DFResult<(Vec<i32>, bool)> {
    let mut keys = Vec::new();
    let mut has_null = false;
    for b in batches {
        let raw = eval_key_array(b, expr)?;
        if raw.null_count() > 0 {
            has_null = true;
        }
        if raw.data_type() == &DataType::Date32 {
            let prim = raw.as_primitive::<Date32Type>();
            for i in 0..prim.len() {
                if prim.is_valid(i) {
                    keys.push(prim.value(i));
                }
            }
        } else {
            let arr = if raw.data_type() == &DataType::Int32 {
                raw
            } else {
                arrow_cast::cast(raw.as_ref(), &DataType::Int32).map_err(DataFusionError::from)?
            };
            let prim = arr.as_primitive::<Int32Type>();
            for i in 0..prim.len() {
                if prim.is_valid(i) {
                    keys.push(prim.value(i));
                }
            }
        }
    }
    sort_and_dedup(&mut keys, dir);
    Ok((keys, has_null))
}

fn extract_sorted_keys_u64(
    batches: &[RecordBatch],
    expr: &Arc<dyn PhysicalExpr>,
    dir: SortDirection,
) -> DFResult<(Vec<u64>, bool)> {
    let mut keys = Vec::new();
    let mut has_null = false;
    for b in batches {
        let raw = eval_key_array(b, expr)?;
        let arr = if raw.data_type() == &DataType::UInt64 {
            raw
        } else {
            arrow_cast::cast(raw.as_ref(), &DataType::UInt64).map_err(DataFusionError::from)?
        };
        if arr.null_count() > 0 {
            has_null = true;
        }
        let prim = arr.as_primitive::<UInt64Type>();
        for i in 0..prim.len() {
            if prim.is_valid(i) {
                keys.push(prim.value(i));
            }
        }
    }
    sort_and_dedup(&mut keys, dir);
    Ok((keys, has_null))
}

fn extract_sorted_keys_f64(
    batches: &[RecordBatch],
    expr: &Arc<dyn PhysicalExpr>,
    dir: SortDirection,
) -> DFResult<(Vec<f64>, bool)> {
    let mut keys = Vec::new();
    let mut has_null = false;
    for b in batches {
        let raw = eval_key_array(b, expr)?;
        let arr = if raw.data_type() == &DataType::Float64 {
            raw
        } else {
            arrow_cast::cast(raw.as_ref(), &DataType::Float64).map_err(DataFusionError::from)?
        };
        if arr.null_count() > 0 {
            has_null = true;
        }
        let prim = arr.as_primitive::<Float64Type>();
        for i in 0..prim.len() {
            if prim.is_valid(i) {
                let v = prim.value(i);
                if !v.is_nan() {
                    keys.push(v);
                }
            }
        }
    }
    keys.sort_by(|a, b| match dir {
        SortDirection::Ascending => a.total_cmp(b),
        SortDirection::Descending => b.total_cmp(a),
    });
    keys.dedup_by(|a, b| a.to_bits() == b.to_bits());
    Ok((keys, has_null))
}

fn extract_sorted_keys_bytes(
    batches: &[RecordBatch],
    expr: &Arc<dyn PhysicalExpr>,
    dir: SortDirection,
) -> DFResult<(Vec<Vec<u8>>, bool)> {
    let mut keys: Vec<Vec<u8>> = Vec::new();
    let mut has_null = false;
    for b in batches {
        let raw = eval_key_array(b, expr)?;
        if raw.null_count() > 0 {
            has_null = true;
        }
        if raw.data_type() == &DataType::Utf8View {
            let sv = raw.as_string_view();
            for i in 0..sv.len() {
                if sv.is_valid(i) {
                    keys.push(sv.value(i).as_bytes().to_vec());
                }
            }
        } else {
            let arr = if raw.data_type() == &DataType::Utf8 {
                raw
            } else {
                arrow_cast::cast(raw.as_ref(), &DataType::Utf8).map_err(DataFusionError::from)?
            };
            let s = arr.as_string::<i32>();
            for i in 0..s.len() {
                if s.is_valid(i) {
                    keys.push(s.value(i).as_bytes().to_vec());
                }
            }
        }
    }
    sort_and_dedup(&mut keys, dir);
    Ok((keys, has_null))
}
