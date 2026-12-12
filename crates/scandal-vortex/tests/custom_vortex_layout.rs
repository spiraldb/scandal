//! External-Crate Custom Vortex Layout Extensibility Proof (`0` `pub(crate)` backdoors):
//!
//! Proves that a downstream crate using **strictly public `scandal` APIs** can implement custom
//! [`VortexLayoutLowerer`]s registered in [`VortexLowererRegistry`] / [`VortexPlanBuilder`]:
//! 1. `CustomTenantStructLowerer` (`vortex.struct`): partitions a Vortex file into per-zone
//!    `Plan::Indexed` + `Plan::Struct` (`CustomLazyFieldTable` implementing `FieldTable` in $O(K)$),
//!    delegating each projected field's child `LayoutRef` back into `VortexLowererRegistry::lower`.
//! 2. `CustomZonedStatsLowerer` (`vortex.zoned`): decodes `slot(1)` zone bounds via public
//!    `VortexLowerCx` (`segment_map`, `shared_state`, `session`) and delegates `slot(0)` back via
//!    `cx.lower(&data_layout)`.
//! 3. `CustomTenantFlatLowerer` (`vortex.flat`): delegates physical segment lowering to the public
//!    built-in [`FlatLowerer`] and wraps column `0` in a custom `Plan::Leaf` (`TenantEpochLeaf`)
//!    applying a zero-I/O on-the-fly decode transform (`+10_000` tenant offset) + audit counters.
//!
//! Verified end-to-end through **`Scan`**, **`Splitter`**, and **`host::RecordBatchStream` +
//! mid-scan `host::DynamicFilter`**.

#![allow(
    clippy::absolute_paths,
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::cognitive_complexity,
    clippy::disallowed_methods,
    clippy::exit,
    clippy::expect_used,
    clippy::many_single_char_names,
    clippy::new_ret_no_self,
    clippy::nonminimal_bool,
    clippy::panic,
    clippy::redundant_clone,
    clippy::tests_outside_test_module,
    clippy::type_complexity,
    clippy::unwrap_used,
    clippy::use_debug
)]

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use bytes::Bytes;
use futures::StreamExt;
use futures::future::BoxFuture;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{ChunkedArray, PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::session::DTypeSession;
use vortex_array::dtype::{DType, FieldNames, Nullability};
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::serde::SerializedArray;
use vortex_array::session::ArraySession;
use vortex_array::stats::Stat;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, IntoArray, VortexSessionExecute};
use vortex_buffer::{BufferMut, ByteBuffer, ByteBufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};
use vortex_expr::stats::StatsSession;
use vortex_file::{
    OpenOptionsSessionExt, SegmentSpec, WriteOptionsSessionExt, WriteStrategyBuilder,
    register_default_encodings,
};
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::zoned::Zoned;
use vortex_layout::segments::SegmentSource;
use vortex_layout::session::LayoutSession;
use vortex_layout::{LayoutId, LayoutRef};
use vortex_session::VortexSession;

// Strictly public `scandal` imports (compiled as an external integration test crate):
use scandal::compile::{Blueprint, ZoneStats};
use scandal::format::ScanRequest;
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::{IoLimits, IoRequest, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::plan::{
    AggRequest, AggregateFnRef, BoundExpression, ColMask, EvalCx, EvidenceSource, FieldId,
    FieldMaskOps, FieldTable, IoCx, LeafNode, Plan, ReadBuffers, RowSet, SeekGranularity,
    ZoneBounds, ZoneMask, bound,
};
use scandal::scan::{OrderMode, Scan};
use scandal::split::SplitProgress;
use scandal_tokio::{ScanArrayStream, SharedIoPump};
use scandal_vortex::{
    FlatLowerer, VortexLayoutLowerer, VortexLowerCx, VortexLowererRegistry, VortexPlanBuilder,
    VortexSharedState,
};
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;

const TENANT_OFFSET: i64 = 10_000;

#[derive(Debug, Default)]
struct CustomLowererMetrics {
    struct_lowers: AtomicUsize,
    zoned_delegations: AtomicUsize,
    flat_delegations: AtomicUsize,
    field_projections: AtomicUsize,
    zone_agg_queries: AtomicUsize,
    leaf_reads: AtomicUsize,
    leaf_decodes: AtomicUsize,
}

// ============================================================================
// 1. Custom `LeafNode` wrapping delegated `FlatLowerer` output
// ============================================================================

#[derive(Debug)]
struct TenantEpochLeaf {
    inner: Arc<Plan>,
    add_offset: i64,
    metrics: Arc<CustomLowererMetrics>,
}

impl LeafNode for TenantEpochLeaf {
    fn row_count(&self) -> u64 {
        self.inner.row_count()
    }

    fn dtype(&self) -> &DType {
        match self.inner.as_ref() {
            Plan::Leaf(l) => l.dtype(),
            Plan::Concat { dtype, .. } => dtype,
            _ => &DType::Null,
        }
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        SeekGranularity::Row
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if rows.is_empty() {
            return;
        }
        self.metrics.leaf_reads.fetch_add(1, Ordering::Relaxed);
        if let Plan::Leaf(l) = self.inner.as_ref() {
            l.reads(rows, out);
        }
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        self.metrics.leaf_decodes.fetch_add(1, Ordering::Relaxed);
        let Plan::Leaf(l) = self.inner.as_ref() else {
            vortex_bail!("TenantEpochLeaf expected delegated Plan::Leaf");
        };
        let raw = l.decode(rows, bufs, cx)?;
        if self.add_offset == 0 {
            return Ok(raw);
        }
        let mut exec_ctx = VortexSession::empty()
            .with::<DTypeSession>()
            .with::<ArraySession>()
            .with::<KernelSession>()
            .create_execution_ctx();
        let prim = raw.execute::<PrimitiveArray>(&mut exec_ctx)?;
        let src = prim.as_slice::<i64>();
        let mut out = BufferMut::<i64>::with_capacity(src.len());
        for &v in src {
            out.push(v + self.add_offset);
        }
        Ok(PrimitiveArray::new(out.freeze(), Validity::NonNullable).into_array())
    }
}

/// Custom `VortexLayoutLowerer` for `vortex.flat` that delegates segment lowering to the public
/// built-in [`FlatLowerer`] and wraps `Int64` key leaves in [`TenantEpochLeaf`].
#[derive(Debug)]
struct CustomTenantFlatLowerer {
    metrics: Arc<CustomLowererMetrics>,
}

impl VortexLayoutLowerer for CustomTenantFlatLowerer {
    fn id(&self) -> LayoutId {
        LayoutId::new("vortex.flat")
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        self.metrics
            .flat_delegations
            .fetch_add(1, Ordering::Relaxed);
        let delegated = FlatLowerer.lower(layout, cx)?;
        let add_offset = if matches!(
            layout.dtype(),
            DType::Primitive(vortex_array::dtype::PType::I64, _)
        ) {
            TENANT_OFFSET
        } else {
            0
        };
        Ok(Arc::new(Plan::Leaf(Arc::new(TenantEpochLeaf {
            inner: delegated,
            add_offset,
            metrics: Arc::clone(&self.metrics),
        }))))
    }
}

// ============================================================================
// 2. Custom `VortexLayoutLowerer` for `vortex.zoned` delegating child via `cx.lower`
// ============================================================================

#[derive(Debug)]
struct CustomZonedDelegator {
    metrics: Arc<CustomLowererMetrics>,
}

impl VortexLayoutLowerer for CustomZonedDelegator {
    fn id(&self) -> LayoutId {
        LayoutId::new("vortex.zoned")
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        self.metrics
            .zoned_delegations
            .fetch_add(1, Ordering::Relaxed);
        let Some(data_layout) = layout.slot(0)? else {
            vortex_bail!("missing ZonedLayout data child");
        };
        // Delegate child layout lowering back to `VortexLowerCx::lower` -> `VortexLowererRegistry`!
        cx.lower(&data_layout)
    }
}

// ============================================================================
// 3. Custom `FieldTable`, `EvidenceSource`, & `VortexLayoutLowerer` for `vortex.struct`
// ============================================================================

struct CustomLazyFieldTable {
    layout: LayoutRef,
    window: Range<u64>,
    registry: VortexLowererRegistry,
    segments: Arc<dyn SegmentSource>,
    segment_map: Arc<[SegmentSpec]>,
    session: VortexSession,
    object_id: ObjectId,
    next_share_id: Arc<AtomicU64>,
    shared_state: Arc<VortexSharedState>,
    metrics: Arc<CustomLowererMetrics>,
}

impl std::fmt::Debug for CustomLazyFieldTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CustomLazyFieldTable")
            .field("window", &self.window)
            .field("object_id", &self.object_id)
            .finish_non_exhaustive()
    }
}

impl FieldTable for CustomLazyFieldTable {
    fn dtype(&self) -> &DType {
        self.layout.dtype()
    }

    fn fields(&self, masks: &[scandal::plan::FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let Some(_sf) = self.layout.dtype().as_struct_fields_opt() else {
            vortex_bail!("expected struct dtype");
        };
        let cx = VortexLowerCx::new(
            &self.registry,
            Arc::clone(&self.segments),
            Arc::clone(&self.segment_map),
            &self.session,
            self.object_id,
            Arc::clone(&self.next_share_id),
        )
        .with_target_morsel_rows(None)
        .with_window_and_state(Some(self.window.clone()), Arc::clone(&self.shared_state));

        let mut out = Vec::new();
        for idx in FieldMaskOps::resolve_struct_indices(self.layout.dtype(), masks) {
            if let Some(child_layout) = self.layout.slot(idx + 1)? {
                self.metrics
                    .field_projections
                    .fetch_add(1, Ordering::Relaxed);
                // Delegate each projected column's `LayoutRef` back into `VortexLowererRegistry`!
                let field_plan = self.registry.lower(&child_layout, &cx)?;
                out.push((idx, field_plan));
            }
        }
        Ok(out)
    }
}

#[derive(Debug)]
struct CustomTenantZoneSource {
    rows: u64,
    min_key: i64,
    max_key: i64,
    metrics: Arc<CustomLowererMetrics>,
}

impl EvidenceSource for CustomTenantZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.rows.max(1),
            row_count: self.rows,
        }
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        if self.rows == 0
            || !FieldMaskOps::pure_field_path(input).is_some_and(|fp| fp.parts().len() <= 1)
            || FieldMaskOps::top_field_id(input) != Some(FieldId(0))
        {
            return Box::pin(async { Ok(None) });
        }
        let zs = ZoneStats {
            min: Some(Scalar::from(self.min_key)),
            max: Some(Scalar::from(self.max_key)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        };
        let bounds = self.zone_bounds();
        let res = ZoneStats::bind_stat_array(&[Some(zs)], &bounds, input.dtype(), agg, stat_dtype);
        Box::pin(async move { res })
    }

    fn eval_aggregate(
        &self,
        req: &AggRequest,
        live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        self.metrics
            .zone_agg_queries
            .fetch_add(1, Ordering::Relaxed);
        let is_live = live_zones.live.first().copied().unwrap_or(false);
        let rows = self.rows;
        let min_key = self.min_key;
        let max_key = self.max_key;
        let partial = if !is_live {
            None
        } else if req.is_row_count()
            || (req.func.is::<Count>() && req.top_field_id() == Some(FieldId(0)))
        {
            Some(Scalar::primitive(rows, Nullability::NonNullable))
        } else if req.func.is::<Min>() && req.top_field_id() == Some(FieldId(0)) {
            Some(Scalar::from(Some(min_key)))
        } else if req.func.is::<Max>() && req.top_field_id() == Some(FieldId(0)) {
            Some(Scalar::from(Some(max_key)))
        } else {
            None
        };
        Box::pin(async move { Ok(vec![partial]) })
    }
}

#[derive(Debug)]
struct CustomTenantStructLowerer {
    file_bytes: Bytes,
    metrics: Arc<CustomLowererMetrics>,
}

impl CustomTenantStructLowerer {
    fn decode_key_zone_bounds(
        &self,
        layout: &LayoutRef,
        cx: &VortexLowerCx<'_>,
    ) -> VortexResult<Option<(u64, Vec<(i64, i64)>)>> {
        let Some(key_layout) = layout.slot(1)? else {
            return Ok(None);
        };
        let Some(zl) = key_layout
            .as_opt::<Zoned>()
            .and_then(|z| z.zone_maps().first())
            .and_then(|zm| u64::try_from(zm.zone_len()).ok())
            .filter(|&zl| zl > 0)
        else {
            return Ok(None);
        };
        let Some(stats_layout) = key_layout.slot(1)? else {
            return Ok(None);
        };
        let Some(flat) = stats_layout.as_opt::<Flat>() else {
            return Ok(None);
        };
        let seg_ids = stats_layout.segment_ids();
        let Some(&seg_id) = seg_ids.first() else {
            return Ok(None);
        };
        let raw_id = *seg_id;
        let handle = if let Some(pre) = cx.shared_state().get_preloaded(raw_id) {
            pre
        } else {
            let idx = usize::try_from(raw_id).unwrap_or(usize::MAX);
            let Some(spec) = cx.segment_map().get(idx) else {
                return Ok(None);
            };
            let s = usize::try_from(spec.offset).unwrap_or(usize::MAX);
            let e = s.saturating_add(usize::try_from(spec.length).unwrap_or(0));
            BufferHandle::new_host(ByteBuffer::from(self.file_bytes.slice(s..e)))
        };

        let nzones = usize::try_from(stats_layout.row_count()).unwrap_or(0);
        let parts = match flat.array_tree() {
            Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree.clone(), handle)?,
            None => SerializedArray::try_from(handle)?,
        };
        let arr = parts.decode(stats_layout.dtype(), nzones, flat.array_ctx(), cx.session())?;
        let mut exec_ctx = cx.session().create_execution_ctx();
        let st = arr.execute::<StructArray>(&mut exec_ctx)?;

        let min_name = Stat::Min
            .aggregate_fn()
            .map_or_else(|| Stat::Min.name().to_owned(), |f| f.to_string());
        let max_name = Stat::Max
            .aggregate_fn()
            .map_or_else(|| Stat::Max.name().to_owned(), |f| f.to_string());
        let (Some(min_col), Some(max_col)) = (
            st.unmasked_field_by_name_opt(&min_name),
            st.unmasked_field_by_name_opt(&max_name),
        ) else {
            return Ok(None);
        };
        let min_prim = min_col
            .clone()
            .execute::<Canonical>(&mut exec_ctx)?
            .into_array()
            .execute::<PrimitiveArray>(&mut exec_ctx)?;
        let max_prim = max_col
            .clone()
            .execute::<Canonical>(&mut exec_ctx)?
            .into_array()
            .execute::<PrimitiveArray>(&mut exec_ctx)?;
        let mins = min_prim.as_slice::<i64>();
        let maxs = max_prim.as_slice::<i64>();
        let bounds = mins
            .iter()
            .zip(maxs)
            .map(|(&lo, &hi)| (lo + TENANT_OFFSET, hi + TENANT_OFFSET))
            .collect();
        Ok(Some((zl, bounds)))
    }
}

impl VortexLayoutLowerer for CustomTenantStructLowerer {
    fn id(&self) -> LayoutId {
        LayoutId::new("vortex.struct")
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        self.metrics.struct_lowers.fetch_add(1, Ordering::Relaxed);
        let full_rows = layout.row_count();
        if let Some(win) = cx.row_window() {
            let win_rows = win.end.saturating_sub(win.start);
            return Ok(Arc::new(Plan::Struct {
                row_count: win_rows,
                fields: Arc::new(CustomLazyFieldTable {
                    layout: Arc::clone(layout),
                    window: win,
                    registry: cx.registry().clone(),
                    segments: Arc::clone(cx.segments()),
                    segment_map: Arc::clone(cx.segment_map()),
                    session: cx.session().clone(),
                    object_id: cx.object_id(),
                    next_share_id: Arc::clone(cx.next_share_id()),
                    shared_state: Arc::clone(cx.shared_state()),
                    metrics: Arc::clone(&self.metrics),
                }),
            }));
        }

        let Some((zone_len, bounds)) = self.decode_key_zone_bounds(layout, cx)? else {
            vortex_bail!("expected ZonedLayout bounds on key column");
        };

        let mut children = Vec::with_capacity(bounds.len());
        for (z_idx, &(min_key, max_key)) in bounds.iter().enumerate() {
            let start = (z_idx as u64).saturating_mul(zone_len);
            if start >= full_rows {
                break;
            }
            let end = (start + zone_len).min(full_rows);
            let struct_child = cx.with_row_window(Some(start..end)).lower(layout)?;
            children.push(Arc::new(Plan::Indexed {
                data: struct_child,
                evidence: Arc::new(CustomTenantZoneSource {
                    rows: end - start,
                    min_key,
                    max_key,
                    metrics: Arc::clone(&self.metrics),
                }),
            }));
        }

        Ok(Arc::new(Plan::Concat {
            row_count: full_rows,
            dtype: layout.dtype().clone(),
            children,
        }))
    }
}

// ============================================================================
// Test Helpers & End-to-End Proof (`Scan` + `Splitter` + `RecordBatchStream` + `DynamicFilter`)
// ============================================================================

fn make_session() -> VortexSession {
    let session = VortexSession::empty()
        .with::<DTypeSession>()
        .with::<ArraySession>()
        .with::<KernelSession>()
        .with::<LayoutSession>()
        .with::<ScalarFnSession>()
        .with::<StatsSession>()
        .with::<AggregateFnSession>()
        .with::<MemorySession>()
        .with::<RuntimeSession>();
    vortex_expr::initialize(&session);
    vortex_functions::initialize(&session);
    vortex_layout::initialize(&session);
    vortex_scan::initialize(&session);
    register_default_encodings(&session);
    session
}

fn write_three_col_vortex(
    session: &VortexSession,
    total_rows: usize,
    zone_rows: usize,
) -> VortexResult<Bytes> {
    let ids: Vec<i64> = (0..total_rows as i64).collect();
    let unprojected_secret: Vec<i64> = ids.iter().map(|&k| k * 999).collect();
    let labels: Vec<String> = ids.iter().map(|&k| format!("item-{k:04}")).collect();

    let st = StructArray::try_new(
        FieldNames::from(["id", "unprojected_col", "label"]),
        vec![
            PrimitiveArray::from_iter(ids).into_array(),
            PrimitiveArray::from_iter(unprojected_secret).into_array(),
            VarBinViewArray::from_iter(
                labels.iter().map(|s| Some(s.as_str())),
                DType::Utf8(Nullability::NonNullable),
            )
            .into_array(),
        ],
        total_rows,
        Validity::NonNullable,
    )?
    .into_array();

    let mut chunks = Vec::new();
    let mut pos = 0;
    while pos < total_rows {
        let end = (pos + zone_rows).min(total_rows);
        chunks.push(st.slice(pos..end)?);
        pos = end;
    }
    let chunked = ChunkedArray::try_new(chunks, st.dtype().clone())?.into_array();

    let sess = session.clone();
    let frozen = vx_block_on(|handle| async move {
        let sess = sess.with_handle(handle);
        let strategy = WriteStrategyBuilder::from_session(&sess)
            .with_row_block_size(zone_rows)
            .with_data_block_target_bytes(None)
            .build();
        let mut out = ByteBufferMut::empty();
        sess.write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut out, chunked.to_array_stream())
            .await?;
        Ok::<_, vortex_error::VortexError>(out.freeze())
    })?;
    Ok(Bytes::copy_from_slice(frozen.as_slice()))
}

#[test]
fn custom_vortex_layout_lowerer_runs_through_scan_splitter_and_host_stream_dynamic_filter()
-> VortexResult<()> {
    const ZONES: usize = 10;
    const ZONE_ROWS: usize = 256;
    const TOTAL_ROWS: usize = ZONES * ZONE_ROWS; // 2,560 rows, transformed ids `10_000..12_560`

    let session = make_session();
    let vx_bytes = write_three_col_vortex(&session, TOTAL_ROWS, ZONE_ROWS)?;
    let vxf = session.open_options().open_buffer(vx_bytes.clone())?;

    let metrics = Arc::new(CustomLowererMetrics::default());
    let mut registry = VortexLowererRegistry::with_builtins();
    registry
        .register(Arc::new(CustomTenantStructLowerer {
            file_bytes: vx_bytes.clone(),
            metrics: Arc::clone(&metrics),
        }))
        .register(Arc::new(CustomZonedDelegator {
            metrics: Arc::clone(&metrics),
        }));

    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj_id = scheduler.register(ObjectSpec {
        len: Some(vx_bytes.len() as u64),
        concurrency: 4,
        coalesce: None,
        identity: ObjectIdentity::named("custom_vx_layout"),
    });
    let driver = Arc::new(MemoryObjectDriver::new());
    driver.insert(obj_id, vx_bytes.clone());

    // Build custom-lowered `Plan` using ONLY public `VortexPlanBuilder` + `register_lowerer`!
    let mut builder = VortexPlanBuilder::new(session.clone(), obj_id).with_registry(registry);
    builder.register_lowerer(Arc::new(CustomTenantFlatLowerer {
        metrics: Arc::clone(&metrics),
    }));
    let custom_plan = builder.build(
        vxf.footer().layout(),
        vxf.segment_source(),
        Arc::clone(vxf.footer().segment_map()),
    )?;
    assert_eq!(custom_plan.row_count(), TOTAL_ROWS as u64);
    assert!(metrics.struct_lowers.load(Ordering::Relaxed) >= 11);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|e| std::process::exit(e.raw_os_error().unwrap_or(1)));

    // ========================================================================
    // 1. Distributed `Splitter` + Parallel `Scan` (`id >= 11_536` -> prunes 6 of 10 zones!)
    // ========================================================================
    let root_dt = custom_plan.dtype().clone();
    let split_filter = bound::gt_eq(bound::col("id", root_dt.clone()), bound::lit(11_536_i64));
    // Project ONLY `[FieldId(0), FieldId(2)]` — `FieldId(1)` (`unprojected_col`) must NEVER be lowered!
    let bp_split = Arc::new(Blueprint::compile(
        &root_dt,
        Some(split_filter),
        ColMask::from_indices(vec![FieldId(0), FieldId(2)]),
    )?);

    let mut splitter = Scan::splitter(Arc::clone(&custom_plan), 4)
        .with_blueprint(Arc::clone(&bp_split))
        .with_scheduler(Arc::clone(&scheduler));
    let splits = loop {
        match splitter.step()? {
            SplitProgress::Done(s) => break s,
            SplitProgress::Blocked(_) => {
                let _ = driver.drive_sync(&scheduler, 64);
            }
        }
    };
    assert_eq!(splits.len(), 4);
    let total_est_rows: u64 = splits.iter().map(|s| s.estimated_rows).sum();
    assert_eq!(
        total_est_rows, 1_024,
        "Splitter must prune 6/10 zones via CustomTenantZoneSource, leaving 4 * 256 = 1,024 rows!"
    );
    assert_eq!(
        driver.total_gets(),
        0,
        "Splitter zone pruning must issue 0 physical GETs!"
    );
    assert_eq!(
        metrics.leaf_decodes.load(Ordering::Relaxed),
        0,
        "Splitter zone pruning must execute 0 leaf decodes!"
    );

    // Scan all 4 splits via `RecordBatchStream` and verify exact transformed tenant IDs (`11_536..12_560`)!
    let mut split_ids = Vec::new();
    for sp in splits {
        let sp_scan = Arc::new(Scan::open_with_scheduler(
            sp.plan,
            ScanRequest::new(Arc::clone(&bp_split)),
            Arc::clone(&scheduler),
            OrderMode::RowOrdered,
        ));
        let batches: Vec<vortex_array::ArrayRef> = rt.block_on(async {
            let pump = SharedIoPump::new(Arc::clone(sp_scan.scheduler()), Arc::clone(&driver) as _);
            let mut st = ScanArrayStream::new(sp_scan, pump, vortex_array::dtype::DType::Null);
            let mut out = Vec::new();
            while let Some(rb) = st.next().await {
                out.push(rb?);
            }
            Ok::<_, vortex_error::VortexError>(out)
        })?;
        let mut exec_ctx = vortex_array::ExecutionCtx::new(vortex_session::VortexSession::empty());
        for rb in batches {
            let sr = rb.execute::<vortex_array::arrays::StructArray>(&mut exec_ctx)?;
            let col0 = sr
                .unmasked_field(0)
                .clone()
                .execute::<vortex_array::arrays::PrimitiveArray>(&mut exec_ctx)?;
            split_ids.extend_from_slice(col0.as_slice::<i64>());
        }
    }
    let expected_split_ids: Vec<i64> = (11_536..12_560).collect();
    assert_eq!(split_ids, expected_split_ids);
    assert!(metrics.zoned_delegations.load(Ordering::Relaxed) > 0);
    assert!(metrics.flat_delegations.load(Ordering::Relaxed) > 0);

    // ========================================================================
    // 2. `host::RecordBatchStream` + Mid-Scan Vortex `DynamicExpression` over `custom_plan`
    // ========================================================================
    let gets_before_dyn = driver.object_gets(obj_id);
    let decodes_before_dyn = metrics.leaf_decodes.load(Ordering::Relaxed);

    let dyn_lo: Arc<parking_lot::Mutex<Option<vortex_array::scalar::ScalarValue>>> =
        Arc::new(parking_lot::Mutex::new(None));
    let dyn_hi: Arc<parking_lot::Mutex<Option<vortex_array::scalar::ScalarValue>>> =
        Arc::new(parking_lot::Mutex::new(None));
    let dyn_lo_r = Arc::clone(&dyn_lo);
    let dyn_hi_r = Arc::clone(&dyn_hi);
    let i64_dt = DType::Primitive(vortex_array::dtype::PType::I64, Nullability::NonNullable);
    let dyn_pred = scandal::plan::and(
        scandal::plan::dynamic(
            vortex_array::scalar_fn::builtin::operators::CompareOperator::Gte,
            move || dyn_lo_r.lock().clone(),
            i64_dt.clone(),
            true,
            scandal::plan::col("id"),
        ),
        scandal::plan::dynamic(
            vortex_array::scalar_fn::builtin::operators::CompareOperator::Lte,
            move || dyn_hi_r.lock().clone(),
            i64_dt,
            true,
            scandal::plan::col("id"),
        ),
    )
    .bind(&root_dt)?;

    let bp_dyn = Arc::new(Blueprint::compile(
        &root_dt,
        Some(dyn_pred),
        ColMask::from_indices(vec![FieldId(0), FieldId(2)]),
    )?);
    let dyn_scan = Arc::new(Scan::open_with_scheduler(
        custom_plan,
        ScanRequest::new(bp_dyn),
        Arc::clone(&scheduler),
        OrderMode::RowOrdered,
    ));

    let (dyn_rows, dyn_tel) = rt.block_on(async {
        let pump = SharedIoPump::new(Arc::clone(dyn_scan.scheduler()), Arc::clone(&driver) as _);
        let mut stream = ScanArrayStream::new(dyn_scan, pump, vortex_array::dtype::DType::Null);
        // Pull Batch #0 (`10_000..10_256`):
        let b0 = stream
            .next()
            .await
            .ok_or_else(|| vortex_error::vortex_err!("missing first batch"))??;
        assert_eq!(b0.len(), ZONE_ROWS);

        // Mid-scan HashJoin build finishes: publish `[10_300, 10_400]` in transformed tenant space!
        // - Zone 1 (`10_256..10_512`) overlaps -> tightened at chunk level to `101` rows (`10_300..=10_400`)!
        // - Zones `2..10` (`8/9 = 88.9% >= 80%`) -> pruned in 0 leaf I/O via `CustomTenantZoneSource`!
        *dyn_lo.lock() = Scalar::from(10_300_i64).into_value();
        *dyn_hi.lock() = Scalar::from(10_400_i64).into_value();

        let mut exec_ctx = vortex_array::ExecutionCtx::new(vortex_session::VortexSession::empty());
        let s0 = b0.execute::<vortex_array::arrays::StructArray>(&mut exec_ctx)?;
        let p0 = s0
            .unmasked_field(0)
            .clone()
            .execute::<vortex_array::arrays::PrimitiveArray>(&mut exec_ctx)?;
        let mut ids = p0.as_slice::<i64>().to_vec();
        while let Some(rb) = stream.next().await {
            let rb = rb?;
            let sr = rb.execute::<vortex_array::arrays::StructArray>(&mut exec_ctx)?;
            let pr = sr
                .unmasked_field(0)
                .clone()
                .execute::<vortex_array::arrays::PrimitiveArray>(&mut exec_ctx)?;
            ids.extend_from_slice(pr.as_slice::<i64>());
        }
        Ok::<_, vortex_error::VortexError>((ids, stream.telemetry()))
    })?;

    let dyn_phys_gets = driver.object_gets(obj_id) - gets_before_dyn;
    let dyn_leaf_decodes = metrics.leaf_decodes.load(Ordering::Relaxed) - decodes_before_dyn;

    vortex_ensure!(
        dyn_tel.zones_pruned_dynamic == 8,
        "Expected 8/9 remaining custom Vortex zones pruned dynamically, got {}",
        dyn_tel.zones_pruned_dynamic
    );
    // Only Zone 0 (`id` + `label`) and Zone 1 (`id` + `label`) = 4 physical GETs & 4 leaf decodes (out of 30 across 10 3-col zones)!
    vortex_ensure!(
        dyn_phys_gets == 4 && dyn_leaf_decodes == 4,
        "Expected exact 4 physical GETs & 4 leaf decodes (Zones 0 & 1 only, 0 on pruned Zones 2..10 & unprojected col 1), got gets={dyn_phys_gets}, decodes={dyn_leaf_decodes}"
    );
    assert_eq!(dyn_rows.len(), ZONE_ROWS + 101);
    assert_eq!(dyn_rows[0], 10_000);
    assert_eq!(dyn_rows[ZONE_ROWS], 10_300);
    assert_eq!(dyn_rows.last().copied(), Some(10_400));

    Ok(())
}
