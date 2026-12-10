use std::num::NonZeroU32;
use std::sync::Arc;
use std::task::Poll;

use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    ConstantArray, PrimitiveArray, StructArray, VarBinViewArray, VariantArray,
};
use vortex_array::dtype::{DType, FieldNames, FieldPath, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_buffer::{ByteBuffer, ByteBufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::{col, gt, gt_eq, lit, pack};
use vortex_file::{OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_functions::expr::variant_get;
use vortex_functions::variant_get::VariantPath;
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::RuntimeSessionExt;
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
use vortex_layout::layouts::file_stats::FileStats;
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex_layout::layouts::table::TableStrategy;
use vortex_layout::layouts::variant::Variant;
use vortex_layout::layouts::zoned::Zoned;
use vortex_layout::layouts::zoned::writer::{ZonedLayoutOptions, ZonedStrategy, default_zone_maps};
use vortex_session::VortexSession;

use scandal::compile::Blueprint;
use scandal::io::{ByteRead, IoLimits, IoScheduler, ObjectSpec};
use scandal::plan::{
    AggRequest, ColMask, Emit, FieldMask, IoCx, NumericalAggregateOpts, Plan, ScanQuery, ZoneMask,
};
use scandal::scan::{OrderMode, Progress, Scan};

use crate::{VortexPlanBuilder, VortexZonePruner, layout_ids};

use super::{ObjectStoreIoPump, make_vortex_session, slice_in_memory_read};

/// Collects all segment byte ranges `[offset, offset + length)` reachable beneath `layout`.
fn collect_layout_byte_ranges(
    layout: &LayoutRef,
    segment_map: &[vortex_file::SegmentSpec],
    out: &mut Vec<(u64, u64)>,
) -> VortexResult<()> {
    for seg_id in layout.segment_ids() {
        let idx = usize::try_from(*seg_id).unwrap_or(usize::MAX);
        if let Some(spec) = segment_map.get(idx) {
            out.push((
                spec.offset,
                spec.offset.saturating_add(u64::from(spec.length)),
            ));
        }
    }
    for child in layout.children()? {
        collect_layout_byte_ranges(&child, segment_map, out)?;
    }
    Ok(())
}

fn ranges_overlap(a: (u64, u64), b: (u64, u64)) -> bool {
    a.0 < b.1 && b.0 < a.1
}

/// Drives a `Scan` in memory while recording every physical byte range read from storage.
fn drive_scan_recording_reads(
    plan: Arc<Plan>,
    blueprint: Arc<Blueprint>,
    scheduler: Arc<IoScheduler>,
    file_bytes: &ByteBuffer,
    session: &VortexSession,
) -> VortexResult<(Vec<ArrayRef>, Vec<(u64, u64)>)> {
    let scan =
        Scan::open_with_scheduler(plan, blueprint, Arc::clone(&scheduler), OrderMode::RowOrdered)
            .with_session(session.clone());
    let mut worker = scan.worker();
    let mut batches = Vec::new();
    let mut read_ranges = Vec::new();
    let total_len = u64::try_from(file_bytes.len()).unwrap_or(u64::MAX);

    for _ in 0..4096_u64 {
        match worker.step()? {
            Progress::Batch(arr) => batches.push(arr),
            Progress::Yield => {}
            Progress::Blocked(_) => {
                let mut reads = Vec::new();
                scheduler.take_reads(usize::MAX, &mut reads);
                if reads.is_empty() {
                    vortex_bail!("worker blocked with 0 queued PhysicalReads");
                }
                for read in reads {
                    match read.read {
                        ByteRead::Range { offset, len, .. } => {
                            read_ranges.push((offset, offset.saturating_add(u64::from(len))));
                        }
                        ByteRead::Suffix { len } => {
                            let actual = u64::from(len).min(total_len);
                            read_ranges.push((total_len - actual, total_len));
                        }
                    }
                    let res = slice_in_memory_read(file_bytes, total_len, &read.read);
                    scheduler.complete(read.id, res);
                }
            }
            Progress::Done => return Ok((batches, read_ranges)),
        }
    }
    vortex_bail!("Scan did not finish within 4096 steps")
}

/// Synchronously drives an async `IoCx` future against an in-memory Vortex file buffer.
fn run_sans_io_future<T, F>(
    scheduler: &IoScheduler,
    file_bytes: &ByteBuffer,
    fut: F,
) -> VortexResult<T>
where
    F: std::future::Future<Output = VortexResult<T>>,
{
    let mut fut = std::pin::pin!(fut);
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    for _ in 0..1024_u64 {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(res) => return res,
            Poll::Pending => {
                let pumped = ObjectStoreIoPump::pump_in_memory(scheduler, file_bytes);
                if pumped == 0 {
                    vortex_bail!("sans-IO future blocked with 0 queued PhysicalReads");
                }
            }
        }
    }
    vortex_bail!("sans-IO future did not finish within 1024 polls")
}

#[test]
fn file_stats_lowerer_prunes_falsified_and_folds_zero_io_aggregates() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        let ids: Vec<i64> = (10..26).collect();
        let vals: Vec<i64> = (100..116).collect();
        let table = StructArray::from_fields(&[
            ("id", PrimitiveArray::from_iter(ids).into_array()),
            ("val", PrimitiveArray::from_iter(vals).into_array()),
        ])?
        .into_array();

        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .exclude_legacy_statistics()
            .with_file_stats_layout()
            .write(&mut buf, table.to_array_stream())
            .await?;
        let file_bytes = buf.freeze();

        let opened = session.open_options().open_buffer(file_bytes.clone())?;
        let footer = opened.footer();
        assert!(footer.statistics().is_none());
        assert_eq!(footer.layout().encoding_id(), layout_ids::file_stats());

        // 1. `splits.rs` unwraps `vortex.file_stats` cleanly (single-chunk file returns `None` without erroring).
        let _windows = VortexPlanBuilder::natural_chunk_windows_for_cols(footer.layout(), None)?;

        // 2. Open via sans-IO `VortexPlanBuilder`: root must lower to `Plan::Indexed` (FileStats).
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let total_len = u64::try_from(file_bytes.len()).unwrap_or(u64::MAX);
        let obj_id = scheduler.register(ObjectSpec::nvme("file-stats-test", Some(total_len)));
        let builder = VortexPlanBuilder::new(session.clone(), obj_id);
        let (opened_footer, plan) = run_sans_io_future(&scheduler, &file_bytes, async {
            let scope = scheduler.scope();
            let mut io_sess = scheduler.session(&scope);
            let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&scope));
            builder.open_sans_io(Some(total_len), &mut io_cx).await
        })?;
        assert_eq!(
            opened_footer.layout().encoding_id(),
            layout_ids::file_stats()
        );

        let Plan::Indexed { ref evidence, .. } = *plan else {
            vortex_bail!("Expected root Plan::Indexed from FileStatsLowerer, got {plan:?}");
        };

        // 3. Whole-file 0-leaf-I/O `COUNT(*)`, `MIN(id)`, `MAX(id)` via `VortexFileStatsSource`.
        let root_dtype = plan.dtype().clone();
        let req_count = AggRequest::row_count();
        let req_min = AggRequest::expr(
            col("id").bind(&root_dtype)?,
            Min.bind(NumericalAggregateOpts::skip_nans()),
        );
        let req_max = AggRequest::expr(
            col("id").bind(&root_dtype)?,
            Max.bind(NumericalAggregateOpts::skip_nans()),
        );
        let zm = ZoneMask { live: vec![true] };
        let (c_res, min_res, max_res) = run_sans_io_future(&scheduler, &file_bytes, async {
            let scope = scheduler.scope();
            let mut io_sess = scheduler.session(&scope);
            let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&scope));
            let c = evidence.eval_aggregate(&req_count, &zm, &mut io_cx).await?;
            let mn = evidence.eval_aggregate(&req_min, &zm, &mut io_cx).await?;
            let mx = evidence.eval_aggregate(&req_max, &zm, &mut io_cx).await?;
            Ok((c, mn, mx))
        })?;
        assert_eq!(
            c_res[0].as_ref().and_then(|s| s.as_primitive().as_::<u64>()),
            Some(16)
        );
        assert_eq!(
            min_res[0]
                .as_ref()
                .and_then(|s| s.as_primitive().as_::<i64>()),
            Some(10)
        );
        assert_eq!(
            max_res[0]
                .as_ref()
                .and_then(|s| s.as_primitive().as_::<i64>()),
            Some(25)
        );

        // 4. `VortexZonePruner` falsifies `id > 1000` via Tier 1b `FileStatsLayout` and keeps `id >= 10`.
        let falsified_bp = Blueprint::compile(
            &root_dtype,
            Some(gt(col("id"), lit(1000_i64)).bind(&root_dtype)?),
            ColMask::all(),
        )?;
        let surviving_bp = Blueprint::compile(
            &root_dtype,
            Some(gt_eq(col("id"), lit(10_i64)).bind(&root_dtype)?),
            ColMask::all(),
        )?;
        let preloaded = FxHashMap::default();
        let falsified_wins = run_sans_io_future(&scheduler, &file_bytes, async {
            let scope = scheduler.scope();
            let mut io_sess = scheduler.session(&scope);
            let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&scope));
            VortexZonePruner::prune_windows(
                &opened_footer,
                &falsified_bp.conjuncts,
                &preloaded,
                obj_id,
                &session,
                &mut io_cx,
            )
            .await
        })?;
        assert!(
            falsified_wins.is_empty(),
            "Expected FileStatsLayout Tier 1b to falsify id > 1000, got {falsified_wins:?}"
        );
        let surviving_wins = run_sans_io_future(&scheduler, &file_bytes, async {
            let scope = scheduler.scope();
            let mut io_sess = scheduler.session(&scope);
            let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&scope));
            VortexZonePruner::prune_windows(
                &opened_footer,
                &surviving_bp.conjuncts,
                &preloaded,
                obj_id,
                &session,
                &mut io_cx,
            )
            .await
        })?;
        assert_eq!(surviving_wins, vec![0..16]);

        // 5. Full scan reads all 16 rows cleanly through `FileStatsLowerer`.
        let bp = Arc::new(Blueprint::compile(&root_dtype, None, ColMask::all())?);
        let (batches, _) = drive_scan_recording_reads(plan, bp, scheduler, &file_bytes, &session)?;
        let total_rows: usize = batches.iter().map(|b| b.len()).sum();
        assert_eq!(total_rows, 16);
        Ok(())
    })
}

#[test]
fn zoned_v2_multi_zone_map_layers_whole_col_outside_fine_grained() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        let xs: Vec<i64> = (0..16).collect();
        let ys: Vec<i64> = (1000..1016).collect();
        let table = StructArray::from_fields(&[
            ("x", PrimitiveArray::from_iter(xs).into_array()),
            ("y", PrimitiveArray::from_iter(ys).into_array()),
        ])?
        .into_array();

        // Configure TWO zone maps per column: fine-grained (zone_len=4) + whole-column (zone_len=16).
        let two_zone_maps = |dtype: &DType| {
            let fine = NonZeroU32::new(4).map_or(NonZeroU32::MIN, |z| z);
            let whole = NonZeroU32::new(16).map_or(NonZeroU32::MIN, |z| z);
            let mut zms = default_zone_maps(dtype, fine);
            zms.extend(default_zone_maps(dtype, whole));
            zms
        };
        let zoned = ZonedStrategy::new(
            ChunkedLayoutStrategy::new(FlatLayoutStrategy::default()),
            FlatLayoutStrategy::default(),
            ZonedLayoutOptions::default().override_type_zone_maps_with(two_zone_maps),
        );
        let table_strategy = Arc::new(TableStrategy::new(
            Arc::new(FlatLayoutStrategy::default()),
            Arc::new(zoned),
        ));

        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(table_strategy)
            .write(&mut buf, table.to_array_stream())
            .await?;
        let file_bytes = buf.freeze();

        let opened = session.open_options().open_buffer(file_bytes.clone())?;
        let footer = opened.footer();
        let x_layout = footer
            .layout()
            .slot(1)?
            .ok_or_else(|| vortex_err!("missing x slot"))?;
        assert!(
            x_layout.encoding_id() == layout_ids::zoned()
                || x_layout.encoding_id() == layout_ids::zoned_v2()
        );
        let zoned_ref = x_layout
            .as_opt::<Zoned>()
            .ok_or_else(|| vortex_err!("x slot should be Zoned"))?;
        assert_eq!(zoned_ref.zone_maps().len(), 2);

        // 1. `VortexZonePruner` picks the finest-grained zone map (zone_len=4) and prunes zones 0..3.
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let total_len = u64::try_from(file_bytes.len()).unwrap_or(u64::MAX);
        let obj_id = scheduler.register(ObjectSpec::nvme("zoned-v2-test", Some(total_len)));
        let builder = VortexPlanBuilder::new(session.clone(), obj_id);
        let (opened_footer, plan) = run_sans_io_future(&scheduler, &file_bytes, async {
            let scope = scheduler.scope();
            let mut io_sess = scheduler.session(&scope);
            let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&scope));
            builder.open_sans_io(Some(total_len), &mut io_cx).await
        })?;

        let root_dtype = plan.dtype().clone();
        let pred = gt_eq(col("x"), lit(12_i64)).bind(&root_dtype)?;
        let bp = Arc::new(Blueprint::compile(&root_dtype, Some(pred), ColMask::all())?);
        let preloaded = FxHashMap::default();
        let pruned_wins = run_sans_io_future(&scheduler, &file_bytes, async {
            let scope = scheduler.scope();
            let mut io_sess = scheduler.session(&scope);
            let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&scope));
            VortexZonePruner::prune_windows(
                &opened_footer,
                &bp.conjuncts,
                &preloaded,
                obj_id,
                &session,
                &mut io_cx,
            )
            .await
        })?;
        assert_eq!(pruned_wins, vec![12..16]);

        // 2. Lowered plan layers whole-column `Plan::Indexed` (1 zone) outside fine-grained (4 zones).
        let mut cur = &plan;
        while let Plan::Indexed { data, .. } = cur.as_ref() {
            cur = data;
        }
        let Plan::Struct { ref fields, .. } = **cur else {
            vortex_bail!("expected Plan::Struct root, got {plan:?}");
        };
        let lowered_cols = fields.fields(&[FieldMask::Prefix(FieldPath::from_name("x"))])?;
        let (_, x_plan) = lowered_cols
            .first()
            .ok_or_else(|| vortex_err!("missing field x"))?;
        let Plan::Indexed {
            data: ref inner_indexed,
            evidence: ref outer_ev,
        } = **x_plan
        else {
            vortex_bail!("expected outer Plan::Indexed on column x");
        };
        let Plan::Indexed {
            evidence: ref inner_ev,
            ..
        } = **inner_indexed
        else {
            vortex_bail!("expected inner Plan::Indexed on column x");
        };
        assert_eq!(outer_ev.zone_bounds().len(), 1);
        assert_eq!(inner_ev.zone_bounds().len(), 4);

        // 3. Scanning with filter `x >= 12` evaluates both layers, prunes zones 0..2, returns 4 rows.
        let (batches, _) = drive_scan_recording_reads(plan, bp, scheduler, &file_bytes, &session)?;
        let mut got_x = Vec::new();
        let mut exec_ctx = session.create_execution_ctx();
        for batch in batches {
            let st = batch.execute::<StructArray>(&mut exec_ctx)?;
            let x_col = st
                .unmasked_field_by_name("x")?
                .clone()
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            for i in 0..x_col.len() {
                let sc = x_col.execute_scalar(i, &mut exec_ctx)?;
                if let Some(v) = sc.as_primitive().as_::<i64>() {
                    got_x.push(v);
                }
            }
        }
        assert_eq!(got_x, vec![12, 13, 14, 15]);
        Ok(())
    })
}

#[test]
fn variant_lowerer_shredded_pruning_skips_core_and_unreferenced_fields() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        let n = 16usize;

        // Build a complete shredded Variant column `data` with 3 shredded fields (`svc`, `lat`, `big_blob`)
        // and an empty-object `core` (matching complete shredded JSON/AgentLogs files).
        let empty_obj = Scalar::struct_(
            DType::Struct(
                vortex_array::dtype::StructFields::new(FieldNames::empty(), vec![]),
                Nullability::NonNullable,
            ),
            vec![],
        );
        let core = ConstantArray::new(Scalar::variant(empty_obj), n).into_array();
        let svc_vals: Vec<&str> = (0..n)
            .map(|i| if i < 8 { "auth" } else { "billing" })
            .collect();
        let lat_vals: Vec<Option<i64>> = (0..n)
            .map(|i| Some(i64::try_from(i).unwrap_or(0) * 10))
            .collect();
        let big_vals: Vec<String> = (0..n)
            .map(|i| format!("payload_blob_{i:04}_{}", "X".repeat(256)))
            .collect();
        let shredded = StructArray::try_new(
            FieldNames::from(["svc", "lat", "big_blob"]),
            vec![
                VarBinViewArray::from_iter_str(svc_vals).into_array(),
                PrimitiveArray::from_option_iter(lat_vals).into_array(),
                VarBinViewArray::from_iter_str(big_vals.iter().map(String::as_str)).into_array(),
            ],
            n,
            Validity::AllValid,
        )?
        .into_array();
        let variant_col = VariantArray::try_new(core, Some(shredded))?.into_array();
        let id_col = PrimitiveArray::from_iter(0_i64..16_i64).into_array();
        let table = StructArray::from_fields(&[("id", id_col), ("data", variant_col)])?.into_array();

        let zone_4 = NonZeroU32::new(4).map_or(NonZeroU32::MIN, |z| z);
        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_row_block_size(8)
            .with_data_block_target_bytes(None)
            .with_zoned(ZonedLayoutOptions::with_zone_len(zone_4))
            .build();
        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .exclude_legacy_statistics()
            .with_file_stats_layout()
            .with_strategy(strategy)
            .write(&mut buf, table.to_array_stream())
            .await?;
        let file_bytes = buf.freeze();

        let opened = session.open_options().open_buffer(file_bytes.clone())?;
        let footer = opened.footer();
        assert_eq!(footer.layout().encoding_id(), layout_ids::file_stats());

        // Locate the VariantLayout and record byte ranges of `core`, `svc`, `lat`, and `big_blob`.
        let root_struct = footer
            .layout()
            .as_opt::<FileStats>()
            .ok_or_else(|| vortex_err!("expected root FileStats"))?
            .child()?;
        let data_layout = root_struct
            .slot(2)?
            .ok_or_else(|| vortex_err!("missing data column"))?;
        assert_eq!(data_layout.encoding_id(), layout_ids::variant());
        let variant_layout = data_layout
            .as_opt::<Variant>()
            .ok_or_else(|| vortex_err!("data column should be Variant"))?;
        assert!(variant_layout.is_complete());

        let core_layout = variant_layout
            .slot(1)?
            .ok_or_else(|| vortex_err!("missing core slot"))?;
        let shredded_outer = variant_layout
            .slot(2)?
            .ok_or_else(|| vortex_err!("missing shredded slot"))?;
        let shredded_struct = if let Some(fs) = shredded_outer.as_opt::<FileStats>() {
            fs.child()?
        } else {
            shredded_outer
        };
        let svc_layout = shredded_struct
            .slot(1)?
            .ok_or_else(|| vortex_err!("missing shredded svc slot"))?;
        let big_blob_layout = shredded_struct
            .slot(3)?
            .ok_or_else(|| vortex_err!("missing shredded big_blob slot"))?;

        let mut core_ranges = Vec::new();
        let mut svc_ranges = Vec::new();
        let mut big_blob_ranges = Vec::new();
        collect_layout_byte_ranges(&core_layout, footer.segment_map(), &mut core_ranges)?;
        collect_layout_byte_ranges(&svc_layout, footer.segment_map(), &mut svc_ranges)?;
        collect_layout_byte_ranges(&big_blob_layout, footer.segment_map(), &mut big_blob_ranges)?;
        assert!(!core_ranges.is_empty());
        assert!(!big_blob_ranges.is_empty());

        // 1. `splits.rs` descends through `vortex.file_stats` -> `Struct` -> `vortex.variant` and finds the 2x8-row chunks!
        let windows = VortexPlanBuilder::natural_chunk_windows_for_cols(footer.layout(), None)?;
        assert_eq!(windows, Some(vec![0..8, 8..16]));

        // 2. Open with a `ScanQuery` referencing ONLY `variant_get(data, "$.lat", i64) >= 120`.
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let total_len = u64::try_from(file_bytes.len()).unwrap_or(u64::MAX);
        let obj_id = scheduler.register(ObjectSpec::nvme("variant-test", Some(total_len)));
        let root_dtype = footer.layout().dtype().clone();

        let lat_expr = variant_get(
            col("data"),
            VariantPath::field("lat"),
            Some(DType::Primitive(PType::I64, Nullability::Nullable)),
        );
        let filter_bound = gt_eq(lat_expr.clone(), lit(120_i64)).bind(&root_dtype)?;
        let out_bound =
            pack([("lat", lat_expr.clone())], Nullability::NonNullable).bind(&root_dtype)?;
        let scan_query = ScanQuery::new(
            vec![filter_bound.clone()],
            Some(Emit::Project(out_bound.clone())),
            vec![],
        );

        let builder =
            VortexPlanBuilder::new(session.clone(), obj_id).with_scan_query(Some(Arc::new(scan_query)));
        let (opened_footer, plan) = run_sans_io_future(&scheduler, &file_bytes, async {
            let scope = scheduler.scope();
            let mut io_sess = scheduler.session(&scope);
            let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&scope));
            builder.open_sans_io(Some(total_len), &mut io_cx).await
        })?;

        // 3. `VortexZonePruner` falsifies impossible shredded `VariantGet` via Tier 1b FileStatsLayout!
        let impossible_bp = Blueprint::compile(
            &root_dtype,
            Some(gt(lat_expr.clone(), lit(9999_i64)).bind(&root_dtype)?),
            ColMask::all(),
        )?;
        let preloaded = FxHashMap::default();
        let falsified = run_sans_io_future(&scheduler, &file_bytes, async {
            let scope = scheduler.scope();
            let mut io_sess = scheduler.session(&scope);
            let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&scope));
            VortexZonePruner::prune_windows(
                &opened_footer,
                &impossible_bp.conjuncts,
                &preloaded,
                obj_id,
                &session,
                &mut io_cx,
            )
            .await
        })?;
        assert!(
            falsified.is_empty(),
            "Expected shredded Variant FileStatsLayout to falsify lat > 9999"
        );

        // 4. `VortexFileStatsSource` folds `MIN(variant_get(data, "$.lat"))` & `MAX` & `COUNT` in 0 leaf I/O!
        let Plan::Indexed { ref evidence, .. } = *plan else {
            vortex_bail!("expected root Plan::Indexed from FileStatsLowerer");
        };
        let lat_bound = lat_expr.bind(&root_dtype)?;
        let req_min = AggRequest::expr(
            lat_bound.clone(),
            Min.bind(NumericalAggregateOpts::skip_nans()),
        );
        let req_max = AggRequest::expr(
            lat_bound.clone(),
            Max.bind(NumericalAggregateOpts::skip_nans()),
        );
        let req_cnt = AggRequest::expr(lat_bound, Count.bind(NumericalAggregateOpts::skip_nans()));
        let zm = ZoneMask { live: vec![true] };
        let (mn, mx, cnt) = run_sans_io_future(&scheduler, &file_bytes, async {
            let scope = scheduler.scope();
            let mut io_sess = scheduler.session(&scope);
            let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&scope));
            let mn = evidence.eval_aggregate(&req_min, &zm, &mut io_cx).await?;
            let mx = evidence.eval_aggregate(&req_max, &zm, &mut io_cx).await?;
            let cnt = evidence.eval_aggregate(&req_cnt, &zm, &mut io_cx).await?;
            Ok((mn, mx, cnt))
        })?;
        assert_eq!(
            mn[0].as_ref().and_then(|s| s.as_primitive().as_::<i64>()),
            Some(0)
        );
        assert_eq!(
            mx[0].as_ref().and_then(|s| s.as_primitive().as_::<i64>()),
            Some(150)
        );
        assert_eq!(
            cnt[0].as_ref().and_then(|s| s.as_primitive().as_::<u64>()),
            Some(16)
        );

        // 5. Execute the shredded-only scan and assert ZERO bytes read from `core`, `svc`, or `big_blob`!
        let bp = Arc::new(Blueprint::compile_emit_with_session(
            Some(filter_bound),
            Emit::Project(out_bound),
            &session,
        ));
        let (batches, read_ranges) =
            drive_scan_recording_reads(plan, bp, scheduler, &file_bytes, &session)?;

        for &r in &read_ranges {
            assert!(
                !core_ranges.iter().any(|&c| ranges_overlap(r, c)),
                "VariantLowerer must NOT read core segment {core_ranges:?} when only shredded lat is queried (read {r:?})"
            );
            assert!(
                !svc_ranges.iter().any(|&s| ranges_overlap(r, s)),
                "VariantLowerer must NOT read unreferenced shredded svc segment {svc_ranges:?} (read {r:?})"
            );
            assert!(
                !big_blob_ranges.iter().any(|&b| ranges_overlap(r, b)),
                "VariantLowerer must NOT read unreferenced shredded big_blob segment {big_blob_ranges:?} (read {r:?})"
            );
        }

        let mut got_lats = Vec::new();
        let mut exec_ctx = session.create_execution_ctx();
        for batch in batches {
            let st = batch.execute::<StructArray>(&mut exec_ctx)?;
            let lat_col = st
                .unmasked_field_by_name("lat")?
                .clone()
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            for i in 0..lat_col.len() {
                let sc = lat_col.execute_scalar(i, &mut exec_ctx)?;
                if let Some(v) = sc.as_primitive().as_::<i64>() {
                    got_lats.push(v);
                }
            }
        }
        assert_eq!(got_lats, vec![120, 130, 140, 150]);

        // 6. Full Variant scan (no `ScanQuery`) reads all 16 rows cleanly.
        let full_sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let full_obj = full_sched.register(ObjectSpec::nvme("variant-full-test", Some(total_len)));
        let full_builder = VortexPlanBuilder::new(session.clone(), full_obj);
        let (_, full_plan) = run_sans_io_future(&full_sched, &file_bytes, async {
            let scope = full_sched.scope();
            let mut io_sess = full_sched.session(&scope);
            let mut io_cx = IoCx::new(&full_sched, &mut io_sess, Some(&scope));
            full_builder.open_sans_io(Some(total_len), &mut io_cx).await
        })?;
        let full_bp = Arc::new(Blueprint::compile(&root_dtype, None, ColMask::all())?);
        let (full_batches, _) =
            drive_scan_recording_reads(full_plan, full_bp, full_sched, &file_bytes, &session)?;
        let full_rows: usize = full_batches.iter().map(|b| b.len()).sum();
        assert_eq!(full_rows, n);

        Ok(())
    })
}
