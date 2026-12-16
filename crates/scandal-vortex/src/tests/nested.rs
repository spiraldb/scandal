use std::ops::Range;
use std::sync::Arc;

use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    List, ListArray, PrimitiveArray, RunEnd, Struct, StructArray, VarBinViewArray,
};
use vortex_array::dtype::{FieldPath, Nullability};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_buffer::ByteBufferMut;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::{col, get_item, gt_eq, lit, lt, pack, var};
use vortex_file::{OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::RuntimeSessionExt;
use vortex_layout::LayoutStrategy;
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex_layout::layouts::list::writer::ListLayoutStrategy;
use vortex_layout::layouts::table::TableStrategy;

use scandal::io::{ByteRead, IoLimits, IoRequest, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::kernel::RowSet;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    Emit, Field, FieldMask, FieldMaskOps, Lambda, PartitionSequence, Plan, UnnestNullHandling,
    UnnestSpec, list_transform,
};

use crate::{VortexLowerCx, VortexPlanBuilder, VortexSharedState, WindowSelection};

use super::{ObjectStoreIoPump, make_vortex_session, slice_in_memory_read};
use scandal::operator::scan::ScanRequest;

/// Deep nested `StructLayout` leaf pruning via `&[FieldMask]`.
///
/// Schema: `Struct { user: Struct { address: Struct { zip: i32, street: Utf8, city: Utf8 }, bio: Utf8 }, payload: i64 }`.
/// Projects `[FieldMask::Exact(FieldPath(["user", "address", "zip"]))]` with `coalesce: None`,
/// asserting **0 physical I/O reads** overlap `street`, `city`, `bio`, or `payload` data segments,
/// and verifying exact pruned nested `StructArray` `{ user: { address: { zip } } }` output!
#[test]
fn nested_field_mask_prunes_unreferenced_vortex_struct_leaves_with_zero_io() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        let n = 512_i32;

        let zip = PrimitiveArray::from_iter((0..n).map(|i| 90_000 + (i * 7))).into_array();
        let street =
            VarBinViewArray::from_iter_str((0..n).map(|i| format!("street_padding_block_{i:064}")))
                .into_array();
        let city =
            VarBinViewArray::from_iter_str((0..n).map(|i| format!("city_padding_block_{i:064}")))
                .into_array();
        let address =
            StructArray::from_fields(&[("zip", zip), ("street", street), ("city", city)])?
                .into_array();
        let bio = VarBinViewArray::from_iter_str(
            (0..n).map(|i| format!("biography_heavy_column_{i:064}")),
        )
        .into_array();
        let user = StructArray::from_fields(&[("address", address), ("bio", bio)])?.into_array();
        let payload =
            PrimitiveArray::from_iter((0..i64::from(n)).map(|i| i * 1_000_000)).into_array();
        let root = StructArray::from_fields(&[("user", user), ("payload", payload)])?.into_array();

        let mut out = ByteBufferMut::empty();
        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_row_block_size(256)
            .with_data_block_target_bytes(None)
            .build();
        session
            .write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut out, root.to_array_stream())
            .await?;
        let file_bytes = out.freeze();

        let vxf = session.open_options().open_buffer(file_bytes.clone())?;
        let layout = Arc::clone(vxf.footer().layout());
        let segment_map = Arc::clone(vxf.footer().segment_map());
        let segments = vxf.segment_source();

        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        // Register with `coalesce: None` so every scheduled `PhysicalRead` reflects exact leaf segment ranges!
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("vx-nested-field-mask"),
            16,
            None,
            Some(file_bytes.len() as u64),
        ));

        let full_plan = VortexPlanBuilder::new(session.clone(), obj_id).build(
            &layout,
            Arc::clone(&segments),
            Arc::clone(&segment_map),
        )?;

        let collect_path_ranges = |path: FieldPath| -> VortexResult<Vec<Range<u64>>> {
            let mut reqs = Vec::new();
            collect_plan_targets(&full_plan, &[FieldMask::Exact(path)], &mut reqs)?;
            Ok(reqs
                .into_iter()
                .filter_map(|r| match r.target.read {
                    ByteRead::Range {
                        byte_offset: offset,
                        len_bytes: len,
                        ..
                    } => Some(offset..offset + u64::from(len)),
                    ByteRead::Suffix { .. } => None,
                })
                .collect())
        };

        let zip_path = FieldPath::from_name("user").push("address").push("zip");
        let zip_ranges = collect_path_ranges(zip_path.clone())?;
        assert!(!zip_ranges.is_empty());

        let mut forbidden_ranges = Vec::new();
        for forb_path in [
            FieldPath::from_name("user").push("address").push("street"),
            FieldPath::from_name("user").push("address").push("city"),
            FieldPath::from_name("user").push("bio"),
            FieldPath::from_name("payload"),
        ] {
            let r = collect_path_ranges(forb_path.clone())?;
            assert!(
                !r.is_empty(),
                "expected non-empty segment ranges for {forb_path:?}"
            );
            forbidden_ranges.extend(r);
        }

        let plan = VortexPlanBuilder::new(session.clone(), obj_id).build(
            &layout,
            segments,
            segment_map,
        )?;

        let masks = [FieldMask::Exact(zip_path)];
        let request = ScanRequest::project_masks(plan.dtype(), None, &masks)?;
        assert_eq!(
            request
                .input_masks()
                .total_cols
                .to_field_masks(plan.dtype()),
            masks
        );

        let scan = Scan::open_with_scheduler(
            plan,
            request,
            Arc::clone(&scheduler),
            ScanOrder::RowOrdered,
        )?;
        let mut worker = scan.worker();
        let mut read_ranges = Vec::new();
        let mut batches = Vec::new();

        for _ in 0..1024_u64 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(arr) => batches.push(arr),
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => {
                    let mut reads = Vec::new();
                    scheduler.take_reads(64, &mut reads);
                    for rd in reads {
                        if let ByteRead::Range {
                            byte_offset: offset,
                            len_bytes: len,
                            ..
                        } = rd.read
                        {
                            read_ranges.push(offset..offset + u64::from(len));
                        }
                        let res =
                            slice_in_memory_read(&file_bytes, file_bytes.len() as u64, &rd.read);
                        scheduler.complete(rd.id, res);
                    }
                }
                ScanWorkerProgress::Done => break,
            }
        }

        assert!(
            !read_ranges.is_empty(),
            "expected physical segment read for user.address.zip"
        );
        for rd in &read_ranges {
            for forb in &forbidden_ranges {
                let overlaps = rd.start < forb.end && forb.start < rd.end;
                assert!(
                    !overlaps,
                    "Projected user.address.zip MUST issue 0 I/O reads on unreferenced sibling leaves! read={rd:?} overlapped forbidden={forb:?}"
                );
            }
        }

        // Verify output schema & values: `Struct { user: Struct { address: Struct { zip: i32 } } }`!
        let total_rows: usize = batches.iter().map(ArrayRef::len).sum();
        assert_eq!(total_rows, usize::try_from(n).unwrap_or(0));

        let mut actual_zips = Vec::with_capacity(total_rows);
        let mut exec_ctx = session.create_execution_ctx();
        for batch in &batches {
            let root_sf = batch
                .dtype()
                .as_struct_fields_opt()
                .ok_or_else(|| vortex_err!("expected root Struct"))?;
            assert_eq!(root_sf.nfields(), 1);
            assert_eq!(root_sf.field_name(0).map(AsRef::as_ref), Some("user"));

            let root_st = batch
                .as_opt::<Struct>()
                .ok_or_else(|| vortex_err!("expected StructArray"))?;
            let user_arr = root_st.unmasked_field(0);
            let user_sf = user_arr
                .dtype()
                .as_struct_fields_opt()
                .ok_or_else(|| vortex_err!("expected user Struct"))?;
            assert_eq!(user_sf.nfields(), 1);
            assert_eq!(user_sf.field_name(0).map(AsRef::as_ref), Some("address"));

            let user_st = user_arr
                .as_opt::<Struct>()
                .ok_or_else(|| vortex_err!("expected user StructArray"))?;
            let addr_arr = user_st.unmasked_field(0);
            let addr_sf = addr_arr
                .dtype()
                .as_struct_fields_opt()
                .ok_or_else(|| vortex_err!("expected address Struct"))?;
            assert_eq!(addr_sf.nfields(), 1);
            assert_eq!(addr_sf.field_name(0).map(AsRef::as_ref), Some("zip"));

            let addr_st = addr_arr
                .as_opt::<Struct>()
                .ok_or_else(|| vortex_err!("expected address StructArray"))?;
            let zip_arr = addr_st.unmasked_field(0);
            for r in 0..zip_arr.len() {
                let s = zip_arr.execute_scalar(r, &mut exec_ctx)?;
                let v = i32::try_from(&s)?;
                actual_zips.push(v);
            }
        }
        let expected_zips: Vec<i32> = (0..n).map(|i| 90_000 + (i * 7)).collect();
        assert_eq!(actual_zips, expected_zips);
        Ok(())
    })
}

#[test]
fn multi_morsel_nested_list_scan_survives_transient_cache_eviction() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        let n = 32_768_i32;
        let shipdate = PrimitiveArray::from_iter(0..n).into_array();
        let elems = StructArray::from_fields(&[
            ("l_qty", PrimitiveArray::from_iter(0..n).into_array()),
            (
                "l_price",
                PrimitiveArray::from_iter((0..n).map(|x| x * 10)).into_array(),
            ),
            (
                "l_comment",
                PrimitiveArray::from_iter((0..n).map(|x| x + 1)).into_array(),
            ),
        ])?
        .into_array();
        let offsets = PrimitiveArray::from_iter(0..=u32::try_from(n).unwrap_or(0)).into_array();
        let mut exec_ctx = session.create_execution_ctx();
        let list_arr =
            ListArray::try_new(elems, offsets, Validity::NonNullable, &mut exec_ctx)?.into_array();
        let root =
            StructArray::from_fields(&[("l_shipdate", shipdate), ("lineitem_data", list_arr)])?
                .into_array();

        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_row_block_size(8_192)
            .with_data_block_target_bytes(None)
            .build();
        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut buf, root.to_array_stream())
            .await?;
        let file_bytes = buf.freeze();
        let vxf = session.open_options().open_buffer(file_bytes.clone())?;
        let root_dt = vxf.dtype().clone();

        let filter = lt(col("l_shipdate"), lit(25_000_i32)).bind(&root_dt)?;
        let lambda = Lambda::new(
            ["x"],
            pack(
                [
                    ("l_qty", get_item("l_qty", var("x"))),
                    ("l_price", get_item("l_price", var("x"))),
                ],
                Nullability::NonNullable,
            ),
        )?;
        let proj = pack(
            [(
                "lineitem_data",
                list_transform(col("lineitem_data"), lambda),
            )],
            Nullability::NonNullable,
        )
        .bind(&root_dt)?;
        let qplan = ScanRequest::new_with_session(Some(filter), Emit::Project(proj), &session);

        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::nvme(
            "vx-tpch-nested-q1-evict",
            Some(file_bytes.len() as u64),
        ));
        let shared_state = Arc::new(
            VortexSharedState::new()
                .with_defer_canonical(true)
                .with_max_morsel_rows(Some(8_192))
                .with_decoded_segment_budget_bytes(192 * 1024),
        );
        let plan = VortexLowerCx::for_footer(vxf.footer(), &session, vxf.segment_source(), obj_id)
            .lower_selected(
                vxf.footer().layout(),
                qplan
                    .for_expansion(scandal::compile::EvidenceEvaluator::default_session())
                    .demand_for(vxf.footer().dtype()),
                None,
                WindowSelection::All,
                Arc::clone(&shared_state),
            )?;

        let scan = Scan::builder_with_scheduler(
            plan,
            qplan,
            Arc::clone(&scheduler),
            ScanOrder::Unordered,
        )?
        .with_session(session.clone())
        .with_expected_workers(4)
        .start();

        let mut workers: Vec<_> = (0..4).map(|_| scan.worker()).collect();
        let mut done = [false; 4];
        let mut total_rows = 0usize;
        let mut synthetic_seg = 10_000_u32;

        while !done.iter().all(|&d| d) {
            let mut progressed = false;
            for (idx, w) in workers.iter_mut().enumerate() {
                if done[idx] {
                    continue;
                }
                // Force transient byte-budget evictions across shards between every worker step
                // to exercise TOCTOU resilience between `VortexFlatLeaf::reads`, `ResolveProjectLists`, and `Decode`.
                for _ in 0..8 {
                    synthetic_seg += 1;
                    shared_state
                        .decoded_segments()
                        .get_or_try_insert_with(synthetic_seg, || {
                            Ok(PrimitiveArray::from_iter(0..8_192_i32).into_array())
                        })?;
                }
                match w.step()? {
                    ScanWorkerProgress::Compute(work) => {
                        w.complete(work.execute())?;
                        progressed = true;
                    }
                    ScanWorkerProgress::Batch(b) => {
                        let st = b.as_opt::<Struct>().expect("StructArray batch");
                        assert!(
                            st.unmasked_field(0).is::<List>(),
                            "expected ListArray, got {}",
                            st.unmasked_field(0).encoding_id()
                        );
                        total_rows += b.len();
                        progressed = true;
                    }
                    ScanWorkerProgress::Yield => {
                        progressed = true;
                    }
                    ScanWorkerProgress::Blocked(_) => {}
                    ScanWorkerProgress::Done => {
                        done[idx] = true;
                        progressed = true;
                    }
                }
            }
            let pumped = ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
            if !progressed && pumped == 0 {
                vortex_bail!("stalled waiting on workers");
            }
        }

        assert_eq!(total_rows, 25_000);
        Ok(())
    })
}

#[test]
fn vortex_file_unnest_prunes_element_zones_and_preserves_run_end_parents() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        let n_orders = 4_096_i64;
        let elem_per_order = 2_i64;
        let n_elems = n_orders * elem_per_order;

        let o_orderkey = PrimitiveArray::from_iter(0..n_orders).into_array();
        let o_custkey = PrimitiveArray::from_iter((0..n_orders).map(|x| x * 10)).into_array();
        // Only the last 100 elements (`>= n_elems - 100`) have `l_discount >= 500`, so early
        // 512-row element zone blocks in `ZonedLayout` are 100% pruned!
        let l_discount = PrimitiveArray::from_iter((0..n_elems).map(|e| {
            let jitter = i32::try_from(e % 7).unwrap_or(0);
            if e >= n_elems - 100 {
                600 + jitter
            } else {
                10 + jitter
            }
        }))
        .into_array();
        let l_price = PrimitiveArray::from_iter((0..n_elems).map(|e| e * 3)).into_array();
        let l_unused = PrimitiveArray::from_iter((0..n_elems).map(|e| e + 99)).into_array();
        let elems = StructArray::from_fields(&[
            ("l_discount", l_discount),
            ("l_price", l_price),
            ("l_unused", l_unused),
        ])?
        .into_array();
        let offsets = PrimitiveArray::from_iter(
            (0..=n_orders).map(|o| u32::try_from(o * elem_per_order).unwrap_or(0)),
        )
        .into_array();
        let mut exec_ctx = session.create_execution_ctx();
        let list_arr =
            ListArray::try_new(elems, offsets, Validity::NonNullable, &mut exec_ctx)?.into_array();
        let root = StructArray::from_fields(&[
            ("o_orderkey", o_orderkey),
            ("o_custkey", o_custkey),
            ("lineitem_data", list_arr),
        ])?
        .into_array();

        // Explicitly attach `ListLayoutStrategy` with a zoned `TableStrategy` (`row_block_size = 512`)
        // on `lineitem_data` (`make_vortex_session()` has no `EditionSession`, so default
        // `WriteStrategyBuilder::from_session` would otherwise leave `use_list_layout == false`!).
        let elem_strategy = WriteStrategyBuilder::from_session(&session)
            .with_row_block_size(512)
            .with_data_block_target_bytes(None)
            .build();
        let list_writer: Arc<dyn LayoutStrategy> = Arc::new(
            ListLayoutStrategy::default()
                .with_elements(Arc::clone(&elem_strategy))
                .with_offsets(elem_strategy),
        );
        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_row_block_size(512)
            .with_data_block_target_bytes(None)
            .with_field_writer(FieldPath::from_name("lineitem_data"), list_writer)
            .build();
        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut buf, root.to_array_stream())
            .await?;
        let file_bytes = buf.freeze();
        let vxf = session.open_options().open_buffer(file_bytes.clone())?;
        let root_dt = vxf.dtype().clone();

        let list_path = FieldPath::from_name("lineitem_data");
        let elem_dt = UnnestSpec::elem_dtype(&root_dt, &list_path)?;
        let elem_filter = gt_eq(col("l_discount"), lit(500_i32)).bind(&elem_dt)?;
        let vrow_dt =
            UnnestSpec::virtual_row_dtype(&root_dt, &list_path, UnnestNullHandling::Drop)?;
        let proj = pack(
            [
                ("o_orderkey", col("o_orderkey")),
                ("l_price", get_item("l_price", col("lineitem_data"))),
            ],
            Nullability::NonNullable,
        )
        .bind(&vrow_dt)?;
        let spec = UnnestSpec::new(list_path, proj).with_element_filter(elem_filter);
        let qplan = ScanRequest::new_with_session(None, Emit::unnest(spec), &session);

        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::nvme(
            "vx-unnest-zoned",
            Some(file_bytes.len() as u64),
        ));
        let shared_state = Arc::new(
            VortexSharedState::new()
                .with_defer_canonical(true)
                .with_max_morsel_rows(Some(1_024)),
        );
        let plan = VortexLowerCx::for_footer(vxf.footer(), &session, vxf.segment_source(), obj_id)
            .lower_selected(
                vxf.footer().layout(),
                qplan
                    .for_expansion(scandal::compile::EvidenceEvaluator::default_session())
                    .demand_for(vxf.footer().dtype()),
                None,
                WindowSelection::All,
                Arc::clone(&shared_state),
            )?;

        let scan = Scan::builder_with_scheduler(
            plan,
            qplan,
            Arc::clone(&scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_session(session.clone())
        .start();

        let mut worker = scan.worker();
        let mut batches = Vec::new();
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(b) => batches.push(b),
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => {
                    if ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes) == 0 {
                        vortex_bail!("stalled waiting on I/O");
                    }
                }
                ScanWorkerProgress::Done => break,
            }
        }

        let telemetry = scan.telemetry();
        assert!(
            telemetry.static_zones_pruned > 0,
            "expected ZonedLayout inside ListLayout::elements to prune dead element zones!"
        );

        let mut total_rows = 0usize;
        let mut out_prices = Vec::new();
        for b in batches {
            let st = b.as_opt::<Struct>().expect("StructArray batch");
            assert!(
                st.unmasked_field(0).is::<RunEnd>(),
                "expected o_orderkey to stay RunEndArray, got {}",
                st.unmasked_field(0).encoding_id()
            );
            total_rows += b.len();
            let exec_st = b.execute::<StructArray>(&mut exec_ctx)?;
            out_prices.extend_from_slice(
                exec_st
                    .unmasked_field(1)
                    .clone()
                    .execute::<PrimitiveArray>(&mut exec_ctx)?
                    .as_slice::<i64>(),
            );
        }
        assert_eq!(total_rows, 100);
        let expected_prices: Vec<i64> = ((n_elems - 100)..n_elems).map(|e| e * 3).collect();
        assert_eq!(out_prices, expected_prices);
        Ok(())
    })
}

#[test]
fn nested_struct_zoned_field_retains_zone_source_and_prunes_dead_zones_at_zero_io()
-> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        let n = 4_096_i32;

        // Root field 0 is `a: Struct { f0, f1, f2, b }` where `b` is nested child index 3
        // (`FieldOrdinal(3)` != root `FieldOrdinal(0)`!) and `f0` is nested child index 0 (`FieldOrdinal(0)`).
        // Zones `0..7` (`rows 0..3_584`) have `a.b < 3_584`; only zone `7` (`3_584..4_096`)
        // satisfies `a.b >= 10_000`.
        let f0 = PrimitiveArray::from_iter((0..n).map(|i| i * 3 + 1)).into_array();
        let f1 = PrimitiveArray::from_iter((0..n).map(|i| i * 5 + 2)).into_array();
        let f2 = PrimitiveArray::from_iter((0..n).map(|i| i * 7 + 3)).into_array();
        let b = PrimitiveArray::from_iter((0..n).map(|i| if i >= 3_584 { 20_000 + i } else { i }))
            .into_array();
        let a_struct =
            StructArray::from_fields(&[("f0", f0), ("f1", f1), ("f2", f2), ("b", b)])?.into_array();
        let pad = PrimitiveArray::from_iter((0..i64::from(n)).map(|i| i * 11)).into_array();
        let root = StructArray::from_fields(&[("a", a_struct), ("pad", pad)])?.into_array();

        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_row_block_size(512)
            .with_data_block_target_bytes(None)
            .build();
        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut buf, root.to_array_stream())
            .await?;
        let file_bytes = buf.freeze();
        let vxf = session.open_options().open_buffer(file_bytes.clone())?;
        let root_dt = vxf.dtype().clone();

        let filter = gt_eq(get_item("b", col("a")), lit(10_000_i32)).bind(&root_dt)?;
        let proj = pack(
            [
                ("f0", get_item("f0", col("a"))),
                ("b", get_item("b", col("a"))),
            ],
            Nullability::NonNullable,
        )
        .bind(&root_dt)?;
        let qplan = ScanRequest::new_with_session(Some(filter), Emit::Project(proj), &session);

        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("vx-nested-struct-zoned"),
            16,
            None,
            Some(file_bytes.len() as u64),
        ));
        let shared_state = Arc::new(VortexSharedState::new().with_defer_canonical(true));
        let plan = VortexLowerCx::for_footer(vxf.footer(), &session, vxf.segment_source(), obj_id)
            .lower_selected(
                vxf.footer().layout(),
                qplan
                    .for_expansion(scandal::compile::EvidenceEvaluator::default_session())
                    .demand_for(vxf.footer().dtype()),
                None,
                WindowSelection::All,
                Arc::clone(&shared_state),
            )?;

        // Both children describe their physical zones. Only the predicate
        // on a.b can require a map read. The projection of a.f0 cannot.
        let first_win = match plan.as_ref() {
            Plan::Concat(PartitionSequence::OnDemand(seq)) => seq.partition_plan(
                0,
                Some(
                    &qplan
                        .for_expansion(scandal::compile::EvidenceEvaluator::default_session())
                        .demand_for(&root_dt),
                ),
            )?,
            other => Arc::new(other.clone()),
        };
        let Plan::Struct {
            fields: root_fields,
            ..
        } = first_win.as_ref()
        else {
            vortex_bail!("expected root Plan::Struct, got {first_win:?}");
        };
        let a_plan = root_fields
            .field_plans(&[FieldMask::Exact(FieldPath::from_name("a"))])?
            .into_iter()
            .find_map(|(idx, p)| (idx == 0).then_some(p))
            .ok_or_else(|| vortex_err!("missing root field a"))?;
        let Plan::Struct {
            fields: a_fields, ..
        } = a_plan.as_ref()
        else {
            vortex_bail!("expected nested Plan::Struct for a, got {a_plan:?}");
        };
        let nested_fields = a_fields.field_plans(&[
            FieldMask::Exact(FieldPath::from_name("f0")),
            FieldMask::Exact(FieldPath::from_name("b")),
        ])?;
        let f0_plan = nested_fields
            .iter()
            .find_map(|(idx, p)| (*idx == 0).then(|| Arc::clone(p)))
            .ok_or_else(|| vortex_err!("missing nested field a.f0"))?;
        let b_plan = nested_fields
            .iter()
            .find_map(|(idx, p)| (*idx == 3).then(|| Arc::clone(p)))
            .ok_or_else(|| vortex_err!("missing nested field a.b"))?;
        assert!(
            matches!(f0_plan.as_ref(), Plan::Zoned { .. }),
            "missing physical zones for projected field a.f0: {f0_plan:?}"
        );
        assert!(
            matches!(b_plan.as_ref(), Plan::Zoned { .. }),
            "filtered nested field a.b (child 3 under root 0) MUST retain VortexZoneSource: {b_plan:?}"
        );

        // Collect exact byte ranges of dead-zone (`chunks 0..7`) leaf data segments of `a.b`
        // and `a.f0` from the file layout so we can prove 0 bytes of dead-zone leaf I/O!
        let seg_map = vxf.footer().segment_map();
        let a_layout = vxf
            .footer()
            .layout()
            .slot(1)?
            .ok_or_else(|| vortex_err!("missing layout slot for a"))?;
        let collect_dead_chunk_ranges = |field_slot: usize| -> VortexResult<Vec<Range<u64>>> {
            let col_layout = a_layout
                .slot(field_slot)?
                .ok_or_else(|| vortex_err!("missing slot {field_slot}"))?;
            let data_layout = if col_layout.encoding_id() == crate::layout_ids::zoned() {
                col_layout
                    .slot(0)?
                    .ok_or_else(|| vortex_err!("missing zoned data slot"))?
            } else {
                col_layout
            };
            let mut ranges = Vec::new();
            if data_layout.encoding_id() == crate::layout_ids::chunked() {
                for chunk_idx in 0..7 {
                    if let Some(chunk) = data_layout.slot(chunk_idx)? {
                        for sid in chunk.segment_ids() {
                            let spec = &seg_map[usize::try_from(*sid).unwrap_or(0)];
                            if spec.length > 0 {
                                ranges.push(spec.offset..spec.offset + u64::from(spec.length));
                            }
                        }
                    }
                }
            }
            Ok(ranges)
        };
        let mut dead_leaf_ranges = collect_dead_chunk_ranges(1)?; // `a.f0` chunks 0..7
        dead_leaf_ranges.extend(collect_dead_chunk_ranges(4)?); // `a.b` chunks 0..7
        assert!(
            dead_leaf_ranges.len() >= 14,
            "expected per-zone FlatLayout chunks for a.f0 and a.b, got {}",
            dead_leaf_ranges.len()
        );

        let projected_stats = a_layout
            .slot(1)?
            .and_then(|field| field.slot(1).ok().flatten())
            .ok_or_else(|| vortex_err!("missing a.f0 zone map"))?;
        let stats_id = projected_stats
            .segment_ids()
            .first()
            .copied()
            .ok_or_else(|| vortex_err!("missing a.f0 stats segment"))?;
        let spec = &seg_map[*stats_id as usize];
        let unused_stats = spec.offset..spec.offset + u64::from(spec.length);

        // 2. Drive end-to-end `Scan` with `coalesce: None` and verify dead zones of `a.b` are
        //    pruned via `VortexZoneSource` with ZERO physical reads on dead leaf segments!
        let scan = Scan::builder_with_scheduler(
            plan,
            qplan,
            Arc::clone(&scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_session(session.clone())
        .start();
        let mut worker = scan.worker();
        let mut read_ranges = Vec::new();
        let mut batches = Vec::new();
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(arr) => batches.push(arr),
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => {
                    let mut reads = Vec::new();
                    scheduler.take_reads(64, &mut reads);
                    if reads.is_empty() {
                        vortex_bail!("stalled waiting on I/O");
                    }
                    for rd in reads {
                        if let ByteRead::Range {
                            byte_offset: offset,
                            len_bytes: len,
                            ..
                        } = rd.read
                        {
                            read_ranges.push(offset..offset + u64::from(len));
                        }
                        let res =
                            slice_in_memory_read(&file_bytes, file_bytes.len() as u64, &rd.read);
                        scheduler.complete(rd.id, res);
                    }
                }
                ScanWorkerProgress::Done => break,
            }
        }

        assert!(
            scan.telemetry().static_zones_pruned >= 7,
            "expected >= 7 dead zones of nested a.b pruned statically, got {}",
            scan.telemetry().static_zones_pruned
        );
        for rd in &read_ranges {
            assert!(
                rd.end <= unused_stats.start || rd.start >= unused_stats.end,
                "projecting a.f0 should not fetch its zone map"
            );
            for dead in &dead_leaf_ranges {
                let overlaps = rd.start < dead.end && dead.start < rd.end;
                assert!(
                    !overlaps,
                    "pruned dead zone of nested Struct field MUST issue 0 leaf I/O! read={rd:?} overlapped dead_leaf={dead:?}"
                );
            }
        }

        let mut exec_ctx = session.create_execution_ctx();
        let mut out_f0 = Vec::new();
        let mut out_b = Vec::new();
        for batch in batches {
            let st = batch.execute::<StructArray>(&mut exec_ctx)?;
            out_f0.extend_from_slice(
                st.unmasked_field(0)
                    .clone()
                    .execute::<PrimitiveArray>(&mut exec_ctx)?
                    .as_slice::<i32>(),
            );
            out_b.extend_from_slice(
                st.unmasked_field(1)
                    .clone()
                    .execute::<PrimitiveArray>(&mut exec_ctx)?
                    .as_slice::<i32>(),
            );
        }
        let expected_f0: Vec<i32> = (3_584..n).map(|i| i * 3 + 1).collect();
        let expected_b: Vec<i32> = (3_584..n).map(|i| 20_000 + i).collect();
        assert_eq!(out_f0, expected_f0);
        assert_eq!(out_b, expected_b);
        Ok(())
    })
}

#[test]
fn in_list_elements_partial_span_retains_raw_segment_for_single_physical_read() -> VortexResult<()>
{
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        let n_parents = 4_096_i32;
        let elem_per_parent = 2_i32;
        let n_elems = n_parents * elem_per_parent;

        let ids = PrimitiveArray::from_iter(0..n_parents).into_array();
        let elems = StructArray::from_fields(&[
            ("x", PrimitiveArray::from_iter(0..n_elems).into_array()),
            (
                "y",
                PrimitiveArray::from_iter((0..n_elems).map(|e| e * 10)).into_array(),
            ),
        ])?
        .into_array();
        let offsets = PrimitiveArray::from_iter(
            (0..=n_parents).map(|p| u32::try_from(p * elem_per_parent).unwrap_or(0)),
        )
        .into_array();
        let mut exec_ctx = session.create_execution_ctx();
        let list_arr =
            ListArray::try_new(elems, offsets, Validity::NonNullable, &mut exec_ctx)?.into_array();
        let root = StructArray::from_fields(&[("id", ids), ("items", list_arr)])?.into_array();

        // Write `items` (`List<Struct { x, y }>`, matching `tpch-nested`) using
        // `ListLayoutStrategy` with `TableStrategy(FlatLayoutStrategy)` on `elements` so `x`
        // and `y` are each a single `8,192`-element `FlatLayout` segment (`cache_segment == false`,
        // `in_list_elements == true`, `row_count == full_row_count == 8_192`).
        let flat_strat: Arc<dyn LayoutStrategy> = Arc::new(FlatLayoutStrategy::default());
        let elem_table_strat: Arc<dyn LayoutStrategy> = Arc::new(TableStrategy::new(
            Arc::clone(&flat_strat),
            Arc::clone(&flat_strat),
        ));
        let list_writer: Arc<dyn LayoutStrategy> = Arc::new(
            ListLayoutStrategy::default()
                .with_elements(elem_table_strat)
                .with_offsets(flat_strat),
        );
        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_row_block_size(1_024)
            .with_data_block_target_bytes(None)
            .with_field_writer(FieldPath::from_name("items"), list_writer)
            .build();
        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut buf, root.to_array_stream())
            .await?;
        let file_bytes = buf.freeze();
        let vxf = session.open_options().open_buffer(file_bytes.clone())?;
        let root_dt = vxf.dtype().clone();

        let lambda = Lambda::new(
            ["elem"],
            pack(
                [("x", get_item("x", var("elem")))],
                Nullability::NonNullable,
            ),
        )?;
        let proj = pack(
            [("items", list_transform(col("items"), lambda))],
            Nullability::NonNullable,
        )
        .bind(&root_dt)?;
        let qplan = ScanRequest::new_with_session(None, Emit::Project(proj), &session);

        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("vx-list-elem-retain"),
            16,
            None,
            Some(file_bytes.len() as u64),
        ));
        // Partition root into 4 sibling 1,024-row morsels (`2,048 < 8,192` elements each) and
        // set `decoded_segment_budget_bytes = 0` so raw `IoScheduler` retention is isolated!
        let shared_state = Arc::new(
            VortexSharedState::new()
                .with_defer_canonical(true)
                .with_max_morsel_rows(Some(1_024))
                .with_decoded_segment_budget_bytes(0),
        );
        let plan = VortexLowerCx::for_footer(vxf.footer(), &session, vxf.segment_source(), obj_id)
            .with_target_morsel_rows(qplan.hints.target_morsel_rows)
            .lower_selected(
                vxf.footer().layout(),
                qplan
                    .for_expansion(scandal::compile::EvidenceEvaluator::default_session())
                    .demand_for(vxf.footer().dtype()),
                None,
                WindowSelection::All,
                Arc::clone(&shared_state),
            )?;

        // 1. Direct `VortexFlatLeaf::reads` check on `items.elements.x`:
        //    partial span (`0..2_048` of `8_192`) sets `scope_retain == true`, while full span
        //    (`0..8_192`) sets `scope_retain == false`.
        let Plan::Concat(PartitionSequence::OnDemand(seq)) = plan.as_ref() else {
            vortex_bail!("expected 4-morsel Plan::Concat, got {plan:?}");
        };
        assert_eq!(seq.partition_count(), 4);
        let morsel0 = seq.partition_plan(0, None)?;
        let Plan::Struct { fields, .. } = morsel0.as_ref() else {
            vortex_bail!("expected morsel Plan::Struct");
        };
        let items_plan = fields
            .field_plans(&[FieldMask::Exact(FieldPath::from_name("items"))])?
            .into_iter()
            .find_map(|(idx, p)| (idx == 1).then_some(p))
            .ok_or_else(|| vortex_err!("missing items field"))?;
        let Plan::List { elements, .. } = items_plan.as_ref() else {
            vortex_bail!("expected Plan::List for items, got {items_plan:?}");
        };
        let Plan::Struct {
            fields: elem_fields,
            ..
        } = elements.as_ref()
        else {
            vortex_bail!("expected Plan::Struct for items.elements, got {elements:?}");
        };
        let elem_x_plan = elem_fields
            .field_plans(&[FieldMask::Exact(FieldPath::from_name("x"))])?
            .into_iter()
            .find_map(|(idx, p)| (idx == 0).then_some(p))
            .ok_or_else(|| vortex_err!("missing items.elements.x"))?;
        let Plan::Leaf(elem_leaf) = elem_x_plan.as_ref() else {
            vortex_bail!(
                "expected single-segment Plan::Leaf for items.elements.x, got {elem_x_plan:?}"
            );
        };
        let mut partial_reqs = Vec::new();
        elem_leaf.reads(&RowSet::from_range(0..2_048), &mut partial_reqs);
        assert_eq!(partial_reqs.len(), 1);
        assert!(
            partial_reqs[0].scope_retain(),
            "partial-span in_list_elements read (2,048 < 8,192) MUST set scope_retain = true"
        );

        let mut full_reqs = Vec::new();
        elem_leaf.reads(&RowSet::from_range(0..8_192), &mut full_reqs);
        assert_eq!(full_reqs.len(), 1);
        assert!(
            !full_reqs[0].scope_retain(),
            "full-span in_list_elements read (8,192 == 8,192) must set scope_retain = false"
        );

        let elem_range = match partial_reqs[0].target.read {
            ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                ..
            } => offset..offset + u64::from(len),
            ByteRead::Suffix { .. } => {
                vortex_bail!("expected Range read on items.elements.x")
            }
        };

        // 2. Drive end-to-end 4-morsel `Scan` and verify the shared `items.elements.x` segment
        //    is physically read ONLY ONCE across all 4 sibling parent morsels!
        let scan = Scan::builder_with_scheduler(
            plan,
            qplan,
            Arc::clone(&scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_session(session.clone())
        .start();
        let mut worker = scan.worker();
        let mut elem_phys_reads = 0usize;
        let mut total_rows = 0usize;
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(b) => total_rows += b.len(),
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => {
                    let mut reads = Vec::new();
                    scheduler.take_reads(64, &mut reads);
                    if reads.is_empty() {
                        vortex_bail!("stalled waiting on I/O");
                    }
                    for rd in reads {
                        if let ByteRead::Range {
                            byte_offset: offset,
                            len_bytes: len,
                            ..
                        } = rd.read
                        {
                            let r = offset..offset + u64::from(len);
                            if r.start < elem_range.end && elem_range.start < r.end {
                                elem_phys_reads += 1;
                            }
                        }
                        let res =
                            slice_in_memory_read(&file_bytes, file_bytes.len() as u64, &rd.read);
                        scheduler.complete(rd.id, res);
                    }
                }
                ScanWorkerProgress::Done => break,
            }
        }

        assert_eq!(total_rows, usize::try_from(n_parents).unwrap_or(0));
        assert_eq!(
            elem_phys_reads, 1,
            "shared ListLayout::elements subfield segment must be physically read only ONCE across 4 sibling morsels"
        );
        Ok(())
    })
}

/// Every read `plan` would make of the `masks` columns, for every row.
fn collect_plan_targets(
    plan: &Plan,
    masks: &[FieldMask],
    reqs: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    match plan {
        Plan::Leaf(leaf) => {
            let all = RowSet::from_range(0..leaf.row_count());
            leaf.reads(&all, reqs);
        }
        Plan::Struct { fields, .. } => {
            let sf_opt = fields.dtype().as_struct_fields_opt();
            for (idx, child) in fields.field_plans(masks)? {
                let sub_masks = if let Some(sf) = sf_opt
                    && let Some(fname) = sf.field_name(idx)
                {
                    let step_field = Field::Name(fname.clone());
                    FieldMaskOps::step(masks, &step_field)
                } else {
                    vec![FieldMask::All]
                };
                collect_plan_targets(&child, &sub_masks, reqs)?;
            }
        }
        Plan::Zoned { data, .. }
        | Plan::Indexed { data, .. }
        | Plan::Selected { data, .. }
        | Plan::Deleted { data, .. } => {
            collect_plan_targets(data, masks, reqs)?;
        }
        Plan::Concat(PartitionSequence::OnDemand(seq)) => {
            for i in 0..seq.partition_count() {
                let child = seq.partition_plan(i, None)?;
                collect_plan_targets(&child, masks, reqs)?;
            }
        }
        Plan::Concat(PartitionSequence::Stored(children)) => {
            for child in children {
                collect_plan_targets(child, masks, reqs)?;
            }
        }
        Plan::Dict { codes, values, .. } => {
            let all_masks = [FieldMask::All];
            collect_plan_targets(codes, &all_masks, reqs)?;
            collect_plan_targets(values, &all_masks, reqs)?;
        }
        Plan::List {
            mapping,
            elements,
            validity,
            ..
        } => {
            let all_masks = [FieldMask::All];
            for column in mapping.columns() {
                collect_plan_targets(column, &all_masks, reqs)?;
            }
            collect_plan_targets(elements, &all_masks, reqs)?;
            if let Some(val_plan) = validity {
                collect_plan_targets(val_plan, &all_masks, reqs)?;
            }
        }
        _ => {}
    }
    Ok(())
}
