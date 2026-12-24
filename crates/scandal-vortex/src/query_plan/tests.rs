use scandal::plan::{CompareOperator, dynamic};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use crate::{ScandalDataSource, VortexFileEntry};
use futures::TryStreamExt;
use scandal::format::ZoneRankingHint;
use scandal::io::{
    ByteRead, CoalesceConfig, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec,
    PhysicalReadResult,
};
use scandal::kernel::RowSet;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, ColumnSelection, FieldOrdinal, LazyNode, MetadataRequest,
    NumericalAggregateOpts, Plan, RowRestriction, ValueBound,
};
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::session::DTypeSession;
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_buffer::{Buffer, ByteBufferMut};
use vortex_error::VortexResult;
use vortex_expr::stats::StatsSession;
use vortex_expr::{col, eq, lit};
use vortex_file::{OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::session::LayoutSession;
use vortex_scan::row_idx::row_idx;
use vortex_scan::selection::Selection;
use vortex_scan::strict_sorted_buffer::StrictSortedBuffer;
use vortex_scan::{DataSource, ScanRequest as VortexScanRequest};
use vortex_session::VortexSession;

use super::{VortexLazyTableFile, VortexLowerCx, WindowSelection, window_selection};
use crate::{ObjectStoreIoPump, VortexPlanBuilder, VortexSharedState};

fn test_session() -> VortexSession {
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
    vortex_file::register_default_encodings(&session);
    session
}

#[test]
fn data_source_binds_each_projection_in_both_partition_modes() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = test_session().with_handle(handle);
        let mut ctx = session.create_execution_ctx();
        let input = StructArray::from_fields(&[
            ("key", PrimitiveArray::from_iter(0_i64..16).into_array()),
            (
                "value",
                PrimitiveArray::from_iter(100_i64..116).into_array(),
            ),
        ])?
        .into_array();
        let mut bytes = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .write(&mut bytes, input.to_array_stream())
            .await?;
        let bytes = bytes.freeze();
        let file = session.open_options().open_buffer(bytes.clone())?;
        let source = ScandalDataSource::from_file(
            &file,
            Arc::new(bytes.clone()),
            "in-memory",
            Some(bytes.len() as u64),
        );
        let mut uncached = source.files()[0].clone();
        uncached.cached_footer = None;
        uncached.location = "other".into();
        let multi_file = ScandalDataSource::from_files(
            file.dtype().clone(),
            session.clone(),
            vec![source.files()[0].clone(), uncached],
        )?;
        for ordered in [false, true] {
            for limit in [None, Some(3)] {
                let scan = multi_file
                    .scan(VortexScanRequest {
                        ordered,
                        limit,
                        projection: row_idx(),
                        row_range: Some(5..7),
                        ..VortexScanRequest::default()
                    })
                    .await?;
                let mut stream = Box::pin(scan.into_array_stream());
                let mut positions = Vec::new();
                while let Some(batch) = stream.try_next().await? {
                    positions.extend_from_slice(
                        batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u64>(),
                    );
                }
                // Ordered limits are local, with final trimming left to the host.
                let expected = if !ordered && limit.is_some() {
                    &[5, 6, 5][..]
                } else {
                    &[5, 6, 5, 6][..]
                };
                assert_eq!(positions, expected, "ordered={ordered} limit={limit:?}");
            }
            let window = source
                .scan(VortexScanRequest {
                    ordered,
                    filter: Some(eq(col("key"), lit(7_i64))),
                    projection: row_idx(),
                    row_range: Some(5..14),
                    ..VortexScanRequest::default()
                })
                .await?;
            let mut batches = Box::pin(window.into_array_stream());
            let mut indices = Vec::new();
            while let Some(batch) = batches.try_next().await? {
                let array = batch.execute::<PrimitiveArray>(&mut ctx)?;
                indices.extend_from_slice(array.as_slice::<u64>());
            }
            assert_eq!(indices, [7], "ordered={ordered}");
            for (key, column, expected) in [
                (-1_i64, "value", vec![]),
                (7, "value", vec![107_i64]),
                (7, "key", vec![7]),
            ] {
                let request = VortexScanRequest {
                    ordered,
                    filter: Some(eq(col("key"), lit(key))),
                    projection: col(column),
                    split_concurrency: std::num::NonZeroUsize::new(2),
                    ..VortexScanRequest::default()
                };
                let scan = source.scan(request).await?;
                let dtype = scan.dtype().clone();
                let mut partitions = scan.partitions();
                let mut values = Vec::new();
                let mut first = true;
                let multi = !ordered
                    && vortex_utils::parallelism::get_available_parallelism().unwrap_or(1) > 1;
                while let Some(partition) = partitions.try_next().await? {
                    let mut batches = partition.execute()?;
                    // An unpolled sibling still in the partition stream owns
                    // a right to consume the entire shared projection.
                    if first && multi {
                        first = false;
                        drop(batches);
                        continue;
                    }
                    while let Some(batch) = batches.try_next().await? {
                        assert_eq!(batch.dtype(), &dtype);
                        let array = batch.execute::<PrimitiveArray>(&mut ctx)?;
                        values.extend_from_slice(array.as_slice::<i64>());
                    }
                }
                assert_eq!(values, expected);
            }
        }
        Ok(())
    })
}

#[test]
fn ordered_zero_limit_skips_uncached_footer() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = test_session().with_handle(handle);
        let input = StructArray::from_fields(&[(
            "value",
            PrimitiveArray::from_iter([1_i64]).into_array(),
        )])?
        .into_array();
        // This empty object would fail any attempt to parse its footer.
        let source = ScandalDataSource::from_files(
            input.dtype().clone(),
            session,
            vec![VortexFileEntry {
                location: "invalid".into(),
                read_at: Arc::new(ByteBufferMut::empty().freeze()),
                byte_size: None,
                cached_footer: None,
                latency_profile: None,
            }],
        )?;
        let scan = source
            .scan(VortexScanRequest {
                ordered: true,
                projection: col("value"),
                limit: Some(0),
                ..VortexScanRequest::default()
            })
            .await?;
        let mut batches = Box::pin(scan.into_array_stream());
        assert!(batches.try_next().await?.is_none());
        Ok(())
    })
}

#[test]
fn ordered_uncached_partition_limits_selected_matches_in_file_order() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = test_session().with_handle(handle);
        let mut ctx = session.create_execution_ctx();
        let rows = 0..262_144_u64;
        let input = StructArray::from_fields(&[
            (
                "key",
                PrimitiveArray::from_iter(rows.clone().map(|r| r % 2)).into_array(),
            ),
            (
                "value",
                PrimitiveArray::from_iter(rows.map(|r| r + 100)).into_array(),
            ),
        ])?
        .into_array();
        let dtype = input.dtype().clone();
        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_row_block_size(131_072)
            .with_data_block_target_bytes(None)
            .build();
        let mut bytes = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut bytes, input.to_array_stream())
            .await?;
        let source = ScandalDataSource::from_files(
            dtype,
            session,
            vec![VortexFileEntry {
                location: "uncached".into(),
                read_at: Arc::new(bytes.freeze()),
                byte_size: None,
                cached_footer: None,
                latency_profile: None,
            }],
        )?;

        // The first two qualifying positions straddle a chunk boundary.
        // Projecting row_idx also requires an exact root at bind time,
        // making a fallback to unordered mode fail even with immediate I/O.
        for (projection, offset) in [(col("value"), 100_u64), (row_idx(), 0)] {
            let request = VortexScanRequest {
                ordered: true,
                projection,
                filter: Some(eq(col("key"), lit(1_u64))),
                row_range: Some(5..200_000),
                selection: Selection::IncludeByIndex(StrictSortedBuffer::try_new(
                    Buffer::from_iter([1_u64, 6, 7, 131_072, 131_075, 131_077]),
                )?),
                limit: Some(2),
                ..VortexScanRequest::default()
            };
            let scan = source.scan(request).await?;
            let mut batches = Box::pin(scan.into_array_stream());
            let mut values = Vec::new();
            while let Some(batch) = batches.try_next().await? {
                let array = batch.execute::<PrimitiveArray>(&mut ctx)?;
                values.extend_from_slice(array.as_slice::<u64>());
            }
            assert_eq!(values, [7 + offset, 131_075 + offset]);
        }
        Ok(())
    })
}

#[test]
fn column_major_multi_morsel_scan_reads_each_projected_block_once() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = test_session().with_handle(handle);
        let n: i64 = 262_144;
        let col_a = PrimitiveArray::from_iter(0..n).into_array();
        let col_b = PrimitiveArray::from_iter((0..n).map(|x| x * 7)).into_array();
        let root = StructArray::from_fields(&[("col_a", col_a), ("col_b", col_b)])?.into_array();

        let mut out = ByteBufferMut::empty();
        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_row_block_size(131_072)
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
        let root_dt = vxf.dtype().clone();

        let request_a = scandal::operator::scan::ScanRequest::project_columns(
            &root_dt,
            None,
            ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
        )?;

        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("vx-col-major"),
            16,
            Some(CoalesceConfig::object_storage()),
            Some(file_bytes.len() as u64),
        ));

        let shared_state = Arc::new(VortexSharedState::new());
        let request = request_a;
        let plan = VortexLowerCx::for_footer(vxf.footer(), &session, obj_id).lower_selected(
            vxf.footer().layout(),
            request
                .for_expansion(scandal::compile::EvidenceEvaluator::default_session())
                .demand_for(&root_dt),
            None,
            WindowSelection::All,
            shared_state,
        )?;
        let scan = Scan::builder_with_scheduler(
            plan,
            request,
            Arc::clone(&scheduler),
            ScanOrder::Unordered,
        )?
        .with_session(session.clone())
        .with_expected_workers(4)
        .start();

        let mut workers: Vec<_> = (0..4).map(|_| scan.worker()).collect();
        let mut done = [false; 4];
        let mut total_rows = 0usize;
        let mut total_physical_reads = 0usize;

        while !done.iter().all(|&d| d) {
            let mut progressed = false;
            for (idx, w) in workers.iter_mut().enumerate() {
                if done[idx] {
                    continue;
                }
                match w.step()? {
                    ScanWorkerProgress::Compute(work) => {
                        w.complete(work.execute())?;
                        progressed = true;
                    }
                    ScanWorkerProgress::Batch(b) => {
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
            total_physical_reads += pumped;
            if !progressed && pumped == 0 {
                vortex_error::vortex_bail!("stalled waiting on workers");
            }
        }

        assert_eq!(total_rows, 262_144);
        // Two physical column blocks, with optional coalescing. Each
        // supplies several morsels and must be read at most once.
        assert!(
            (1..=2).contains(&total_physical_reads),
            "read {total_physical_reads} extents"
        );
        Ok(())
    })
}

#[test]
fn reusing_table_in_opposite_orders_prunes_files_beyond_the_first_wave() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = test_session().with_handle(handle);
        let num_files = 16usize;
        let rows_per_file = 32_768_i64;
        let mut file_blobs = Vec::with_capacity(num_files);
        let mut footers = Vec::with_capacity(num_files);

        for file_idx in 0..num_files {
            let base = (file_idx as i64) * 1_000_000;
            let ts = PrimitiveArray::from_iter(base..(base + rows_per_file)).into_array();
            let root = StructArray::from_fields(&[("event_time", ts)])?.into_array();
            let mut out = ByteBufferMut::empty();
            let strategy = WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(8_192)
                .with_data_block_target_bytes(None)
                .build();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut out, root.to_array_stream())
                .await?;
            let bytes = out.freeze();
            let vxf = session.open_options().open_buffer(bytes.clone())?;
            footers.push(vxf.footer().clone());
            file_blobs.push(bytes);
        }

        let root_dt = footers[0].dtype().clone();
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let mut obj_to_idx = rustc_hash::FxHashMap::default();
        let mut lazy_files = Vec::with_capacity(num_files);

        for (file_idx, (bytes, footer)) in file_blobs.iter().zip(footers).enumerate() {
            let obj_id = scheduler.register(ObjectSpec::new(
                ObjectIdentity::unique(&format!("f-{file_idx}")),
                16,
                None,
                Some(bytes.len() as u64),
            ));
            obj_to_idx.insert(obj_id, file_idx);
            let lazy = super::VortexLazyTableFile::new(obj_id, root_dt.clone(), session.clone())
                .with_known_file_size(Some(bytes.len() as u64))
                .with_cached_footer(footer);
            lazy_files.push(Arc::new(lazy));
        }

        lazy_files.reverse();
        let key = col("event_time").bind(&root_dt)?;
        let plan = VortexLazyTableFile::build_table_plan(lazy_files, root_dt.clone());
        for (best, descending) in [(0, false), (num_files - 1, true)] {
            // A cutoff belongs to one execution. No state on a physical
            // file is reset when another scan chooses the opposite order.
            let (op, initial, limit) = if best == 0 {
                (CompareOperator::Lt, i64::MAX, rows_per_file)
            } else {
                (CompareOperator::Gte, i64::MIN, (best as i64) * 1_000_000)
            };
            let cutoff = Arc::new(AtomicI64::new(initial));
            let current = Arc::clone(&cutoff);
            let predicate = dynamic(
                op,
                move || Scalar::from(current.load(Ordering::Acquire)).into_value(),
                key.dtype().clone(),
                true,
                col("event_time"),
            )
            .bind(&root_dt)?;
            let mut request = scandal::operator::scan::ScanRequest::project_columns(
                &root_dt,
                Some(predicate),
                ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
            )?;
            request.hints.zone_order = Some(ZoneRankingHint {
                column: FieldOrdinal(0),
                descending,
                nulls_first: false,
            });
            let scan = Scan::builder_with_scheduler(
                Arc::clone(&plan),
                request,
                Arc::clone(&scheduler),
                ScanOrder::Unordered,
            )?
            .with_session(session.clone())
            .with_expected_workers(4)
            .start();

            let mut workers: Vec<_> = (0..4).map(|_| scan.worker()).collect();
            let mut done = [false; 4];
            let mut reads_per_file = vec![0usize; num_files];
            let mut pr_buf = Vec::new();
            let mut batches = 0usize;

            while !done.iter().all(|&d| d) {
                let mut progressed = false;
                for (idx, w) in workers.iter_mut().enumerate() {
                    if done[idx] {
                        continue;
                    }
                    match w.step()? {
                        ScanWorkerProgress::Compute(work) => {
                            w.complete(work.execute())?;
                            progressed = true;
                        }
                        ScanWorkerProgress::Batch(_) => {
                            batches += 1;
                            progressed = true;
                            // Simulate a Top-K cutoff that leaves only the best file.
                            if batches == 1 {
                                cutoff.store(limit, Ordering::Release);
                            }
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
                pr_buf.clear();
                let n = scheduler.take_reads(32, &mut pr_buf);
                for pr in pr_buf.drain(..) {
                    let f_idx = obj_to_idx[&pr.object];
                    reads_per_file[f_idx] += 1;
                    let src = &file_blobs[f_idx];
                    let slice = match pr.read {
                        ByteRead::Range {
                            byte_offset: offset,
                            len_bytes: len,
                            ..
                        } => {
                            let s = offset as usize;
                            src.slice(s..(s + len as usize))
                        }
                        ByteRead::Suffix { len_bytes: len } => {
                            let l = (len as usize).min(src.len());
                            src.slice((src.len() - l)..src.len())
                        }
                    };
                    scheduler.complete(
                        pr.id,
                        Ok(PhysicalReadResult::new(
                            BufferHandle::new_host(slice),
                            Some(src.len() as u64),
                        )),
                    );
                }
                if !progressed && n == 0 {
                    vortex_error::vortex_bail!("stalled waiting on workers");
                }
            }

            assert!(batches >= 1);
            assert!(reads_per_file[best] > 0);
            let mut other_reads = 0;
            for (idx, reads) in reads_per_file.into_iter().enumerate() {
                match idx.abs_diff(best) {
                    0 => {}
                    1..=3 => other_reads += reads,
                    _ => assert_eq!(reads, 0, "read outside first wave at file {idx}"),
                }
            }
            // Already-open files can also skip their remaining chunks.
            assert!(other_reads < 3 * 4, "read every chunk of the losing files");
        }
        Ok(())
    })
}

#[test]
fn vortex_cache_identity_declines_query_selections() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = test_session().with_handle(handle);
        let total_rows = 24_576_i64;
        let k = PrimitiveArray::from_iter(0..total_rows).into_array();
        let v = PrimitiveArray::from_iter((0..total_rows).map(|x| x * 2)).into_array();
        let root_arr = StructArray::from_fields(&[("k", k), ("v", v)])?.into_array();
        let mut out = ByteBufferMut::empty();
        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_row_block_size(8_192)
            .with_data_block_target_bytes(None)
            .build();
        session
            .write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut out, root_arr.to_array_stream())
            .await?;
        let bytes = out.freeze();

        let open_one = |ident: Option<ObjectIdentity>| -> VortexResult<Arc<Plan>> {
            let vxf = session.open_options().open_buffer(bytes.clone())?;
            let mut builder = VortexPlanBuilder::new(session.clone(), ObjectId(1))
                .with_target_morsel_rows(Some(8_192));
            if let Some(id) = ident {
                builder = builder.with_object_identity(id);
            }
            builder.build_footer(vxf.footer())
        };

        // 1. Omitted identity -> fail-closed (`None`).
        let unident_plan = open_one(None)?;
        let Plan::Concat(scandal::plan::PartitionSequence::OnDemand(unident_seq)) =
            unident_plan.as_ref()
        else {
            vortex_error::vortex_bail!("expected Plan::Concat, got {unident_plan:?}");
        };
        assert!(
            unident_seq
                .partition_plan(0, None)?
                .cache_identity()
                .is_none()
        );

        // 2. Two independent opens of the same versioned file produce identical fingerprints,
        //    distinct windows produce distinct fingerprints, and distinct versions produce
        //    distinct fingerprints.
        let id_v1_a = ObjectIdentity::immutable("s3://bucket/data.vortex", "etag-v1");
        let id_v1_b = ObjectIdentity::immutable("s3://bucket/data.vortex", "etag-v1");
        let id_v2 = ObjectIdentity::immutable("s3://bucket/data.vortex", "etag-v2");

        let plan_a = open_one(Some(id_v1_a.clone()))?;
        let plan_b = open_one(Some(id_v1_b))?;
        let plan_v2 = open_one(Some(id_v2))?;

        let (
            Plan::Concat(scandal::plan::PartitionSequence::OnDemand(seq_a)),
            Plan::Concat(scandal::plan::PartitionSequence::OnDemand(seq_b)),
            Plan::Concat(scandal::plan::PartitionSequence::OnDemand(seq_v2)),
        ) = (plan_a.as_ref(), plan_b.as_ref(), plan_v2.as_ref())
        else {
            vortex_error::vortex_bail!("expected multi-window Plan::Concat");
        };
        assert!(seq_a.partition_count() >= 3);

        let win0_a = seq_a
            .partition_plan(0, None)?
            .cache_identity()
            .ok_or_else(|| vortex_error::vortex_err!("missing win0 cache_identity"))?;
        let win1_a = seq_a
            .partition_plan(1, None)?
            .cache_identity()
            .ok_or_else(|| vortex_error::vortex_err!("missing win1 cache_identity"))?;
        let win0_b = seq_b
            .partition_plan(0, None)?
            .cache_identity()
            .ok_or_else(|| vortex_error::vortex_err!("missing win0_b cache_identity"))?;
        let win0_v2 = seq_v2
            .partition_plan(0, None)?
            .cache_identity()
            .ok_or_else(|| vortex_error::vortex_err!("missing win0_v2 cache_identity"))?;

        assert_eq!(win0_a.format_tag, "vortex");
        assert!(win0_a.has_version_token());
        assert_eq!(win0_a.row_range, 0..8_192);
        assert_eq!(win1_a.row_range, 8_192..16_384);
        assert_eq!(win0_a.fingerprint_bytes(), win0_b.fingerprint_bytes());
        assert_ne!(win0_a.fingerprint_bytes(), win1_a.fingerprint_bytes());
        assert_ne!(win0_a.fingerprint_bytes(), win0_v2.fingerprint_bytes());

        // 3. Restricted files decline result reuse before opening.
        let vxf = session.open_options().open_buffer(bytes.clone())?;
        let root_dt = vxf.dtype().clone();
        let lazy_a = Arc::new(
            VortexLazyTableFile::new(ObjectId(1), root_dt.clone(), session.clone())
                .with_object_identity(id_v1_a)
                .with_cached_footer(vxf.footer().clone())
                .with_row_filter(
                    None,
                    Selection::IncludeByIndex(StrictSortedBuffer::try_new(Buffer::from_iter([
                        2_u64, 10,
                    ]))?),
                ),
        );
        let lazy_b = Arc::new(
            VortexLazyTableFile::new(ObjectId(2), root_dt.clone(), session.clone())
                .with_object_identity(ObjectIdentity::immutable(
                    "s3://bucket/data.vortex",
                    "etag-v1",
                ))
                .with_cached_footer(vxf.footer().clone())
                .with_row_filter(
                    None,
                    Selection::IncludeByIndex(StrictSortedBuffer::try_new(Buffer::from_iter([
                        2_u64, 11,
                    ]))?),
                ),
        );
        assert!(lazy_a.cache_identity().is_none());
        assert!(lazy_b.cache_identity().is_none());
        // Both selections start at row 2. The file minimum is still a lower bound
        // on the selected values, but using it for their exact minimum would be wrong.
        let key = col("k").bind(&root_dt)?;
        let min = AggRequest::expr(key.clone(), Min.bind(NumericalAggregateOpts::default()));
        let lower = ValueBound {
            input: key,
            upper: false,
        };
        let plan = VortexLazyTableFile::build_table_plan(vec![lazy_a, lazy_b], root_dt);
        let Plan::Concat(scandal::plan::PartitionSequence::Stored(children)) = plan.as_ref() else {
            vortex_error::vortex_bail!("expected a stored table sequence");
        };
        for child in children.iter() {
            assert!(child.exact_summary(&min).is_none());
            assert!(child.value_bound(&lower).is_none());
            let Plan::Lazy(file) = child.as_ref() else {
                vortex_error::vortex_bail!("missing file")
            };
            assert_eq!(
                file.ranking_hint(&MetadataRequest::Bound(lower.clone()), 1),
                Some(Scalar::from(0_i64).into_nullable())
            );
            assert!(child.cache_identity().is_none());
        }

        Ok(())
    })
}

#[test]
fn selection_polarity_and_origin_survive_windowing() -> VortexResult<()> {
    let rows = [1_u64, 100, 103, 111];
    let indices = StrictSortedBuffer::try_new(Buffer::from_iter(rows))?;
    let local = RowSet::from_indices(vec![0, 3])?;
    for selection in [
        Selection::IncludeByIndex(indices.clone()),
        Selection::IncludeRoaring(rows.into_iter().collect()),
    ] {
        assert_eq!(
            window_selection(&selection, &(100..110)),
            WindowSelection::Restricted(RowRestriction::Include(local.clone()))
        );
    }
    for selection in [
        Selection::ExcludeByIndex(indices),
        Selection::ExcludeRoaring(rows.into_iter().collect()),
    ] {
        assert_eq!(
            window_selection(&selection, &(100..110)),
            WindowSelection::Restricted(RowRestriction::Exclude(local.clone()))
        );
    }
    Ok(())
}

#[test]
fn cache_identity_separates_columns_nested_structs_and_pinned_file_revisions() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = test_session().with_handle(handle);
        let n = 64_i64;
        let col_a = PrimitiveArray::from_iter(0..n).into_array();
        let col_b = PrimitiveArray::from_iter((0..n).map(|x| x * 3 + 1)).into_array();
        let s1 = StructArray::from_fields(&[(
            "x",
            PrimitiveArray::from_iter((0..n).map(|x| x + 10)).into_array(),
        )])?
        .into_array();
        let s2 = StructArray::from_fields(&[(
            "x",
            PrimitiveArray::from_iter((0..n).map(|x| x + 20)).into_array(),
        )])?
        .into_array();
        let root = StructArray::from_fields(&[("a", col_a), ("b", col_b), ("s1", s1), ("s2", s2)])?
            .into_array();

        let mut out = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .write(&mut out, root.to_array_stream())
            .await?;
        let file_bytes = out.freeze();
        let vxf = session.open_options().open_buffer(file_bytes.clone())?;

        // 1. VortexFileNode::cache_identity() is None when unpinned and distinct across revisions.
        let unpinned_node = crate::VortexFileNode::from_footer(
            ObjectSpec::new(
                ObjectIdentity::named("vxf-cache-id"),
                16,
                None,
                Some(file_bytes.len() as u64),
            ),
            vxf.footer().clone(),
            session.clone(),
        );
        assert!(scandal::plan::LazyNode::cache_identity(&unpinned_node).is_none());

        let pinned_v1 = crate::VortexFileNode::from_footer(
            ObjectSpec::new(
                ObjectIdentity::immutable("vxf-cache-id", "rev-1"),
                16,
                None,
                Some(file_bytes.len() as u64),
            ),
            vxf.footer().clone(),
            session.clone(),
        );
        let pinned_v2 = crate::VortexFileNode::from_footer(
            ObjectSpec::new(
                ObjectIdentity::immutable("vxf-cache-id", "rev-2"),
                16,
                None,
                Some(file_bytes.len() as u64),
            ),
            vxf.footer().clone(),
            session.clone(),
        );
        let fp_v1 = scandal::plan::LazyNode::cache_identity(&pinned_v1)
            .ok_or_else(|| vortex_error::vortex_err!("expected pinned_v1 cache_identity"))?
            .fingerprint_bytes();
        let fp_v2 = scandal::plan::LazyNode::cache_identity(&pinned_v2)
            .ok_or_else(|| vortex_error::vortex_err!("expected pinned_v2 cache_identity"))?
            .fingerprint_bytes();
        assert_ne!(fp_v1, fp_v2);

        // 2. Distinct flat columns and distinct identical-schema nested struct columns over the
        //    same row_window must produce distinct PlanCacheIdentity fingerprints.
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::immutable("vxf-cache-id", "rev-1"),
            16,
            None,
            Some(file_bytes.len() as u64),
        ));
        let cx = VortexLowerCx::for_footer(vxf.footer(), &session, obj_id)
            .with_object_identity(Some(ObjectIdentity::immutable("vxf-cache-id", "rev-1")));
        let full = cx.lower(vxf.footer().layout())?;
        let Plan::Struct { fields, .. } = full.as_ref() else {
            vortex_error::vortex_bail!("expected top-level Plan::Struct, got {full:?}");
        };
        let plans = fields.field_plans(&[scandal::plan::FieldMask::All])?;
        assert_eq!(plans.len(), 4);

        let fp_col_a = plans[0]
            .1
            .cache_identity()
            .ok_or_else(|| vortex_error::vortex_err!("missing col a cache_identity"))?
            .fingerprint_bytes();
        let fp_col_b = plans[1]
            .1
            .cache_identity()
            .ok_or_else(|| vortex_error::vortex_err!("missing col b cache_identity"))?
            .fingerprint_bytes();
        assert_ne!(
            fp_col_a, fp_col_b,
            "distinct flat columns over the same row window must not collide in KV cache"
        );

        let fp_struct_1 = plans[2]
            .1
            .cache_identity()
            .ok_or_else(|| vortex_error::vortex_err!("missing struct s1 cache_identity"))?
            .fingerprint_bytes();
        let fp_struct_2 = plans[3]
            .1
            .cache_identity()
            .ok_or_else(|| vortex_error::vortex_err!("missing struct s2 cache_identity"))?
            .fingerprint_bytes();
        assert_ne!(
            fp_struct_1, fp_struct_2,
            "distinct nested structs with identical child schema over the same row window must not collide in KV cache"
        );
        Ok(())
    })
}
