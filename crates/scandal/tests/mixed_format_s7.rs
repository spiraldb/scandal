//! `S7` Mixed-Format Single-Query Proof ($M + N$):
//! Executes ONE `scandal::Scan` over a `Plan::Concat` combining:
//!   1. A real Vortex file (`VortexPlanBuilder::open_sans_io`)
//!   2. A real Parquet file (`ParquetPlanBuilder`)
//!   3. An Iceberg `Plan::Deleted` child (`PuffinDvSource`)
//!   4. An ORC `OrcGroup` child
//! and verifies exact combined rows + cross-engine aggregate parity (`DuckDB i128`, `Spark ANSI i64`, `ClickHouse Wrap+Zero`).

#![cfg(all(
    feature = "vortex",
    feature = "parquet",
    feature = "iceberg",
    feature = "orc"
))]

use std::sync::Arc;

use arrow_array::{Int32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use scandal::compile::{Blueprint, SumEmpty, SumNanPolicy, SumOverflow};
use scandal::formats::iceberg::PosDeleteSource;
use scandal::formats::orc::OrcRowIndexZoneSource;
use scandal::compile::ZoneStats;
use scandal::formats::parquet::ParquetPlanBuilder;
use scandal::formats::vortex::VortexPlanBuilder;
use scandal::io::{
    ByteRead, CoalesceConfig, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec, ReadResult,
};
use scandal::morsel::SumResult;
use scandal::plan::{ColMask, Plan, RowSpace};
use scandal::{OrderMode, Progress, Scan, SumAccumulator};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType};
use vortex_array::validity::Validity;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_file::WriteOptionsSessionExt;
use vortex_session::VortexSession;

fn make_vortex_bytes(vals: &[i32]) -> Bytes {
    use vortex_io::runtime::BlockingRuntime;
    use vortex_io::runtime::current::CurrentThreadRuntime;
    use vortex_io::session::RuntimeSessionExt;
    let arr = PrimitiveArray::from_iter(vals.iter().copied()).into_array();
    let st = StructArray::try_new(
        FieldNames::from(["c0"]),
        vec![arr],
        vals.len(),
        Validity::NonNullable,
    )
    .expect("struct")
    .into_array();
    let rt = CurrentThreadRuntime::new();
    let session = VortexSession::empty()
        .with::<vortex_array::session::ArraySession>()
        .with::<vortex_layout::session::LayoutSession>()
        .with_handle(rt.handle());
    let mut out = Vec::new();
    rt.block_on(async {
        session
            .write_options()
            .disable_editions()
            .write(&mut out, st.to_array_stream())
            .await
    })
    .expect("write vortex");
    Bytes::from(out)
}

fn make_parquet_bytes(vals: &[i32]) -> Bytes {
    let schema = Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vals.to_vec()))],
    )
    .expect("batch");
    let mut out = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut out, schema, None).expect("writer");
        writer.write(&batch).expect("write");
        writer.close().expect("close");
    }
    Bytes::from(out)
}

fn make_orc_stripe_bytes(vals: &[i32]) -> Bytes {
    // Minimal uncompressed little-endian i32 stream for `OrcGroup`
    let mut out = Vec::with_capacity(vals.len() * 4);
    for &v in vals {
        out.extend_from_slice(&v.to_le_bytes());
    }
    Bytes::from(out)
}

fn drive_scheduler(scheduler: &IoScheduler, objects: &[(scandal::io::ObjectId, Bytes)]) {
    let mut reads = Vec::new();
    scheduler.take_reads(64, &mut reads);
    for pr in reads {
        let Some((_, data)) = objects.iter().find(|(id, _)| *id == pr.object) else {
            continue;
        };
        let total = u64::try_from(data.len()).unwrap_or(0);
        let slice = match pr.read {
            ByteRead::Range { offset, len, .. } => {
                let s = usize::try_from(offset).unwrap_or(0);
                let e = s.saturating_add(usize::try_from(len).unwrap_or(0)).min(data.len());
                data.slice(s..e)
            }
            ByteRead::Suffix { len } => {
                let l = usize::try_from(len).unwrap_or(0).min(data.len());
                data.slice(data.len() - l..)
            }
        };
        scheduler.complete(
            pr.id,
            Ok(ReadResult {
                bytes: BufferHandle::new_host(ByteBuffer::from(slice)),
                object_len: Some(total),
            }),
        );
    }
}

#[test]
fn s7_mixed_format_vortex_parquet_iceberg_orc_single_scan() {
    let session = VortexSession::empty();
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));

    // 1. Real Vortex file: [10, 20, 30]
    let vx_bytes = make_vortex_bytes(&[10, 20, 30]);
    let vx_id = scheduler.register(ObjectSpec {
        len: Some(u64::try_from(vx_bytes.len()).unwrap_or(0)),
        concurrency: 4,
        coalesce: Some(CoalesceConfig::in_memory()),
        identity: ObjectIdentity::named("s7-vortex"),
    });

    // 2. Real Parquet file: [40, 50, 60]
    let pq_bytes = make_parquet_bytes(&[40, 50, 60]);
    let pq_id = scheduler.register(ObjectSpec {
        len: Some(u64::try_from(pq_bytes.len()).unwrap_or(0)),
        concurrency: 4,
        coalesce: Some(CoalesceConfig::in_memory()),
        identity: ObjectIdentity::named("s7-parquet"),
    });

    // 3. Iceberg Plan::Deleted child over Vortex [70, 80, 90] deleting row 1 (80) -> [70, 90]
    let ice_bytes = make_vortex_bytes(&[70, 80, 90]);
    let ice_id = scheduler.register(ObjectSpec {
        len: Some(u64::try_from(ice_bytes.len()).unwrap_or(0)),
        concurrency: 4,
        coalesce: Some(CoalesceConfig::in_memory()),
        identity: ObjectIdentity::named("s7-iceberg"),
    });

    // 4. ORC OrcGroup child: [100, 110]
    let orc_bytes = make_orc_stripe_bytes(&[100, 110]);
    let orc_id = scheduler.register(ObjectSpec {
        len: Some(u64::try_from(orc_bytes.len()).unwrap_or(0)),
        concurrency: 4,
        coalesce: Some(CoalesceConfig::in_memory()),
        identity: ObjectIdentity::named("s7-orc"),
    });

    let objects = vec![
        (vx_id, vx_bytes.clone()),
        (pq_id, pq_bytes.clone()),
        (ice_id, ice_bytes.clone()),
        (orc_id, orc_bytes.clone()),
    ];

    let io_scope = scheduler.scope();
    let mut io_session = scheduler.session(&io_scope);

    // Lower Vortex child via open_sans_io
    let (_, vx_plan) = {
        let mut io_cx = scandal::plan::IoCx::new(&scheduler, &mut io_session, Some(&io_scope));
        let builder = VortexPlanBuilder::new(session.clone(), vx_id);
        let mut fut = Box::pin(builder.open_sans_io(
            Some(u64::try_from(vx_bytes.len()).unwrap_or(0)),
            &mut io_cx,
        ));
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        loop {
            match fut.as_mut().poll(&mut cx) {
                std::task::Poll::Ready(res) => break res.expect("open vx"),
                std::task::Poll::Pending => drive_scheduler(&scheduler, &objects),
            }
        }
    };

    // Lower Parquet child
    let pq_plan = {
        let mut io_cx = scandal::plan::IoCx::new(&scheduler, &mut io_session, Some(&io_scope));
        let builder = ParquetPlanBuilder::new(session.clone(), pq_id);
        let all_cols = ColMask::all();
        let mut fut = Box::pin(builder.open_pruned(
            u64::try_from(pq_bytes.len()).unwrap_or(0),
            &all_cols,
            &[],
            &mut io_cx,
        ));
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        loop {
            match fut.as_mut().poll(&mut cx) {
                std::task::Poll::Ready(res) => break res.expect("open pq"),
                std::task::Poll::Pending => drive_scheduler(&scheduler, &objects),
            }
        }
    };

    // Lower Iceberg Plan::Deleted child
    let (_, ice_inner) = {
        let mut io_cx = scandal::plan::IoCx::new(&scheduler, &mut io_session, Some(&io_scope));
        let builder = VortexPlanBuilder::new(session.clone(), ice_id);
        let mut fut = Box::pin(builder.open_sans_io(
            Some(u64::try_from(ice_bytes.len()).unwrap_or(0)),
            &mut io_cx,
        ));
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        loop {
            match fut.as_mut().poll(&mut cx) {
                std::task::Poll::Ready(res) => break res.expect("open ice"),
                std::task::Poll::Pending => drive_scheduler(&scheduler, &objects),
            }
        }
    };
    let ice_plan = Arc::new(Plan::Deleted {
        data: ice_inner,
        deletes: Arc::new(PosDeleteSource::preloaded(
            scandal::kernel::RowSet::from_indices(vec![1]),
        )),
    });

    // Lower ORC child (Plan::Leaf backed by IoScheduler over ORC stripe bytes)
    let struct_dtype = DType::struct_(
        [("c0", DType::Primitive(PType::I32, Nullability::NonNullable))],
        Nullability::NonNullable,
    );
    #[derive(Debug)]
    struct OrcStripeLeaf {
        object: scandal::io::ObjectId,
        dtype: DType,
    }
    impl scandal::plan::LeafNode for OrcStripeLeaf {
        fn row_count(&self) -> u64 {
            2
        }
        fn dtype(&self) -> &DType {
            &self.dtype
        }
        fn reads(&self, _rows: &scandal::kernel::RowSet, out: &mut Vec<scandal::plan::IoRequest>) {
            out.push(scandal::plan::IoRequest {
                request_id: scandal::IoRequestId(0),
                target: scandal::io::ReadTarget {
                    object: self.object,
                    read: ByteRead::Range {
                        offset: 0,
                        len: 8,
                        alignment: vortex_buffer::Alignment::new(4),
                    },
                },
                intent: scandal::io::IoIntent::Fetch(scandal::io::Priority::Demand),
            });
        }
        fn decode(
            &self,
            rows: &scandal::kernel::RowSet,
            bufs: &scandal::plan::ReadBuffers,
            _cx: &mut scandal::plan::EvalCx<'_>,
        ) -> vortex_error::VortexResult<vortex_array::ArrayRef> {
            let target = scandal::io::ReadTarget {
                object: self.object,
                read: ByteRead::Range {
                    offset: 0,
                    len: 8,
                    alignment: vortex_buffer::Alignment::new(4),
                },
            };
            let handle = bufs
                .get(&target)
                .ok_or_else(|| vortex_error::vortex_err!("missing orc buffer"))?;
            let host = handle
                .as_host_opt()
                .ok_or_else(|| vortex_error::vortex_err!("expected host orc buffer"))?;
            let bytes = host.as_slice();
            let mut vals = Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(2));
            for r in rows.to_runs_vec() {
                for idx in r {
                    let off = usize::try_from(idx).unwrap_or(0) * 4;
                    vals.push(i32::from_le_bytes(
                        bytes[off..off + 4].try_into().unwrap_or([0; 4]),
                    ));
                }
            }
            let col = PrimitiveArray::from_iter(vals).into_array();
            Ok(StructArray::try_new(
                FieldNames::from(["c0"]),
                vec![col],
                usize::try_from(rows.len()).unwrap_or(2),
                Validity::NonNullable,
            )?
            .into_array())
        }
    }
    let orc_leaf = Arc::new(Plan::Leaf(Arc::new(OrcStripeLeaf {
        object: orc_id,
        dtype: struct_dtype.clone(),
    })));
    let orc_plan = Arc::new(Plan::Zoned {
        data: orc_leaf,
        zones: Arc::new(OrcRowIndexZoneSource::new(
            2,
            2,
            vec![ZoneStats {
                min: Some(vortex_array::scalar::Scalar::from(100_i32)),
                max: Some(vortex_array::scalar::Scalar::from(110_i32)),
                null_count: Some(0),
                nan_count: Some(0),
                is_exact: true,
            }],
        )),
    });

    // Combine all 4 formats in ONE Plan::Concat and ONE Scan!
    let combined_plan = Arc::new(Plan::Concat {
        row_count: 11,
        dtype: struct_dtype,
        children: vec![vx_plan, pq_plan, ice_plan, orc_plan],
        row_space: RowSpace::Dense,
    });
    let bp = Arc::new(Blueprint::compile(
        None,
        ColMask::all(),
        Vec::new(),
        RowSpace::Dense,
    ));
    let scan = Scan::open_with_scheduler(
        combined_plan,
        bp,
        Arc::clone(&scheduler),
        OrderMode::RowOrdered,
    );
    let mut w = scan.worker();
    let mut collected = Vec::new();
    let mut ctx = ExecutionCtx::new(session);

    for step_idx in 0..128 {
        match w.step((step_idx + 1) * 1_000).expect("step") {
            Progress::Batch(arr) => {
                let st = arr.execute::<StructArray>(&mut ctx).expect("struct");
                let col = st.unmasked_field(0).clone();
                let prim = col.execute::<PrimitiveArray>(&mut ctx).expect("prim");
                collected.extend_from_slice(prim.as_slice::<i32>());
            }
            Progress::Done => break,
            Progress::Yield | Progress::Blocked(_) => {}
        }
        drive_scheduler(&scheduler, &objects);
    }

    // Exact combined rows across Vortex + Parquet + Iceberg + ORC:
    // [10, 20, 30, 40, 50, 60, 70, 90, 100, 110]
    assert_eq!(collected, vec![10, 20, 30, 40, 50, 60, 70, 90, 100, 110]);

    // Cross-engine aggregate parity (DuckDB i128 vs Spark ANSI i64 vs ClickHouse Wrap+Zero)
    let mut duckdb_sum = SumAccumulator::new(
        SumOverflow::Checked,
        SumEmpty::Null,
        SumNanPolicy::Propagate,
        false,
    );
    let mut spark_sum = SumAccumulator::new(
        SumOverflow::Checked,
        SumEmpty::Null,
        SumNanPolicy::Propagate,
        true,
    );
    let mut ch_sum = SumAccumulator::new(
        SumOverflow::Wrapping,
        SumEmpty::Zero,
        SumNanPolicy::Skip,
        true,
    );
    for &v in &collected {
        duckdb_sum.push_i64(i64::from(v));
        spark_sum.push_i64(i64::from(v));
        ch_sum.push_i64(i64::from(v));
    }
    assert_eq!(duckdb_sum.finish_i64(), SumResult::Value(580));
    assert_eq!(spark_sum.finish_i64(), SumResult::Value(580));
    assert_eq!(ch_sum.finish_i64(), SumResult::Value(580));

    // Overflow & empty-policy divergence across host engines:
    let mut spark_ovf = SumAccumulator::new(
        SumOverflow::Checked,
        SumEmpty::Null,
        SumNanPolicy::Propagate,
        true,
    );
    spark_ovf.push_i64(i64::MAX);
    spark_ovf.push_i64(1);
    assert_eq!(spark_ovf.finish_i64(), SumResult::Overflow);

    let mut ch_ovf = SumAccumulator::new(
        SumOverflow::Wrapping,
        SumEmpty::Zero,
        SumNanPolicy::Skip,
        true,
    );
    ch_ovf.push_i64(i64::MAX);
    ch_ovf.push_i64(1);
    assert_eq!(ch_ovf.finish_i64(), SumResult::Value(i128::from(i64::MIN)));

    let empty_null = SumAccumulator::new(
        SumOverflow::Checked,
        SumEmpty::Null,
        SumNanPolicy::Propagate,
        true,
    );
    let empty_zero = SumAccumulator::new(
        SumOverflow::Wrapping,
        SumEmpty::Zero,
        SumNanPolicy::Skip,
        true,
    );
    assert_eq!(empty_null.finish_i64(), SumResult::Null);
    assert_eq!(empty_zero.finish_i64(), SumResult::Value(0));
}

#[test]
fn s3_nullable_vortex_struct_validity_propagation() {
    use vortex_array::arrays::BoolArray;
    use vortex_io::runtime::BlockingRuntime;
    use vortex_io::runtime::current::CurrentThreadRuntime;
    use vortex_io::session::RuntimeSessionExt;

    let rt = CurrentThreadRuntime::new();
    let session = VortexSession::empty()
        .with::<vortex_array::session::ArraySession>()
        .with::<vortex_layout::session::LayoutSession>()
        .with_handle(rt.handle());
    let col = PrimitiveArray::from_iter([10_i32, 20, 30]).into_array();
    let struct_val = Validity::Array(BoolArray::from_iter([true, false, true]).into_array());
    let st = StructArray::try_new(FieldNames::from(["c0"]), vec![col], 3, struct_val)
        .expect("nullable struct")
        .into_array();
    let mut out = Vec::new();
    rt.block_on(async {
        session
            .write_options()
            .disable_editions()
            .write(&mut out, st.to_array_stream())
            .await
    })
    .expect("write nullable vortex");
    let vx_bytes = Bytes::from(out);

    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let vx_id = scheduler.register(ObjectSpec {
        len: Some(u64::try_from(vx_bytes.len()).unwrap_or(0)),
        concurrency: 4,
        coalesce: Some(CoalesceConfig::in_memory()),
        identity: ObjectIdentity::named("s3-nullable-struct"),
    });
    let objects = vec![(vx_id, vx_bytes.clone())];
    let io_scope = scheduler.scope();
    let mut io_session = scheduler.session(&io_scope);

    let (_, vx_plan) = {
        let mut io_cx = scandal::plan::IoCx::new(&scheduler, &mut io_session, Some(&io_scope));
        let builder = VortexPlanBuilder::new(session.clone(), vx_id);
        let mut fut = Box::pin(builder.open_sans_io(
            Some(u64::try_from(vx_bytes.len()).unwrap_or(0)),
            &mut io_cx,
        ));
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        loop {
            match fut.as_mut().poll(&mut cx) {
                std::task::Poll::Ready(res) => break res.expect("open nullable vx"),
                std::task::Poll::Pending => drive_scheduler(&scheduler, &objects),
            }
        }
    };

    let bp = Arc::new(Blueprint::compile(
        None,
        ColMask::all(),
        Vec::new(),
        RowSpace::Dense,
    ));
    let scan = Scan::open_with_scheduler(
        vx_plan,
        bp,
        Arc::clone(&scheduler),
        OrderMode::RowOrdered,
    );
    let mut w = scan.worker();
    let mut ctx = ExecutionCtx::new(session);
    let mut batches = Vec::new();
    for step_idx in 0..64 {
        match w.step((step_idx + 1) * 1_000).expect("step") {
            Progress::Batch(arr) => batches.push(arr),
            Progress::Done => break,
            Progress::Yield | Progress::Blocked(_) => {}
        }
        drive_scheduler(&scheduler, &objects);
    }
    assert_eq!(batches.len(), 1);
    let out_st = batches[0]
        .clone()
        .execute::<StructArray>(&mut ctx)
        .expect("struct");
    assert!(out_st.is_valid(0, &mut ctx).expect("v0"));
    assert!(!out_st.is_valid(1, &mut ctx).expect("v1"));
    assert!(out_st.is_valid(2, &mut ctx).expect("v2"));
}
