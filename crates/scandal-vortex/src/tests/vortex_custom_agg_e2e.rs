//! End-to-end proof that `scandal-vortex` (`VortexZonePruner` + `VortexFileZoneSource`) evaluates
//! arbitrary custom `AggregateFnVTable`s persisted inside real Vortex `ZonedLayout` auxiliary
//! stats tables via `can_satisfy == Exact` in **0 data-segment I/O**!

#![allow(
    clippy::absolute_paths,
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::cognitive_complexity,
    clippy::expect_used,
    clippy::many_single_char_names,
    clippy::panic,
    clippy::redundant_clone,
    clippy::tests_outside_test_module,
    clippy::type_complexity,
    clippy::unwrap_used,
    clippy::use_debug
)]

use std::num::NonZeroUsize;
use std::sync::Arc;

use crate::VortexPlanBuilder;
use crate::format::VortexZoneTable;
use bytes::Bytes;
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec, PhysicalRead};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    AggRequest, AggregateArgs, AggregateEmptyOptions, AggregateFnId, AggregateFnRef,
    AggregateFnVTable, AggregateFnVTableExt, FieldOrdinal, IoContext, NumericalAggregateOpts,
    bound,
};
use vortex_array::aggregate_fn::fns::{
    count::Count, max::Max, min::Min, null_count::NullCount, sum_v2::SumV2,
};
use vortex_array::aggregate_fn::session::{AggregateFnSession, AggregateFnSessionExt};
use vortex_array::arrays::{ChunkedArray, PrimitiveArray, StructArray};
use vortex_array::dtype::session::DTypeSession;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType};
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_array::stats::Stat;
use vortex_array::validity::Validity;
use vortex_array::{Columnar, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_buffer::ByteBufferMut;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_expr::stats::StatsSession;
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder, register_default_encodings};
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
use vortex_layout::layouts::collect::CollectStrategy;
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex_layout::layouts::zoned::writer::{ZonedLayoutOptions, ZonedStrategy};
use vortex_layout::session::LayoutSession;
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

/// Custom external `AggregateFnVTable` (`SUM(x * x)`) persisted into a Vortex `ZonedLayout` file!
#[derive(Clone, Debug)]
struct VortexSumOfSquares;

impl AggregateFnVTable for VortexSumOfSquares {
    type Options = AggregateEmptyOptions;
    type Partial = i64;

    fn id(&self) -> AggregateFnId {
        static ID: CachedId = CachedId::new("vortex.bounded_min_custom");
        *ID
    }

    fn serialize(&self, _options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(Some(Vec::new()))
    }

    fn deserialize(
        &self,
        _metadata: &[u8],
        _session: &VortexSession,
    ) -> VortexResult<Self::Options> {
        Ok(AggregateEmptyOptions)
    }

    fn return_dtype(&self, _options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        matches!(input_dtype, DType::Primitive(PType::I64, _))
            .then_some(DType::Primitive(PType::I64, Nullability::NonNullable))
    }

    fn partial_dtype(&self, options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        self.return_dtype(options, input_dtype)
    }

    fn empty_partial(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
    ) -> VortexResult<Self::Partial> {
        Ok(0)
    }

    fn partial_from_scalar(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        scalar: &Scalar,
    ) -> VortexResult<Self::Partial> {
        let prim = scalar
            .as_primitive_opt()
            .ok_or_else(|| vortex_err!("expected i64 partial, got {scalar:?}"))?;
        match prim.pvalue() {
            Some(PValue::I64(v)) => Ok(v),
            other => vortex_bail!("expected i64 pvalue, got {other:?}"),
        }
    }

    fn merge_partials(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        first: Self::Partial,
        second: Self::Partial,
    ) -> VortexResult<Self::Partial> {
        first
            .checked_add(second)
            .ok_or_else(|| vortex_err!("VortexSumOfSquares overflow"))
    }

    fn to_scalar(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        Ok(Scalar::primitive(*partial, Nullability::NonNullable))
    }

    fn is_saturated(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        _partial: &Self::Partial,
    ) -> bool {
        false
    }

    fn accumulate(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        partial: &mut Self::Partial,
        batch: &Columnar,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let arr = match batch {
            Columnar::Canonical(c) => c.clone().into_array(),
            Columnar::Constant(c) => c.clone().into_array(),
        };
        let valid = arr.validity()?.execute_mask(arr.len(), ctx)?;
        let prim = arr.execute::<PrimitiveArray>(ctx)?;
        for (i, &v) in prim.as_slice::<i64>().iter().enumerate() {
            if valid.value(i) {
                let sq = v
                    .checked_mul(v)
                    .ok_or_else(|| vortex_err!("VortexSumOfSquares square overflow"))?;
                *partial = partial
                    .checked_add(sq)
                    .ok_or_else(|| vortex_err!("VortexSumOfSquares sum overflow"))?;
            }
        }
        Ok(())
    }

    fn finalize(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        states: vortex_array::ArrayRef,
    ) -> VortexResult<vortex_array::ArrayRef> {
        Ok(states)
    }

    fn finalize_scalar(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        self.to_scalar(args, partial)
    }
}

fn make_session_with_custom_agg() -> VortexSession {
    let session = VortexSession::empty()
        .with::<MemorySession>()
        .with::<DTypeSession>()
        .with::<ArraySession>()
        .with::<LayoutSession>()
        .with::<ScalarFnSession>()
        .with::<AggregateFnSession>()
        .with::<KernelSession>()
        .with::<StatsSession>()
        .with::<RuntimeSession>();
    vortex_expr::initialize(&session);
    vortex_scan::initialize(&session);
    register_default_encodings(&session);
    session.aggregate_fns().register(VortexSumOfSquares);
    session
}

#[test]
fn vortex_zoned_layout_folds_custom_aggregate_fn_vtable_in_zero_data_io() -> VortexResult<()> {
    const ZONES: usize = 8;
    const ZONE_ROWS: usize = 128;
    const TOTAL_ROWS: usize = ZONES * ZONE_ROWS;

    let session = make_session_with_custom_agg();
    let ks: Vec<i64> = (0..TOTAL_ROWS as i64).collect();
    let vals: Vec<Option<i64>> = ks
        .iter()
        .map(|&k| {
            if k % 9 == 0 {
                None
            } else {
                Some((k % 37) - 18)
            }
        })
        .collect();

    let st = StructArray::try_new(
        FieldNames::from(["k", "val"]),
        vec![
            PrimitiveArray::from_iter(ks.clone()).into_array(),
            PrimitiveArray::from_option_iter(vals.clone()).into_array(),
        ],
        TOTAL_ROWS,
        Validity::NonNullable,
    )?
    .into_array();
    let schema_dt = st.dtype().clone();

    let mut chunks = Vec::with_capacity(ZONES);
    for z in 0..ZONES {
        chunks.push(st.slice((z * ZONE_ROWS)..((z + 1) * ZONE_ROWS))?);
    }
    let chunked = ChunkedArray::try_new(chunks, schema_dt.clone())?.into_array();

    let block_sz = NonZeroUsize::new(ZONE_ROWS).ok_or_else(|| vortex_err!("bad zone_rows"))?;
    let one = NonZeroUsize::new(1).ok_or_else(|| vortex_err!("bad concurrency"))?;
    let val_agg_fns: Arc<[AggregateFnRef]> = Arc::from([
        Min.bind(NumericalAggregateOpts::default()),
        Max.bind(NumericalAggregateOpts::default()),
        NullCount.bind(AggregateEmptyOptions),
        Count.bind(NumericalAggregateOpts { skip_nans: false }),
        SumV2.bind(NumericalAggregateOpts { skip_nans: false }),
        VortexSumOfSquares.bind(AggregateEmptyOptions),
    ]);
    let val_zoned_writer = Arc::new(ZonedStrategy::new(
        ChunkedLayoutStrategy::new(FlatLayoutStrategy::default()),
        CollectStrategy::new(FlatLayoutStrategy::default()),
        ZonedLayoutOptions {
            block_size: block_sz,
            aggregate_fns: Some(val_agg_fns),
            concurrency: one,
        },
    ));

    let sess_w = session.clone();
    let vx_bytes = vx_block_on(|handle| async move {
        let sess = sess_w.with_handle(handle);
        let strategy = WriteStrategyBuilder::from_session(&sess)
            .with_row_block_size(ZONE_ROWS)
            .with_data_block_target_bytes(None)
            .with_field_writer(scandal::plan::FieldPath::from_name("val"), val_zoned_writer)
            .build();
        let mut out = ByteBufferMut::empty();
        sess.write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut out, chunked.to_array_stream())
            .await?;
        Ok::<_, vortex_error::VortexError>(Bytes::copy_from_slice(out.freeze().as_slice()))
    })?;

    // Open via `VortexPlanBuilder` over `WHERE k >= 512` (prunes zones 0..4, 100% satisfies zones 4..8!).
    let pred = bound::gt_eq(bound::col("k", schema_dt.clone()), bound::lit(512_i64));
    let reqs = vec![
        AggRequest::row_count(),
        AggRequest::top_field(
            &schema_dt,
            FieldOrdinal(1),
            Count.bind(NumericalAggregateOpts { skip_nans: false }),
        )?,
        AggRequest::top_field(
            &schema_dt,
            FieldOrdinal(1),
            SumV2.bind(NumericalAggregateOpts { skip_nans: false }),
        )?,
        AggRequest::top_field(
            &schema_dt,
            FieldOrdinal(1),
            VortexSumOfSquares.bind(AggregateEmptyOptions),
        )?,
    ];
    let request = ScanRequest::new(Some(pred), scandal::plan::Emit::scalar_aggregate(reqs));

    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj = scheduler.register(ObjectSpec::new(
        ObjectIdentity::named("custom_agg.vortex"),
        16,
        None,
        Some(vx_bytes.len() as u64),
    ));
    let drv = MemoryObjectDriver::new();
    drv.insert(obj, vx_bytes.clone());

    let (_, plan) = {
        let scope = scheduler.scope();
        let mut io_sess = scope.session();
        let mut node_io = IoContext::new(&scope, &mut io_sess);
        let builder = VortexPlanBuilder::new(session.clone(), obj)
            .with_target_morsel_rows(Some(ZONE_ROWS as u64));
        let expansion = request.for_expansion(&session);
        let mut fut = std::pin::pin!(builder.open_for(
            Some(vx_bytes.len() as u64),
            Some(&expansion),
            &mut node_io,
        ));
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        loop {
            if let std::task::Poll::Ready(res) = fut.as_mut().poll(&mut cx) {
                break res?;
            }
            let mut prs: Vec<PhysicalRead> = Vec::new();
            scheduler.take_reads(32, &mut prs);
            for pr in prs {
                let id = pr.id;
                if let Some(r) = drv.execute_read_sync(&pr) {
                    scheduler.complete(id, r);
                }
            }
        }
    };

    let open_gets = drv.object_gets(obj);
    let scan =
        Scan::builder_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::Unordered)?
            .with_session(session)
            .start();
    let mut worker = scan.worker();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Batch(_)
            | ScanWorkerProgress::Yield
            | ScanWorkerProgress::Blocked(_) => {}
        }
        let mut prs: Vec<PhysicalRead> = Vec::new();
        scheduler.take_reads(32, &mut prs);
        for pr in prs {
            let id = pr.id;
            if let Some(r) = drv.execute_read_sync(&pr) {
                scheduler.complete(id, r);
            }
        }
    }

    let scan_gets = drv.object_gets(obj) - open_gets;
    vortex_ensure!(
        scan_gets == 0,
        "Expected 0 data-segment GETs when folding custom VortexSumOfSquares from ZonedLayout stats, got {scan_gets}"
    );

    let out = worker.finish_aggregates()?;
    let live_vals: Vec<Option<i64>> = ks
        .iter()
        .zip(&vals)
        .filter_map(|(&k, v)| (k >= 512).then_some(*v))
        .collect();
    let expected_cnt = live_vals.iter().flatten().count() as u64;
    let expected_sum: i64 = live_vals.iter().flatten().copied().sum();
    let expected_sq: i64 = live_vals.iter().flatten().map(|&v| v * v).sum();

    assert_eq!(
        out,
        vec![
            Scalar::from(512_u64),
            Scalar::from(expected_cnt),
            Scalar::primitive(expected_sum, Nullability::Nullable),
            Scalar::primitive(expected_sq, Nullability::NonNullable),
        ]
    );
    Ok(())
}

#[test]
fn custom_aggregate_with_a_bounded_prefix_cannot_reject_rows() -> VortexResult<()> {
    let session = make_session_with_custom_agg();
    let mut ctx = session.create_execution_ctx();
    let custom = VortexSumOfSquares.bind(AggregateEmptyOptions);
    let values = PrimitiveArray::from_iter([10_000_i64]).into_array();
    let raw = StructArray::from_fields(&[(custom.to_string().as_str(), values)])?;
    // A zone with value 100 satisfies x < 200 even though sum(x*x) is
    // 10000. Neither declared nor legacy lookup may treat that sum as Min.
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    for declarations in [Arc::<[AggregateFnRef]>::from([custom]), Arc::from([])] {
        let table = VortexZoneTable::new(&raw, 1, 1, dtype.clone(), declarations, &mut ctx)?;
        let facts = table.stats(&mut ctx)?;
        assert!(facts[0].as_ref().unwrap().min.is_none());
        let low = table
            .proof_column(&Stat::Min.aggregate_fn().unwrap(), &mut ctx)?
            .unwrap();
        assert!(low.execute_scalar(0, &mut ctx)?.is_null());
    }
    Ok(())
}
