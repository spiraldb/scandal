//! A consumer may keep an emitted state after the worker that produced it exits.

#[path = "partials/generations.rs"]
mod generations;

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::future::BoxFuture;
use scandal::format::ExpansionRequest;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{AccumulatorSet, Scan, ScanOptions, ScanOrder, ScanWorkerProgress};
use scandal::plan::Emit;
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, IoContext, LazyNode, NumericalAggregateOpts, Plan, RowIdLeaf,
};
use scandal::plan::{AggregateEmptyOptions, CompareOperator, dynamic};
use vortex_array::aggregate_fn::fns::all_null::AllNull;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail};
use vortex_expr::root;

use super::{Host, ID, Rendezvous};

#[test]
fn committed_windows_allow_dynamic_selection_but_require_stable_measures() -> VortexResult<()> {
    let plan = RowIdLeaf::new(1, 8).into_plan();
    let predicate = dynamic(
        CompareOperator::Lt,
        || Some(4_u64.into()),
        ID.clone(),
        true,
        root(),
    )
    .bind(&ID)?;
    let start = |request| {
        Scan::builder(Arc::clone(&plan), request, ScanOrder::Unordered)?
            .start_partials(NonZeroUsize::MIN)
    };
    let request = ScanRequest::new(
        None,
        Emit::scalar_aggregate(vec![AggRequest::expr(
            predicate.clone(),
            AllNull.bind(AggregateEmptyOptions),
        )]),
    )
    .with_reorderable_aggregates(|req| req.func().is::<AllNull>());
    assert!(start(request).is_err());
    let scan = start(ScanRequest::new(
        Some(predicate),
        Emit::scalar_aggregate(requests(&ID)),
    ))?;
    let states = Host::Fixed.run(&scan, vec![Rendezvous::Solo]);
    let values = merge(&scan, &states, 1)?;
    assert_eq!(values[0], Scalar::from(3_u64));
    assert_eq!(values[1].as_primitive().as_::<u64>(), Some(6));
    Ok(())
}

fn requests(dtype: &DType) -> Vec<AggRequest> {
    let sum = AggRequest::root(dtype.clone(), SumV2.bind(NumericalAggregateOpts::default()));
    vec![AggRequest::row_count(), sum]
}

fn measures(dtype: &DType) -> ScanRequest {
    ScanRequest::new(None, Emit::scalar_aggregate(requests(dtype)))
}

fn merge(scan: &Scan, batches: &[ArrayRef], cap: usize) -> VortexResult<Vec<Scalar>> {
    let requests = scan.emit().aggregates();
    let types = requests
        .iter()
        .map(|req| req.partial_dtype().expect("mergeable aggregate"))
        .collect::<Vec<_>>();
    // SUM's state includes an emptiness flag. A finalized value cannot be
    // substituted even if the sum of this particular slice is non-null.
    assert_ne!(Some(&types[1]), requests[1].return_dtype().as_ref());
    let names = FieldNames::from_iter((0..types.len()).map(|i| format!("a{i}")));
    let schema = DType::Struct(StructFields::new(names, types), Nullability::NonNullable);
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let mut state = AccumulatorSet::try_new(requests)?;
    for batch in batches.iter().rev() {
        assert_eq!(batch.len(), 1);
        assert_eq!(batch.dtype(), &schema);
        let row = batch.execute_scalar(0, &mut ctx)?;
        let fields = row.as_struct();
        let count = fields.field_by_idx(0).expect("count");
        let rows = count.as_primitive().as_::<u64>().expect("non-null count");
        assert!((1..=cap as u64).contains(&rows), "rows={rows} cap={cap}");
        state.merge_partial(0, &count)?;
        for slot in 1..requests.len() {
            state.merge_partial(slot, &fields.field_by_idx(slot).expect("sum state"))?;
        }
    }
    state.finish()
}

#[test]
fn one_dense_morsel_survives_a_paused_consumer_and_worker_handoff() -> VortexResult<()> {
    let rows = 65_537_u64;
    let plan = RowIdLeaf::new(1, rows).into_plan();
    let builder = || {
        Scan::builder(Arc::clone(&plan), measures(&ID), ScanOrder::Unordered).expect("valid scan")
    };
    let mut worker = builder().start().worker();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Done => break,
            _ => vortex_bail!("unexpected output from a resident one-shot reduction"),
        }
    }
    let expected = worker.finish_aggregates()?;
    assert_eq!(expected[0], Scalar::from(rows));
    assert_eq!(
        expected[1].as_primitive().as_::<u64>(),
        Some(rows * (rows + 1) / 2)
    );

    for host in [Host::Fixed, Host::Tokio] {
        for cap in [257, 8192, 100_000] {
            let scan = builder().start_partials(NonZeroUsize::new(cap).expect("positive cap"))?;
            let mut batches = Vec::new();
            if cap < 8192 {
                // Stop polling as soon as the first slice is ready. The cursor
                // for the remaining input must outlive this worker.
                let mut producer = scan.worker();
                loop {
                    match producer.step()? {
                        ScanWorkerProgress::Compute(work) => {
                            producer.complete(work.execute())?;
                            continue;
                        }
                        ScanWorkerProgress::Batch(batch) => {
                            batches.push(batch);
                            break;
                        }
                        ScanWorkerProgress::Yield => {}
                        _ => vortex_bail!("expected the first resident slice"),
                    }
                }
                drop(producer);
                assert!(!scan.shared_work_exhausted());
                assert_eq!(scan.unclaimed_work(), 1, "one suspended input batch");
            }
            batches.extend(host.run(&scan, vec![Rendezvous::Solo, Rendezvous::Solo]));
            assert_eq!(merge(&scan, &batches, cap)?, expected);
        }
    }
    Ok(())
}

#[test]
fn pending_host_compute_still_owns_partial_windows() -> VortexResult<()> {
    for abandon in [true, false] {
        let scan = Scan::builder(
            RowIdLeaf::new(1, 64).into_plan(),
            measures(&ID),
            ScanOrder::Unordered,
        )?
        .start_partials(NonZeroUsize::new(7).expect("positive cap"))?;
        let mut worker = scan.worker();
        let ScanWorkerProgress::Compute(work) = worker.step()? else {
            vortex_bail!("missing first input")
        };
        let ScanWorkerProgress::Blocked(waiter) = worker.step()? else {
            vortex_bail!("compute is still outstanding")
        };
        if abandon {
            drop(worker);
            assert!(scan.worker().step().is_err());
            assert!(scan.is_cancelled());
            continue;
        }
        let mut batches = Vec::new();
        worker.complete(work.execute())?;
        assert!(waiter.has_advanced());
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Batch(batch) => batches.push(batch),
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => vortex_bail!("unexpected wait after completion"),
            }
        }
        assert!(worker.take_accumulators().is_err());
        drop(worker);
        assert_eq!(merge(&scan, &batches, 7)?[0], Scalar::from(64_u64));
        assert!(!scan.has_unclaimed_work());
    }
    Ok(())
}

#[test]
fn empty_input_leaves_finalization_to_the_consumer() -> VortexResult<()> {
    let scan = Scan::builder(
        RowIdLeaf::new(0, 0).into_plan(),
        measures(&ID),
        ScanOrder::Unordered,
    )?
    .start_partials(NonZeroUsize::MIN)?;
    let batches = Host::Fixed.run(&scan, vec![Rendezvous::Solo]);
    assert!(batches.is_empty());
    let output = merge(&scan, &batches, 1)?;
    assert_eq!(output[0], Scalar::from(0_u64));
    assert!(output[1].is_null());
    Ok(())
}

#[derive(Debug)]
struct WindowedFile {
    opens: Arc<AtomicUsize>,
    base: u64,
    sum: Option<Scalar>,
}

impl LazyNode for WindowedFile {
    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(3)
    }

    fn dtype(&self) -> &DType {
        &ID
    }

    fn metadata_query(
        &self,
        req: &scandal::plan::MetadataRequest,
        _max_summaries: Option<usize>,
    ) -> Option<Scalar> {
        let scandal::plan::MetadataRequest::Exact(request) = req else {
            return None;
        };
        if self.sum.is_some() && request.is_row_count() {
            Some(Scalar::from(self.row_domain().estimated_rows()))
        } else if request.func().is::<SumV2>() {
            self.sum.clone()
        } else {
            None
        }
    }

    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        self.opens.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            Ok(RowIdLeaf::new(self.base, self.row_domain().estimated_rows()).into_plan())
        })
    }
}

#[test]
fn fixed_struct_state_can_answer_more_rows_than_the_window() -> VortexResult<()> {
    let base = Scan::builder(
        RowIdLeaf::new(1, 3).into_plan(),
        measures(&ID),
        ScanOrder::Unordered,
    )?
    .start();
    let mut worker = base.worker();
    while !matches!(worker.step_inline()?, ScanWorkerProgress::Done) {}
    let sum = worker.take_accumulators()?.export_partials()?[1].clone();
    let opens = Arc::new(AtomicUsize::new(0));
    let root = Arc::new(Plan::Lazy(Arc::new(WindowedFile {
        base: 1,
        opens: Arc::clone(&opens),
        sum,
    })));
    let scan = Scan::builder(root, measures(&ID), ScanOrder::Unordered)?
        .start_partials(NonZeroUsize::MIN)?;
    let batches = Host::Fixed.run(&scan, vec![Rendezvous::Solo]);
    assert_eq!(opens.load(Ordering::Relaxed), 0);
    let output = merge(&scan, &batches, 3)?;
    assert_eq!(output[0], Scalar::from(3_u64));
    assert_eq!(output[1].as_primitive().as_::<u64>(), Some(6));
    Ok(())
}

fn two_files(opens: [&Arc<AtomicUsize>; 2]) -> Arc<Plan> {
    let files = [1, 4]
        .into_iter()
        .zip(opens)
        .map(|(base, opens)| {
            Arc::new(Plan::Lazy(Arc::new(WindowedFile {
                opens: Arc::clone(opens),
                base,
                sum: None,
            })))
        })
        .collect();
    Plan::from_partitions(ID.clone(), files)
}

#[test]
fn suspended_partial_holds_the_expansion_permit_until_the_last_window() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        let opens = Arc::new(AtomicUsize::new(0));
        let plan = two_files([&opens, &opens]);
        let scan = Scan::builder(plan, measures(&ID), ScanOrder::Unordered)?
            .with_options(
                ScanOptions::new()
                    .with_expected_workers(2)
                    .with_max_expansion_permits_per_scan(1),
            )
            .start_partials(NonZeroUsize::MIN)?;
        let mut owner = scan.worker();
        let mut peer = scan.worker();
        let mut batches = Vec::new();
        while batches.len() < 3 {
            match owner.step()? {
                ScanWorkerProgress::Compute(work) => {
                    owner.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(batch) => batches.push(batch),
                ScanWorkerProgress::Yield => continue,
                _ => vortex_bail!("expected a resident partial window"),
            }
            if batches.len() < 3 {
                assert!(matches!(peer.step()?, ScanWorkerProgress::Blocked(_)));
                assert_eq!(opens.load(Ordering::Relaxed), 1);
                assert_eq!(scan.resource_snapshot().active_expansion_permits, 1);
            }
        }
        assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
        batches
            .extend(host.drive([(owner, Rendezvous::Solo), (peer, Rendezvous::Solo)].into_iter()));
        assert_eq!(opens.load(Ordering::Relaxed), 2);
        assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
        let output = merge(&scan, &batches, 1)?;
        assert_eq!(output[0], Scalar::from(6_u64));
        assert_eq!(output[1].as_primitive().as_::<u64>(), Some(21));
    }
    Ok(())
}

#[test]
fn partials_require_an_unordered_reduction_with_every_slot_reorderable() {
    let unsigned = RowIdLeaf::new(0, 8).into_plan();
    let signed = RowIdLeaf::new_i64(0, 8).into_plan();
    let project = ScanRequest::new(None, Emit::project_all(&ID));
    for builder in [
        Scan::builder(Arc::clone(&unsigned), measures(&ID), ScanOrder::RowOrdered)
            .expect("valid scan"),
        Scan::builder(unsigned, project, ScanOrder::Unordered).expect("valid scan"),
        // COUNT(*) is safe but signed SUM can overflow in a different order.
        Scan::builder(
            Arc::clone(&signed),
            measures(signed.dtype()),
            ScanOrder::Unordered,
        )
        .expect("valid scan"),
    ] {
        assert!(builder.start_partials(NonZeroUsize::MIN).is_err());
    }
}
