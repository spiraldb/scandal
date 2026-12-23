//! Completed regions and retired workers produce the same movable partials.
use std::thread::{self, ThreadId};

use vortex_array::Columnar;
use vortex_session::registry::CachedId;

use super::*;
use crate::operator::ComputeWork;
use crate::plan::{AggregateArgs, AggregateFnId, AggregateFnVTable};

fn next_work(worker: &mut ScanWorker) -> VortexResult<ComputeWork> {
    let ScanWorkerProgress::Compute(work) = worker.step()? else {
        panic!("expected ready work")
    };
    Ok(work)
}

#[test]
fn delayed_merges_keep_disjoint_selector_winners() -> VortexResult<()> {
    let parts = [[3, 2], [6, 1], [9, 4], [5, 8]].map(|rows| leaf(None, rows));
    let scan = selector_scan(Plan::from_partitions(
        parts[0].dtype().clone(),
        parts.into(),
    ));
    let mut worker = scan.worker();
    let first = next_work(&mut worker)?;
    let second = next_work(&mut worker)?;
    worker.complete(second.execute())?;
    worker.complete(first.execute())?;
    let prefix = next_work(&mut worker)?;
    assert_eq!(prefix.delivery_row_start(), None);

    // The prefix is away. Decoding and merging the suffix must still progress.
    let third = next_work(&mut worker)?;
    let fourth = next_work(&mut worker)?;
    worker.complete(fourth.execute())?;
    worker.complete(third.execute())?;
    let suffix = next_work(&mut worker)?;
    assert_eq!(suffix.delivery_row_start(), None);
    worker.complete(suffix.execute())?;
    assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
    worker.complete(prefix.execute())?;
    let final_pair = next_work(&mut worker)?;
    assert_eq!(final_pair.delivery_row_start(), None);
    worker.complete(final_pair.execute())?;
    assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
    assert_eq!(worker.finish_aggregates()?, expected(8));
    Ok(())
}

#[derive(Clone, Debug)]
struct SummaryTotal(ThreadId);

type Args<'a> = AggregateArgs<'a, EmptyOptions>;

impl AggregateFnVTable for SummaryTotal {
    type Options = EmptyOptions;
    type Partial = u64;

    fn id(&self) -> AggregateFnId {
        static ID: CachedId = CachedId::new("test.summary_total");
        *ID
    }

    fn return_dtype(&self, _: &EmptyOptions, _: &DType) -> Option<DType> {
        Some(DType::Primitive(PType::U64, Nullability::NonNullable))
    }

    fn partial_dtype(&self, opts: &EmptyOptions, input: &DType) -> Option<DType> {
        self.return_dtype(opts, input)
    }

    fn empty_partial(&self, _: Args<'_>) -> VortexResult<u64> {
        Ok(0)
    }

    fn partial_from_scalar(&self, _: Args<'_>, value: &Scalar) -> VortexResult<u64> {
        assert_ne!(self.0, thread::current().id(), "summary consumed on driver");
        Ok(value.as_primitive().as_::<u64>().unwrap())
    }

    fn merge_partials(&self, _: Args<'_>, a: u64, b: u64) -> VortexResult<u64> {
        assert_ne!(self.0, thread::current().id(), "states merged on driver");
        Ok(a + b)
    }

    fn to_scalar(&self, _: Args<'_>, state: &u64) -> VortexResult<Scalar> {
        Ok(Scalar::from(*state))
    }

    fn is_saturated(&self, _: Args<'_>, _: &u64) -> bool {
        false
    }

    fn accumulate(
        &self,
        _: Args<'_>,
        _: &mut u64,
        _: &Columnar,
        _: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        panic!("decoded a fully answered input")
    }

    fn finalize(&self, _: Args<'_>, states: ArrayRef) -> VortexResult<ArrayRef> {
        Ok(states)
    }

    fn finalize_scalar(&self, args: Args<'_>, state: &u64) -> VortexResult<Scalar> {
        self.to_scalar(args, state)
    }
}

#[derive(Debug)]
struct SummaryFile(DType, u64);

impl LazyNode for SummaryFile {
    fn dtype(&self) -> &DType {
        &self.0
    }

    fn row_domain(&self) -> crate::RowDomain {
        crate::RowDomain::Exact(1)
    }

    fn metadata_query(
        &self,
        req: &crate::plan::MetadataRequest,
        _: Option<usize>,
    ) -> Option<Scalar> {
        let crate::plan::MetadataRequest::Exact(agg) = req else {
            return None;
        };
        agg.func()
            .is::<SummaryTotal>()
            .then(|| Scalar::from(self.1))
    }

    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        panic!("expanded a fully answered input")
    }
}

fn offload(worker: &mut ScanWorker) -> VortexResult<()> {
    let work = next_work(worker)?;
    worker.complete(thread::spawn(move || work.execute()).join().unwrap())
}

#[test]
fn lazy_summaries_and_retired_states_merge_on_the_executor() -> VortexResult<()> {
    let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
    let parts = [7, 11].map(|n| Arc::new(Plan::Lazy(Arc::new(SummaryFile(dtype.clone(), n)))));
    let measure = AggRequest::root(
        dtype.clone(),
        SummaryTotal(thread::current().id()).bind(EmptyOptions),
    );
    let program = ScanRequest::new(None, Emit::scalar_aggregate(vec![measure]))
        .with_reorderable_aggregates(|_| true);
    let scan = Scan::open(
        Plan::from_partitions(dtype, parts.into()),
        program,
        ScanOrder::Unordered,
    )?;
    let mut first = scan.worker();
    let mut peer = scan.worker();
    offload(&mut first)?;
    offload(&mut peer)?;
    drop(first);
    offload(&mut peer)?;
    assert!(matches!(peer.step()?, ScanWorkerProgress::Done));
    assert_eq!(peer.finish_aggregates()?, [Scalar::from(18_u64)]);
    assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
    Ok(())
}
