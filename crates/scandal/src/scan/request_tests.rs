//! A scan runs its request: every lazy node it expands, however late, sees the request's needs and tuning
//! and counts the zones it prunes in the scan's telemetry.

use std::sync::Arc;

use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use parking_lot::Mutex;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_error::VortexResult;

use crate::compile::Blueprint;
use crate::format::{ExpansionRequest, ScanNeeds, ScanSpec, ScanTuning};
use crate::io::{IoLimits, IoScheduler};
use crate::plan::{ColMask, FieldId, IoCx, LazyLayout, LazyNode, Plan};

use super::{OrderMode, Scan, WorkerProgress};

/// A file whose metadata prunes all its zones, `static_zones` of them by static conjuncts and
/// `dynamic_zones` more by dynamic ones, recording the needs and tuning of each request it expands for.
#[derive(Debug)]
struct PrunedFile {
    dtype: DType,
    rows: u64,
    static_zones: u64,
    dynamic_zones: u64,
    seen: Arc<Mutex<Vec<(ScanNeeds, ScanTuning)>>>,
}

impl LazyNode for PrunedFile {
    fn layout(&self) -> LazyLayout<'_> {
        LazyLayout::Opaque
    }

    fn row_count(&self) -> u64 {
        self.rows
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        _io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        self.seen
            .lock()
            .push((request.needs().clone(), request.tuning().clone()));
        request.record_pruned(self.static_zones, self.dynamic_zones);
        ready(Ok(Arc::new(Plan::Empty {
            dtype: self.dtype.clone(),
        })))
        .boxed()
    }
}

#[test]
fn deferred_expansions_see_the_request_and_credit_their_pruning() -> VortexResult<()> {
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let file = |static_zones, dynamic_zones| {
        Arc::new(Plan::Lazy(Arc::new(PrunedFile {
            dtype: dtype.clone(),
            rows: 1_000,
            static_zones,
            dynamic_zones,
            seen: Arc::clone(&seen),
        })))
    };
    let plan = Plan::from_partitions(dtype.clone(), vec![file(3, 0), file(1, 2)]);
    let needs = ScanNeeds {
        finest_zones: vec![FieldId(0)],
        ..ScanNeeds::default()
    };
    let tuning = ScanTuning {
        expected_workers: 3,
        target_morsel_rows: Some(64),
        ..ScanTuning::default()
    };
    let request = ScanSpec::new(Arc::new(Blueprint::compile(&dtype, None, ColMask::all())?))
        .with_needs(needs.clone())
        .with_tuning(tuning.clone());
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scan = Scan::open_with_scheduler(plan, request, scheduler, OrderMode::Unordered)?;

    let mut worker = scan.worker();
    let mut rows = 0;
    loop {
        match worker.step()? {
            WorkerProgress::Batch(batch) => rows += batch.len(),
            WorkerProgress::Yield | WorkerProgress::Blocked(_) => {}
            WorkerProgress::Done => break,
        }
    }

    assert_eq!(rows, 0);
    assert_eq!(
        *seen.lock(),
        [(needs.clone(), tuning.clone()), (needs, tuning)]
    );
    let telemetry = scan.telemetry();
    assert_eq!(
        (
            telemetry.zones_pruned_static,
            telemetry.zones_pruned_dynamic
        ),
        (4, 2)
    );
    Ok(())
}
