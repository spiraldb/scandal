//! A scan runs its request: every lazy node it expands, however late, sees the request's requirements and hints
//! and counts the zones it prunes in the scan's telemetry.

use std::sync::Arc;

use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use parking_lot::Mutex;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_error::VortexResult;

use crate::format::{ExpansionRequest, ScanHints, ScanRequirements};
use crate::io::{IoLimits, IoScheduler};
use crate::operator::scan::ScanRequest;
use crate::plan::{Emit, FieldId, IoCx, LazyNode, Plan};

use super::{Scan, ScanOrder, ScanWorkerProgress};

/// A file whose metadata prunes all its zones, `static_zones` of them by static conjuncts and
/// `dynamic_zones` more by dynamic ones, recording the requirements and hints of each request it expands for.
#[derive(Debug)]
struct PrunedFile {
    dtype: DType,
    rows: u64,
    static_zones: u64,
    dynamic_zones: u64,
    seen: Arc<Mutex<Vec<(ScanRequirements, ScanHints)>>>,
}

impl LazyNode for PrunedFile {
    fn row_domain(&self) -> crate::RowDomain {
        crate::RowDomain::Estimated(self.rows)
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
            .push((request.requirements().clone(), request.hints().clone()));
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
    let requirements = ScanRequirements {
        finest_zones: vec![FieldId(0)],
        ..ScanRequirements::default()
    };
    let hints = ScanHints {
        expected_workers: 3,
        target_morsel_rows: Some(64),
        ..ScanHints::default()
    };
    let request = ScanRequest::new(None, Emit::project_all(&dtype))
        .with_requirements(requirements.clone())
        .with_hints(hints.clone());
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let first = Scan::open_with_scheduler(
        plan.clone(),
        request.clone(),
        scheduler.clone(),
        ScanOrder::Unordered,
    )?;
    let second_hints = ScanHints {
        expected_workers: 1,
        ..ScanHints::default()
    };
    let second = Scan::open_with_scheduler(
        plan,
        request.with_hints(second_hints.clone()),
        scheduler,
        ScanOrder::Unordered,
    )?;

    assert!(std::ptr::eq(first.emit(), second.emit()));
    for scan in [&first, &second] {
        let mut worker = scan.worker();
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute()?)?;
                    continue;
                }
                ScanWorkerProgress::Batch(_) => panic!("all rows pruned"),
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
                ScanWorkerProgress::Done => break,
            }
        }
    }

    // Starting another scan shares the compiled expressions while layout
    // overrides and accounting stay local to that execution.
    for scan in [&first, &second] {
        let telemetry = scan.telemetry();
        assert_eq!(
            (
                telemetry.static_zones_pruned,
                telemetry.dynamic_zones_pruned
            ),
            (4, 2)
        );
    }
    assert_eq!(
        *seen.lock(),
        [
            (requirements.clone(), hints.clone()),
            (requirements.clone(), hints),
            (requirements.clone(), second_hints.clone()),
            (requirements, second_hints),
        ]
    );
    Ok(())
}
