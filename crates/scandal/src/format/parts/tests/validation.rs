//! Standalone expansion and scan workers must preserve the same physical domain.

use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use super::{Piece, int, lazy};
use crate::compile::EvidenceEvaluator;
use crate::format::{
    ExpandedFile, ExpansionRequest, OrderedScanRequirement, ScanRequirements, SubtreeDemand,
};
use crate::io::{IoLimits, IoScheduler};
use crate::operator::scan::{Scan, ScanOrder, ScanRequest, ScanWorkerProgress};
use crate::plan::{
    ConstantLeaf, Emit, ExpansionScope, FieldId, IoCx, LazyNode, PartitionSource, Plan,
    RowRestriction, RowSet,
};
use crate::split::ResolvedDeleteSource;

#[derive(Debug)]
struct OpenedChunk(Piece);

impl LazyNode for OpenedChunk {
    fn expansion_scope(&self) -> ExpansionScope {
        ExpansionScope::Inherited
    }
    fn estimated_physical_rows(&self) -> u64 {
        self.0.rows
    }
    fn has_exact_physical_rows(&self) -> bool {
        true
    }
    fn dtype(&self) -> &DType {
        self.0.dtype()
    }
    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        panic!("a file refinement cannot accept fresh file deletes")
    }
}

#[test]
fn expanded_roots_cannot_drop_request_deletes() {
    let leaf = ConstantLeaf::new(Scalar::from(0_i64), 4).into_plan();
    let selected = Arc::new(Plan::Selected {
        data: leaf.clone(),
        restriction: RowRestriction::Include(RowSet::from_range(0..3)),
    });
    let deleted = Arc::new(Plan::Deleted {
        data: leaf.clone(),
        deletes: Arc::new(ResolvedDeleteSource::new(RowSet::from_range(2..3))),
    });
    let request = ScanRequest::new(None, Emit::project_all(&int())).with_deletes(Arc::new(
        ResolvedDeleteSource::new(RowSet::from_range(1..2)),
    ));
    let expansion = request.for_expansion(EvidenceEvaluator::default_session());
    let addressed = request
        .clone()
        .with_requirements(ScanRequirements {
            row_address: true,
            ..Default::default()
        })
        .for_expansion(EvidenceEvaluator::default_session());
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoCx::new(&scope, &mut session);
    for plan in [
        leaf,
        selected,
        deleted,
        lazy(OpenedChunk(Piece {
            rows: 4,
            planned: 4,
        })),
        Arc::new(Plan::Empty { dtype: int() }),
    ] {
        if let Plan::Lazy(node) = plan.as_ref() {
            assert!(matches!(
                expansion
                    .expand_table_file(plan.dtype(), node, &mut io)
                    .now_or_never(),
                Some(Err(_))
            ));
            assert!(matches!(
                ExpandedFile::expand(node.as_ref(), &expansion, &mut io).now_or_never(),
                Some(Err(_))
            ));
        }
        assert!(Scan::open(plan.clone(), request.clone(), ScanOrder::Unordered).is_err());
        assert!(matches!(
            plan.expand_parts(&expansion, &mut io, 1).now_or_never(),
            Some(Err(_))
        ));
        assert!(matches!(
            plan.expand_files(&expansion, &mut io, 1).now_or_never(),
            Some(Err(_))
        ));
        assert!(matches!(
            plan.expand_file_plans(&expansion, &mut io, 1)
                .now_or_never(),
            Some(Err(_))
        ));
        assert!(matches!(
            plan.expand_addressed_parts(&[1], &addressed, &mut io, 1)
                .now_or_never(),
            Some(Err(_))
        ));
    }
}

#[test]
fn zone_verification_requires_exact_positions_before_and_after_open() -> VortexResult<()> {
    let request = |verify_within_zones| {
        ScanRequest::new(None, Emit::project_all(&int())).with_requirements(ScanRequirements {
            ordered: Some(OrderedScanRequirement {
                column: FieldId(0),
                descending: false,
                verify_within_zones,
                fine_zones: true,
            }),
            ..Default::default()
        })
    };
    let estimated = lazy(Piece {
        rows: 0,
        planned: 3,
    });
    Scan::open(estimated.clone(), request(false), ScanOrder::Unordered)?;
    assert!(Scan::open(estimated, request(true), ScanOrder::Unordered).is_err());

    // The file promises four physical rows but returns a compacted plan.
    let file = lazy(Piece {
        rows: 4,
        planned: 3,
    });
    let scan = Scan::open(file.clone(), request(true), ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    let mut attempts = 0;
    loop {
        attempts += 1;
        assert!(attempts <= 16, "resident file failed to make progress");
        match worker.step() {
            Ok(ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_)) => continue,
            Err(error) => {
                assert!(error.to_string().contains("exact extent"), "{error}");
                break;
            }
            Ok(_) => panic!("compacted zone was accepted"),
        }
    }
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoCx::new(&scope, &mut session);
    let expansion = request(true).for_expansion(EvidenceEvaluator::default_session());
    let Plan::Lazy(node) = file.as_ref() else {
        unreachable!()
    };
    assert!(matches!(
        ExpandedFile::expand(node.as_ref(), &expansion, &mut io).now_or_never(),
        Some(Err(_))
    ));
    assert!(matches!(
        file.expand_parts(&expansion, &mut io, 1).now_or_never(),
        Some(Err(_))
    ));
    Ok(())
}

#[derive(Debug)]
struct Chunks {
    reserve: bool,
    input: Arc<Plan>,
}

impl PartitionSource for Chunks {
    fn partition_count(&self) -> usize {
        3
    }
    fn is_chunk_sequence(&self) -> bool {
        true
    }
    fn may_need_expansion_permit(&self) -> bool {
        self.reserve
    }
    fn dtype(&self) -> &DType {
        self.input.dtype()
    }
    fn partition_plan(&self, _: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        Ok(self.input.clone())
    }
}

#[test]
fn discovery_capacity_does_not_change_physical_pieces() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoCx::new(&scope, &mut session);
    let expansion = ScanRequest::new(None, Emit::project_all(&int()))
        .for_expansion(EvidenceEvaluator::default_session());
    for reserve in [false, true] {
        let root = Plan::from_partition_source(Arc::new(Chunks {
            reserve,
            input: ConstantLeaf::new(Scalar::from(3_i64), 4).into_plan(),
        }));
        let plans = root
            .expand_file_plans(&expansion, &mut io, 1)
            .now_or_never()
            .unwrap_or_else(|| unreachable!("resident chunks"))?;
        assert_eq!(plans.len(), 1);
        assert!(Arc::ptr_eq(&plans[0], &root));
    }
    Ok(())
}
