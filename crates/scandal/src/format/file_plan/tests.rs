use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::IntoArray;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions};
use vortex_array::arrays::ConstantArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use super::ExpandedFile;
use crate::compile::EvidenceEvaluator;
use crate::format::{ExpansionRequest, ScanRequirements, ZoneAnswers, ZoneGrain};
use crate::io::{IoLimits, IoScheduler};
use crate::operator::scan::ScanRequest;
use crate::plan::{
    AggRequest, ConstantEvidenceSource, ConstantLeaf, DeleteSource, EvidenceView, FieldId, IoCx,
    LazyNode, MetadataRequest, Plan, RowSet, SchemaProjection,
};
use crate::scan::{Scan, ScanOrder, ScanWorkerProgress};
use crate::split::{ResolvedDeleteSource, WindowedPlan};

const KEY: DType = DType::Primitive(PType::I64, Nullability::NonNullable);

#[derive(Debug)]
struct Footer {
    dtype: DType,
    lengths: Vec<u64>,
}

impl LazyNode for Footer {
    fn accepts_root_deletes(&self) -> bool {
        true
    }

    fn row_domain(&self) -> crate::RowDomain {
        crate::RowDomain::Exact(4)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn has_membership_index(&self, column: FieldId) -> bool {
        column == FieldId(0)
    }

    fn exact_summary(&self, request: &AggRequest) -> Option<Scalar> {
        request.is_row_count().then(|| Scalar::from(4_u64))
    }

    fn zone_aggregates(&self, requests: &[MetadataRequest], _: ZoneGrain) -> Option<ZoneAnswers> {
        if MetadataRequest::shared_physical_field(requests, &self.dtype)? != FieldId(0) {
            return None;
        }
        let count = Scalar::from(0_u64).into_nullable();
        Some(ZoneAnswers {
            zone_row_counts: self.lengths.iter().copied().collect(),
            columns: vec![ConstantArray::new(count, self.lengths.len()).into_array()],
            fine: true,
        })
    }

    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        unreachable!("metadata lookup and projection must never open a file")
    }
}

fn build_request(dtype: &DType, positional: bool) -> ScanRequest {
    ScanRequest::new(None, crate::plan::Emit::project_all(dtype)).with_requirements(
        ScanRequirements {
            row_address: positional,
            finest_zones: vec![FieldId(0)],
            ..ScanRequirements::default()
        },
    )
}

fn footer(dtype: DType) -> Arc<dyn LazyNode> {
    Arc::new(Footer {
        dtype,
        lengths: vec![1, 3],
    })
}

fn rows() -> Arc<Plan> {
    let part = |n: i64| ConstantLeaf::new(Scalar::from(n), 2).into_plan();
    Plan::from_partitions(KEY, vec![part(1), part(2)])
}

#[test]
fn file_answers_stay_with_the_original_rows_and_execution_visits_only_data() -> VortexResult<()> {
    let host = build_request(&KEY, true);
    let request = host.for_expansion(EvidenceEvaluator::default_session());
    let mut plan = ExpandedFile::new(rows())
        .with_file_zones(&request, || footer(KEY))
        .plan;
    let questions = [MetadataRequest::Exact(AggRequest::root(
        KEY,
        NullCount.bind(EmptyOptions),
    ))];
    let ask = |p: &Plan| p.zone_aggregates(&questions, ZoneGrain::Finest);
    assert!(matches!(plan.evidence(), EvidenceView::Zoned { .. }));
    assert!(plan.has_membership_index(FieldId(0)));
    assert!(plan.exact_summary(&AggRequest::row_count()).is_none());
    assert!(!plan.has_lazy_nodes());
    assert!(!plan.needs_expansion_permit());
    assert_eq!(plan.work_units(), 2);
    let mut splitter = Scan::splitter(Arc::clone(&plan), 2).with_child_sources(["first", "second"]);
    let crate::split::SplitterProgress::Done(splits) = splitter.step()? else {
        panic!("resident data blocked on an open")
    };
    assert_eq!(splitter.stats().lazy_expansions, 0);
    assert_eq!(
        splits
            .into_iter()
            .map(|part| part.root_row_range)
            .collect::<Vec<_>>(),
        [0..2, 2..4]
    );
    let full = WindowedPlan::slice(&plan, 0..4)?;
    let partial = WindowedPlan::slice(&plan, 1..4)?;
    assert_eq!(ask(&full).unwrap().zone_row_counts.as_slice(), &[1, 3]);
    assert!(ask(&partial).is_none());
    let runs = plan.split_runs(2, None)?;
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().all(|(run, _)| ask(run).is_none()));

    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scan =
        Scan::open_with_scheduler(Arc::clone(&plan), host, scheduler, ScanOrder::RowOrdered)?;
    let mut worker = scan.worker();
    let mut count = 0;
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute()?)?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => count += batch.len(),
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(count, 4);

    let Plan::Zoned { data, .. } = Arc::make_mut(&mut plan) else {
        unreachable!()
    };
    *data = ConstantLeaf::new(Scalar::from(42_i64), 4).into_plan();
    assert!(ask(&plan).is_none());
    assert!(!plan.has_membership_index(FieldId(0)));
    Ok(())
}

#[test]
fn mismatched_domains_external_deletes_and_malformed_tables_decline() {
    let session = EvidenceEvaluator::default_session();
    let request = build_request(&KEY, true).for_expansion(session);
    let deleted = build_request(&KEY, true)
        .with_deletes(Arc::new(ResolvedDeleteSource::new(RowSet::from_range(
            1..2,
        ))))
        .for_expansion(session);
    let short = ConstantLeaf::new(Scalar::from(1_i64), 3).into_plan();
    let wrong_type = ConstantLeaf::new(Scalar::from(1_u64), 4).into_plan();
    for (data, request) in [
        (short, &request),
        (wrong_type, &request),
        (rows(), &deleted),
    ] {
        let plan = ExpandedFile::new(Arc::clone(&data)).with_file_zones(request, || footer(KEY));
        assert!(Arc::ptr_eq(&plan.plan, &data));
    }
    let questions = [MetadataRequest::Exact(AggRequest::root(
        KEY,
        NullCount.bind(EmptyOptions),
    ))];
    for lengths in [vec![0, 4], vec![1, 2], vec![u64::MAX, 5]] {
        let plan = ExpandedFile::new(rows())
            .with_file_zones(&request, || {
                Arc::new(Footer {
                    dtype: KEY,
                    lengths,
                })
            })
            .plan;
        assert!(
            plan.zone_aggregates(&questions, ZoneGrain::Finest)
                .is_none()
        );
    }
}

#[test]
fn projection_rebinds_only_unchanged_columns_and_preserves_real_opens() -> VortexResult<()> {
    let physical = DType::Struct(
        [("key", KEY)].into_iter().collect(),
        Nullability::NonNullable,
    );
    let table = DType::Struct(
        [("added", KEY.as_nullable()), ("key", KEY)]
            .into_iter()
            .collect(),
        Nullability::NonNullable,
    );
    let projection = SchemaProjection::try_new(&table, &physical)?.unwrap();
    let request =
        build_request(&physical, true).for_expansion(EvidenceEvaluator::default_session());
    let deferred = Arc::new(Plan::Lazy(footer(physical.clone())));
    let plan = ExpandedFile::new(Arc::clone(&deferred))
        .with_file_zones(&request, || footer(physical.clone()))
        .plan;
    let projected = projection.apply_file(&plan, &request)?;
    assert!(projected.needs_expansion_permit());
    assert!(projected.has_membership_index(FieldId(1)));
    assert!(!projected.has_membership_index(FieldId(0)));
    let questions = [MetadataRequest::top_field(
        &table,
        FieldId(1),
        NullCount.bind(EmptyOptions),
    )?];
    assert!(
        projected
            .zone_aggregates(&questions, ZoneGrain::Finest)
            .is_some()
    );
    let pruning =
        build_request(&physical, false).for_expansion(EvidenceEvaluator::default_session());
    assert!(matches!(
        projection.apply_file(&plan, &pruning)?.as_ref(),
        Plan::Lazy(_)
    ));
    assert!(matches!(
        projection.apply_file(&deferred, &request)?.as_ref(),
        Plan::Lazy(_)
    ));
    Ok(())
}

#[test]
fn resident_answers_and_runtime_partitions_compose_in_either_order() -> VortexResult<()> {
    let host = build_request(&KEY, true);
    let request = host.for_expansion(EvidenceEvaluator::default_session());
    let questions = [MetadataRequest::Exact(AggRequest::root(
        KEY,
        NullCount.bind(EmptyOptions),
    ))];
    let attach = |data| {
        ExpandedFile::new(data)
            .with_file_zones(&request, || footer(KEY))
            .plan
    };
    let constant = |data| ConstantEvidenceSource::wrap(data, [(FieldId(0), Scalar::from(7_i64))]);
    let data = ConstantLeaf::new(Scalar::from(7_i64), 4).into_plan();
    assert!(
        constant(data.clone())
            .zone_aggregates(&questions, ZoneGrain::Reorderable)
            .is_none()
    );
    for plan in [attach(constant(data.clone())), constant(attach(data))] {
        for grain in [ZoneGrain::Finest, ZoneGrain::Reorderable] {
            let answers = plan
                .zone_aggregates(&questions, grain)
                .expect("footer grain");
            assert_eq!(answers.zone_row_counts.as_slice(), &[1, 3]);
        }
        assert!(plan.has_membership_index(FieldId(0)));
        let Plan::Zoned { data, zones } = plan.execution_data().as_ref() else {
            panic!("resident answers hid the executable partition")
        };
        assert!(zones.partition(data).is_some());
        let deletes: Arc<dyn DeleteSource> =
            Arc::new(ResolvedDeleteSource::new(RowSet::from_range(1..2)));
        let deleted = plan.with_file_deletes(Some(&deletes), 0)?;
        assert!(
            deleted
                .zone_aggregates(&questions, ZoneGrain::Finest)
                .is_none()
        );
        assert!(deleted.exact_summary(&AggRequest::row_count()).is_none());
    }
    Ok(())
}

#[test]
fn executable_zones_cannot_follow_a_replaced_child_or_guess_lazy_visibility() {
    let questions = [MetadataRequest::Exact(AggRequest::root(
        KEY,
        NullCount.bind(EmptyOptions),
    ))];
    let value = Scalar::from(4_i64);
    let data = ConstantLeaf::new(value.clone(), 4).into_plan();
    let mut plan = ConstantEvidenceSource::wrap(data, [(FieldId(0), value.clone())]);
    let ask = |p: &Plan| p.zone_aggregates(&questions, ZoneGrain::Finest);
    assert_eq!(ask(&plan).unwrap().zone_row_counts.as_slice(), &[4]);
    let Plan::Zoned { data, .. } = Arc::make_mut(&mut plan) else {
        unreachable!()
    };
    *data = rows();
    assert!(ask(&plan).is_none());
    assert!(matches!(plan.execution_data().as_ref(), Plan::Concat(_)));

    let lazy = Arc::new(Plan::Lazy(Arc::new(Footer {
        dtype: KEY,
        lengths: vec![],
    })));
    assert!(
        ask(&ConstantEvidenceSource::wrap(
            lazy,
            [(FieldId(0), value.clone())]
        ))
        .is_none()
    );
    let opaque = Arc::new(Plan::Deleted {
        data: rows(),
        deletes: Arc::new(ResolvedDeleteSource::new(RowSet::from_range(0..1))),
    });
    let restricted = ConstantEvidenceSource::wrap(opaque, [(FieldId(0), value)]);
    assert!(ask(&restricted).is_none());
}
