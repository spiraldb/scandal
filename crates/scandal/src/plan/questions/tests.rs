use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::IntoArray;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions};
use vortex_array::arrays::ConstantArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::format::{ScanRequest, ZoneAnswers, ZoneGrain};
use crate::plan::{AggRequest, IoCx, LazyLayout, LazyNode, Plan, RowDomain};

const KEY: DType = DType::Primitive(PType::I64, Nullability::Nullable);

#[derive(Debug)]
struct File(RowDomain, ZoneAnswers);

impl LazyNode for File {
    fn layout(&self) -> LazyLayout<'_> {
        LazyLayout::Opaque
    }

    fn row_count(&self) -> u64 {
        self.0.estimate()
    }

    fn has_exact_row_count(&self) -> bool {
        self.0.exact_count().is_some()
    }

    fn dtype(&self) -> &DType {
        const { &KEY }
    }

    fn zone_aggregates(&self, _: &[AggRequest], _: ZoneGrain) -> Option<ZoneAnswers> {
        Some(self.1.clone())
    }

    fn expand<'a>(
        &'a self,
        _: &'a ScanRequest,
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        unreachable!("resident zone lookup cannot expand files")
    }
}

fn file(domain: RowDomain, rows: &[u64]) -> Arc<Plan> {
    let unknown = Scalar::null(DType::Primitive(PType::U64, Nullability::Nullable));
    let answers = ZoneAnswers {
        rows: rows.iter().copied().collect(),
        columns: vec![ConstantArray::new(unknown, rows.len()).into_array()],
        fine: true,
    };
    Arc::new(Plan::Lazy(Arc::new(File(domain, answers))))
}

#[test]
fn zone_boundaries_must_match_each_physical_file() {
    let request = [AggRequest::root(KEY, NullCount.bind(EmptyOptions))];
    let ask = |children| {
        Plan::from_partitions(KEY, children).zone_aggregates(&request, ZoneGrain::Finest)
    };
    let left = file(RowDomain::Exact(3), &[1, 2]);
    let right = file(RowDomain::Exact(4), &[4]);
    let empty = file(RowDomain::Exact(0), &[]);
    let valid = ask(vec![Arc::clone(&left), empty, Arc::clone(&right)]).expect("complete coverage");
    assert_eq!(valid.row_ranges().collect::<Vec<_>>(), [0..1, 1..3, 3..7]);

    let short = file(RowDomain::Exact(3), &[2]);
    let long = file(RowDomain::Exact(4), &[5]);
    assert!(ask(vec![short, long]).is_none());
    assert!(ask(vec![left, file(RowDomain::Estimated(0), &[]), right]).is_none());
    assert!(ask(vec![file(RowDomain::Estimated(3), &[3])]).is_none());
}

#[test]
fn malformed_zone_tables_cannot_prove_a_partition() {
    let request = [AggRequest::root(KEY, NullCount.bind(EmptyOptions))];
    let ask = |plan: &Plan| plan.zone_aggregates(&request, ZoneGrain::Reorderable);
    let full = RowDomain::Exact(u64::MAX);
    assert!(ask(&file(full, &[u64::MAX])).is_some());
    assert!(ask(&file(full, &[u64::MAX, 1])).is_none());
    assert!(ask(&file(full, &[0, u64::MAX])).is_none());
    assert!(ask(&file(full, &[])).is_none());

    let mut answers = ask(&file(full, &[u64::MAX])).expect("one valid zone");
    let malformed = |table| Plan::Lazy(Arc::new(File(full, table)));
    answers.rows = [1, u64::MAX - 1].into_iter().collect();
    assert!(ask(&malformed(answers.clone())).is_none());
    answers.columns[0] = ConstantArray::new(Scalar::null(KEY), 2).into_array();
    assert!(ask(&malformed(answers.clone())).is_none());
    answers.columns.clear();
    assert!(ask(&malformed(answers)).is_none());
}
