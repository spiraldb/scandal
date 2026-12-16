use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::plan::{ZoneBounds, ZoneSource};
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use vortex_array::ArrayRef;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::bound::{and, get_item, lit, lt};

use super::{OpeningEvidence, PrunedWindows, ZoneDemand, ZoneInputs, ZonePart};
use crate::compile::evidence::ZoneFacts;
use crate::compile::{EvidenceEvaluator, ScanProgram, ZoneStats};
use crate::io::{IoLimits, IoScheduler};
use crate::plan::{BoundFieldExt, ColumnSelection, FieldOrdinal, IoContext};
use crate::scan::EvidencePolicy;

#[derive(Default)]
struct Maps {
    mixed: bool,
    policy: EvidencePolicy,
    absent_b: bool,
    gap: bool,
    fail: bool,
    whole: bool,
    reads: AtomicUsize,
    descriptions: AtomicUsize,
}

impl ZoneInputs for Maps {
    type Descriptor = FieldOrdinal;

    fn describe(&self, input: &BoundExpression) -> VortexResult<Option<FieldOrdinal>> {
        self.descriptions.fetch_add(1, Ordering::Relaxed);
        Ok(input
            .physical_field(&schema())
            .filter(|id| !(self.absent_b && id.0 == 1)))
    }

    fn resident(id: &FieldOrdinal) -> bool {
        id.0 == 1
    }

    fn has_resident_parts(&self, id: &FieldOrdinal) -> bool {
        self.mixed && id.0 == 0
    }

    fn supports(id: &FieldOrdinal, agg: &AggregateFnRef) -> bool {
        id.0 == 0 || !agg.is::<Max>()
    }

    async fn column(
        &self,
        input: &BoundExpression,
        id: &FieldOrdinal,
        demand: &ZoneDemand<'_>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let resident = Self::resident(id);
        let parts: Vec<_> = [0..3, 3..7, 7..10]
            .into_iter()
            .filter(|span| !self.gap || span.start != 3)
            .map(|rows| {
                let hot = resident || (self.has_resident_parts(id) && rows.start == 3);
                ZonePart {
                    rows,
                    zone_rows: 4,
                    resident: hot,
                    table: hot,
                }
            })
            .collect();
        demand
            .resolve(10, input, &parts, io, |&hot, _| async move {
                if !hot {
                    self.reads.fetch_add(1, Ordering::Relaxed);
                }
                if self.fail {
                    return Err(vortex_err!("broken table"));
                }
                Ok(Some(Arc::from([Some(ZoneStats {
                    min: Some(Scalar::from(7_i32)),
                    max: (!resident).then(|| Scalar::from(9_i32)),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                })])))
            })
            .await
    }
}

fn schema() -> DType {
    DType::Struct(
        StructFields::new(
            FieldNames::from(["a", "b"]),
            vec![DType::Primitive(PType::I32, Nullability::NonNullable); 2],
        ),
        Nullability::NonNullable,
    )
}

fn field(name: &'static str) -> BoundExpression {
    get_item(name, BoundExpression::new_root(schema()))
}

impl Maps {
    fn prune(&self, filters: Vec<BoundExpression>) -> VortexResult<PrunedWindows> {
        let conjuncts: Vec<_> = filters
            .into_iter()
            .map(|expr| {
                ScanProgram::compile_single_conjunct(
                    expr,
                    ColumnSelection::all(),
                    None,
                    &mut EvidenceEvaluator::pruning_execution_ctx(),
                )
            })
            .collect();
        assert!(conjuncts.iter().all(|c| c.falsify_proof.is_some()));
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let dtype = schema();
        let mut evidence = OpeningEvidence::new(
            10,
            &dtype,
            self.whole
                .then(|| Arc::new(BrokenFooter) as Arc<dyn ZoneSource>),
            self,
            EvidenceEvaluator::default_session(),
        );
        evidence.policy = self.policy;
        evidence
            .evaluate::<false>(&conjuncts, &mut io)
            .now_or_never()
            .expect("inline")
            .map(|(windows, _)| windows)
    }
}

#[test]
fn skip_optional_prunes_only_the_resident_middle_table() -> VortexResult<()> {
    let mut maps = Maps {
        mixed: true,
        policy: EvidencePolicy::SkipOptionalEvidence,
        ..Default::default()
    };
    let filter = lt(field("a"), lit(5_i32));
    assert_eq!(maps.prune(vec![filter.clone()])?.windows, vec![0..3, 7..10]);
    assert_eq!(maps.reads.load(Ordering::Relaxed), 0);

    maps.policy = EvidencePolicy::default();
    assert_eq!(maps.prune(vec![filter])?.rows, 0);
    assert_eq!(maps.reads.load(Ordering::Relaxed), 2);
    Ok(())
}

#[test]
fn resident_elimination_precedes_cold_reads_even_in_one_proof() -> VortexResult<()> {
    let a = lt(field("a"), lit(5_i32));
    let b = lt(field("b"), lit(5_i32));
    for filters in [vec![a.clone(), b.clone()], vec![and(a, b)]] {
        let maps = Maps::default();
        assert_eq!(maps.prune(filters)?.rows, 0);
        assert_eq!(maps.reads.load(Ordering::Relaxed), 0);
        assert_eq!(maps.descriptions.load(Ordering::Relaxed), 2);
    }
    Ok(())
}

#[test]
fn absent_peer_blocks_comparison_but_keeps_independent_branch_and_unknown_gaps() -> VortexResult<()>
{
    let maps = Maps {
        absent_b: true,
        gap: true,
        ..Default::default()
    };
    let compare = lt(field("a"), field("b"));
    assert_eq!(maps.prune(vec![compare.clone()])?.rows, 10);
    assert_eq!(maps.reads.load(Ordering::Relaxed), 0);
    let partial = and(compare, lt(field("a"), lit(5_i32)));
    assert_eq!(maps.prune(vec![partial])?.windows, vec![3..7]);
    assert_eq!(maps.reads.load(Ordering::Relaxed), 2);
    Ok(())
}

#[test]
fn acquisition_errors_are_not_missing_statistics() {
    let maps = Maps {
        fail: true,
        ..Default::default()
    };
    let result = maps.prune(vec![lt(field("a"), lit(5_i32))]);
    assert!(result.is_err_and(|e| e.to_string().contains("broken table")));
}

#[derive(Debug)]
struct BrokenFooter;

impl ZoneSource for BrokenFooter {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 10,
            row_count: 10,
        }
    }

    fn bind_zone_stat<'a>(
        &'a self,
        _: &'a BoundExpression,
        _: &'a AggregateFnRef,
        _: &'a DType,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Option<ArrayRef>>> {
        ready(Err(vortex_err!("broken footer"))).boxed()
    }
}

#[test]
fn footer_failure_does_not_trigger_cold_fallback() {
    let maps = Maps {
        whole: true,
        ..Default::default()
    };
    let result = maps.prune(vec![lt(field("a"), lit(5_i32))]);
    assert!(result.is_err_and(|e| e.to_string().contains("broken footer")));
    assert_eq!(maps.reads.load(Ordering::Relaxed), 0);
}

#[test]
fn previously_loaded_min_does_not_make_missing_max_available() -> VortexResult<()> {
    let maps = Maps::default();
    let keep = lt(field("b"), lit(10_i32));
    let compare = lt(field("a"), field("b"));
    assert_eq!(maps.prune(vec![keep, compare])?.rows, 10);
    assert_eq!(maps.reads.load(Ordering::Relaxed), 0);
    assert_eq!(maps.descriptions.load(Ordering::Relaxed), 2);
    Ok(())
}
