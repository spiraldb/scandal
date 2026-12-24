use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::plan::{ZoneBounds, ZoneSource};
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::bound::{and, get_item, lit, lt};

use super::{OpeningEvidence, PrunedWindows, ZoneDemand, ZoneInputs};
use crate::compile::evidence::{ProofColumn, ZoneFacts, ZoneTable};
use crate::compile::{EvidenceEvaluator, ScanProgram, ZoneStats};
use crate::io::{IoLimits, IoScheduler};
use crate::plan::{BoundFieldExt, ColumnSelection, FieldOrdinal, IoContext};
use crate::scan::EvidencePolicy;

struct TestPart {
    rows: std::ops::Range<u64>,
    resident: bool,
}

async fn resolve_test_parts<F, Fut>(
    demand: &ZoneDemand<'_>,
    rows: u64,
    input: &BoundExpression,
    parts: &[TestPart],
    io: &mut IoContext<'_>,
    load: F,
) -> VortexResult<Option<ProofColumn>>
where
    F: Fn(bool) -> Fut,
    Fut: Future<Output = VortexResult<Option<Arc<dyn ZoneTable>>>>,
{
    use vortex_array::VortexSessionExecute;

    let mut pending: Vec<usize> = (0..parts.len())
        .filter(|&i| {
            (parts[i].resident || demand.policy() != EvidencePolicy::SkipOptionalEvidence)
                && demand.live().overlaps_range(parts[i].rows.clone())
        })
        .collect();
    if pending.is_empty() {
        return Ok(None);
    }
    pending.sort_by_key(|&i| !parts[i].resident);
    let width = demand.width().min(pending.len());
    let session = demand.session();
    let mut decoded: Vec<_> = IoContext::try_collect_children(pending, width, |i| {
        let part = &parts[i];
        let task = load(part.resident);
        let io = &*io;
        let session = session.clone();
        async move {
            let stats = if let Some(table) = task.await? {
                Some(
                    io.compute(move |_| table.stats(&mut session.create_execution_ctx()))
                        .await?,
                )
            } else {
                None
            };
            Ok::<_, vortex_error::VortexError>((part.rows.clone(), stats))
        }
    })
    .await?;
    let input = input.clone();
    io.compute(move |_| {
        decoded.sort_by_key(|(span, _)| span.start);
        let mut cursor = 0;
        let mut bounds = Vec::new();
        let mut stats = Vec::new();
        for (span, table) in decoded {
            let Some(table) = table else { continue };
            if span.start > cursor {
                bounds.push(cursor..span.start);
                stats.push(None);
            }
            cursor = span.start;
            for zone in table.iter() {
                let end = cursor.saturating_add(4).min(span.end);
                bounds.push(cursor..end);
                stats.push(zone.clone());
                cursor = end;
            }
        }
        if stats.is_empty() {
            return Ok(None);
        }
        if cursor < rows {
            bounds.push(cursor..rows);
            stats.push(None);
        }
        Ok(Some(ProofColumn::Facts(Arc::new(ZoneFacts::column(
            ZoneBounds::Ragged(bounds.into()),
            input,
            stats,
        )?))))
    })
    .await
}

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
    ) -> VortexResult<Option<ProofColumn>> {
        let resident = Self::resident(id);
        let parts: Vec<_> = [0..3, 3..7, 7..10]
            .into_iter()
            .filter(|span| !self.gap || span.start != 3)
            .map(|rows| {
                let hot = resident || (self.has_resident_parts(id) && rows.start == 3);
                TestPart {
                    rows,
                    resident: hot,
                }
            })
            .collect();
        resolve_test_parts(demand, 10, input, &parts, io, |hot| async move {
            if !hot {
                self.reads.fetch_add(1, Ordering::Relaxed);
            }
            if self.fail {
                return Err(vortex_err!("broken table"));
            }
            let table = Table::new(vec![(7, (!resident).then_some(9))]);
            Ok(Some(Arc::new(table) as Arc<dyn ZoneTable>))
        })
        .await
    }
}

struct Table {
    values: Vec<(i32, Option<i32>)>,
    scalar_calls: AtomicUsize,
}

impl Table {
    fn new(values: Vec<(i32, Option<i32>)>) -> Self {
        Self {
            values,
            scalar_calls: AtomicUsize::new(0),
        }
    }
}

impl ZoneTable for Table {
    fn zones(&self) -> usize {
        self.values.len()
    }

    fn stats(&self, _: &mut ExecutionCtx) -> VortexResult<Arc<[Option<ZoneStats>]>> {
        self.scalar_calls.fetch_add(1, Ordering::Relaxed);
        Ok(self
            .values
            .iter()
            .map(|&(min, max)| {
                Some(ZoneStats {
                    min: Some(Scalar::from(min)),
                    max: max.map(Scalar::from),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                })
            })
            .collect())
    }

    fn proof_column(
        &self,
        agg: &AggregateFnRef,
        _: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        if !agg.is::<Min>() {
            return Ok(None);
        }
        Ok(Some(
            PrimitiveArray::from_option_iter(self.values.iter().map(|v| Some(v.0))).into_array(),
        ))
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

fn proven_rows(
    filter: BoundExpression,
    a: &Arc<Table>,
    b: &Arc<Table>,
    b_width: u64,
) -> VortexResult<Vec<std::ops::Range<u64>>> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let conjunct =
        ScanProgram::compile_single_conjunct(filter, ColumnSelection::all(), None, &mut ctx);
    let proof = conjunct.falsify_proof.expect("comparison proof");
    let result = proof.evaluate_columns(
        10,
        |input| {
            let (table, rows_per_zone) = if input == &field("a") {
                (a, 5)
            } else {
                assert_eq!(input, &field("b"));
                (b, b_width)
            };
            Ok(Some(ProofColumn::Table {
                input: input.clone(),
                bounds: ZoneBounds::Fixed {
                    rows_per_zone,
                    row_count: 10,
                },
                table: Arc::clone(table) as Arc<dyn ZoneTable>,
            }))
        },
        &mut ctx,
    )?;
    let mut runs = Vec::new();
    result
        .expect("bound proof")
        .rows()
        .visit_runs(|r| runs.push(r));
    Ok(runs)
}

#[test]
fn native_minima_bind_directly_until_zone_cuts_diverge() -> VortexResult<()> {
    let a = Arc::new(Table::new(vec![(7, Some(8)), (2, Some(3))]));
    let b = Arc::new(Table::new(vec![(1, Some(4)), (8, Some(9))]));
    let filter = and(lt(field("a"), lit(5_i32)), lt(field("b"), lit(5_i32)));
    assert_eq!(proven_rows(filter.clone(), &a, &b, 5)?, vec![0..10]);
    assert_eq!(a.scalar_calls.load(Ordering::Relaxed), 0);
    assert_eq!(b.scalar_calls.load(Ordering::Relaxed), 0);

    // Both tables still have two zones, but neither rules out row 5.
    assert_eq!(proven_rows(filter, &a, &b, 6)?, vec![0..5, 6..10]);
    assert!(a.scalar_calls.load(Ordering::Relaxed) > 0);
    assert!(b.scalar_calls.load(Ordering::Relaxed) > 0);
    Ok(())
}

#[test]
fn unavailable_native_maximum_uses_scalar_stats() -> VortexResult<()> {
    let a = Arc::new(Table::new(vec![(2, Some(8)), (2, Some(3))]));
    let filter = lt(lit(5_i32), field("a"));
    assert_eq!(proven_rows(filter, &a, &a, 5)?, vec![5..10]);
    assert!(a.scalar_calls.load(Ordering::Relaxed) > 0);
    Ok(())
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

    fn bind_zone_stats<'a>(
        &'a self,
        _: &'a [crate::plan::ZoneStatRequest<'a>],
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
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

#[test]
fn ranking_never_triggers_cold_io() -> VortexResult<()> {
    use crate::format::ZoneRankingHint;
    use crate::operator::scan::ScanRequest;
    use crate::plan::{Emit, RowSet};

    let dtype = schema();
    let live = RowSet::from_range(0..10);
    let session = EvidenceEvaluator::default_session();
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));

    let make_req = |column: FieldOrdinal, descending: bool| {
        let mut req = ScanRequest::new(None, Emit::project_all(&dtype));
        req.requirements.dynamic_zone_cols = vec![column];
        req.hints.zone_order = Some(ZoneRankingHint {
            column,
            descending,
            nulls_first: false,
        });
        req.for_expansion(session)
    };

    // 1. All-cold column 0: must return None with 0 cold reads even under default EvidencePolicy.
    let cold_maps = Maps::default();
    let scope = scheduler.scope();
    let mut s = scope.session();
    let mut io = IoContext::new(&scope, &mut s);
    let cold = OpeningEvidence::new(10, &dtype, None, &cold_maps, session)
        .ranking(&make_req(FieldOrdinal(0), false), &live, &mut io)
        .now_or_never()
        .expect("inline")?;
    assert!(cold.is_none());
    assert_eq!(cold_maps.reads.load(Ordering::Relaxed), 0);

    // 2. Mixed column 0 (one resident part + two cold parts): resolves resident part only, 0 cold reads.
    let mixed_maps = Maps {
        mixed: true,
        ..Default::default()
    };
    let mixed = OpeningEvidence::new(10, &dtype, None, &mixed_maps, session)
        .ranking(&make_req(FieldOrdinal(0), false), &live, &mut io)
        .now_or_never()
        .expect("inline")?;
    assert!(mixed.is_some());
    assert_eq!(mixed_maps.reads.load(Ordering::Relaxed), 0);

    // 3. Fully resident column 1 (ascending -> Min supported): resolves with 0 cold reads.
    let hot_maps = Maps::default();
    let hot = OpeningEvidence::new(10, &dtype, None, &hot_maps, session)
        .ranking(&make_req(FieldOrdinal(1), false), &live, &mut io)
        .now_or_never()
        .expect("inline")?;
    assert!(hot.is_some());
    assert_eq!(hot_maps.reads.load(Ordering::Relaxed), 0);

    Ok(())
}

#[test]
fn cold_opening_evidence_uses_shared_roi_gate_on_high_latency_objects() -> VortexResult<()> {
    use crate::io::{ObjectId, ObjectSpec};

    struct RemoteMaps {
        object: ObjectId,
        cold_bytes: u64,
        evidence_bytes: usize,
        inner: Maps,
    }

    impl ZoneInputs for RemoteMaps {
        type Descriptor = FieldOrdinal;

        fn describe(&self, input: &BoundExpression) -> VortexResult<Option<FieldOrdinal>> {
            self.inner.describe(input)
        }

        fn resident(id: &FieldOrdinal) -> bool {
            Maps::resident(id)
        }

        fn has_resident_parts(&self, id: &FieldOrdinal) -> bool {
            self.inner.has_resident_parts(id)
        }

        fn supports(id: &FieldOrdinal, agg: &AggregateFnRef) -> bool {
            Maps::supports(id, agg)
        }

        fn cold_object(&self) -> Option<ObjectId> {
            Some(self.object)
        }

        fn cold_evidence_bytes(&self, _desc: &FieldOrdinal) -> Option<usize> {
            Some(self.evidence_bytes)
        }

        fn estimated_payload_bytes(&self, _io: &IoContext<'_>) -> Option<u64> {
            Some(self.cold_bytes)
        }

        async fn column(
            &self,
            input: &BoundExpression,
            id: &FieldOrdinal,
            demand: &ZoneDemand<'_>,
            io: &mut IoContext<'_>,
        ) -> VortexResult<Option<ProofColumn>> {
            self.inner.column(input, id, demand, io).await
        }
    }

    let dtype = schema();
    let session = EvidenceEvaluator::default_session();
    let filter = lt(field("a"), lit(5_i32));
    let conjunct = ScanProgram::compile_single_conjunct(
        filter,
        ColumnSelection::all(),
        None,
        &mut EvidenceEvaluator::pruning_execution_ctx(),
    );

    let run = |cold_bytes: u64, policy: EvidencePolicy| -> VortexResult<(PrunedWindows, usize)> {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let object = scheduler.register(ObjectSpec::object_storage(
            "s3://tiny.vortex",
            Some(cold_bytes),
        ));
        let maps = RemoteMaps {
            object,
            cold_bytes,
            evidence_bytes: 64,
            inner: Maps {
                mixed: true,
                ..Default::default()
            },
        };
        let scope = scheduler.scope();
        let mut io_sess = scope.session();
        let mut io = IoContext::new(&scope, &mut io_sess);
        let mut evidence = OpeningEvidence::new(10, &dtype, None, &maps, session);
        evidence.policy = policy;
        let (pruned, _) = evidence
            .evaluate::<false>(std::slice::from_ref(&conjunct), &mut io)
            .now_or_never()
            .expect("inline")?;
        Ok((pruned, maps.inner.reads.load(Ordering::Relaxed)))
    };

    // Tiny S3 payload under Adaptive skips cold parts (0 cold reads) while still applying the
    // resident middle part (3..7 pruned -> 0..3 and 7..10 survive).
    let (tiny_adaptive, reads) = run(4096, EvidencePolicy::Adaptive)?;
    assert_eq!(reads, 0);
    assert_eq!(tiny_adaptive.windows, vec![0..3, 7..10]);

    // WaitForEvidence overrides the S3 RTT gate and reads both cold parts -> all 10 rows pruned.
    let (tiny_wait, reads) = run(4096, EvidencePolicy::WaitForEvidence)?;
    assert_eq!(reads, 2);
    assert_eq!(tiny_wait.rows, 0);

    // Large S3 payload (>= BDP/5) passes the ROI gate under Adaptive -> reads both cold parts.
    let (large_adaptive, reads) = run(4 * 1024 * 1024, EvidencePolicy::Adaptive)?;
    assert_eq!(reads, 2);
    assert_eq!(large_adaptive.rows, 0);
    Ok(())
}
