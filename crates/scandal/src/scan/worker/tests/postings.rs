//! Differential scans against the original physical rows, independent of
//! posting order, duplicates and where the index sits relative to a zone map.
use super::*;
use crate::plan::{BoundIndex, RowRestriction};
use crate::split::{ResolvedDeleteSource, Splitter, SplitterProgress};
use std::collections::BTreeMap;
use std::sync::atomic::AtomicI64;

const TAGS: [i64; 12] = [1, 8, 7, 8, 2, 9, 7, 8, 3, 9, 7, 4];

#[derive(Debug)]
struct Postings {
    predicate: BoundExpression,
    term: i64,
    covered: u64,
    postings: BTreeMap<i64, Vec<u64>>,
    probes: Arc<AtomicUsize>,
}

impl Postings {
    fn new(predicate: BoundExpression, term: i64, covered: u64) -> Arc<Self> {
        let mut postings = BTreeMap::<i64, Vec<u64>>::new();
        for row in (0..covered).rev() {
            let docs = postings.entry(TAGS[row as usize]).or_default();
            docs.push(row);
            if row == 6 {
                docs.push(row);
            }
        }
        Arc::new(Self {
            predicate,
            term,
            covered,
            postings,
            probes: Arc::new(AtomicUsize::new(0)),
        })
    }
}

impl SecondaryIndex for Postings {
    fn bind_index(&self, expr: &BoundExpression) -> Option<Box<dyn BoundIndex>> {
        if expr != &self.predicate {
            return None;
        }
        Some(Box::new(BoundPostings {
            term: self.term,
            covered: self.covered,
            postings: self.postings.clone(),
            probes: Arc::clone(&self.probes),
        }))
    }
}

#[derive(Debug)]
struct BoundPostings {
    term: i64,
    covered: u64,
    postings: BTreeMap<i64, Vec<u64>>,
    probes: Arc<AtomicUsize>,
}

impl BoundIndex for BoundPostings {
    fn cost(&self) -> Option<EvidenceCost> {
        Some(EvidenceCost::InMemory)
    }

    fn eval<'a>(
        &'a self,
        rows: Range<u64>,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        self.probes.fetch_add(1, Ordering::Relaxed);
        let hits = RowSet::from_indices(
            self.postings
                .get(&self.term)
                .into_iter()
                .flatten()
                .copied()
                .filter(|id| rows.contains(id))
                .collect(),
        )
        .unwrap();
        let answer = if rows.end <= self.covered {
            IndexEvidence::Exact(hits)
        } else {
            let gap = RowSet::from_range(self.covered.max(rows.start)..rows.end);
            IndexEvidence::Candidates(hits.union(&gap))
        };
        ready(Ok(answer)).boxed()
    }
}

fn schema() -> DType {
    DType::Struct(
        StructFields::new(
            FieldNames::from(["tag", "row"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable); 2],
        ),
        Nullability::NonNullable,
    )
}

fn data(wrap_key: impl FnOnce(Arc<Plan>) -> Arc<Plan>) -> (Arc<Plan>, Arc<AtomicUsize>) {
    let (key, _, decodes, _) = TrackingLeaf::new(PrimitiveArray::from_iter(TAGS).into_array());
    let (payload, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter(0_i64..12).into_array());
    let fields = VecFieldSource {
        dtype: schema(),
        cols: vec![wrap_key(key), payload],
    };
    (
        Arc::new(Plan::Struct {
            row_count: 12,
            fields: Arc::new(fields),
        }),
        decodes,
    )
}

fn request(predicate: BoundExpression) -> VortexResult<ScanRequest> {
    ScanRequest::project_columns(
        &schema(),
        Some(predicate),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )
}

fn scan_rows(plan: Arc<Plan>, request: ScanRequest, order: ScanOrder) -> VortexResult<Vec<i64>> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scan = Scan::open_with_scheduler(plan, request, scheduler.clone(), order)?;
    let rows = drain_scan_i64(&scan, &scheduler)?;
    // Each 4-row group contains tags on both sides of the static search keys.
    assert_eq!(scan.telemetry().static_zones_pruned, 0);
    Ok(rows)
}

fn zoned(data: Arc<Plan>) -> Arc<Plan> {
    let zones = TAGS
        .chunks(4)
        .map(|chunk| {
            Some(ZoneStats {
                min: chunk.iter().min().copied().map(Scalar::from),
                max: chunk.iter().max().copied().map(Scalar::from),
                null_count: Some(0),
                nan_count: Some(0),
                is_exact: true,
            })
        })
        .collect();
    Arc::new(Plan::zoned(data, Arc::new(FixedI64ZoneSource { zones })))
}

#[test]
fn postings_preserve_residuals_and_physical_order() -> VortexResult<()> {
    for path in [false, true] {
        for term in [7_i64, 5] {
            let predicate = eq(col("tag"), lit(term)).bind(&schema())?;
            let lookup = if path {
                eq(root(), lit(term))
                    .bind(&DType::Primitive(PType::I64, Nullability::NonNullable))?
            } else {
                predicate.clone()
            };
            for covered in [8, 12] {
                for layout in 0..4 {
                    for reverse in [false, true] {
                        let source = Postings::new(lookup.clone(), term, covered);
                        let indexed = |data| Arc::new(Plan::indexed(data, source.clone()));
                        let wrap = |data| match layout {
                            0 => indexed(data),
                            1 => zoned(data),
                            2 => indexed(zoned(data)),
                            _ => zoned(indexed(data)),
                        };
                        let (plan, decodes) = data(|key| if path { wrap(key) } else { key });
                        let plan = if path { plan } else { wrap(plan) };
                        let deleted = RowSet::from_indices(vec![2, 8, 11]).unwrap();
                        let plan = Arc::new(Plan::deleted(
                            plan,
                            Arc::new(ResolvedDeleteSource::new(deleted.clone())),
                        ));
                        let plan = Arc::new(Plan::selected(
                            plan,
                            RowRestriction::Include(RowSet::from_range(1..12)),
                        ));
                        let mut expected: Vec<i64> = (1..12)
                            .filter(|&r| !deleted.contains(r) && TAGS[r as usize] == term)
                            .map(|r| r as i64)
                            .collect();
                        if reverse {
                            expected.reverse();
                        }
                        let order = if reverse {
                            ScanOrder::ReverseRowOrdered
                        } else {
                            ScanOrder::RowOrdered
                        };
                        assert_eq!(
                            scan_rows(plan, request(predicate.clone())?, order)?,
                            expected
                        );
                        assert_eq!(
                            source.probes.load(Ordering::Relaxed),
                            usize::from(layout != 1)
                        );
                        assert_eq!(
                            decodes.load(Ordering::Relaxed) == 0,
                            covered == 12 && layout != 1
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

#[test]
fn split_and_window_keep_the_child_origin_and_residual() -> VortexResult<()> {
    let predicate = eq(col("tag"), lit(7_i64)).bind(&schema())?;
    let request = request(predicate.clone())?;
    let source = Postings::new(predicate, 7, 8);
    let (child, _) = data(|key| key);
    let plan = Arc::new(Plan::indexed(child, source.clone()));
    let window = plan.slice(4..12)?;
    assert_eq!(
        scan_rows(window, request.clone(), ScanOrder::ReverseRowOrdered)?,
        [10, 6]
    );
    assert_eq!(source.probes.load(Ordering::Relaxed), 0);
    let plan = Arc::new(Plan::deleted(
        plan,
        Arc::new(ResolvedDeleteSource::new(
            RowSet::from_indices(vec![6, 9]).unwrap(),
        )),
    ));
    let mut splitter = Splitter::builder(plan, 2)
        .with_request(request.clone())
        .start()?;
    let SplitterProgress::Done(parts) = splitter.step()? else {
        panic!("resident lookup requested I/O")
    };
    assert_eq!(splitter.stats().zones_evaluated, 0);
    assert_eq!(parts.iter().map(|p| p.estimated_live_rows).sum::<u64>(), 4);
    let mut actual = Vec::new();
    for part in parts {
        actual.extend(scan_rows(
            part.plan,
            request.clone(),
            ScanOrder::RowOrdered,
        )?);
    }
    assert_eq!(actual, [2, 10]);
    assert_eq!(source.probes.load(Ordering::Relaxed), 1);
    Ok(())
}

#[derive(Debug, Clone)]
struct Tighten(Arc<AtomicI64>);
impl SecondaryIndex for Tighten {
    fn bind_index(&self, _: &BoundExpression) -> Option<Box<dyn BoundIndex>> {
        Some(Box::new(self.clone()))
    }
}
impl BoundIndex for Tighten {
    fn cost(&self) -> Option<EvidenceCost> {
        Some(EvidenceCost::InMemory)
    }
    fn eval<'a>(
        &'a self,
        rows: Range<u64>,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        let previous = self.0.swap(7, Ordering::SeqCst);
        let hits =
            RowSet::from_indices(rows.filter(|&r| TAGS[r as usize] < previous).collect()).unwrap();
        ready(Ok(IndexEvidence::Exact(hits))).boxed()
    }
}

#[test]
fn dynamic_lookup_cannot_discharge_a_tighter_residual() -> VortexResult<()> {
    let cutoff = Arc::new(AtomicI64::new(8));
    let current = cutoff.clone();
    let predicate = dynamic(
        CompareOperator::Lt,
        move || Scalar::from(current.load(Ordering::SeqCst)).into_value(),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        col("tag"),
    )
    .bind(&schema())?;
    let (child, decodes) = data(|key| key);
    let plan = Arc::new(Plan::indexed(child, Arc::new(Tighten(cutoff.clone()))));
    assert_eq!(
        scan_rows(plan, request(predicate)?, ScanOrder::RowOrdered)?,
        [0, 4, 8, 11]
    );
    assert_eq!(cutoff.load(Ordering::SeqCst), 7);
    assert!(decodes.load(Ordering::Relaxed) > 0);
    Ok(())
}

#[derive(Debug)]
struct PreparedPostings {
    preparations: AtomicUsize,
    hits: RowSet,
}

#[derive(Debug)]
struct Matches(RowSet);

impl BoundIndex for Matches {
    fn cost(&self) -> Option<EvidenceCost> {
        Some(EvidenceCost::InMemory)
    }

    fn eval<'a>(
        &'a self,
        rows: Range<u64>,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        assert_eq!(rows, 0..12);
        ready(Ok(IndexEvidence::Exact(self.0.clone()))).boxed()
    }
}

impl SecondaryIndex for PreparedPostings {
    fn bind_index(&self, _: &BoundExpression) -> Option<Box<dyn BoundIndex>> {
        self.preparations.fetch_add(1, Ordering::Relaxed);
        Some(Box::new(Matches(self.hits.clone())))
    }
}

#[test]
fn prepared_postings_are_local_to_one_execution_and_must_fit_the_child() -> VortexResult<()> {
    let request = request(eq(col("tag"), lit(7_i64)).bind(&schema())?)?;
    for malformed in [false, true] {
        let source = Arc::new(PreparedPostings {
            preparations: AtomicUsize::new(0),
            hits: RowSet::from_indices(if malformed {
                vec![0, 102]
            } else {
                vec![2, 6, 10]
            })
            .unwrap(),
        });
        let (child, decodes) = data(|key| key);
        let indexed = Arc::new(Plan::indexed(child, source.clone()));
        let plan = Plan::try_from_partitions(schema(), vec![indexed.clone(), indexed.clone()])?;
        for run in 1..=2 {
            assert_eq!(
                scan_rows(plan.clone(), request.clone(), ScanOrder::RowOrdered)?,
                [2, 6, 10, 2, 6, 10]
            );
            assert_eq!(source.preparations.load(Ordering::Relaxed), run);
            assert_eq!(decodes.load(Ordering::Relaxed) > 0, malformed);
        }
        if malformed {
            let mut splitter = Splitter::builder(indexed, 2)
                .with_request(request.clone())
                .start()?;
            let SplitterProgress::Done(parts) = splitter.step()? else {
                panic!("resident lookup requested I/O")
            };
            let mut rows = Vec::new();
            for part in parts {
                rows.extend(scan_rows(
                    part.plan,
                    request.clone(),
                    ScanOrder::RowOrdered,
                )?);
            }
            assert_eq!(rows, [2, 6, 10]);
        }
    }
    Ok(())
}

#[test]
fn equal_extent_does_not_authorize_lookup_on_a_replacement_child() -> VortexResult<()> {
    let predicate = eq(col("tag"), lit(7_i64)).bind(&schema())?;
    let source = Postings::new(predicate.clone(), 7, 12);
    let (original, _) = data(|key| key);
    let Plan::Indexed { index, .. } = Plan::indexed(original, source.clone()) else {
        unreachable!()
    };
    let (replacement, _) = data(|key| key);
    let stale = Arc::new(Plan::Indexed {
        data: replacement,
        index,
    });
    assert!(stale.detach_indexes().0.is_empty());
    assert_eq!(
        scan_rows(stale, request(predicate)?, ScanOrder::RowOrdered)?,
        [2, 6, 10]
    );
    assert_eq!(source.probes.load(Ordering::Relaxed), 0);
    Ok(())
}
