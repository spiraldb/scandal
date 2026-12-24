//! One physical window per execution. Each predicate has the same cold-start
//! prior, so a fresh scan evaluates them in compiled order. Unique != literals
//! keep the compiler from collapsing shared inputs into a single interval.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::Mutex;
use scandal::compile::ZoneStats;
use scandal::compile::evidence::ZoneFacts;
use scandal::kernel::LateMaterializationMode;
use scandal::operator::scan::{
    EvidenceEvent, Scan, ScanOptions, ScanOrder, ScanRequest, ScanWorkerProgress,
};
use scandal::plan::{
    BoundExpression, ColumnSelection, DecodeContext, FieldMask, FieldMaskExt, FieldOrdinal,
    FieldSource, IoRequest, LeafNode, Plan, ReadBuffers, RowIdLeaf, RowSet, ZoneBounds, ZoneSource,
    and, col, lit, not_eq, root,
};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

const ROWS: u64 = 1024;
pub const WIDTHS: &[usize] = &[1, 2, 8, 64];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Evidence {
    /// One resident zone per physical field. Prove every predicate.
    Proven,
    /// Two zones per physical field. The suffix is proven, the prefix is mixed.
    Partial,
    /// Same values and predicate as Partial, with no zone metadata.
    Plain,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Inputs {
    /// All predicates and the projection consume k0.
    Shared,
    /// All predicates consume k0. Only k1 survives into projection.
    SharedFilter,
    /// Each predicate consumes its own field. Project k0.
    Disjoint,
}

impl Inputs {
    fn projection(self) -> usize {
        usize::from(self == Self::SharedFilter)
    }
}

#[derive(Debug)]
struct Column {
    leaf: RowIdLeaf,
    decodes: Arc<AtomicUsize>,
}

impl LeafNode for Column {
    fn row_count(&self) -> u64 {
        ROWS
    }

    fn dtype(&self) -> &DType {
        self.leaf.dtype()
    }

    fn reads(
        &self,
        _: &RowSet,
        _: &scandal::plan::ReadBuffers,
        _: &mut Vec<IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        Ok(scandal::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        buffers: &ReadBuffers,
        cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        self.decodes.fetch_add(1, Ordering::Relaxed);
        self.leaf.decode(rows, buffers, cx)
    }
}

#[derive(Debug)]
struct Zones(Arc<ZoneFacts>);

impl ZoneSource for Zones {
    fn zone_bounds(&self) -> ZoneBounds {
        self.0.bounds().clone()
    }

    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        Some(self.zone_bounds())
    }

    fn resident_proof_column(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<scandal::compile::evidence::ProofColumn>> {
        Ok(input
            .filter(|expr| expr.is_root())
            .map(|_| scandal::compile::evidence::ProofColumn::Facts(Arc::clone(&self.0))))
    }
}

#[derive(Debug)]
struct Fields {
    dtype: DType,
    columns: Vec<Arc<Plan>>,
}

impl FieldSource for Fields {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        Ok(masks
            .resolve_struct_indices(&self.dtype)
            .into_iter()
            .map(|i| (i, Arc::clone(&self.columns[i])))
            .collect())
    }
}

#[derive(Default, Debug)]
struct Trace {
    proven: u64,
    exact: Vec<(usize, u64, u64)>,
}

pub struct Fixture {
    plan: Arc<Plan>,
    request: ScanRequest,
    width: usize,
    inputs: Inputs,
    evidence: Evidence,
    decodes: Vec<Arc<AtomicUsize>>,
}

impl Fixture {
    pub fn new(width: usize, inputs: Inputs, evidence: Evidence) -> VortexResult<Self> {
        assert!(WIDTHS.contains(&width));
        let filter_count = if inputs == Inputs::Disjoint { width } else { 1 };
        let count = filter_count + inputs.projection();
        let names: FieldNames = (0..count).map(|i| format!("k{i}")).collect();
        let dtype = DType::Struct(
            StructFields::new(names, vec![RowIdLeaf::new(0, ROWS).dtype().clone(); count]),
            Nullability::NonNullable,
        );
        let mut decodes = Vec::with_capacity(count);
        let mut columns = Vec::with_capacity(count);
        for field in 0..count {
            let base = field as u64 * ROWS;
            let counter = Arc::new(AtomicUsize::default());
            decodes.push(Arc::clone(&counter));
            let data = Arc::new(Plan::Leaf(Arc::new(Column {
                leaf: RowIdLeaf::new(base, ROWS),
                decodes: counter,
            })));
            if evidence == Evidence::Plain {
                columns.push(data);
                continue;
            }
            let step = if evidence == Evidence::Partial {
                ROWS / 2
            } else {
                ROWS
            };
            let stats = (0..ROWS / step)
                .map(|zone| {
                    let first = base + zone * step;
                    Some(ZoneStats {
                        min: Some(Scalar::from(first)),
                        max: Some(Scalar::from(first + step - 1)),
                        null_count: Some(0),
                        nan_count: Some(0),
                        is_exact: true,
                    })
                })
                .collect();
            let facts = ZoneFacts::column(
                ZoneBounds::Fixed {
                    rows_per_zone: step,
                    row_count: ROWS,
                },
                root().bind(data.dtype())?,
                stats,
            )?;
            columns.push(Arc::new(Plan::zoned(
                data,
                Arc::new(Zones(Arc::new(facts))),
            )));
        }
        let filter = (0..width)
            .map(|i| {
                let field = i % filter_count;
                let value = field as u64 * ROWS
                    + i as u64
                    + if evidence == Evidence::Proven {
                        ROWS
                    } else {
                        0
                    };
                not_eq(col(format!("k{field}")), lit(value))
            })
            .reduce(and)
            .ok_or_else(|| vortex_err!("empty predicate"))?
            .bind(&dtype)?;
        let request = ScanRequest::project_columns(
            &dtype,
            Some(filter),
            ColumnSelection::from_indices(vec![FieldOrdinal(inputs.projection())]),
        )?;
        let plan = Arc::new(Plan::Struct {
            row_count: ROWS,
            fields: Arc::new(Fields { dtype, columns }),
        });
        Ok(Self {
            plan,
            request,
            width,
            inputs,
            evidence,
            decodes,
        })
    }

    /// Verify the physical work in a diagnostic execution before sampling.
    pub fn verify(&self) -> VortexResult<()> {
        let trace = Arc::new(Mutex::new(Trace::default()));
        self.run(Some(Arc::clone(&trace)))?;
        let trace = trace.lock();
        let unresolved = match self.evidence {
            Evidence::Proven => 0,
            Evidence::Partial => ROWS / 2,
            Evidence::Plain => ROWS,
        };
        assert_eq!(
            trace.proven,
            (ROWS - unresolved) * self.width as u64,
            "{trace:?}"
        );
        let steps = if unresolved == 0 { 0 } else { self.width };
        let expected: Vec<_> = (0..steps)
            .map(|i| {
                // A cached full-span column can re-evaluate already rejected rows.
                let rows = if self.inputs != Inputs::Disjoint && self.evidence == Evidence::Plain {
                    ROWS
                } else {
                    unresolved - i as u64
                };
                (i, rows, rows - 1)
            })
            .collect();
        assert_eq!(
            trace.exact, expected,
            "{:?} {:?}",
            self.evidence, self.inputs
        );
        Ok(())
    }

    pub fn scan(&self) -> VortexResult<()> {
        self.run(None)
    }

    fn run(&self, trace: Option<Arc<Mutex<Trace>>>) -> VortexResult<()> {
        let mut builder = Scan::builder(
            Arc::clone(&self.plan),
            self.request.clone(),
            ScanOrder::RowOrdered,
        )?
        .with_options(
            ScanOptions::new().with_late_materialization_mode(LateMaterializationMode::AlwaysLate),
        );
        if let Some(trace) = trace {
            builder = builder.with_evidence_observer(move |event| match event {
                EvidenceEvent::ScopeApplied { newly_proven, .. } => {
                    trace.lock().proven += newly_proven
                }
                EvidenceEvent::ExactEvaluated {
                    conjunct,
                    rows,
                    matches,
                    ..
                } => trace.lock().exact.push((conjunct, rows, matches)),
                _ => {}
            });
        }
        let scan = builder.start();
        let mut worker = scan.worker();
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        let mut next = if self.evidence == Evidence::Proven {
            0
        } else {
            self.width as u64
        };
        let base = self.inputs.projection() as u64 * ROWS;
        for counter in &self.decodes {
            counter.store(0, Ordering::Relaxed);
        }
        for _ in 0..4096 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute_with(&mut ctx))?
                }
                ScanWorkerProgress::Batch(batch) => {
                    let columns = batch.execute::<StructArray>(&mut ctx)?;
                    let ids = columns
                        .unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    for &id in ids.as_slice::<u64>() {
                        assert_eq!(id, base + next);
                        next += 1;
                    }
                }
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => {
                    vortex_bail!("resident scan unexpectedly blocked")
                }
                ScanWorkerProgress::Done => {
                    assert_eq!(next, ROWS);
                    assert_eq!(worker.stats().morsels_offered_fused_reads, 0);
                    for (field, counter) in self.decodes.iter().enumerate() {
                        // A filter-only partial decode covers just this predicate's
                        // unresolved rows. The engine caches full-column inputs.
                        let expected = match (self.inputs, self.evidence, field) {
                            (_, Evidence::Proven, _) => {
                                usize::from(field == self.inputs.projection())
                            }
                            (Inputs::SharedFilter, Evidence::Partial, 0) => self.width,
                            _ => 1,
                        };
                        assert_eq!(
                            counter.load(Ordering::Relaxed),
                            expected,
                            "{:?} {:?} width {} k{field}",
                            self.inputs,
                            self.evidence,
                            self.width
                        );
                    }
                    drop(worker);
                    assert!(scan.is_drained()?);
                    return Ok(());
                }
            }
        }
        vortex_bail!("resident scan failed to drain")
    }
}
