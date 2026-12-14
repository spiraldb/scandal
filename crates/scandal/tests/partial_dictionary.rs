//! A single static LIKE, explicit resident proofs and an independent scalar oracle.
//! The ignored driver prints work from a diagnostic scan, then times fresh scans
//! without observers. Use the same fixture on the parent and candidate builds.

#![allow(clippy::tests_outside_test_module)]

#[path = "partial_dictionary/fixture.rs"]
mod fixture;
#[path = "partial_dictionary/staged.rs"]
mod staged;

use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use scandal::io::{IoLimits, IoScheduler, PhysicalReadResult};
use scandal::kernel::LateMaterializationMode;
use scandal::operator::scan::{EvidenceEvent, Scan, ScanOptions, ScanOrder, ScanWorkerProgress};
use vortex_array::ExecutionCtx;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use fixture::{Case, Encoding, Fixture, TOTAL, Work};

const CASES: &[Case] = &[
    Case::Mixed,
    Case::All,
    Case::NoResidualHits,
    Case::None,
    Case::NullCodes,
    Case::NullParent,
    Case::Project,
];
const CARDINALITIES: [usize; 2] = [16, 4096];

impl Fixture {
    fn scan(&self) -> VortexResult<()> {
        self.drive(None, true, LateMaterializationMode::AlwaysLate)
    }

    fn drive(
        &self,
        scheduler: Option<&Arc<IoScheduler>>,
        enabled: bool,
        mode: LateMaterializationMode,
    ) -> VortexResult<()> {
        let plan = Arc::clone(&self.plan);
        let request = self.request.clone();
        let mut builder = match scheduler {
            Some(io) => {
                Scan::builder_with_scheduler(plan, request, Arc::clone(io), ScanOrder::RowOrdered)?
            }
            None => Scan::builder(plan, request, ScanOrder::RowOrdered)?,
        }
        .with_options(
            ScanOptions::new()
                .with_late_materialization_mode(mode)
                .with_partial_dictionary_evaluation(enabled),
        );
        if let Some(trace) = &self.trace {
            let trace = Arc::clone(trace);
            builder = builder.with_evidence_observer(move |event| match event {
                EvidenceEvent::ScopeApplied { newly_proven, .. } => {
                    trace.lock().proven += newly_proven
                }
                EvidenceEvent::ExactEvaluated { rows, matches, .. } => {
                    let mut work = trace.lock();
                    work.exact += rows;
                    work.matches += matches;
                }
                _ => {}
            });
        }
        let scan = builder.start();
        let mut worker = scan.worker();
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        let mut expected = self.expected.iter();
        for _ in 0..4096 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute_with(&mut ctx)?)?
                }
                ScanWorkerProgress::Batch(batch) => {
                    assert!(batch.all_valid(&mut ctx)?);
                    let fields = batch.execute::<StructArray>(&mut ctx)?;
                    let ids = fields
                        .unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    let labels = if self.project {
                        let column = fields.unmasked_field(1).clone();
                        assert!(column.all_valid(&mut ctx)?);
                        Some(column.execute::<VarBinViewArray>(&mut ctx)?)
                    } else {
                        None
                    };
                    let views = labels.as_ref().map(VarBinViewArray::resolved_views);
                    for (i, &id) in ids.as_slice::<u64>().iter().enumerate() {
                        let &(row, key) = expected
                            .next()
                            .ok_or_else(|| vortex_err!("unexpected row {id}"))?;
                        assert_eq!(id, row);
                        if let Some(views) = &views {
                            assert_eq!(views.bytes(i), self.labels[key].as_bytes());
                        }
                    }
                }
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => {
                    let io = scheduler.ok_or_else(|| vortex_err!("unexpected resident wait"))?;
                    let mut reads = Vec::new();
                    io.take_reads(64, &mut reads);
                    for read in reads.into_iter().rev() {
                        let bytes = Bytes::from(vec![0; read.read.len()]);
                        let buffer = BufferHandle::new_host(ByteBuffer::from(bytes));
                        io.complete(read.id, Ok(PhysicalReadResult::new(buffer, None)));
                    }
                }
                ScanWorkerProgress::Done => {
                    assert_eq!(expected.len(), 0);
                    if scheduler.is_none() {
                        assert_eq!(worker.stats().morsels_offered_fused_reads, 0);
                    }
                    drop(worker);
                    assert!(scan.is_drained()?);
                    return Ok(());
                }
            }
        }
        vortex_bail!("resident scan failed to drain")
    }

    fn verify(case: Case, cardinality: usize, encoding: Encoding) -> VortexResult<Work> {
        let fixture = Self::new(case, cardinality, encoding, true)?;
        fixture.scan()?;
        let trace = fixture.trace.ok_or_else(|| vortex_err!("missing trace"))?;
        let work = std::mem::take(&mut *trace.lock());
        let residual = TOTAL - case.proven();
        assert_eq!(work.proven, case.proven(), "{case:?} {encoding:?} {work:?}");
        if work.exact != 0 {
            assert_eq!(work.exact, residual, "{case:?} {encoding:?} {work:?}");
            assert_eq!(work.matches + work.proven, fixture.expected.len() as u64);
        }
        if encoding == Encoding::Plain {
            assert_eq!(work.exact, residual);
            assert!(work.plain >= residual);
        } else {
            assert_eq!(
                work.values, cardinality as u64,
                "shared value table {case:?}"
            );
            let codes = match case {
                Case::None => 0,
                Case::All if work.exact == 0 => 0,
                Case::Project => TOTAL,
                _ => residual,
            };
            assert_eq!(work.codes, codes, "{case:?} {work:?}");
            if case == Case::NullParent {
                assert!(work.validity >= residual);
            }
        }
        Ok(work)
    }
}

#[test]
fn partial_dictionary_matches_plain_and_scalar() -> VortexResult<()> {
    for cardinality in CARDINALITIES {
        for &case in CASES {
            Fixture::verify(case, cardinality, Encoding::Plain)?;
            let work = Fixture::verify(case, cardinality, Encoding::Dict)?;
            if case == Case::All {
                assert_eq!(work.codes, 0);
            }
        }
    }
    Ok(())
}

#[test]
#[ignore = "paired parent and candidate wall samples with observers disabled"]
fn measure_partial_dictionary() -> VortexResult<()> {
    println!(
        "case,cardinality,encoding,proven,exact,matches,values,codes,validity,plain,output,trial,scans,wall_ns"
    );
    for cardinality in CARDINALITIES {
        for &case in CASES {
            for encoding in [Encoding::Dict, Encoding::Plain] {
                let work = Fixture::verify(case, cardinality, encoding)?;
                let Work {
                    proven,
                    exact,
                    matches,
                    values,
                    codes,
                    validity,
                    plain,
                } = work;
                let fixture = Fixture::new(case, cardinality, encoding, false)?;
                let output = fixture.expected.len();
                fixture.scan()?;
                let scans = 10;
                for trial in 0..7 {
                    let start = Instant::now();
                    for _ in 0..scans {
                        fixture.scan()?;
                    }
                    let wall_ns = start.elapsed().as_nanos();
                    println!(
                        "{case:?},{cardinality},{encoding:?},{proven},{exact},{matches},{values},{codes},{validity},{plain},{output},{trial},{scans},{wall_ns}"
                    );
                }
            }
        }
    }
    Ok(())
}

#[test]
fn delayed_codes_respect_scope_and_rollback() -> VortexResult<()> {
    for case in [
        Case::Mixed,
        Case::All,
        Case::NullCodes,
        Case::NullParent,
        Case::Project,
        Case::NoResidualHits,
    ] {
        for enabled in [true, false] {
            let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
            let fixture = Fixture::build(case, 16, Encoding::Dict, true, Some(&scheduler))?;
            fixture.drive(Some(&scheduler), enabled, LateMaterializationMode::Adaptive)?;
            let trace = fixture.trace.ok_or_else(|| vortex_err!("missing trace"))?;
            let expected = match case {
                Case::All if enabled => 0,
                Case::Project => TOTAL,
                _ => TOTAL - case.proven(),
            };
            assert_eq!(trace.lock().codes, expected, "{case:?} {enabled}");
        }
    }
    Ok(())
}

#[test]
fn cached_projected_field_before_partial_dictionary() -> VortexResult<()> {
    for case in [Case::All, Case::Mixed, Case::NoResidualHits] {
        let mut fixture = Fixture::new(case, 16, Encoding::Dict, true)?;
        fixture.preselect_ids()?;
        fixture.scan()?;
        let trace = fixture.trace.ok_or_else(|| vortex_err!("missing trace"))?;
        let work = trace.lock();
        assert_eq!(work.values, 16);
        if case == Case::All {
            assert_eq!(
                work.codes, 0,
                "a preceding predicate must not bypass the dictionary"
            );
        }
    }
    Ok(())
}
