//! A fully rejected file must wait for issued proof work and never start
//! a positional delete fetch, whether evidence is on the root or a field.

use std::sync::OnceLock;
use std::thread::{self, ThreadId};

use super::*;
use crate::compile::evidence::ZoneFacts;

#[derive(Debug)]
struct Facts {
    facts: Arc<ZoneFacts>,
    driver: ThreadId,
    decoded: OnceLock<()>,
}

impl Facts {
    // The first access decodes a shared page table. Later requests borrow
    // its bounds and facts without doing any more work.
    fn decode(&self) {
        self.decoded.get_or_init(|| {
            assert_ne!(
                thread::current().id(),
                self.driver,
                "page table decoded on driver"
            );
        });
    }
}

impl ZoneSource for Facts {
    fn zone_bounds(&self) -> ZoneBounds {
        self.decode();
        self.facts.bounds().clone()
    }

    fn resident_zone_facts(
        &self,
        _: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        self.decode();
        Ok(Some(self.facts.clone()))
    }
}

#[derive(Debug)]
struct Columns(DType, Option<Arc<Facts>>);

impl FieldSource for Columns {
    fn dtype(&self) -> &DType {
        &self.0
    }

    fn field_zones(&self, _: &BoundExpression, _: u64) -> Option<Arc<dyn ZoneSource>> {
        let source = self.1.clone()?;
        assert_ne!(
            thread::current().id(),
            source.driver,
            "field lookup on driver"
        );
        Some(source)
    }

    fn field_plans(&self, _: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        panic!("lowered a rejected field")
    }
}

impl DeleteSource for Columns {
    fn fetch_deleted<'a>(
        &'a self,
        _: &'a RowSet,
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        panic!("read deletes before applying resident evidence")
    }
}

#[test]
fn resident_proofs_precede_delete_admission_and_survive_handoff() -> VortexResult<()> {
    let item = DType::Primitive(PType::I64, Nullability::NonNullable);
    let dtype = DType::Struct(
        StructFields::new(FieldNames::from(["k"]), vec![item.clone()]),
        Nullability::NonNullable,
    );
    for field in [false, true] {
        let input = if field {
            root().bind(&item)?
        } else {
            col("k").bind(&dtype)?
        };
        let stats = [1_i64, 2].map(|key| {
            Some(ZoneStats {
                min: Some(Scalar::from(key)),
                max: Some(Scalar::from(key)),
                null_count: Some(0),
                nan_count: Some(0),
                is_exact: true,
            })
        });
        let facts = Arc::new(Facts {
            facts: Arc::new(ZoneFacts::column(
                ZoneBounds::Fixed {
                    rows_per_zone: 2,
                    row_count: 4,
                },
                input,
                stats.into(),
            )?),
            driver: thread::current().id(),
            decoded: OnceLock::new(),
        });
        let fields = Arc::new(Columns(dtype.clone(), field.then(|| facts.clone())));
        let mut plan = Arc::new(Plan::Deleted {
            data: Arc::new(Plan::Struct {
                row_count: 4,
                fields: fields.clone(),
            }),
            deletes: fields,
        });
        if !field {
            plan = Arc::new(Plan::zoned(plan, facts));
        }
        let scan = Scan::builder(
            plan,
            ScanRequest::new(
                Some(gt(col("k"), lit(7_i64)).bind(&dtype)?),
                Emit::project_all(&dtype),
            ),
            ScanOrder::RowOrdered,
        )?
        .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
        .start();
        let mut worker = scan.worker();
        let ScanWorkerProgress::Compute(work) = worker.step()? else {
            panic!("proof ran in the driver, field={field}");
        };
        // Multiple issued tasks are legal. Repolling this worker at either
        // handoff boundary must leave the same receiver responsible for proof.
        assert!(matches!(
            worker.step()?,
            ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield
        ));
        let result =
            std::thread::scope(|scope| scope.spawn(move || work.execute()).join().unwrap())?;
        assert!(matches!(
            worker.step()?,
            ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield
        ));
        worker.complete(result)?;
        drop(worker);
        let mut worker = scan.worker();
        for _ in 0..16 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    let result =
                        thread::scope(|scope| scope.spawn(move || work.execute()).join().unwrap())?;
                    worker.complete(result)?;
                }
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Done => break,
                _ => panic!("resident rejection yielded output or waited on I/O"),
            }
        }
        assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
        assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
    }
    Ok(())
}
