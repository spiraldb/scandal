use super::*;
use crate::scan::InlineExecutor;
use vortex_error::vortex_err;
use vortex_mask::Mask;

#[derive(Debug, Default)]
struct FirstPageOnly(AtomicUsize);

impl ZoneSource for FirstPageOnly {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 4,
            row_count: 8,
        }
    }

    fn eval_proof_cached<'a>(
        &'a self,
        _: &'a BoundExpression,
        bounds: &'a ZoneBounds,
        _: &'a mut IoCx<'_>,
        _: &'a mut ExecutionCtx,
    ) -> Option<BoxFuture<'a, VortexResult<Option<Mask>>>> {
        let result = if self.0.fetch_add(1, Ordering::Relaxed) == 0 {
            Ok(Some(Mask::new_false(bounds.len())))
        } else {
            Err(vortex_err!("started element evidence beyond LIMIT"))
        };
        Some(ready(result).boxed())
    }
}

#[test]
fn unordered_limit_claims_the_first_match_before_starting_the_next_page() -> VortexResult<()> {
    // With a filter, max_rows = 1 gives four raw elements per page.
    // Only the last element of the first page matches. Starting the next
    // page would fail synchronously, even before a second decode is issued.
    for inline in [false, true] {
        let item = DType::Primitive(PType::I64, Nullability::NonNullable);
        let evidence = Arc::new(FirstPageOnly::default());
        let elements = TrackingLeaf::new(PrimitiveArray::from_iter(0_i64..8).into_array()).0;
        let plan = Arc::new(Plan::List {
            row_count: 1,
            dtype: DType::List(Arc::new(item.clone()), Nullability::NonNullable),
            mapping: ListMapping::Offsets(
                TrackingLeaf::new(PrimitiveArray::from_iter([0_u32, 8]).into_array()).0,
            ),
            elements: Arc::new(Plan::zoned(
                elements,
                Arc::<FirstPageOnly>::clone(&evidence),
            )),
            validity: None,
        });
        let spec = UnnestSpec::new(FieldPath::root(), root().bind(&item)?)
            .with_element_filter(gt_eq(root(), lit(3_i64)).bind(&item)?);
        let scan = Scan::builder(
            plan,
            ScanRequest::new(None, Emit::unnest(spec)),
            ScanOrder::Unordered,
        )?
        .with_chunking(Chunking::Aligned { max_rows: 1 })
        .with_row_limit(1)
        .start();
        let mut worker = scan.worker();
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        let mut values = Vec::new();
        let mut done = false;
        for _ in 0..32 {
            let progress = if inline {
                worker.drive(&mut ctx, &mut InlineExecutor)?
            } else {
                worker.step()?
            };
            match progress {
                ScanWorkerProgress::Compute(work) => worker.complete(work.execute()?)?,
                ScanWorkerProgress::Batch(batch) => values.extend_from_slice(
                    batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>(),
                ),
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => panic!("unexpected wait for resident input"),
                ScanWorkerProgress::Done => {
                    done = true;
                    break;
                }
            }
        }
        assert!(done, "inline={inline}");
        assert_eq!(values, [3], "inline={inline}");
        assert_eq!(evidence.0.load(Ordering::Relaxed), 1, "inline={inline}");
        assert_eq!(scan.resource_snapshot().buffered_output_bytes, 0);
    }
    Ok(())
}
