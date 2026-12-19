use super::*;
use crate::scan::ScanWorker;

fn single_column_leaf(values: Range<i64>) -> (Arc<Plan>, ScanRequest) {
    let row_count = (values.end - values.start) as u64;
    let array = PrimitiveArray::from_iter(values).into_array();
    let dtype = DType::Struct(
        StructFields::new(FieldNames::from(["v"]), vec![array.dtype().clone()]),
        Nullability::NonNullable,
    );
    let plan = Arc::new(Plan::Struct {
        row_count,
        fields: Arc::new(VecFieldSource {
            dtype: dtype.clone(),
            cols: vec![Arc::new(Plan::AsyncLeaf(Arc::new(FreshAsyncLeaf(array))))],
        }),
    });
    let request = ScanRequest::new(
        None,
        Emit::Project(get_item("v", root()).bind(&dtype).unwrap()),
    );
    (plan, request)
}

fn collect_values(batches: Vec<ArrayRef>) -> VortexResult<Vec<i64>> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut out = Vec::new();
    for batch in batches {
        out.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>());
    }
    Ok(out)
}

fn drive_one_batch(worker: &mut ScanWorker) -> VortexResult<Option<ArrayRef>> {
    loop {
        match worker.step_inline()? {
            ScanWorkerProgress::Batch(batch) => return Ok(Some(batch)),
            ScanWorkerProgress::Done => return Ok(None),
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Compute(_) => {
                panic!("in-memory leaf should not block or defer")
            }
        }
    }
}

#[test]
fn unordered_output_slicing_shares_tail_across_peer_workers() -> VortexResult<()> {
    let (plan, request) = single_column_leaf(0..100);
    let scan = Scan::builder(plan, request, ScanOrder::Unordered)?
        .with_expected_workers(4)
        .with_target_output_batch_rows(16)
        .start();

    let mut w0 = scan.worker();
    let mut w1 = scan.worker();
    let mut w2 = scan.worker();

    // Worker 0 decodes the single 100-row leaf, gets [0..16], and publishes [16..100]
    // to the shared frontier queue so idle peer workers immediately steal 16-row slices.
    let b0 = drive_one_batch(&mut w0)?.expect("w0 first slice");
    assert_eq!(b0.len(), 16);

    let b1 = drive_one_batch(&mut w1)?.expect("w1 stolen slice");
    assert_eq!(b1.len(), 16);

    let b2 = drive_one_batch(&mut w2)?.expect("w2 stolen slice");
    assert_eq!(b2.len(), 16);

    let mut batches = vec![b0, b1, b2];
    for worker in [&mut w0, &mut w1, &mut w2] {
        while let Some(batch) = drive_one_batch(worker)? {
            assert!(batch.len() <= 16);
            batches.push(batch);
        }
    }

    let mut values = collect_values(batches)?;
    values.sort_unstable();
    assert_eq!(values, (0..100).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn unordered_limit_with_shared_output_slicing_claims_exact_rows() -> VortexResult<()> {
    let (plan, request) = single_column_leaf(0..100);
    let scan = Scan::builder(plan, request, ScanOrder::Unordered)?
        .with_expected_workers(4)
        .with_target_output_batch_rows(16)
        .with_row_limit(25)
        .start();

    let mut w0 = scan.worker();
    let mut w1 = scan.worker();

    let b0 = drive_one_batch(&mut w0)?.expect("first 16 rows");
    assert_eq!(b0.len(), 16);

    let b1 = drive_one_batch(&mut w1)?.expect("remaining 9 rows");
    assert_eq!(b1.len(), 9);

    assert!(drive_one_batch(&mut w0)?.is_none());
    assert!(drive_one_batch(&mut w1)?.is_none());

    let values = collect_values(vec![b0, b1])?;
    assert_eq!(values, (0..25).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn ordered_and_reverse_output_slicing_preserves_order_and_limit() -> VortexResult<()> {
    for (order, expected) in [
        (ScanOrder::RowOrdered, (0..25).collect::<Vec<i64>>()),
        (
            ScanOrder::ReverseRowOrdered,
            (75..100).rev().collect::<Vec<i64>>(),
        ),
    ] {
        let (plan, request) = single_column_leaf(0..100);
        let scan = Scan::builder(plan, request, order)?
            .with_expected_workers(2)
            .with_target_output_batch_rows(10)
            .with_row_limit(25)
            .start();
        let (batches, _) = collect_all_batches(&scan)?;
        let lens: Vec<usize> = batches.iter().map(ArrayRef::len).collect();
        assert_eq!(lens, vec![10, 10, 5]);
        assert_eq!(collect_values(batches)?, expected);
    }
    Ok(())
}
