use futures::channel::oneshot;

use super::*;
use crate::plan::{ArrayExprExt, AsyncLeafNode};
use crate::scan::ScanWorker;

#[derive(Debug)]
struct RecordedLeaf {
    data: FreshAsyncLeaf,
    requested: Mutex<Vec<RowSet>>,
    gate: Mutex<Option<oneshot::Receiver<()>>>,
}

impl RecordedLeaf {
    fn new(data: ArrayRef) -> Arc<Self> {
        Arc::new(Self {
            data: FreshAsyncLeaf(data),
            requested: Mutex::default(),
            gate: Mutex::default(),
        })
    }

    fn hold_first_request(&self) -> oneshot::Sender<()> {
        let (release, gate) = oneshot::channel();
        *self.gate.lock() = Some(gate);
        release
    }
}

impl AsyncLeafNode for RecordedLeaf {
    fn row_count(&self) -> u64 {
        self.data.row_count()
    }

    fn dtype(&self) -> &DType {
        self.data.dtype()
    }

    fn execute<'a>(
        &'a self,
        rows: &'a RowSet,
        masks: &'a [FieldMask],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<ArrayRef>> {
        self.requested.lock().push(rows.clone());
        let gate = self.gate.lock().take();
        Box::pin(async move {
            if let Some(gate) = gate {
                gate.await.expect("test must release the read");
            }
            self.data.execute(rows, masks, io).await
        })
    }

    fn eval_filter<'a>(
        &'a self,
        rows: &'a RowSet,
        predicate: &'a BoundExpression,
        io: &'a mut IoContext<'_>,
    ) -> Option<BoxFuture<'a, VortexResult<RowSet>>> {
        Some(Box::pin(async move {
            let values = self.execute(rows, &[FieldMask::All], io).await?;
            let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
            let mask = values
                .apply_bound(predicate)?
                .execute::<BoolArray>(&mut ctx)?
                .to_mask_fill_null_false(&mut ctx)?;
            Ok(rows.intersect_by_rank(&mask))
        }))
    }
}

fn filtered_pair(
    key: Plan,
    payload: &Arc<RecordedLeaf>,
    deleted: Range<u64>,
) -> VortexResult<(Arc<Plan>, ScanRequest)> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["key", "payload"]),
            vec![key.dtype().clone(), payload.dtype().clone()],
        ),
        Nullability::NonNullable,
    );
    let data = Arc::new(Plan::Struct {
        row_count: payload.row_count(),
        fields: Arc::new(VecFieldSource {
            dtype: dtype.clone(),
            cols: vec![Arc::new(key), Arc::new(Plan::AsyncLeaf(payload.clone()))],
        }),
    });
    let plan = Arc::new(Plan::Deleted {
        data,
        deletes: Arc::new(StaticDeleteSource(RowSet::from_range(deleted))),
    });
    let request = ScanRequest::new(
        Some(eq(col("key"), lit(1_i64)).bind(&dtype)?),
        Emit::Project(col("payload").bind(&dtype)?),
    );
    Ok((plan, request))
}

#[test]
fn limit_bounds_payload_only_after_exact_selection() -> VortexResult<()> {
    for order in [
        ScanOrder::Unordered,
        ScanOrder::RowOrdered,
        ScanOrder::ReverseRowOrdered,
    ] {
        for residual in [false, true] {
            let keys = PrimitiveArray::from_iter([0_i64, 0, 1, 0, 1, 1, 0, 1, 0, 1]).into_array();
            let key = if residual {
                Plan::AsyncLeaf(Arc::new(FreshAsyncLeaf(keys)))
            } else {
                Plan::AsyncLeaf(RecordedLeaf::new(keys))
            };
            let payload = RecordedLeaf::new(PrimitiveArray::from_iter(10_i64..20).into_array());
            let (plan, request) = filtered_pair(key, &payload, 4..5)?;
            let scan = Scan::builder(plan, request, order)?
                .with_row_limit(2)
                .start();
            let (batches, _) = collect_all_batches(&scan)?;
            let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
            let mut values = Vec::new();
            for batch in batches {
                values.extend_from_slice(
                    batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>(),
                );
            }
            let reverse = order == ScanOrder::ReverseRowOrdered;
            assert_eq!(values, if reverse { [19, 17] } else { [12, 15] });
            let expected = match (residual, reverse) {
                (true, _) => [0..4, 5..10],
                (false, true) => [7..8, 9..10],
                (false, false) => [2..3, 5..6],
            };
            let requests = payload.requested.lock();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].to_runs_vec().as_slice(), &expected);
        }
    }
    Ok(())
}

#[test]
fn async_projection_partitions_survivors_without_repeating_the_filter() -> VortexResult<()> {
    const ROWS: u64 = 524_307;
    let deleted = 65_530..65_548;
    for (order, limit, matches_per_block, split) in [
        (ScanOrder::Unordered, None, 3500, true),
        (ScanOrder::Unordered, None, 1, false),
        (ScanOrder::RowOrdered, None, 3500, false),
        (ScanOrder::Unordered, Some(300_000), 3500, false),
    ] {
        let matches = |i: u64| i % 4096 < matches_per_block;
        let key = RecordedLeaf::new(
            PrimitiveArray::from_iter((0..ROWS).map(|i| i64::from(matches(i)))).into_array(),
        );
        let payload = RecordedLeaf::new(PrimitiveArray::from_iter(0..ROWS).into_array());
        let (plan, request) =
            filtered_pair(Plan::AsyncLeaf(key.clone()), &payload, deleted.clone())?;
        let mut builder = Scan::builder(plan, request, order)?.with_expected_workers(4);
        if let Some(count) = limit {
            builder = builder.with_row_limit(count);
        }
        let (batches, _) = collect_all_batches(&builder.start())?;
        assert_eq!(key.requested.lock().len(), 1);
        let requests = payload.requested.lock();
        assert_eq!(requests.len() > 1, split);
        assert!(requests.len() <= 4);
        let mut fetched: Vec<u64> = requests
            .iter()
            .flat_map(RowSet::to_runs_vec)
            .flatten()
            .collect();
        fetched.sort_unstable();

        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let mut values = Vec::new();
        for batch in batches {
            values.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u64>());
        }
        if order == ScanOrder::Unordered {
            values.sort_unstable();
        }
        // Check both actual physical selections and delivered payload against
        // the same independent oracle. The uneven tail must appear exactly once.
        let expected = (0..ROWS)
            .filter(|i| !deleted.contains(i) && matches(*i))
            .take(limit.unwrap_or(ROWS) as usize);
        assert!(fetched.into_iter().eq(expected.clone()));
        assert!(values.into_iter().eq(expected));
    }
    Ok(())
}

#[test]
fn idle_peer_waits_for_async_filter_then_projects_a_span() -> VortexResult<()> {
    const ROWS: u64 = 262_144;
    let key = RecordedLeaf::new(PrimitiveArray::from_iter((0..ROWS).map(|_| 1_i64)).into_array());
    let payload = RecordedLeaf::new(PrimitiveArray::from_iter(0..ROWS).into_array());
    let release_filter = key.hold_first_request();
    let release_payload = payload.hold_first_request();
    let (plan, request) = filtered_pair(Plan::AsyncLeaf(key.clone()), &payload, 4..5)?;
    let scan = Scan::builder(plan, request, ScanOrder::Unordered)?
        .with_expected_workers(2)
        .start();
    let mut owner = scan.worker();
    let mut peer = scan.worker();

    owner.plan_until_blocked()?;
    assert_eq!(key.requested.lock().len(), 1);
    assert!(payload.requested.lock().is_empty());
    let ScanWorkerProgress::Blocked(wait) = peer.step()? else {
        panic!("a pending filter can still expose parallel projection work");
    };
    assert!(!wait.has_advanced());

    // While the owner waits on its first payload, the peer must be able
    // to fetch and deliver the other span without polling the owner.
    release_filter.send(()).unwrap();
    owner.plan_until_blocked()?;
    assert!(wait.has_advanced());
    assert_eq!(payload.requested.lock().len(), 1);
    let next_batch = |worker: &mut ScanWorker| -> VortexResult<ArrayRef> {
        loop {
            match worker.step_inline()? {
                ScanWorkerProgress::Yield => continue,
                ScanWorkerProgress::Batch(batch) => return Ok(batch),
                other => panic!("expected independent projection, got {other:?}"),
            }
        }
    };
    let other = next_batch(&mut peer)?;
    assert_eq!(payload.requested.lock().len(), 2);
    release_payload.send(()).unwrap();
    let first = next_batch(&mut owner)?;
    assert_eq!((first.len() + other.len()) as u64, ROWS - 1);
    assert_eq!(key.requested.lock().len(), 1);
    Ok(())
}

#[test]
fn projection_restores_matches_after_span_decode() -> VortexResult<()> {
    let keys = PrimitiveArray::from_iter([0_i64, 0, 1, 0, 1, 1, 0, 1, 0, 1]).into_array();
    let key = RecordedLeaf::new(keys);
    let payload = RecordedLeaf::new(PrimitiveArray::from_iter(10_i64..20).into_array());
    let (plan, request) = filtered_pair(Plan::AsyncLeaf(key.clone()), &payload, 4..5)?;
    let scan = Scan::builder(plan, request, ScanOrder::ReverseRowOrdered)?
        .with_row_limit(3)
        .start();
    let (batches, _) = collect_all_batches(&scan)?;
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut values = Vec::new();
    for batch in batches {
        values.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>());
    }
    assert_eq!(values, [19, 17, 15]);
    assert_eq!(*payload.requested.lock(), [RowSet::from_range(5..10)]);
    assert_eq!(*key.requested.lock(), [RowSet::from_ranges([0..4, 5..10])]);
    Ok(())
}
