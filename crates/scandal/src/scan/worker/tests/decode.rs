use std::num::NonZeroU32;

use futures::channel::oneshot;
use futures::{StreamExt, stream};

use super::*;
use crate::plan::AsyncLeafNode;

#[derive(Debug, Default)]
struct OrderedLeaf {
    first_wave: AtomicUsize,
}

impl AsyncLeafNode for OrderedLeaf {
    fn row_count(&self) -> u64 {
        8
    }

    fn dtype(&self) -> &DType {
        static DTYPE: DType = DType::Primitive(PType::U64, Nullability::NonNullable);
        &DTYPE
    }

    fn execute<'a>(
        &'a self,
        rows: &'a RowSet,
        _masks: &'a [FieldMask],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<ArrayRef>> {
        let plan = io.plan_decodes(rows.len(), self.dtype(), NonZeroU32::MIN);
        Box::pin(async move {
            let (release, gate) = oneshot::channel();
            let mut first = Some(gate);
            let admitted = AtomicUsize::new(0);
            let tasks = stream::iter(rows.to_runs_vec().into_iter().flatten()).map(|row| {
                admitted.fetch_add(1, Ordering::Relaxed);
                let gate = first.take();
                async move {
                    if let Some(gate) = gate {
                        gate.await.unwrap();
                    }
                    row
                }
            });
            // Hold the head while later tasks can complete out of order.
            let mut decoded = plan.ordered(tasks);
            assert!(decoded.next().now_or_never().is_none());
            self.first_wave
                .store(admitted.load(Ordering::Relaxed), Ordering::Relaxed);
            release.send(()).unwrap();
            Ok(PrimitiveArray::from_iter(decoded.collect::<Vec<_>>().await).into_array())
        })
    }
}

#[test]
fn each_scan_limits_the_same_ordered_decoder_independently() -> VortexResult<()> {
    let leaf = Arc::new(OrderedLeaf::default());
    let plan = Arc::new(Plan::AsyncLeaf(leaf.clone()));
    for (workers, bytes, width) in [(3, None, 3), (4, Some(8), 2), (4, Some(0), 1)] {
        let request = ScanRequest::new(None, Emit::Project(root().bind(leaf.dtype())?));
        let options = ScanOptions::new()
            .with_expected_workers(workers)
            .with_max_decoded_lookahead_bytes(bytes);
        let scan = Scan::builder(plan.clone(), request, ScanOrder::RowOrdered)?
            .with_options(options)
            .start();
        let (batches, _) = collect_all_batches(&scan)?;
        assert_eq!(leaf.first_wave.load(Ordering::Relaxed), width);
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let mut values = Vec::new();
        for batch in batches {
            values.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u64>());
        }
        assert!(values.into_iter().eq(0..leaf.row_count()));
    }
    Ok(())
}
