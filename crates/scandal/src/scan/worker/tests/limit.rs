use super::*;
use crate::plan::{ArrayExprExt, AsyncLeafNode};

#[derive(Debug)]
struct RecordedLeaf {
    data: FreshAsyncLeaf,
    requested: Mutex<Vec<Range<u64>>>,
}

impl RecordedLeaf {
    fn new(data: ArrayRef) -> Arc<Self> {
        Arc::new(Self {
            data: FreshAsyncLeaf(data),
            requested: Mutex::default(),
        })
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
        self.requested.lock().extend(rows.to_runs_vec());
        self.data.execute(rows, masks, io)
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
            let dtype = DType::Struct(
                StructFields::new(
                    FieldNames::from(["key", "payload"]),
                    vec![key.dtype().clone(), payload.dtype().clone()],
                ),
                Nullability::NonNullable,
            );
            let data = Arc::new(Plan::Struct {
                row_count: 10,
                fields: Arc::new(VecFieldSource {
                    dtype: dtype.clone(),
                    cols: vec![Arc::new(key), Arc::new(Plan::AsyncLeaf(payload.clone()))],
                }),
            });
            let plan = Arc::new(Plan::Deleted {
                data,
                deletes: Arc::new(StaticDeleteSource(RowSet::from_range(4..5))),
            });
            let request = ScanRequest::new(
                Some(eq(col("key"), lit(1_i64)).bind(&dtype)?),
                Emit::Project(col("payload").bind(&dtype)?),
            );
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
            assert_eq!(payload.requested.lock().as_slice(), &expected);
        }
    }
    Ok(())
}
