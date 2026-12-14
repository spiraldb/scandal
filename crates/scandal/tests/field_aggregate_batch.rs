//! Field evidence and decoded expressions compose in their original slot order.

#![allow(clippy::tests_outside_test_module)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::future::BoxFuture;
use parking_lot::Mutex;
use vortex_array::aggregate_fn::fns::{max::Max, min::Min};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use scandal::compile::ScanProgram;
use scandal::io::IoRequest;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, WorkerProgress};
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, FieldId, FieldMask, FieldMaskOps, FieldTable,
    LeafDecodeContext, LeafNode, NodeIo, NumericalAggregateOpts, Plan, ReadBuffers, RowSet,
    ZoneBounds, ZoneSelection, ZoneSource, lit,
};

#[derive(Debug)]
struct Column {
    values: ArrayRef,
    min: Option<i64>,
    max: Option<i64>,
    batches: AtomicUsize,
    decoded: Mutex<Vec<u64>>,
}

impl Column {
    fn indexed(self: &Arc<Self>) -> Arc<Plan> {
        let leaf = Arc::clone(self);
        let evidence = Arc::clone(self);
        Arc::new(Plan::Zoned {
            data: Arc::new(Plan::Leaf(leaf)),
            zones: evidence,
        })
    }
}

impl LeafNode for Column {
    fn row_count(&self) -> u64 {
        3
    }

    fn dtype(&self) -> &DType {
        self.values.dtype()
    }

    fn reads(&self, _: &RowSet, _: &mut Vec<IoRequest>) {
        assert!(self.min.is_none(), "covered column requested for I/O");
    }

    fn decode(
        &self,
        rows: &RowSet,
        _: &ReadBuffers,
        _: &mut LeafDecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        assert!(self.min.is_none(), "covered column decoded");
        self.decoded
            .lock()
            .extend(rows.to_runs_vec().into_iter().flatten());
        let mask = rows
            .slice_to_mask(0..self.row_count())
            .ok_or_else(|| vortex_err!("unexpected empty decode"))?;
        self.values.filter(mask)
    }
}

impl ZoneSource for Column {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 3,
            row_count: 3,
        }
    }

    fn eval_aggregates<'a>(
        &'a self,
        requests: &'a [AggRequest],
        zones: &'a ZoneSelection,
        _: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        Box::pin(async move {
            self.batches.fetch_add(1, Ordering::Relaxed);
            assert!(zones.ordinals().eq([0]));
            assert_eq!(requests.len(), 1 + usize::from(self.min.is_some()));
            let mut partials = Vec::new();
            for request in requests {
                let value = if request.func.is::<Min>() {
                    self.min
                } else {
                    assert!(request.func.is::<Max>());
                    self.max
                };
                partials.push(vec![value.map(Scalar::from)]);
            }
            Ok(partials)
        })
    }
}

#[derive(Debug)]
struct Fields {
    dtype: DType,
    columns: [Arc<Plan>; 2],
}

impl FieldTable for Fields {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn fields(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        Ok(FieldMaskOps::resolve_struct_indices(&self.dtype, masks)
            .into_iter()
            .map(|i| (i, Arc::clone(&self.columns[i])))
            .collect())
    }
}

#[test]
fn missing_or_unindexed_sibling_does_not_force_a_covered_column_read() -> VortexResult<()> {
    for (indexed, max_b) in [(true, Some(90)), (true, None), (false, None)] {
        let a = Arc::new(Column {
            values: PrimitiveArray::from_iter([7_i64, 2, 5]).into_array(),
            min: Some(2),
            max: Some(7),
            batches: AtomicUsize::default(),
            decoded: Mutex::default(),
        });
        let b = Arc::new(Column {
            values: PrimitiveArray::from_iter([40_i64, 90, 60]).into_array(),
            min: None,
            max: max_b,
            batches: AtomicUsize::default(),
            decoded: Mutex::default(),
        });
        let names = ["a", "b"].into_iter().collect::<FieldNames>();
        let types = vec![a.dtype().clone(), b.dtype().clone()];
        let dtype = DType::Struct(StructFields::new(names, types), Nullability::NonNullable);
        let mut requests = vec![
            AggRequest::top_field(
                &dtype,
                FieldId(0),
                Min.bind(NumericalAggregateOpts::default()),
            )?,
            AggRequest::row_count(),
            AggRequest::top_field(
                &dtype,
                FieldId(1),
                Max.bind(NumericalAggregateOpts::default()),
            )?,
            AggRequest::top_field(
                &dtype,
                FieldId(0),
                Max.bind(NumericalAggregateOpts::default()),
            )?,
        ];
        // An empty physical mask is not necessarily a row count. If both
        // fields fold, the literal is the sole residual expression.
        requests.push(AggRequest {
            input: Some(lit(37_i64).bind(&dtype)?),
            func: Max.bind(NumericalAggregateOpts::default()),
        });
        let plan = Plan::Struct {
            row_count: 3,
            fields: Arc::new(Fields {
                dtype,
                columns: [
                    a.indexed(),
                    if indexed {
                        b.indexed()
                    } else {
                        Arc::new(Plan::Leaf(Arc::<Column>::clone(&b)))
                    },
                ],
            }),
        };
        let query = ScanProgram::compile_aggregates(None, requests);
        let scan = Scan::open(
            Arc::new(plan),
            ScanRequest::from(Arc::new(query)),
            ScanOrder::Unordered,
        )?;
        let mut worker = scan.worker();
        for step in 0..256 {
            if matches!(worker.step()?, WorkerProgress::Done) {
                break;
            }
            if step == 255 {
                vortex_bail!("in-memory scan did not finish");
            }
        }
        assert_eq!(
            worker.take_accumulators()?.finish()?,
            [
                Scalar::primitive(2_i64, Nullability::Nullable),
                Scalar::from(3_u64),
                Scalar::primitive(90_i64, Nullability::Nullable),
                Scalar::primitive(7_i64, Nullability::Nullable),
                Scalar::primitive(37_i64, Nullability::Nullable),
            ]
        );
        let expected: &[u64] = if max_b.is_some() { &[] } else { &[0, 1, 2] };
        assert_eq!(a.batches.load(Ordering::Relaxed), 1);
        assert_eq!(b.batches.load(Ordering::Relaxed), usize::from(indexed));
        let mut decoded = b.decoded.lock();
        decoded.sort_unstable();
        assert_eq!(decoded.as_slice(), expected);
    }
    Ok(())
}
