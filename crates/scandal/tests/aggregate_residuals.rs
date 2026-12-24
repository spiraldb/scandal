//! The same exact partials should avoid the same physical rows wherever they live.

#![allow(clippy::tests_outside_test_module)]

use std::num::NonZeroUsize;
use std::sync::Arc;

use futures::future::BoxFuture;
use parking_lot::Mutex;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::aggregate_fn::fns::{max::Max, min::Min};
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use scandal::io::IoRequest;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{AccumulatorSet, Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::Emit;
use scandal::plan::{
    AggRequest, AggregateFnRef, AggregateFnVTableExt, DecodeContext, FieldMask, FieldMaskExt,
    FieldOrdinal, FieldSource, IoContext, LeafNode, NumericalAggregateOpts, Plan, ReadBuffers,
    RowSet, ZoneBounds, ZoneSelection, ZoneSource,
};

#[derive(Debug)]
struct Column {
    values: ArrayRef,
    reads: Mutex<Vec<u64>>,
    decoded: Mutex<Vec<u64>>,
}

impl Column {
    fn new<const N: usize>(values: [i64; N]) -> Arc<Self> {
        Arc::new(Self {
            values: PrimitiveArray::from_iter(values).into_array(),
            reads: Mutex::default(),
            decoded: Mutex::default(),
        })
    }

    fn assert_rows(&self, expected: &[u64]) {
        // Read planning may inspect the same range more than once. Actual
        // decoding must visit each residual row just once.
        let mut reads = self.reads.lock();
        reads.sort_unstable();
        reads.dedup();
        assert_eq!(reads.as_slice(), expected, "read planning");
        let mut decoded = self.decoded.lock();
        decoded.sort_unstable();
        assert_eq!(decoded.as_slice(), expected, "decode");
    }
}

impl LeafNode for Column {
    fn row_count(&self) -> u64 {
        self.values.len() as u64
    }

    fn dtype(&self) -> &DType {
        self.values.dtype()
    }

    fn reads(
        &self,
        rows: &RowSet,
        _: &scandal::plan::ReadBuffers,
        _: &mut Vec<IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        self.reads
            .lock()
            .extend(rows.to_runs_vec().into_iter().flatten());
        Ok(scandal::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        _: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        self.decoded
            .lock()
            .extend(rows.to_runs_vec().into_iter().flatten());
        let mask = rows
            .slice_to_mask(0..self.row_count())
            .ok_or_else(|| vortex_err!("unexpected empty decode"))?;
        self.values.filter(mask)
    }
}

#[derive(Debug)]
struct Fields {
    dtype: DType,
    columns: [Arc<Plan>; 2],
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

#[derive(Clone, Copy, Debug, Default)]
struct Facts {
    min_a: [Option<i64>; 3],
    max_b: [Option<i64>; 3],
}

impl Facts {
    fn attach(self, data: Arc<Plan>) -> Arc<Plan> {
        if self.min_a == [None; 3] && self.max_b == [None; 3] {
            return data;
        }
        Arc::new(Plan::zoned(data, Arc::new(self)))
    }
}

impl ZoneSource for Facts {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 2,
            row_count: 6,
        }
    }

    fn eval_aggregates<'a>(
        &'a self,
        requests: &'a [AggRequest],
        zones: &'a ZoneSelection,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        Box::pin(async move {
            let mut columns = Vec::new();
            for request in requests {
                let values = zones.ordinals().map(|z| {
                    if request.is_row_count() {
                        Some(Scalar::from(2_u64))
                    } else if request.func().is::<Min>() {
                        self.min_a[z].map(Scalar::from)
                    } else if request.func().is::<Max>() {
                        self.max_b[z].map(Scalar::from)
                    } else {
                        assert!(request.func().is::<SumV2>());
                        None
                    }
                });
                columns.push(values.collect());
            }
            Ok(columns)
        })
    }
}

fn check(subtree: Facts, fields: Facts, a_rows: &[u64], b_rows: &[u64]) -> VortexResult<()> {
    let a = Column::new([7, 4, 6, 2, 9, 5]);
    let b = Column::new([40, 30, 70, 60, 90, 80]);
    let plan = subtree.attach(fields.table(&a, &b));
    check_min_max(plan)?;
    a.assert_rows(a_rows);
    b.assert_rows(b_rows);
    Ok(())
}

impl Facts {
    fn table(self, a: &Arc<Column>, b: &Arc<Column>) -> Arc<Plan> {
        let a_stats = Facts {
            min_a: self.min_a,
            ..Facts::default()
        };
        let b_stats = Facts {
            max_b: self.max_b,
            ..Facts::default()
        };
        Fields::table([
            a_stats.attach(Arc::new(Plan::Leaf(Arc::<Column>::clone(a)))),
            b_stats.attach(Arc::new(Plan::Leaf(Arc::<Column>::clone(b)))),
        ])
    }
}

impl Fields {
    fn table(columns: [Arc<Plan>; 2]) -> Arc<Plan> {
        let names = ["a", "b"].into_iter().collect::<FieldNames>();
        let types = vec![columns[0].dtype().clone(), columns[1].dtype().clone()];
        let dtype = DType::Struct(StructFields::new(names, types), Nullability::NonNullable);
        Arc::new(Plan::Struct {
            row_count: columns[0].row_domain().estimated_rows(),
            fields: Arc::new(Self { dtype, columns }),
        })
    }
}

fn check_min_max(plan: Arc<Plan>) -> VortexResult<()> {
    check_aggregates(plan, Min.bind(NumericalAggregateOpts::default()), 2)
}

fn check_aggregates(plan: Arc<Plan>, measure: AggregateFnRef, expected: i64) -> VortexResult<()> {
    let dtype = plan.dtype();
    let request = ScanRequest::new(
        None,
        Emit::scalar_aggregate(vec![
            AggRequest::row_count(),
            AggRequest::top_field(dtype, FieldOrdinal(0), measure)?,
            AggRequest::top_field(
                dtype,
                FieldOrdinal(1),
                Max.bind(NumericalAggregateOpts::default()),
            )?,
        ]),
    );
    assert_eq!(
        run_aggregates(plan, request)?,
        [
            Scalar::from(6_u64),
            Scalar::primitive(expected, Nullability::Nullable),
            Scalar::primitive(90_i64, Nullability::Nullable),
        ]
    );
    Ok(())
}

fn run_aggregates(plan: Arc<Plan>, request: ScanRequest) -> VortexResult<Vec<Scalar>> {
    let scan = Scan::open(plan, request, ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    for _ in 0..256 {
        if matches!(worker.step_inline()?, ScanWorkerProgress::Done) {
            return worker.take_accumulators()?.finish();
        }
    }
    vortex_bail!("in-memory scan did not finish")
}

#[test]
fn partial_windows_follow_each_measures_own_residual_selection() -> VortexResult<()> {
    let a = Column::new([7, 4, 6, 2, 9, 5]);
    let b = Column::new([40, 30, 70, 60, 90, 80]);
    let subtree = Facts {
        min_a: [Some(4), None, None],
        max_b: [None, Some(70), None],
    };
    let fields = Facts {
        min_a: [None, None, Some(5)],
        ..Facts::default()
    };
    let plan = subtree.attach(fields.table(&a, &b));
    let requests = vec![
        AggRequest::row_count(),
        AggRequest::top_field(
            plan.dtype(),
            FieldOrdinal(0),
            Min.bind(NumericalAggregateOpts::default()),
        )?,
        AggRequest::top_field(
            plan.dtype(),
            FieldOrdinal(1),
            Max.bind(NumericalAggregateOpts::default()),
        )?,
    ];
    let mut merged = AccumulatorSet::try_new(&requests)?;
    let request = ScanRequest::new(None, Emit::scalar_aggregate(requests));
    let scan =
        Scan::builder(plan, request, ScanOrder::Unordered)?.start_partials(NonZeroUsize::MIN)?;
    let mut worker = scan.worker();
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let mut batches = 0;
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => {
                let row = batch.execute_scalar(0, &mut ctx)?;
                for slot in 0..3 {
                    let value = row
                        .as_struct()
                        .field_by_idx(slot)
                        .ok_or_else(|| vortex_err!("absent measure"))?;
                    merged.merge_partial(slot, &value)?;
                }
                batches += 1;
            }
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Done => break,
            _ => vortex_bail!("unexpected I/O"),
        }
    }
    assert!(batches >= 4);
    assert_eq!(
        merged.finish()?,
        [
            Scalar::from(6_u64),
            Scalar::primitive(2_i64, Nullability::Nullable),
            Scalar::primitive(90_i64, Nullability::Nullable),
        ]
    );
    a.assert_rows(&[2, 3]);
    b.assert_rows(&[0, 1, 4, 5]);
    Ok(())
}

#[test]
fn a_missing_measure_does_not_invalidate_a_covered_sibling() -> VortexResult<()> {
    let only_a = Facts {
        min_a: [Some(4), Some(2), Some(5)],
        ..Facts::default()
    };
    let all = &[0, 1, 2, 3, 4, 5];
    check(only_a, Facts::default(), &[], all)?;
    check(Facts::default(), only_a, &[], all)
}

#[test]
fn crossed_holes_require_different_rows_for_each_measure() -> VortexResult<()> {
    // Each extremum comes from metadata. Both columns still need decoding
    // in a different zone, and neither needs decoding in the first zone.
    let crossed = Facts {
        min_a: [Some(4), Some(2), None],
        max_b: [Some(40), None, Some(90)],
    };
    check(crossed, Facts::default(), &[4, 5], &[2, 3])?;
    check(Facts::default(), crossed, &[4, 5], &[2, 3])
}

#[test]
fn struct_leaf_decodes_the_union_of_overlapping_holes_once() -> VortexResult<()> {
    let values = StructArray::try_new(
        FieldNames::from(["a", "b"]),
        vec![
            PrimitiveArray::from_iter([7_i64, 4, 6, 2, 9, 5]).into_array(),
            PrimitiveArray::from_iter([40_i64, 30, 70, 60, 90, 80]).into_array(),
        ],
        6,
        Validity::NonNullable,
    )?;
    let leaf = Arc::new(Column {
        values: values.into_array(),
        reads: Mutex::default(),
        decoded: Mutex::default(),
    });
    // Both measures need the middle zone. Only MIN needs the final zone.
    let subtree = Facts {
        min_a: [Some(4), None, None],
        max_b: [Some(40), None, Some(90)],
    };
    check_min_max(subtree.attach(Arc::new(Plan::Leaf(Arc::<Column>::clone(&leaf)))))?;
    leaf.assert_rows(&[2, 3, 4, 5]);
    Ok(())
}

#[test]
fn field_facts_fill_subtree_holes_without_recounting_overlapping_zones() -> VortexResult<()> {
    let subtree = Facts {
        min_a: [Some(4), Some(2), None],
        max_b: [Some(40), None, Some(90)],
    };
    let fields = Facts {
        min_a: [Some(4), None, Some(5)],
        max_b: [Some(40), Some(70), None],
    };
    check(subtree, fields, &[], &[])
}

#[test]
fn subtree_holes_rebase_into_each_child_even_when_the_union_is_dense() -> VortexResult<()> {
    let a0 = Column::new([7, 4, 6]);
    let b0 = Column::new([40, 30, 70]);
    let a1 = Column::new([2, 9, 5]);
    let b1 = Column::new([60, 90, 80]);
    let left = Facts::default().table(&a0, &b0);
    let right = Facts::default().table(&a1, &b1);
    let sequence = Plan::from_partitions(left.dtype().clone(), vec![left, right]);
    // The middle zone straddles the child boundary. Only b needs it.
    let subtree = Facts {
        min_a: [None, Some(2), None],
        max_b: [Some(40), None, Some(90)],
    };
    check_min_max(subtree.attach(sequence))?;
    a0.assert_rows(&[0, 1]);
    b0.assert_rows(&[2]);
    a1.assert_rows(&[1, 2]);
    b1.assert_rows(&[0]);
    Ok(())
}

#[test]
fn signed_sum_preserves_input_order_without_reading_a_covered_max() -> VortexResult<()> {
    let a = Column::new([-1, i64::MAX, 1, -i64::MAX, 9, 24]);
    let b = Column::new([40, 30, 70, 60, 90, 80]);
    let subtree = Facts {
        max_b: [Some(40), Some(70), Some(90)],
        ..Facts::default()
    };
    check_aggregates(
        subtree.attach(Facts::default().table(&a, &b)),
        SumV2.bind(NumericalAggregateOpts::default()),
        33,
    )?;
    a.assert_rows(&[0, 1, 2, 3, 4, 5]);
    b.assert_rows(&[]);
    Ok(())
}

#[derive(Debug)]
struct PairSums {
    values: [i64; 6],
    with_max: bool,
}

impl PairSums {
    fn attach(self, data: Arc<Plan>) -> Arc<Plan> {
        Arc::new(Plan::zoned(data, Arc::new(self)))
    }
}

impl ZoneSource for PairSums {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 2,
            row_count: 6,
        }
    }

    fn eval_aggregates<'a>(
        &'a self,
        requests: &'a [AggRequest],
        zones: &'a ZoneSelection,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        Box::pin(async move {
            requests
                .iter()
                .map(|request| {
                    zones
                        .ordinals()
                        .map(|z| {
                            let (a, b) = (self.values[2 * z], self.values[2 * z + 1]);
                            if request.func().is::<SumV2>() {
                                SumV2::partial_from_sum(
                                    Scalar::primitive(a + b, Nullability::Nullable),
                                    false,
                                )
                                .map(Some)
                            } else if self.with_max
                                && request.func().is::<Max>()
                                && request.top_field_ordinal() == Some(FieldOrdinal(1))
                            {
                                Ok(Some(Scalar::from([40_i64, 70, 90][z])))
                            } else if request.top_field_ordinal() != Some(FieldOrdinal(1))
                                && request.func().is::<Min>()
                            {
                                Ok(Some(Scalar::from(a.min(b))))
                            } else if request.top_field_ordinal() != Some(FieldOrdinal(1))
                                && request.func().is::<Max>()
                            {
                                Ok(Some(Scalar::from(a.max(b))))
                            } else {
                                Ok(None)
                            }
                        })
                        .collect()
                })
                .collect()
        })
    }
}

#[test]
fn a_covered_checked_sum_survives_an_uncovered_companion() -> VortexResult<()> {
    let values = [4, 3, -7, -2, 10, 9];
    for subtree in [true, false] {
        let a = Column::new(values);
        let b = Column::new([40, 30, 70, 60, 90, 80]);
        let facts = PairSums {
            values,
            with_max: false,
        };
        let table = if subtree {
            facts.attach(Facts::default().table(&a, &b))
        } else {
            Fields::table([
                facts.attach(Arc::new(Plan::Leaf(Arc::<Column>::clone(&a)))),
                Arc::new(Plan::Leaf(Arc::<Column>::clone(&b))),
            ])
        };
        check_aggregates(table, SumV2.bind(NumericalAggregateOpts::default()), 17)?;
        a.assert_rows(&[]);
        b.assert_rows(&[0, 1, 2, 3, 4, 5]);
    }
    Ok(())
}

#[test]
fn a_complete_sum_column_must_not_hide_intermediate_overflow() -> VortexResult<()> {
    // The second pair has sum zero but its first element overflows the
    // running accumulator. A complete column of states cannot prove safety.
    let values = [i64::MAX, 0, 1, -1, 0, 0];
    let a = Column::new(values);
    let b = Column::new([40, 30, 70, 60, 90, 80]);
    let table = Facts::default().table(&a, &b);
    let incomplete = PairSums {
        values,
        with_max: false,
    }
    .attach(Arc::clone(&table));
    let subtree = PairSums {
        values,
        with_max: true,
    }
    .attach(Arc::clone(&table));
    let fields = Fields::table([
        PairSums {
            values,
            with_max: false,
        }
        .attach(Arc::new(Plan::Leaf(a))),
        Facts {
            max_b: [Some(40), Some(70), Some(90)],
            ..Facts::default()
        }
        .attach(Arc::new(Plan::Leaf(b))),
    ]);
    let sum = AggRequest::top_field(
        table.dtype(),
        FieldOrdinal(0),
        SumV2.bind(NumericalAggregateOpts::default()),
    )?;
    let max = AggRequest::top_field(
        table.dtype(),
        FieldOrdinal(1),
        Max.bind(NumericalAggregateOpts::default()),
    )?;
    for (source, plan) in [
        ("raw", table),
        ("subtree", subtree),
        ("fields", fields),
        ("subtree without MAX", incomplete),
    ] {
        for requests in [
            vec![sum.clone()],
            vec![sum.clone(), max.clone()],
            vec![AggRequest::row_count(), sum.clone(), max.clone()],
        ] {
            let measures = requests.len();
            let request = ScanRequest::new(None, Emit::scalar_aggregate(requests));
            let result = run_aggregates(Arc::clone(&plan), request);
            let Err(err) = result else {
                vortex_bail!("{source}, {measures} measures hid signed SUM overflow: {result:?}")
            };
            assert!(
                err.to_string().to_lowercase().contains("overflow"),
                "{source}, {measures} measures: {err}"
            );
        }
    }
    Ok(())
}
