//! Field evidence and decoded expressions compose in their original slot order.

#![allow(clippy::tests_outside_test_module)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::{self, ThreadId};

use futures::future::BoxFuture;
use parking_lot::Mutex;
use vortex_array::aggregate_fn::fns::{count::Count, max::Max, min::Min, sum_v2::SumV2};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use scandal::io::IoRequest;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, ColumnSelection, DecodeContext, Emit, FieldMask,
    FieldMaskExt, FieldOrdinal, FieldSource, IoContext, LeafNode, NumericalAggregateOpts, Plan,
    ReadBuffers, ResidentAggregates, RowSet, ZoneBounds, ZoneSelection, ZoneSource, col, gt, lit,
};

#[derive(Debug)]
struct Column {
    driver: ThreadId,
    values: ArrayRef,
    min: Option<i64>,
    max: Option<i64>,
    batches: AtomicUsize,
    decoded: Mutex<Vec<u64>>,
}

impl Column {
    fn new(values: [i64; 3], min: Option<i64>, max: Option<i64>) -> Arc<Self> {
        Arc::new(Self {
            driver: thread::current().id(),
            values: PrimitiveArray::from_iter(values).into_array(),
            min,
            max,
            batches: AtomicUsize::default(),
            decoded: Mutex::default(),
        })
    }

    fn zoned(self: &Arc<Self>) -> Arc<Plan> {
        let leaf = Arc::clone(self);
        let evidence = Arc::clone(self);
        Arc::new(Plan::zoned(Arc::new(Plan::Leaf(leaf)), evidence))
    }
}

impl LeafNode for Column {
    fn has_fixed_inputs(&self) -> bool {
        true
    }

    fn row_count(&self) -> u64 {
        3
    }

    fn dtype(&self) -> &DType {
        self.values.dtype()
    }

    fn reads(
        &self,
        _: &RowSet,
        _: &scandal::plan::ReadBuffers,
        _: &mut Vec<IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        assert!(self.min.is_none(), "covered column requested for I/O");
        Ok(scandal::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        _: &ReadBuffers,
        _: &mut DecodeContext<'_>,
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
        assert_ne!(
            self.driver,
            thread::current().id(),
            "field bounds on driver"
        );
        ZoneBounds::Fixed {
            rows_per_zone: 3,
            row_count: 3,
        }
    }

    fn resident_aggregates(
        self: Arc<Self>,
        requests: &[AggRequest],
        zones: &ZoneSelection,
    ) -> Option<ResidentAggregates> {
        // One field supplies owned compute while the sibling still uses the
        // immediate compatibility probe. Neither may force the other's reads.
        let min = self.min?;
        let requests = requests.to_vec();
        let zones = zones.clone();
        Some(Box::new(move |_| {
            self.batches.fetch_add(1, Ordering::Relaxed);
            assert!(zones.ordinals().eq([0]));
            assert_ne!(
                self.driver,
                thread::current().id(),
                "resident kernel on driver"
            );
            assert_eq!(requests.len(), if self.max == self.min { 3 } else { 2 });
            Ok(requests
                .iter()
                .map(|request| {
                    if request.func().is::<Count>() {
                        return vec![Some(Scalar::from(3_u64))];
                    }
                    let value = if request.func().is::<Min>() {
                        Some(min)
                    } else {
                        assert!(request.func().is::<Max>());
                        self.max
                    };
                    vec![value.map(Scalar::from)]
                })
                .collect())
        }))
    }

    fn eval_aggregates<'a>(
        &'a self,
        requests: &'a [AggRequest],
        zones: &'a ZoneSelection,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        Box::pin(async move {
            assert_eq!(self.driver, thread::current().id(), "I/O probe in compute");
            self.batches.fetch_add(1, Ordering::Relaxed);
            assert!(zones.ordinals().eq([0]));
            assert!(self.min.is_none(), "owned field polled as a future");
            assert_eq!(requests.len(), 1);
            assert!(requests[0].func().is::<Max>());
            Ok(vec![vec![self.max.map(Scalar::from)]])
        })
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

#[test]
fn cold_single_column_predicate_resolves_the_partition_on_compute() -> VortexResult<()> {
    let a = Column::new([7, 2, 5], None, None);
    let b = Column::new([40, 90, 60], None, None);
    let names = ["a", "b"].into_iter().collect::<FieldNames>();
    let types = vec![a.dtype().clone(), b.dtype().clone()];
    let dtype = DType::Struct(StructFields::new(names, types), Nullability::NonNullable);
    let filter = gt(col("a"), lit(4_i64)).bind(&dtype)?;
    let request = ScanRequest::project_columns(&dtype, Some(filter), ColumnSelection::all())?;
    let plan = Arc::new(Plan::Struct {
        row_count: 3,
        fields: Arc::new(Fields {
            dtype,
            columns: [a.zoned(), b.zoned()],
        }),
    });
    let scan = Scan::open(plan, request, ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    let mut rows = 0;
    for _ in 0..32 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                let result = thread::spawn(move || work.execute())
                    .join()
                    .unwrap_or_else(|e| std::panic::resume_unwind(e));
                worker.complete(result)?;
            }
            ScanWorkerProgress::Batch(batch) => rows += batch.len(),
            ScanWorkerProgress::Done => {
                assert_eq!(rows, 2);
                assert_eq!(&*b.decoded.lock(), &[0, 2]);
                return Ok(());
            }
            ScanWorkerProgress::Yield => {}
            _ => vortex_bail!("resident predicate unexpectedly blocked"),
        }
    }
    vortex_bail!("predicate did not finish")
}

#[test]
fn missing_or_unzoned_sibling_does_not_force_a_covered_column_read() -> VortexResult<()> {
    for (zoned, max_b) in [(true, Some(90)), (true, None), (false, None)] {
        let a = Column::new([7, 2, 5], Some(2), Some(7));
        let b = Column::new([40, 90, 60], None, max_b);
        let names = ["a", "b"].into_iter().collect::<FieldNames>();
        let types = vec![a.dtype().clone(), b.dtype().clone()];
        let dtype = DType::Struct(StructFields::new(names, types), Nullability::NonNullable);
        let mut requests = vec![
            AggRequest::top_field(
                &dtype,
                FieldOrdinal(0),
                Min.bind(NumericalAggregateOpts::default()),
            )?,
            AggRequest::row_count(),
            AggRequest::top_field(
                &dtype,
                FieldOrdinal(1),
                Max.bind(NumericalAggregateOpts::default()),
            )?,
            AggRequest::top_field(
                &dtype,
                FieldOrdinal(0),
                Max.bind(NumericalAggregateOpts::default()),
            )?,
        ];
        // An empty physical mask is not necessarily a row count. If both
        // fields fold, the literal is the sole residual expression.
        requests.push(AggRequest::expr(
            lit(37_i64).bind(&dtype)?,
            Max.bind(NumericalAggregateOpts::default()),
        ));
        let plan = Plan::Struct {
            row_count: 3,
            fields: Arc::new(Fields {
                dtype,
                columns: [
                    a.zoned(),
                    if zoned {
                        b.zoned()
                    } else {
                        Arc::new(Plan::Leaf(Arc::<Column>::clone(&b)))
                    },
                ],
            }),
        };
        let request = ScanRequest::new(None, Emit::scalar_aggregate(requests));
        let scan = Scan::open(Arc::new(plan), request, ScanOrder::Unordered)?;
        let mut worker = scan.worker();
        let ScanWorkerProgress::Compute(binding) = worker.step()? else {
            vortex_bail!("expected field binding");
        };
        let bound = thread::scope(|s| {
            s.spawn(move || binding.execute())
                .join()
                .unwrap_or_else(|e| std::panic::resume_unwind(e))
        });
        assert_eq!(a.batches.load(Ordering::Relaxed), 0);
        assert_eq!(b.batches.load(Ordering::Relaxed), 0);
        worker.complete(bound)?;
        let ScanWorkerProgress::Compute(work) = worker.step()? else {
            vortex_bail!("expected resident aggregate computation");
        };
        assert_eq!(a.batches.load(Ordering::Relaxed), 0);
        assert_eq!(b.batches.load(Ordering::Relaxed), usize::from(zoned));
        let result = thread::scope(|s| {
            s.spawn(move || work.execute())
                .join()
                .unwrap_or_else(|e| std::panic::resume_unwind(e))
        });
        assert_eq!(a.batches.load(Ordering::Relaxed), 1);
        worker.complete(result)?;
        for step in 0..256 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Yield => {}
                _ => vortex_bail!("unexpected I/O or batch during resident reduction"),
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
        assert_eq!(b.batches.load(Ordering::Relaxed), usize::from(zoned));
        let mut decoded = b.decoded.lock();
        decoded.sort_unstable();
        assert_eq!(decoded.as_slice(), expected);
    }
    Ok(())
}

#[test]
fn grouped_binding_and_kernel_leave_only_the_immediate_probe_on_driver() -> VortexResult<()> {
    let key = Column::new([7; 3], Some(7), Some(7));
    let value = Column::new([40, 90, 60], None, Some(90));
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["k", "v"]),
            vec![key.dtype().clone(), value.dtype().clone()],
        ),
        Nullability::NonNullable,
    );
    let max = AggRequest::top_field(
        &dtype,
        FieldOrdinal(1),
        Max.bind(NumericalAggregateOpts::default()),
    )?;
    let emit = Emit::grouped_aggregate(
        vec![col("k").bind(&dtype)?],
        vec![max, AggRequest::row_count()],
    )?;
    let plan = Arc::new(Plan::Struct {
        row_count: 3,
        fields: Arc::new(Fields {
            dtype,
            columns: [key.zoned(), value.zoned()],
        }),
    });
    let scan = Scan::open(plan, ScanRequest::new(None, emit), ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let mut rows = 0;
    for _ in 0..32 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                let result = thread::scope(|s| {
                    s.spawn(move || work.execute())
                        .join()
                        .unwrap_or_else(|e| std::panic::resume_unwind(e))
                });
                worker.complete(result)?;
            }
            ScanWorkerProgress::Batch(batch) => {
                rows += batch.len();
                let row = batch.execute_scalar(0, &mut ctx)?;
                let fields = row.as_struct();
                assert_eq!(fields.field_by_idx(0), Some(Scalar::from(7_i64)));
                assert_eq!(
                    fields.field_by_idx(1),
                    Some(Scalar::primitive(90_i64, Nullability::Nullable))
                );
                assert_eq!(fields.field_by_idx(2), Some(Scalar::from(3_u64)));
            }
            ScanWorkerProgress::Done => {
                assert_eq!(rows, 1);
                assert_eq!(key.batches.load(Ordering::Relaxed), 1);
                assert_eq!(value.batches.load(Ordering::Relaxed), 1);
                assert!(value.decoded.lock().is_empty());
                return Ok(());
            }
            ScanWorkerProgress::Yield => {}
            _ => vortex_bail!("grouped resident probe waited on I/O"),
        }
    }
    vortex_bail!("grouped scan did not finish")
}

#[derive(Debug)]
struct CheckedSuffix {
    fixed_layout: bool,
    malformed_proof: bool,
    calls: AtomicUsize,
}

impl ZoneSource for CheckedSuffix {
    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        self.fixed_layout.then(|| self.zone_bounds())
    }

    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 3,
            row_count: 3,
        }
    }

    fn resident_aggregates(
        self: Arc<Self>,
        requests: &[AggRequest],
        zones: &ZoneSelection,
    ) -> Option<ResidentAggregates> {
        assert!(zones.ordinals().eq([0]));
        let proof = requests.len() == 2;
        Some(Box::new(move |_| {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if proof {
                let max = if self.malformed_proof {
                    Vec::new()
                } else {
                    vec![Some(Scalar::from(1_i64))]
                };
                return Ok(vec![vec![Some(Scalar::from(0_i64))], max]);
            }
            Ok(vec![vec![Some(SumV2::partial_from_sum(
                Scalar::primitive(2_i64, Nullability::Nullable),
                false,
            )?)]])
        }))
    }
}

#[test]
fn checked_prefix_survives_metadata_handoff_and_malformed_proof_fallback() -> VortexResult<()> {
    let column = |values| Column::new(values, None, None);
    for (fixed_layout, malformed_proof) in
        [(true, false), (true, true), (false, false), (false, true)]
    {
        let source = Arc::new(CheckedSuffix {
            fixed_layout,
            malformed_proof,
            calls: AtomicUsize::default(),
        });
        let suffix = column([1, 0, 1]);
        let dtype = suffix.dtype().clone();
        let plan = Plan::from_partitions(
            dtype.clone(),
            vec![
                Arc::new(Plan::Leaf(column([i64::MAX - 2, 0, 0]))),
                Arc::new(Plan::zoned(
                    Arc::new(Plan::Leaf(Arc::<Column>::clone(&suffix))),
                    Arc::<CheckedSuffix>::clone(&source),
                )),
            ],
        );
        let measure = AggRequest::root(dtype, SumV2.bind(NumericalAggregateOpts::default()));
        let scan = Scan::open(
            plan,
            ScanRequest::new(None, scandal::plan::Emit::scalar_aggregate(vec![measure])),
            ScanOrder::Unordered,
        )?;
        let mut owner = scan.worker();
        let ScanWorkerProgress::Compute(prefix) = owner.step()? else {
            vortex_bail!("expected prefix computation");
        };
        owner.complete(prefix.execute())?;
        if !fixed_layout {
            let ScanWorkerProgress::Compute(partition) = owner.step()? else {
                vortex_bail!("expected deferred partition discovery");
            };
            owner.complete(partition.execute())?;
        }
        // The physical selection and the coverage proof travel together.
        // Neither can consume the checked prefix until the issuer has accepted them.
        let ScanWorkerProgress::Compute(selection) = owner.step()? else {
            vortex_bail!("expected suffix coverage computation");
        };
        let selection = selection.execute();
        assert_eq!(source.calls.load(Ordering::Relaxed), 0);
        assert!(matches!(owner.step()?, ScanWorkerProgress::Blocked(_)));
        owner.complete(selection)?;
        let ScanWorkerProgress::Compute(metadata) = owner.step()? else {
            vortex_bail!("expected suffix metadata computation");
        };
        assert_eq!(source.calls.load(Ordering::Relaxed), 0);
        let result = metadata.execute();
        assert_eq!(source.calls.load(Ordering::Relaxed), 2);
        assert!(matches!(owner.step()?, ScanWorkerProgress::Blocked(_)));
        owner.complete(result)?;
        drop(owner);

        let mut next = scan.worker();
        for _ in 0..16 {
            if matches!(next.step_inline()?, ScanWorkerProgress::Done) {
                break;
            }
        }
        assert_eq!(
            next.finish_aggregates()?,
            [Scalar::primitive(i64::MAX, Nullability::Nullable)]
        );
        assert_eq!(
            suffix.decoded.lock().len(),
            if malformed_proof { 3 } else { 0 }
        );
    }
    Ok(())
}
