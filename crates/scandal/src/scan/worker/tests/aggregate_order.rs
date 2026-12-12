//! A partial or its residual can arrive before an earlier sibling has decoded.

use vortex_array::aggregate_fn::EmptyOptions;
use vortex_array::aggregate_fn::fns::first::First;
use vortex_array::aggregate_fn::fns::max::Max;

use super::*;

#[derive(Debug)]
enum LaterFact {
    First,
    Max,
}

impl EvidenceSource for LaterFact {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: 2,
            row_count: 2,
        }
    }

    fn eval_aggregate<'a>(
        &'a self,
        request: &'a AggRequest,
        zones: &'a ZoneSelection,
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        let partial = match self {
            Self::First if request.func.is::<First>() => {
                Some(Scalar::primitive(7_i64, Nullability::Nullable))
            }
            Self::Max if request.func.is::<Max>() => Some(Scalar::from(9_i64)),
            _ => None,
        };
        ready(Ok(vec![partial; zones.selected_count()])).boxed()
    }
}

fn leaf(object: Option<ObjectId>, values: [i64; 2]) -> Arc<Plan> {
    Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: PrimitiveArray::from_iter(values).into_array(),
        object,
        byte_len: 4096,
        decodes: Arc::default(),
    })))
}

struct Siblings {
    scheduler: Arc<IoScheduler>,
    early: ObjectId,
    late: ObjectId,
}

impl Siblings {
    fn new() -> Self {
        let budget = crate::budget::SegmentBudget::new(1024 * 1024);
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget)));
        let early = scheduler.register(ObjectSpec::nvme("mem://early", Some(4096)));
        let late = scheduler.register(ObjectSpec::nvme("mem://late", Some(4096)));
        Self {
            scheduler,
            early,
            late,
        }
    }

    fn run(&self, plan: Arc<Plan>, measures: Vec<AggRequest>) -> VortexResult<Vec<ObjectId>> {
        let query = Blueprint::compile_aggregates(None, measures);
        let scan = Scan::open_with_scheduler(
            plan,
            ScanRequest::new(Arc::new(query)),
            Arc::clone(&self.scheduler),
            OrderMode::Unordered,
        );
        let mut worker = scan.worker();
        let mut pending = Vec::new();
        let mut completed = Vec::new();
        for _ in 0..256 {
            match worker.step()? {
                Progress::Yield => {}
                Progress::Batch(_) => panic!("unexpected batch from scalar reduction"),
                Progress::Blocked(_) => {
                    // Allow lookahead but complete just one payload in physical
                    // order per turn. A later MAX may avoid its read entirely.
                    self.scheduler.take_reads(2, &mut pending);
                    let expected = [self.early, self.late][completed.len()];
                    let index = pending
                        .iter()
                        .position(|r| r.object == expected)
                        .expect("blocked without a read for the next physical partition");
                    let read = pending.swap_remove(index);
                    let buf = BufferHandle::new_host(ByteBuffer::zeroed(read.read.len()));
                    self.scheduler
                        .complete(read.id, Ok(ReadResult::new(buf, None)));
                    completed.push(read.object);
                }
                Progress::Done => {
                    assert_eq!(
                        worker.finish_aggregates()?,
                        [
                            Scalar::primitive(3_i64, Nullability::Nullable),
                            Scalar::primitive(9_i64, Nullability::Nullable),
                        ]
                    );
                    return Ok(completed);
                }
            }
        }
        panic!("scalar reduction failed to finish")
    }
}

#[test]
fn later_sibling_partial_cannot_overtake_blocked_first() -> VortexResult<()> {
    let io = Siblings::new();
    let earlier = leaf(Some(io.early), [3, 1]);
    let later = Arc::new(Plan::Indexed {
        data: leaf(Some(io.late), [7, 9]),
        evidence: Arc::new(LaterFact::First),
    });
    let dtype = earlier.dtype().clone();
    let measures = vec![
        AggRequest::root(dtype.clone(), First.bind(EmptyOptions)),
        AggRequest::root(dtype.clone(), Max.bind(NumericalAggregateOpts::default())),
    ];
    let reads = io.run(Plan::from_partitions(dtype, vec![earlier, later]), measures)?;
    assert_eq!(reads, [io.early, io.late]);
    Ok(())
}

#[test]
fn later_sibling_residual_cannot_overtake_blocked_first() -> VortexResult<()> {
    let io = Siblings::new();
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["a", "b"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable); 2],
        ),
        Nullability::NonNullable,
    );
    let partition = |a, b| {
        Arc::new(Plan::Struct {
            row_count: 2,
            fields: Arc::new(VecFieldTable {
                dtype: dtype.clone(),
                cols: vec![a, b],
            }),
        })
    };
    let earlier = partition(leaf(Some(io.early), [3, 1]), leaf(None, [2, 4]));
    // Folding MAX(b) removes the later partition's only I/O dependency.
    // Its in-memory FIRST(a) must still follow the blocked earlier FIRST(a).
    let later = Arc::new(Plan::Indexed {
        data: partition(leaf(None, [7, 8]), leaf(Some(io.late), [5, 9])),
        evidence: Arc::new(LaterFact::Max),
    });
    let measures = vec![
        AggRequest::top_field(&dtype, FieldId(0), First.bind(EmptyOptions))?,
        AggRequest::top_field(
            &dtype,
            FieldId(1),
            Max.bind(NumericalAggregateOpts::default()),
        )?,
    ];
    let reads = io.run(Plan::from_partitions(dtype, vec![earlier, later]), measures)?;
    assert_eq!(reads, [io.early]);
    Ok(())
}
