use super::*;
use crate::plan::{AsyncLeafNode, RowIdLeaf};

#[derive(Debug)]
struct RecordedColumn {
    data: FreshAsyncLeaf,
    target: ReadTarget,
    requests: Mutex<Vec<Range<u64>>>,
}

impl RecordedColumn {
    fn new(object: ObjectId, values: impl IntoIterator<Item = u64>) -> Arc<Self> {
        Arc::new(Self {
            data: FreshAsyncLeaf(PrimitiveArray::from_iter(values).into_array()),
            requests: Mutex::default(),
            target: ReadTarget::new(object, ByteRead::range(0, 1)),
        })
    }
}

impl AsyncLeafNode for RecordedColumn {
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
        self.requests.lock().extend(rows.to_runs_vec());
        Box::pin(async move {
            io.fetch([self.target]).await?;
            self.data.execute(rows, masks, io).await
        })
    }
}

#[test]
fn view_projection_requests_async_sizes_then_the_selected_element_union() -> VortexResult<()> {
    // Parent 1 alone references the gap. Parents 2 and 3 overlap and precede
    // parent 0 physically, so a sorted read still needs logical reconstruction.
    let io = Arc::new(IoScheduler::default());
    let sizes_id = io.register(ObjectSpec::nvme("sizes", Some(1)));
    let elements_id = io.register(ObjectSpec::nvme("elements", Some(1)));
    let sizes = RecordedColumn::new(sizes_id, [2, 3, 2, 2, 0]);
    let elements = RecordedColumn::new(elements_id, 10..18);
    let offsets = PrimitiveArray::from_iter([6_u64, 3, 0, 1, 0]).into_array();
    let item = Arc::new(elements.dtype().clone());
    let lists = Arc::new(Plan::List {
        row_count: 5,
        dtype: DType::List(item.clone(), Nullability::NonNullable),
        mapping: ListMapping::Views {
            offsets: TrackingLeaf::new(offsets).0,
            sizes: Arc::new(Plan::AsyncLeaf(sizes.clone())),
        },
        elements: Arc::new(Plan::AsyncLeaf(elements.clone())),
        validity: None,
    });
    let ids = RowIdLeaf::new(0, 5).into_plan();
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["id", "items"]),
            vec![ids.dtype().clone(), lists.dtype().clone()],
        ),
        Nullability::NonNullable,
    );
    let plan = Arc::new(Plan::Struct {
        row_count: 5,
        fields: Arc::new(VecFieldSource {
            dtype: dtype.clone(),
            cols: vec![ids, lists],
        }),
    });
    let request = ScanProgram::compile_emit(
        Some(not_eq(col("id"), lit(1_u64)).bind(&dtype)?),
        Emit::Project(col("items").bind(&dtype)?),
    );
    let scan = Scan::builder_with_scheduler(
        plan,
        ScanRequest::from_program(Arc::new(request)),
        Arc::clone(&io),
        ScanOrder::RowOrdered,
    )?
    .start();
    let mut worker = scan.worker();
    let mut expected_io = [sizes_id, elements_id].into_iter();
    let mut batches = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(array) => batches.push(array),
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Blocked(_) => {
                let mut reads = Vec::new();
                assert_eq!(io.take_reads(2, &mut reads), 1);
                assert_eq!(Some(reads[0].object), expected_io.next());
                io.complete(
                    reads[0].id,
                    Ok(PhysicalReadResult::new(
                        BufferHandle::new_host(ByteBuffer::zeroed(1)),
                        None,
                    )),
                );
            }
        }
    }
    assert!(expected_io.next().is_none());
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    let mut actual = Vec::new();
    for batch in batches {
        for i in 0..batch.len() {
            actual.push(batch.execute_scalar(i, &mut ctx)?);
        }
    }
    let expected = [vec![16_u64, 17], vec![10, 11], vec![11, 12], vec![]].map(|rows| {
        Scalar::list(
            item.clone(),
            rows.into_iter().map(Scalar::from).collect(),
            Nullability::NonNullable,
        )
    });
    assert_eq!(actual, expected);
    assert_eq!(*sizes.requests.lock(), [0..1, 2..5]);
    assert_eq!(*elements.requests.lock(), [0..3, 6..8]);
    Ok(())
}

#[test]
fn distant_parent_runs_only_need_one_extra_boundary_each() -> VortexResult<()> {
    let count = 1_u64 << 40;
    let mapping = ListMapping::Offsets(RowIdLeaf::new(0, count + 1).into_plan());
    let parents = RowSet::from_ranges([0..1, count - 2..count]);
    let selected = mapping.select(&parents, count)?;
    assert_eq!(selected.offsets.to_runs_vec(), [0..2, count - 2..count + 1]);

    // Decode the virtual identity column at just those five positions.
    let positions = selected.offsets.to_runs_vec().into_iter().flatten();
    let offsets = PrimitiveArray::from_iter(positions).into_array();
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    let mut spans = Vec::new();
    selected.for_each_span(&offsets, None, None, count, &mut ctx, |parent, span| {
        spans.push((parent, span));
    })?;
    assert_eq!(
        spans,
        [
            (0, Some(0..1)),
            (count - 2, Some(count - 2..count - 1)),
            (count - 1, Some(count - 1..count)),
        ]
    );
    Ok(())
}

#[test]
fn invalid_mappings_fail_before_projecting_selected_positions() {
    let leaf =
        |values: Vec<i64>| TrackingLeaf::new(PrimitiveArray::from_iter(values).into_array()).0;
    let scan = |mapping, elements: Arc<Plan>| {
        let dtype = DType::List(Arc::new(elements.dtype().clone()), Nullability::NonNullable);
        let plan = Arc::new(Plan::List {
            row_count: 1,
            dtype: dtype.clone(),
            mapping,
            elements,
            validity: None,
        });
        let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
        collect_all_batches(&Scan::open(plan, request, ScanOrder::RowOrdered).expect("valid scan"))
    };
    for mapping in [
        ListMapping::Offsets(leaf(vec![-1, 1])),
        ListMapping::Offsets(leaf(vec![0, -1])),
        ListMapping::Views {
            offsets: leaf(vec![3]),
            sizes: leaf(vec![0]),
        },
        ListMapping::Views {
            offsets: leaf(vec![1]),
            sizes: leaf(vec![2]),
        },
    ] {
        assert!(scan(mapping, leaf(vec![10, 11])).is_err());
    }

    let deleted = Arc::new(Plan::Deleted {
        data: leaf(vec![10, 11]),
        deletes: Arc::new(StaticDeleteSource(RowSet::from_range(1..2))),
    });
    let views = |offset| ListMapping::Views {
        offsets: leaf(vec![offset]),
        sizes: leaf(vec![1]),
    };
    assert!(scan(views(0), Arc::clone(&deleted)).is_ok());
    assert!(scan(views(1), deleted).is_err());
}
