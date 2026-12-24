mod unordered_limit;

use super::*;

pub(super) fn element_view(
    count: u64,
    evidence: Arc<dyn ZoneSource>,
) -> VortexResult<(
    Arc<Plan>,
    Arc<ScanProgram>,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
)> {
    let elem_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let list_dt = DType::List(Arc::new(elem_dt.clone()), Nullability::NonNullable);
    let dtype = DType::Struct(
        StructFields::new(FieldNames::from(["items"]), vec![list_dt.clone()]),
        Nullability::NonNullable,
    );
    let (data, reads, decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter((0..count).map(|_| 1_i32)).into_array());
    let elements = Arc::new(Plan::zoned(data, evidence));
    let list = Arc::new(Plan::List {
        row_count: 1,
        dtype: list_dt,
        mapping: ListMapping::Views {
            offsets: TrackingLeaf::new(PrimitiveArray::from_iter([0_u64]).into_array()).0,
            sizes: TrackingLeaf::new(PrimitiveArray::from_iter([count]).into_array()).0,
        },
        elements,
        validity: None,
    });
    let path = FieldPath::from_name("items");
    let virtual_dt = UnnestSpec::virtual_row_dtype(&dtype, &path, UnnestNullHandling::Drop)?;
    let projection = pack([("item", col("items"))], Nullability::NonNullable).bind(&virtual_dt)?;
    let spec = UnnestSpec::new(path, projection)
        .with_element_filter(gt_eq(root(), lit(2_i32)).bind(&elem_dt)?);
    let plan = Arc::new(Plan::Struct {
        row_count: 1,
        fields: Arc::new(VecFieldSource {
            dtype,
            cols: vec![list],
        }),
    });
    let program = Arc::new(ScanProgram::compile_emit(None, Emit::unnest(spec)));

    Ok((plan, program, reads, decodes))
}

#[test]
fn unnest_resumes_many_fully_pruned_pages_of_one_view() -> VortexResult<()> {
    // A filtered page spans four raw elements at max_rows = 1. Leave a short
    // final page and use one resident zone so every proof completes inline.
    const ELEMENTS: u64 = 4 * 512 + 1;
    let evidence = Arc::new(FixedElemZoneSource {
        rows_per_zone: ELEMENTS,
        total_rows: ELEMENTS,
        col_dtype: DType::Primitive(PType::I32, Nullability::NonNullable),
        zones: vec![Some(ZoneStats {
            min: Some(Scalar::from(1_i32)),
            max: Some(Scalar::from(1_i32)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        })],
    });
    let (plan, program, reads, decodes) = element_view(ELEMENTS, evidence)?;
    let scan = Scan::builder(
        plan,
        ScanRequest::from_program(program),
        ScanOrder::RowOrdered,
    )?
    .with_unnest_max_rows(1)
    .start();
    let (batches, stats) = collect_all_batches(&scan)?;
    assert!(batches.is_empty());
    assert_eq!(stats.static_zones_pruned, ELEMENTS.div_ceil(4));
    assert_eq!(reads.load(Ordering::Relaxed), 0);
    assert_eq!(decodes.load(Ordering::Relaxed), 0);
    Ok(())
}

#[test]
fn ordered_paged_parents_cannot_decode_past_a_stalled_prefix() -> VortexResult<()> {
    const ELEMENTS: i64 = 4097;
    let item = DType::Primitive(PType::I64, Nullability::NonNullable);
    let list = DType::List(Arc::new(item), Nullability::NonNullable);
    let dtype = DType::Struct(
        StructFields::new(FieldNames::from(["items"]), vec![list.clone()]),
        Nullability::NonNullable,
    );
    let path = FieldPath::from_name("items");
    let virtual_dt = UnnestSpec::virtual_row_dtype(&dtype, &path, UnnestNullHandling::Drop)?;
    let projection = pack([("item", col("items"))], Nullability::NonNullable).bind(&virtual_dt)?;
    let spec = UnnestSpec::new(path, projection);
    let program = Arc::new(ScanProgram::compile_emit(None, Emit::unnest(spec.clone())));
    let parent = |first: i64, count: i64| {
        let (elements, _, _, decoded) =
            TrackingLeaf::new(PrimitiveArray::from_iter(first..first + count).into_array());
        let data = Arc::new(Plan::List {
            row_count: 1,
            dtype: list.clone(),
            mapping: ListMapping::Views {
                offsets: TrackingLeaf::new(PrimitiveArray::from_iter([0_u64]).into_array()).0,
                sizes: TrackingLeaf::new(PrimitiveArray::from_iter([count as u64]).into_array()).0,
            },
            elements,
            validity: None,
        });
        (
            Arc::new(Plan::Struct {
                row_count: 1,
                fields: Arc::new(VecFieldSource {
                    dtype: dtype.clone(),
                    cols: vec![data],
                }),
            }),
            decoded,
        )
    };
    // Two independently completed suffix parents can satisfy the rest
    // of LIMIT after the head arrives. No single batch has to cover it.
    for mode in [ScanOrder::RowOrdered, ScanOrder::ReverseRowOrdered] {
        let mut children = vec![
            parent(0, 2).0,
            parent(2, 1).0,
            parent(3, 1).0,
            parent(4, 1).0,
        ];
        if mode == ScanOrder::ReverseRowOrdered {
            children.reverse();
        }
        let scan = Scan::builder(
            Plan::from_partitions(dtype.clone(), children),
            ScanRequest::from_program(program.clone()),
            mode,
        )?
        .with_row_limit(4)
        .with_unnest_max_rows(2)
        .start();
        let mut worker = scan.worker();
        let mut held = Vec::new();
        for _ in 0..32 {
            let ScanWorkerProgress::Compute(work) = worker.step()? else {
                break;
            };
            match work.delivery_row_start().unwrap() {
                0 | 3 => held.push(work),
                _ => worker.complete(work.execute())?,
            }
        }
        assert_eq!(held.len(), 2);
        let first = held.remove(0);
        assert_eq!(first.delivery_row_start().unwrap(), 0);
        worker.complete(first.execute())?;
        let first = loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Yield => continue,
                ScanWorkerProgress::Batch(arr) => break arr,
                other => panic!("head did not complete {other:?}"),
            }
        };
        assert_eq!(first.len(), 2);
        drop(held);
        drop(worker);
        let (tail, _) = collect_all_batches(&scan)?;
        assert_eq!(tail.iter().map(ArrayRef::len).sum::<usize>(), 2);
        assert!(!scan.is_cancelled());
    }
    let pass =
        gt_eq(root(), lit(0_i64)).bind(&DType::Primitive(PType::I64, Nullability::NonNullable))?;
    let filtered = Arc::new(ScanProgram::compile_emit(
        None,
        Emit::unnest(spec.with_element_filter(pass)),
    ));
    for mode in [ScanOrder::RowOrdered, ScanOrder::ReverseRowOrdered] {
        for (n, limit) in [(6, None), (6, Some(7)), (17, None), (17, Some(5))] {
            let (early, _) = parent(0, n);
            let (late, _) = parent(n, 2);
            let children = if mode == ScanOrder::ReverseRowOrdered {
                vec![late, early]
            } else {
                vec![early, late]
            };
            let builder = Scan::builder(
                Plan::from_partitions(dtype.clone(), children),
                ScanRequest::from_program(filtered.clone()),
                mode,
            )?
            .with_unnest_max_rows(2);
            let scan = if let Some(n) = limit {
                builder.with_row_limit(n)
            } else {
                builder
            }
            .start();
            let mut workers = [scan.worker(), scan.worker()];
            // Hold an issued suffix across a winning LIMIT. Its owner can
            // retire immediately, even while the shared page still has rows.
            let mut suffix = if limit == Some(5) {
                let ScanWorkerProgress::Compute(first) = workers[0].step()? else {
                    panic!("missing head")
                };
                let ScanWorkerProgress::Compute(second) = workers[1].step()? else {
                    panic!("missing suffix")
                };
                assert!(first.delivery_row_start().unwrap() < second.delivery_row_start().unwrap());
                workers[0].complete(first.execute())?;
                Some(second)
            } else {
                None
            };
            let mut actual = Vec::new();
            let mut ctx = ExecutionCtx::new(scan.session().clone());
            let mut turn = 0;
            for _ in 0..256 {
                let slot = turn % 2;
                match workers[slot].step()? {
                    ScanWorkerProgress::Compute(work) => {
                        workers[slot].complete(work.execute())?;
                        continue;
                    }
                    ScanWorkerProgress::Batch(batch) => {
                        assert!(batch.len() <= 2);
                        if let Some(issued) = suffix.take() {
                            let charged = scan.resource_snapshot().buffered_output_bytes;
                            assert!(charged > 0 && !scan.shared_work_exhausted());
                            workers[1] = scan.worker();
                            drop(issued);
                            assert!(!scan.is_cancelled());
                            assert_eq!(scan.resource_snapshot().buffered_output_bytes, charged);
                        }
                        let fields = batch.execute::<StructArray>(&mut ctx)?;
                        let items = fields
                            .unmasked_field(0)
                            .clone()
                            .execute::<PrimitiveArray>(&mut ctx)?;
                        actual.extend_from_slice(items.as_slice::<i64>());
                        turn += 1;
                    }
                    ScanWorkerProgress::Done if scan.shared_work_exhausted() => break,
                    ScanWorkerProgress::Done | ScanWorkerProgress::Blocked(_) => turn += 1,
                    ScanWorkerProgress::Yield => {}
                }
            }
            let mut expected = (0..n + 2).collect::<Vec<_>>();
            if mode == ScanOrder::ReverseRowOrdered {
                expected[..n as usize].reverse();
                expected[n as usize..].reverse();
            }
            if let Some(n) = limit {
                expected.truncate(n as usize);
            }
            assert_eq!(actual, expected, "{mode:?} {n} {limit:?}");
            assert_eq!(scan.resource_snapshot().buffered_output_bytes, 0);
            assert!(scan.shared_work_exhausted());
        }
    }
    for mode in [ScanOrder::RowOrdered, ScanOrder::ReverseRowOrdered] {
        for limit in [None, Some(17)] {
            let (early, _) = parent(0, 1);
            let (late, decoded) = parent(1, ELEMENTS);
            let children = if mode == ScanOrder::ReverseRowOrdered {
                vec![late, early]
            } else {
                vec![early, late]
            };
            let input = Plan::from_partitions(dtype.clone(), children);
            let builder = Scan::builder(input, ScanRequest::from_program(program.clone()), mode)?
                .with_unnest_max_rows(8);
            let scan = if let Some(n) = limit {
                builder.with_row_limit(n)
            } else {
                builder
            }
            .start();
            let mut owner = scan.worker();
            let ScanWorkerProgress::Compute(head) = owner.step()? else {
                panic!("expected first parent")
            };
            let mut peer = scan.worker();
            for _ in 0..64 {
                match peer.step()? {
                    ScanWorkerProgress::Compute(work) => {
                        peer.complete(work.execute())?;
                        continue;
                    }
                    ScanWorkerProgress::Blocked(_) => break,
                    ScanWorkerProgress::Yield => {}
                    other => panic!("suffix escaped before head: {other:?}"),
                }
            }
            assert_eq!(
                decoded.load(Ordering::Relaxed),
                0,
                "split parent decoded off head"
            );
            drop(peer);
            let mut actual = Vec::new();
            let mut ctx = ExecutionCtx::new(scan.session().clone());
            let mut collect = |batch: ArrayRef| -> VortexResult<()> {
                let fields = batch.execute::<StructArray>(&mut ctx)?;
                let items = fields
                    .unmasked_field(0)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?;
                actual.extend_from_slice(items.as_slice::<i64>());
                Ok(())
            };
            owner.complete(head.execute())?;
            for _ in 0..4096 {
                match owner.step()? {
                    ScanWorkerProgress::Compute(work) => {
                        owner.complete(work.execute())?;
                        continue;
                    }
                    ScanWorkerProgress::Done => break,
                    ScanWorkerProgress::Batch(batch) => collect(batch)?,
                    ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield => {}
                }
            }
            let mut expected: Vec<_> = (1..=ELEMENTS).collect();
            if mode == ScanOrder::ReverseRowOrdered {
                expected.reverse();
            }
            expected.insert(0, 0);
            if let Some(n) = limit {
                expected.truncate(n as usize);
                assert_eq!(decoded.load(Ordering::Relaxed), 16);
            }
            assert_eq!(actual.len(), expected.len());
            assert_eq!(actual, expected);
            assert!(matches!(owner.step_inline()?, ScanWorkerProgress::Done));
        }
    }
    Ok(())
}

#[test]
fn root_list_residual_retains_its_physical_page_cursor() -> VortexResult<()> {
    for mode in [ScanOrder::RowOrdered, ScanOrder::ReverseRowOrdered] {
        let item = DType::Primitive(PType::I64, Nullability::NonNullable);
        let dtype = DType::List(Arc::new(item.clone()), Nullability::NonNullable);
        let plan = Arc::new(Plan::List {
            row_count: 1,
            dtype: dtype.clone(),
            mapping: ListMapping::Offsets(
                TrackingLeaf::new(PrimitiveArray::from_iter([0_u32, 5]).into_array()).0,
            ),
            elements: TrackingLeaf::new(PrimitiveArray::from_iter(0_i64..5).into_array()).0,
            validity: None,
        });
        let source = Arc::new(EvolvingDynamicSource {
            generation: AtomicU64::new(0),
            mode: Mutex::new(0),
        });
        let predicate = DynamicExpression.try_new_bound_expr(
            DynamicExpressionOptions::new(source.clone() as Arc<dyn DynamicExpressionSource>),
            [root().bind(&dtype)?],
        )?;
        let spec = UnnestSpec::new(FieldPath::root(), root().bind(&item)?);
        let program = ScanProgram::compile_emit(Some(predicate), Emit::unnest(spec));
        let scan = Scan::builder(plan, ScanRequest::from_program(Arc::new(program)), mode)?
            .with_row_limit(4)
            .with_unnest_max_rows(2)
            .start();
        let mut worker = scan.worker();
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        let mut values = Vec::new();
        for _ in 0..64 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(batch) => {
                    if values.is_empty() {
                        *source.mode.lock() = 3;
                        source.generation.store(1, Ordering::Release);
                    }
                    values.extend_from_slice(
                        batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>(),
                    );
                }
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => panic!("stalled list"),
                ScanWorkerProgress::Done => break,
            }
        }
        assert_eq!(
            values,
            if mode == ScanOrder::ReverseRowOrdered {
                vec![4, 3, 2, 1]
            } else {
                vec![0, 1, 2, 3]
            }
        );
    }
    Ok(())
}

/// A format can share offsets or validity between fields on one page.
/// The next decode must not find that allocation in the execution cache.
#[derive(Debug)]
struct PagedElements {
    item: DType,
    previous: Mutex<Option<RowSet>>,
}

impl LeafNode for PagedElements {
    fn row_count(&self) -> u64 {
        32
    }
    fn dtype(&self) -> &DType {
        &self.item
    }
    fn reads(
        &self,
        _: &RowSet,
        _: &crate::plan::ReadBuffers,
        _: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        Ok(crate::plan::ReadDiscovery::Complete)
    }
    fn decode(
        &self,
        rows: &RowSet,
        _: &ReadBuffers,
        cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        if let Some(old) = self.previous.lock().replace(rows.clone()) {
            assert!(
                cx.col_cache().get(crate::plan::SlotId(9), &old).is_none(),
                "completed page still cached"
            );
        }
        let elements =
            PrimitiveArray::from_iter(rows.to_runs_vec().into_iter().flatten()).into_array();
        cx.col_cache_mut()
            .insert(crate::plan::SlotId(9), rows.clone(), elements.clone());
        Ok(elements)
    }
}

fn stream_constant_parent(predicate: Option<bool>) -> VortexResult<()> {
    let item = DType::Primitive(PType::U64, Nullability::NonNullable);
    let dtype = DType::List(Arc::new(item.clone()), Nullability::NonNullable);
    let elements = Arc::new(PagedElements {
        item: item.clone(),
        previous: Mutex::new(None),
    });
    let (offsets, reads, decoded, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([0_u32, 32]).into_array());
    let plan = Arc::new(Plan::List {
        row_count: 1,
        dtype: dtype.clone(),
        mapping: ListMapping::Offsets(offsets),
        elements: Arc::new(Plan::Leaf(elements.clone())),
        validity: None,
    });
    let spec = UnnestSpec::new(FieldPath::root(), root().bind(&item)?);
    let filter = predicate.map(|keep| lit(keep).bind(&dtype)).transpose()?;
    let program = ScanProgram::compile_emit(filter, Emit::unnest(spec));
    let scan = Scan::builder(
        plan,
        ScanRequest::from_program(Arc::new(program)),
        ScanOrder::RowOrdered,
    )?
    .with_unnest_max_rows(2)
    .start();
    let (batches, _) = collect_all_batches(&scan)?;
    if predicate == Some(false) {
        assert!(batches.is_empty());
        assert_eq!(reads.load(Ordering::Relaxed), 0);
        assert_eq!(decoded.load(Ordering::Relaxed), 0);
        assert!(elements.previous.lock().is_none());
    } else {
        assert_eq!(batches.len(), 16);
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        for (n, batch) in batches.into_iter().enumerate() {
            let start = n as u64 * 2;
            assert_eq!(
                batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u64>(),
                &[start, start + 1]
            );
        }
    }
    Ok(())
}

#[test]
fn page_inputs_expire_while_output_slices_survive() -> VortexResult<()> {
    stream_constant_parent(None)
}

#[test]
fn page_inputs_follow_only_the_parent_fields_requested() -> VortexResult<()> {
    stream_constant_parent(Some(false))?;
    stream_constant_parent(Some(true))
}
