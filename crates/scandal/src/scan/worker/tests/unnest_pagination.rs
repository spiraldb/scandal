use super::*;

#[test]
fn wave1_unnest_paginates_high_fanout_and_preserves_parent_row_idx() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    let elem_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let list_dt = DType::List(Arc::new(elem_dt.clone()), Nullability::NonNullable);
    let dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["tag", "vals"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                list_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );
    let list_path = FieldPath::from_name("vals");
    let virtual_dt = UnnestSpec::virtual_row_dtype(&dt, &list_path, UnnestNullHandling::Drop)?;

    let make_chunk = |tags: Vec<i64>, offsets: Vec<u32>, elems: Vec<i64>| {
        let n = tags.len() as u64;
        let tag_plan = TrackingLeaf::new(PrimitiveArray::from_iter(tags).into_array()).0;
        let off_plan = TrackingLeaf::new(PrimitiveArray::from_iter(offsets).into_array()).0;
        let elem_plan = TrackingLeaf::new(PrimitiveArray::from_iter(elems).into_array()).0;
        let list_plan = Arc::new(Plan::List {
            row_count: n,
            dtype: list_dt.clone(),
            mapping: ListMapping::Offsets(off_plan),
            elements: elem_plan,
            validity: None,
        });
        Arc::new(Plan::Struct {
            row_count: n,
            fields: Arc::new(VecFieldSource {
                dtype: dt.clone(),
                cols: vec![tag_plan, list_plan],
            }),
        })
    };

    // An overflowing parent rejected by the post-filter has no projected identity.
    let selected = UnnestSpec::new(list_path.clone(), test_row_idx_expr().bind(&virtual_dt)?)
        .with_post_filter(eq(col("vals"), lit(1i64)).bind(&virtual_dt)?);
    let scan = Scan::builder(
        make_chunk(vec![0, 1], vec![0, 1, 2], vec![1, 2]),
        ScanRequest::new(None, Emit::unnest(selected)),
        ScanOrder::Unordered,
    )?
    .with_row_idx_offset(u64::MAX)
    .start();
    let (batches, _) = collect_all_batches(&scan)?;
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches[0]
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<u64>(),
        &[u64::MAX]
    );

    // 2 morsels (`0..2` and `2..4`), parent 1 has 15 elements (`> 4 * max_rows = 12` so a single
    // parent spans multiple Wave-U2/U3 pages even with `post_filter`!), and `row_idx_offset = 1000` (`P0-7` + `P1-1`).
    let chunk0 = make_chunk(
        vec![10, 11],
        vec![0, 2, 17],
        vec![
            1, 2, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
        ],
    );
    let chunk1 = make_chunk(vec![12, 13], vec![0, 0, 3], vec![30, 31, 32]);
    let plan = Plan::from_partitions(dt.clone(), vec![chunk0, chunk1]);

    // `post_filter`: drop `vals == 13`, and project `(rid = row_idx(), v = vals)`!
    let post_filter = and(
        gt_eq(test_row_idx_expr(), lit(1000_u64)),
        not_eq(col("vals"), lit(13_i64)),
    )
    .bind(&virtual_dt)?;
    let proj = pack(
        [("rid", test_row_idx_expr()), ("v", col("vals"))],
        Nullability::NonNullable,
    )
    .bind(&virtual_dt)?;
    let spec = UnnestSpec::new(list_path, proj).with_post_filter(post_filter);
    let program = Arc::new(ScanProgram::compile_emit(None, Emit::unnest(spec)));

    for (mode, limited) in [
        (ScanOrder::Unordered, false),
        (ScanOrder::RowOrdered, false),
        (ScanOrder::RowOrdered, true),
        (ScanOrder::ReverseRowOrdered, false),
        (ScanOrder::ReverseRowOrdered, true),
    ] {
        let builder = Scan::builder(
            Arc::clone(&plan),
            ScanRequest::from_program(Arc::clone(&program)),
            mode,
        )?
        .with_row_idx_offset(1000)
        .with_unnest_max_rows(3);
        let scan = if limited {
            builder.with_row_limit(4)
        } else {
            builder
        }
        .start();
        let (batches, _) = collect_all_batches(&scan)?;
        let mut pairs = Vec::new();
        for b in &batches {
            assert!(
                b.len() <= 3,
                "every paginated Unnest batch must obey max_rows=3, got {}",
                b.len()
            );
            let st = b.clone().execute::<StructArray>(&mut ctx)?;
            let rids = st
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?;
            let vs = st
                .unmasked_field(1)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?;
            for i in 0..st.len() {
                pairs.push((rids.as_slice::<u64>()[i], vs.as_slice::<i64>()[i]));
            }
        }
        if mode == ScanOrder::Unordered {
            pairs.sort_unstable();
        }
        let mut expected = vec![(1000, 1), (1000, 2)];
        expected.extend((10..=24).filter(|&v| v != 13).map(|v| (1001, v)));
        expected.extend([(1003, 30), (1003, 31), (1003, 32)]);
        if mode == ScanOrder::ReverseRowOrdered {
            expected.reverse();
        }
        if limited {
            expected.truncate(4);
        }
        assert_eq!(pairs, expected, "{mode:?}, limited={limited}");
    }
    Ok(())
}

#[test]
fn dynamic_parent_tightening_does_not_replay_streamed_unnest_pages() -> VortexResult<()> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let elem_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let list_dt = DType::List(Arc::new(elem_dt.clone()), Nullability::NonNullable);
    let dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["tag", "vals"]),
            vec![elem_dt, list_dt.clone()],
        ),
        Nullability::NonNullable,
    );
    let path = FieldPath::from_name("vals");
    let virtual_dt = UnnestSpec::virtual_row_dtype(&dt, &path, UnnestNullHandling::Drop)?;
    let proj = pack([("v", col("vals"))], Nullability::NonNullable).bind(&virtual_dt)?;
    let spec = UnnestSpec::new(path, proj);

    // Tighten at a parent boundary, inside a surviving list, and inside
    // a rejected list whose successor must start at its own first element.
    for (mode, split, tags, async_leaf, expected) in [
        (
            ScanOrder::Unordered,
            2,
            [250_i64, 400],
            false,
            vec![0_i64, 1],
        ),
        (ScanOrder::RowOrdered, 2, [250, 400], false, vec![0, 1]),
        (
            ScanOrder::ReverseRowOrdered,
            2,
            [400, 250],
            false,
            vec![3, 2],
        ),
        (
            ScanOrder::RowOrdered,
            5,
            [250, 400],
            false,
            vec![0, 1, 2, 3, 4],
        ),
        (ScanOrder::Unordered, 5, [400, 250], false, vec![0, 1, 5, 6]),
        (
            ScanOrder::ReverseRowOrdered,
            5,
            [400, 250],
            false,
            vec![9, 8, 7, 6, 5],
        ),
        (
            ScanOrder::ReverseRowOrdered,
            5,
            [250, 400],
            false,
            vec![9, 8, 4, 3, 2, 1, 0],
        ),
        // A residual on an unrelated async leaf must preserve the list cursor.
        (ScanOrder::RowOrdered, 5, [250, 400], true, (0..5).collect()),
        (
            ScanOrder::ReverseRowOrdered,
            5,
            [400, 250],
            true,
            (5..10).rev().collect(),
        ),
        (ScanOrder::RowOrdered, 5, [400, 250], true, vec![0, 1, 5, 6]),
    ] {
        let end = if split == 2 {
            4
        } else if mode == ScanOrder::ReverseRowOrdered {
            10
        } else {
            7
        };
        let tags_arr = PrimitiveArray::from_iter(tags).into_array();
        let tag = if async_leaf {
            Arc::new(Plan::AsyncLeaf(Arc::new(FreshAsyncLeaf(tags_arr))))
        } else {
            TrackingLeaf::new(tags_arr).0
        };
        let offsets = PrimitiveArray::from_iter([0_u32, split, end]).into_array();
        let elements = PrimitiveArray::from_iter(0_i64..i64::from(end)).into_array();
        let list = Arc::new(Plan::List {
            row_count: 2,
            dtype: list_dt.clone(),
            mapping: ListMapping::Offsets(TrackingLeaf::new(offsets).0),
            elements: TrackingLeaf::new(elements).0,
            validity: None,
        });
        let plan = Arc::new(Plan::Struct {
            row_count: 2,
            fields: Arc::new(VecFieldSource {
                dtype: dt.clone(),
                cols: vec![tag, list],
            }),
        });
        let source = Arc::new(EvolvingDynamicSource {
            generation: AtomicU64::new(0),
            mode: Mutex::new(0),
        });
        let pred = DynamicExpression.try_new_bound_expr(
            DynamicExpressionOptions::new(Arc::clone(&source) as Arc<dyn DynamicExpressionSource>),
            [col("tag").bind(&dt)?],
        )?;
        let request = ScanRequest::new(Some(pred), Emit::unnest(spec.clone()));
        let scan = Scan::builder(plan, request, mode)?
            .with_unnest_max_rows(2)
            .start();
        let mut worker = scan.worker();
        let mut values = Vec::new();
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(batch) => {
                    let st = batch.execute::<StructArray>(&mut ctx)?;
                    let page = st
                        .unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    if values.is_empty() {
                        assert_eq!(page.as_slice::<i64>(), &expected[..2]);
                        // Narrow to 200..=299 after the first page is committed.
                        *source.mode.lock() = 1;
                        source.generation.store(1, Ordering::Release);
                    }
                    values.extend_from_slice(page.as_slice::<i64>());
                }
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => panic!("in-memory UNNEST unexpectedly blocked"),
                ScanWorkerProgress::Done => break,
            }
        }
        assert_eq!(
            values, expected,
            "{mode:?}, tags={tags:?}, async_leaf={async_leaf}"
        );
    }
    Ok(())
}
