use super::*;
use vortex_array::builtins::ArrayBuiltins;
use vortex_functions::expr::is_null;

fn array(a: ArrayRef) -> Arc<ColumnPlan> {
    Arc::new(Plan::array(
        a.len() as u64,
        a.dtype().clone(),
        Cell::ready(a),
        |a| Ok(a.as_ref().clone()),
    ))
}

fn codes(c: &[u32]) -> Arc<ColumnPlan> {
    array(PrimitiveArray::from_iter(c.iter().copied()).into_array())
}

#[test]
fn shared_across_plain_pages_and_nested_dictionary() {
    let count = Arc::new(AtomicUsize::new(0));
    let loads = count.clone();
    let values = Arc::new(Plan::array(3, int(), span(0, 10, 3), move |_| {
        loads.fetch_add(1, SeqCst);
        Ok(PrimitiveArray::from_iter([10i64, 11, 12]).into_array())
    }));
    let dict = |c| ColumnPlan::dict(c, values.clone()).unwrap();
    let first = dict(codes(&[1, 2, 0]));
    let Shape::Dict {
        codes: c,
        values: v,
    } = first.shape()
    else {
        panic!()
    };
    assert!(Arc::ptr_eq(&values, v));
    assert_eq!((c.rows(), v.rows()), (3, 3));
    let nested = ColumnPlan::dict(codes(&[0, 1, 1]), Arc::new(dict(codes(&[2, 1])))).unwrap();
    let a = concat(vec![
        first,
        leaf(&plain(), 0, 0, 2),
        dict(codes(&[0, 0, 2])),
        nested,
    ]);
    let scan = open(
        structure(vec![a]),
        Setup {
            projection: vec![0],
            filter: Some(lt(col("a"), 12)),
            ..Default::default()
        },
    );
    same(
        run(&scan),
        [11, 10, 0, 1, 10, 10, 11, 11].map(|a| vec![a]).to_vec(),
    );
    assert_eq!(count.load(SeqCst), 1);
    assert_eq!(scan.stats().bytes_read, 40);
}

#[test]
fn null_codes_and_null_entries() {
    for (v, c, expected) in [
        (vec![], vec![None, None], vec![0, 1]),
        (
            vec![Some(7i64), None],
            vec![None, Some(0u8), Some(1)],
            vec![0, 2],
        ),
    ] {
        let values = array(PrimitiveArray::from_option_iter(v).into_array());
        let codes = array(PrimitiveArray::from_option_iter(c).into_array());
        let a = ColumnPlan::dict(codes, values).unwrap();
        let b = leaf(&plain(), 1, 0, a.rows());
        let scan = open(
            structure(vec![a, b]),
            Setup {
                projection: vec![1],
                filter: Some(is_null(col("a"))),
                ..Default::default()
            },
        );
        same(run(&scan), expected.into_iter().map(|i| vec![i]).collect());
    }
}

#[test]
fn a_bound_and_a_dictionary_settle_one_page_and_filter_the_next() {
    // The first page contains only 7. Its upper bound alone admits 8 and 9.
    // Keep the null entry in position so code 2 still addresses 7.
    let entries =
        array(PrimitiveArray::from_option_iter([Some(12i64), None, Some(7)]).into_array());
    let page = |i, indices: [u32; 3]| {
        Plan::array(3, codes(&[]).dtype().clone(), span(0, i, 3), move |_| {
            Ok(PrimitiveArray::from_iter(indices).into_array())
        })
    };
    let keys = concat(vec![page(0, [2, 2, 2]), page(3, [1, 2, 0])]);
    let first = Zone {
        upper: Some(InclusiveUpper(9_i64.into())),
        null_count: Some(0),
        ..Default::default()
    };
    let table = ZoneTable::from_zones(
        int().as_nullable(),
        [3, 6].into(),
        &[first, Zone::default()],
        &mut ExecutionCtx::new(session()),
    )
    .unwrap();
    let a = ColumnPlan::dict(Arc::new(keys), entries)
        .unwrap()
        .with_evidence(Evidence::zones(Cell::ready(table)));
    let scan = open(
        structure(vec![a, leaf(&plain(), 1, 0, 6)]),
        Setup {
            filter: Some(lt(col("a"), 8)),
            projection: vec![1],
            ..Default::default()
        },
    );
    work::ENTRIES.set(0);
    let (rows, reads) = pruning::traced(&scan);
    same(rows, vec![vec![0], vec![1], vec![2], vec![4]]);
    assert_eq!(reads, [span(0, 3, 3), span(1, 0, 6)]);
    assert_eq!(work::ENTRIES.get(), 3, "one mask for proof and code lookup");
}

#[test]
fn deferred_codes_keep_their_dictionary() {
    let keys = codes(&[1, 0, 1]);
    let keys = ColumnPlan::unopened(3, keys.dtype().clone(), Cell::ready(keys));
    let entries = array(PrimitiveArray::from_iter([8i64, 5]).into_array());
    let a = ColumnPlan::dict(Arc::new(keys), entries).unwrap();
    let scan = open(
        structure(vec![a, leaf(&plain(), 1, 0, 3)]),
        Setup {
            projection: vec![0],
            filter: Some(lt(col("b"), 2)),
            ..Default::default()
        },
    );
    same(run(&scan), vec![vec![5], vec![8]]);
}

#[test]
fn proof_while_waiting_for_codes_keeps_the_dictionary() {
    let keys = codes(&[1, 0, 1]);
    let keys = ColumnPlan::unopened(
        3,
        keys.dtype().clone(),
        Cell::read(span(METADATA as usize, 0, 1), move |_| {
            Ok(Step::Ready(keys.clone(), 0))
        }),
    );
    let entries = array(PrimitiveArray::from_iter([8i64, 5]).into_array());
    let a = ColumnPlan::dict(Arc::new(keys), entries).unwrap();
    // b proves the disjunction after the walk has already entered a's codes.
    let b = leaf(&plain(), 1, 0, 3).with_evidence(Evidence::zones(Cell::ready(zones(1, 0, 3, 3))));
    let scan = open(
        structure(vec![a, concat(vec![b])]),
        Setup {
            projection: vec![0],
            filter: Some(or(lt(col("a"), 6), lt(col("b"), 3))),
            ..Default::default()
        },
    );
    same(run(&scan), vec![vec![5], vec![8], vec![5]]);
}

#[test]
fn invalid_codes_are_errors() {
    let integers = array(PrimitiveArray::from_iter([0i64]).into_array());
    let floats = array(PrimitiveArray::from_iter([0f32]).into_array());
    assert!(ColumnPlan::dict(floats, integers).is_err());
    let nested = Arc::new(structure(vec![leaf(&plain(), 0, 0, 1)]));
    assert!(ColumnPlan::dict(codes(&[0]), nested).is_err());
    for n in [0, 2] {
        let a = ColumnPlan::dict(
            codes(&[n]),
            array(PrimitiveArray::from_iter(0..i64::from(n)).into_array()),
        )
        .unwrap();
        let scan = open(
            structure(vec![a]),
            Setup {
                projection: vec![0],
                ..Default::default()
            },
        );
        assert!(drain(&scan, |_| false).is_err());
    }
}

#[test]
fn impossible_filter_never_reads_codes() {
    let dictionary = array(PrimitiveArray::from_iter([4i64, 9]).into_array());
    let keys = Plan::array(100, codes(&[1]).dtype().clone(), span(0, 0, 100), |_| {
        panic!("codes opened")
    });
    let a = ColumnPlan::dict(Arc::new(keys), dictionary).unwrap();
    let scan = open(
        structure(vec![a]),
        Setup {
            projection: vec![],
            filter: Some(lt(col("a"), 1)),
            ..Default::default()
        },
    );
    assert!(drain(&scan, |_| true).unwrap().is_empty());
}

#[test]
fn packed_selection_skips_unneeded_opens() {
    let parts = Cell::read(span(2, 0, 200), |_| {
        let plans = (0..2)
            .map(|part| {
                Plan::array(100, int(), Vec::<Span>::new(), move |_| {
                    assert_eq!(part, 0, "decompressed an unused page");
                    Ok(PrimitiveArray::from_iter(0..100i64).into_array())
                })
            })
            .collect();
        Ok(Step::Ready(Arc::new(concat(plans)), 1600))
    });
    let b = ColumnPlan::packed(200, int(), parts);
    let scan = open(
        structure(vec![leaf(&plain(), 0, 0, 200), b]),
        Setup {
            projection: vec![1],
            filter: Some(lt(col("a"), 2)),
            ..Default::default()
        },
    );
    same(run(&scan), vec![vec![0], vec![1]]);
    assert_eq!(scan.stats().bytes_read, 3200);
}

#[test]
fn packed_output_is_not_a_free_read() {
    let parts = Cell::read(span(2, 0, 100_000), |_| unreachable!());
    let b = ColumnPlan::packed(100_000, int(), parts);
    let scan = open(
        structure(vec![leaf(&plain(), 0, 0, 100_000), b]),
        Setup {
            projection: vec![1],
            filter: Some(lt(col("a"), 0)),
            ..Default::default()
        },
    );
    scan.until_idle();
    assert_eq!(scan.reads(8).len(), 1);
}

#[test]
fn dictionary_codes_are_themselves_logical_unsigned_columns() {
    let keys = ColumnPlan::dict(codes(&[0, 1, 0]), codes(&[1, 0])).unwrap();
    let a = ColumnPlan::dict(
        Arc::new(keys),
        array(PrimitiveArray::from_iter([11i64, 12]).into_array()),
    )
    .unwrap();
    let scan = open(
        structure(vec![a]),
        Setup {
            projection: vec![0],
            ..Default::default()
        },
    );
    same(run(&scan), vec![vec![12], vec![11], vec![12]]);
}

#[test]
fn entries_refine_to_their_independent_length() {
    let a = PrimitiveArray::from_iter([4i64, 5]).into_array();
    let values = ColumnPlan::deferred_array(int(), Cell::ready(a.clone()));
    let entries = values.refined(ColumnPlan::resident(a)).unwrap();
    assert_eq!(entries.rows(), 2);
}

#[test]
fn adjacent_small_dictionary_and_codes_share_one_read() {
    let values = Cell::read(span(0, 0, 2), |_| {
        Ok(Step::Ready(
            PrimitiveArray::from_iter([1i64, 2]).into_array(),
            16,
        ))
    });
    let a = indexed(0, 2, 100, 2, values, int());
    let scan = open(
        structure(vec![a]),
        Setup {
            projection: vec![0],
            filter: Some(lt(col("a"), 2)),
            ..Default::default()
        },
    );
    same(run(&scan), vec![vec![1]; 50]);
    assert_eq!(scan.stats().reads, 1);
}

#[test]
fn filtering_keeps_the_projected_dictionary() {
    let entries = array(PrimitiveArray::from_iter([2i64, 8, 5]).into_array());
    let a = ColumnPlan::dict(codes(&[1, 0, 2, 1, 2]), entries).unwrap();
    let scan = open(
        structure(vec![a]),
        Setup {
            projection: vec![0],
            filter: Some(lt(col("a"), 6)),
            ..Default::default()
        },
    );
    loop {
        match scan.step().unwrap() {
            Progress::Output(batch) => {
                same(values(&batch), vec![vec![2], vec![5], vec![5]]);
                let out = batch
                    .array
                    .execute::<StructArray>(&mut ExecutionCtx::new(session()))
                    .unwrap();
                assert!(
                    out.iter_unmasked_fields()
                        .next()
                        .unwrap()
                        .is::<vortex_array::arrays::Dict>()
                );
                break;
            }
            Progress::Done | Progress::Idle => panic!("missing filtered dictionary"),
            _ => {}
        }
    }
}

#[test]
fn one_packed_recipe_in_two_row_groups_keeps_both_extents() {
    let loads = Arc::new(AtomicUsize::new(0));
    let count = loads.clone();
    let contents = Cell::read(Vec::<Span>::new(), move |_| {
        count.fetch_add(1, SeqCst);
        Ok(Step::Ready(codes(&[1, 0]), 8))
    });
    let group = |start| {
        let keys = ColumnPlan::packed(
            2,
            DType::Primitive(PType::U32, Nullability::NonNullable),
            contents.clone(),
        );
        let values = array(PrimitiveArray::from_iter([start, start + 1]).into_array());
        structure(vec![ColumnPlan::dict(Arc::new(keys), values).unwrap()])
    };
    let plan = concat(vec![group(10i64), group(20)]);
    let scan = open(
        plan,
        Setup {
            projection: vec![0],
            ..Default::default()
        },
    );
    same(run(&scan), vec![vec![11], vec![10], vec![21], vec![20]]);
    assert_eq!(loads.load(SeqCst), 1);
}

#[test]
fn signed_codes() {
    let values = array(PrimitiveArray::from_iter([10i64, 20]).into_array());
    for pair in [[1i8, 0], [-1, 0], [2, 0]] {
        let keys = array(PrimitiveArray::from_iter(pair).into_array());
        let dict = ColumnPlan::dict(keys, values.clone()).unwrap();
        let invalid = pair[0] != 1;
        let scan = open(
            structure(vec![dict, leaf(&plain(), 1, 0, 2)]),
            Setup {
                projection: vec![0],
                ..Default::default()
            },
        );
        let result = drain(&scan, |_| false);
        if invalid {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("outside 2 entries")
            )
        } else {
            same(result.unwrap(), vec![vec![20], vec![10]])
        }
    }
}

#[test]
fn unused_inner_code_cannot_fail_projection() {
    let values = array(PrimitiveArray::from_iter([7i64]).into_array());
    let inner = Arc::new(ColumnPlan::dict(codes(&[0, 99]), values).unwrap());
    for index in [0, 1] {
        let a = ColumnPlan::dict(codes(&[index]), inner.clone()).unwrap();
        let scan = open(
            structure(vec![a]),
            Setup {
                projection: vec![0],
                ..Default::default()
            },
        );
        if index == 0 {
            same(run(&scan), vec![vec![7]])
        } else {
            assert!(drain(&scan, |_| false).is_err())
        }
    }
}

#[test]
fn speculative_packed_failure_is_unused() {
    // Hint the packed input explicitly so it can fail before the first filter finishes.
    let packed = Cell::read(span(1, 0, 100), |_| unreachable!());
    let a = Plan::leaf(
        100,
        Arc::new(Plain::default())
            .leaf(0, span(0, 0, 100))
            .likely(packed.clone()),
    );
    let b = ColumnPlan::packed(100, int(), packed);
    let scan = open(
        structure(vec![a, b]),
        Setup {
            projection: vec![],
            filter: Some(and(lt(col("a"), 0), lt(col("b"), 7))),
            ..Default::default()
        },
    );
    scan.until_idle();
    let mut reads = scan.reads(8);
    assert!(reads.iter().any(|r| r.span().object == 0));
    let i = reads
        .iter()
        .position(|r| r.span().object == 1)
        .expect("speculative read");
    reads
        .swap_remove(i)
        .complete(0, Err(vortex_err!("unneeded packed read")));
    for read in reads {
        scan.serve(read)
    }
    assert!(run(&scan).is_empty());
}

#[test]
fn optional_refinement_of_dictionary_with_chunked_codes() {
    let keys =
        ColumnPlan::concat(codes(&[]).dtype().clone(), vec![codes(&[0]), codes(&[1])]).unwrap();
    let values = array(PrimitiveArray::from_iter([7i64, 8]).into_array());
    let fine = Cell::read(Vec::<Span>::new(), |_| {
        Err(vortex_err!("unavailable index"))
    });
    let a = ColumnPlan::dict(Arc::new(keys), values)
        .unwrap()
        .with_refine(fine)
        .unwrap();
    let scan = open(
        structure(vec![a]),
        Setup {
            projection: vec![0],
            ..Default::default()
        },
    );
    same(run(&scan), vec![vec![7], vec![8]]);
}

#[test]
fn unused_lazy_cast_cannot_fail_projection() {
    let values = PrimitiveArray::from_iter([7u64, u64::MAX])
        .into_array()
        .cast(int())
        .unwrap();
    let a = ColumnPlan::dict(codes(&[0]), array(values)).unwrap();
    let scan = open(
        structure(vec![a]),
        Setup {
            projection: vec![0],
            ..Default::default()
        },
    );
    same(run(&scan), vec![vec![7]]);
}

#[test]
fn packed_pages_follow_the_batch() {
    const PAGE: u64 = 65_536;
    let built = Arc::new(AtomicUsize::new(0));
    let visits = built.clone();
    let codec = plain();
    let held = codec.clone();
    let pages = ColumnPlan::lazy(int(), (1..=32).map(|i| i * PAGE).collect(), move |i| {
        visits.fetch_add(1, SeqCst);
        Ok(Arc::new(leaf(&held, 0, i as u64 * PAGE, PAGE)))
    })
    .unwrap();
    let a = ColumnPlan::packed(pages.rows(), int(), Cell::ready(Arc::new(pages)));
    let scan = open(
        structure(vec![a]),
        Setup {
            projection: vec![0],
            ..Default::default()
        },
    );
    let mut rows = 0;
    loop {
        match scan.step().unwrap() {
            Progress::Output(batch) => {
                rows += batch.array.len() as u64;
                assert!(built.load(SeqCst) < 32 || rows > 16 * PAGE);
                assert!(Arc::strong_count(&codec) < 16, "old pages retained");
            }
            Progress::Done => break,
            _ => {
                for read in scan.reads(8) {
                    scan.serve(read)
                }
            }
        }
    }
    assert_eq!(rows, 32 * PAGE);
    assert_eq!(built.load(SeqCst), 32);
}
