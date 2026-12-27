//! What evidence, deletes and proofs save, and that they never take a row too many.

use super::*;
use vortex_functions::expr::is_null;

/// Every read of a scan that drains without failures, and its rows.
pub fn traced(scan: &Rig) -> (Vec<Vec<i64>>, Vec<Span>) {
    let reads = RefCell::new(vec![]);
    let rows = drain(scan, |read| {
        reads.borrow_mut().push(read.span());
        false
    })
    .unwrap();
    (rows, reads.into_inner())
}

fn metadata(offset: u64, len: u32) -> Need {
    Need::Bytes(Span {
        object: METADATA,
        offset,
        len,
    })
}

#[test]
fn resident_evidence_applies_when_other_evidence_is_not_worth_reading() {
    let codec = plain();
    let group = |g: u64| {
        let start = g * 1000;
        let mut plan = structure(vec![
            leaf(&codec, 0, start, 1000),
            leaf(&codec, 1, start, 1000),
        ]);
        let costly = Cell::new(vec![metadata(g << 24, 1 << 20)], move |_| {
            Ok(Step::Ready(zones(1, start, 1000, 1000), 8))
        });
        plan = plan.with_evidence(evidence(vec![
            (0, Cell::ready(zones(0, start, 1000, 1000))),
            (1, costly),
        ]));
        plan
    };
    let filter = and(lt(col("a"), 1000), lt(col("b"), 5));
    let scan = open(
        concat((0..50).map(group).collect()),
        Setup {
            filter: Some(filter),
            projection: vec![0],
            ..Default::default()
        },
    );
    let (rows, reads) = traced(&scan);
    same(rows, expect(1000, &[0], |row| row % 10 < 5));
    let data: u32 = reads
        .iter()
        .filter(|span| span.object < METADATA)
        .map(|span| span.len)
        .sum();
    assert!(
        data <= 16_000,
        "read {data} bytes of data, one group is 16000"
    );
}

/// The filter column is proven true above the struct and is not projected.
#[test]
fn a_column_that_only_a_proven_condition_reads_is_not_opened() {
    let inner = plain();
    let unopened = Plan::unopened(
        1000,
        int(),
        Cell::new(vec![metadata(0, 4096)], move |_| {
            Ok(Step::Ready(Arc::new(leaf(&inner, 0, 0, 1000)), 8))
        }),
    );
    let fields = vec![Arc::new(unopened), Arc::new(leaf(&plain(), 1, 0, 1000))];
    let mut plan = Plan::structure(1000, root(2), Children::resident(fields), None).unwrap();
    plan = plan.with_evidence(evidence(vec![(0, Cell::ready(zones(0, 0, 1000, 1000)))]));
    let (rows, reads) = traced(&open(
        plan,
        Setup {
            filter: Some(gte(col("a"), 0)),
            projection: vec![1],
            ..Default::default()
        },
    ));
    same(rows, expect(1000, &[1], |_| true));
    assert!(reads.iter().all(|span| span.object == 1), "{reads:?}");
}

/// A dictionary that the leaves need too costs more than it can save, unless it is charged only for
/// what it adds.
#[test]
fn evidence_made_of_what_leaves_read_is_free() {
    let group = |g: u64| {
        let values = Cell::new(vec![metadata(g << 20, 100_000)], move |_| {
            Ok(Step::Ready(
                PrimitiveArray::from_iter(g as i64 * 1000..g as i64 * 1000 + 1000).into_array(),
                8000,
            ))
        });
        structure(vec![indexed(0, g * 1000, 1000, 1000, values, int())])
    };
    let filter = Some(lt(col("a"), 1000));
    let scan = open(
        concat((0..20).map(group).collect()),
        Setup {
            filter,
            projection: vec![0],
            frozen: true,
            ..Default::default()
        },
    );
    let (rows, reads) = traced(&scan);
    same(rows, expect(1000, &[0], |_| true));
    assert_eq!(
        reads
            .iter()
            .filter(|span| span.object == 0)
            .map(|span| span.len)
            .sum::<u32>(),
        8000
    );
}

/// A table over all groups says which have no null. Only there can a dictionary prove a condition true,
/// and then the column is not read.
#[test]
fn null_counts_above_help_values_below() {
    let codec = plain();
    let group = |g: u64| {
        let values = Cell::ready(
            PrimitiveArray::from_option_iter((g * 100..g * 100 + 100).map(|v| Some(v as i64)))
                .into_array(),
        );
        let a = indexed(0, g * 100, 100, 100, values, int().as_nullable());
        structure(vec![a, leaf(&codec, 1, g * 100, 100)])
    };
    let counts = |nulls| Zone {
        null_count: nulls,
        ..Default::default()
    };
    let table = ZoneTable::from_zones(
        int(),
        vec![100, 200, 300].into(),
        &[counts(Some(0)), counts(None), counts(Some(1))],
        &mut ExecutionCtx::new(session()),
    )
    .unwrap();
    let mut plan = concat((0..3).map(group).collect());
    plan = plan.with_evidence(evidence(vec![(0, Cell::ready(table))]));
    let (rows, reads) = traced(&open(
        plan,
        Setup {
            filter: Some(gte(col("a"), 0)),
            projection: vec![1],
            ..Default::default()
        },
    ));
    same(rows, expect(300, &[1], |_| true));
    let mut read: Vec<_> = reads
        .iter()
        .filter(|span| span.object == 0)
        .map(|span| (span.offset, span.len))
        .collect();
    read.sort_unstable();
    assert_eq!(
        read,
        [(800, 800), (1600, 800)],
        "only the groups that may hold nulls"
    );
}

#[test]
fn output_waits_for_every_filter_and_visibility() {
    for link in [LinkEstimate::LOCAL_DISK, LinkEstimate::OBJECT_STORE] {
        for deletes in [false, true] {
            let mut plan = structure(vec![
                leaf(&plain(), 0, 0, 100_000),
                leaf(&plain(), 1, 0, 100_000),
            ]);
            let filter = if deletes {
                plan = deleting(
                    plan,
                    Cell::read(span(METADATA as usize, 0, 1), |_| {
                        Ok(Step::Ready(RowSet::empty(), 0))
                    }),
                );
                None
            } else {
                Some(lt(col("a"), 99_999))
            };
            let scan = open(
                plan,
                Setup {
                    filter,
                    projection: vec![1],
                    link,
                    ..Default::default()
                },
            );
            scan.until_idle();
            let first = scan.reads(8);
            assert_eq!(
                first.iter().map(|r| r.span().object).collect::<Vec<_>>(),
                [if deletes { METADATA } else { 0 }]
            );
            scan.serve(first.into_iter().next().unwrap());
            let (rows, reads) = traced(&scan);
            assert_eq!(rows.len(), 99_999 + usize::from(deletes));
            assert_eq!(reads, [span(1, 0, 100_000)]);
        }
    }
}

/// Zones leave the first and the last page. The one between has as many bytes as they do together.
#[test]
fn a_gap_is_read_only_where_a_round_trip_costs_more() {
    let reads = |latency_ns| {
        let mut plan = structure(vec![staggered(&plain(), 1, 0, 8000, 2000, 4000)]);
        let table = ZoneTable::from_zones(
            int(),
            vec![2000, 6000, 8000].into(),
            &[zone(1, 1), zone(0, 0), zone(1, 1)],
            &mut ExecutionCtx::new(session()),
        )
        .unwrap();
        plan = plan.with_evidence(evidence(vec![(0, Cell::ready(table))]));
        let link = LinkEstimate {
            latency_ns,
            bytes_per_s: 1_000_000_000,
        };
        let scan = open(
            plan,
            Setup {
                filter: Some(gte(col("a"), 1)),
                projection: vec![0],
                link,
                ..Default::default()
            },
        );
        scan.until_idle();
        scan.reads(8)
            .iter()
            .map(|read| read.span().len)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        reads(10_000),
        [16_000, 16_000],
        "a round trip is worth 3 KB"
    );
    assert_eq!(reads(30_000_000), [64_000]);
}

#[test]
fn resident_deletes_avoid_reads() {
    let plan = structure(vec![pages(&plain(), 0, 0, 1000, 100, false)]);
    let plan = deleting(plan, Cell::ready(RowSet::from_range(0..900)));
    let scan = open(
        plan,
        Setup {
            projection: vec![0],
            ..Default::default()
        },
    );
    same(run(&scan), expect(1000, &[0], |row| row >= 900));
    assert_eq!(scan.stats().bytes_read, 800);
}

/// The last zone ends past its chunk. Both the first check and later ones must clip it.
#[test]
fn zones_past_the_end_of_a_node_say_nothing_about_the_next() {
    let codec = plain();
    // Rows 0..100 hold 0..=-99, and rows past the end of the chunk say 500.
    let long = ZoneTable::from_zones(
        int(),
        vec![100, 200].into(),
        &[zone(-99, 0), zone(500, 500)],
        &mut ExecutionCtx::new(session()),
    )
    .unwrap();
    let mut first = leaf(&codec, 2, 0, 100);
    first = first.with_evidence(Evidence::zones(Cell::ready(long)));
    // One leaf of `a` covers both chunks, so one batch does too.
    let plan = structure(vec![
        leaf(&codec, 0, 0, 200),
        leaf(&codec, 1, 0, 200),
        concat(vec![first, leaf(&codec, 2, 100, 100)]),
    ]);
    let bound = Arc::new(AtomicI64::new(1000));
    let live = Arc::clone(&bound);
    let filter = dynamic(
        CompareOperator::Lt,
        move || Some(live.load(SeqCst).into()),
        int(),
        true,
        col("c"),
    );
    let scan = open(
        plan,
        Setup {
            advice: vec![filter],
            projection: vec![0, 2],
            ..Default::default()
        },
    );
    scan.until_idle();
    bound.store(100, SeqCst);
    same(run(&scan), expect(200, &[0, 2], |_| true));
}

/// Bounds have another type than the column.
#[test]
fn evidence_that_fails_to_evaluate_decides_nothing() {
    let short = DType::Primitive(PType::I32, Nullability::NonNullable);
    let one = Zone {
        min: Some(0_i32.into()),
        upper: Some(InclusiveUpper(0_i32.into())),
        null_count: Some(0),
        ..Default::default()
    };
    let table = Cell::ready(
        ZoneTable::from_zones(
            short,
            vec![100].into(),
            &[one],
            &mut ExecutionCtx::new(session()),
        )
        .unwrap(),
    );
    for live in [true, false] {
        let evidence = Evidence::zones(table.clone());
        let mut column = leaf(&plain(), 0, 0, 100);
        column = column.with_evidence(evidence);
        let bound = Arc::new(AtomicI64::new(90));
        let below = Arc::clone(&bound);
        let setup = if live {
            Setup {
                advice: vec![dynamic(
                    CompareOperator::Lt,
                    move || Some(below.load(SeqCst).into()),
                    int(),
                    true,
                    col("a"),
                )],
                ..Default::default()
            }
        } else {
            Setup {
                filter: Some(lt(col("a"), 50)),
                ..Default::default()
            }
        };
        let scan = open(
            structure(vec![column]),
            Setup {
                projection: vec![0],
                ..setup
            },
        );
        scan.until_idle();
        // The same table is asked again.
        bound.store(50, SeqCst);
        same(run(&scan), expect(100, &[0], |row| row < 50));
    }
}

/// A tighter bound lets more rows through a negation, and a bound without a value may say anything.
#[test]
fn advice_decides_nothing_that_a_later_value_may_take_back() {
    let bound = |value: Option<i64>| {
        dynamic(
            CompareOperator::Lt,
            move || value.map(Into::into),
            int(),
            false,
            col("a"),
        )
    };
    for loosens in [
        not(bound(Some(500))),
        not(or(bound(Some(500)), lt(col("b"), 0))),
    ] {
        assert!(
            Advice::new(loosens.bind(&root(3)).unwrap()).is_err(),
            "{loosens}"
        );
    }
    for (advice, rows) in [
        (bound(None), 1000),
        (or(bound(None), lt(col("a"), 10)), 1000),
        (or(bound(Some(500)), lt(col("a"), 10)), 500),
    ] {
        for zoned in [false, true] {
            let scan = open(
                flat(0, 1000, [100; 3], zoned),
                Setup {
                    advice: vec![advice.clone()],
                    projection: vec![0],
                    ..Default::default()
                },
            );
            assert_eq!(run(&scan).len(), rows, "{advice}, zones: {zoned}");
        }
    }
}

/// A chunk whose page headers only its own bytes reveal. The only way to get pages is a refinement
/// that takes the chunk as an input, and that needs the chunk before the filter has run.
#[test]
fn a_chunk_that_describes_itself() {
    struct Slice;
    impl Codec for Slice {
        type Inputs = Cell<Vec<i64>>;
        type Opened = Vec<i64>;
        fn dtype(&self) -> DType {
            int()
        }
        fn open(&self, part: u32, values: Arc<Vec<i64>>) -> VortexResult<Opening<Self>> {
            let from = part as usize * 100;
            Ok(Step::Ready(values[from..from + 100].to_vec(), 800))
        }
        fn decode(
            &self,
            run: Run<'_, Self::Opened>,
            ctx: &mut ExecutionCtx,
        ) -> VortexResult<ArrayRef> {
            Plain::default().decode(run, ctx)
        }
    }
    let chunk = |start: u64| {
        let bytes = Cell::read(span(2, start, 1000), |bytes| {
            let values: Vec<i64> = bytes
                .as_chunks::<8>()
                .0
                .iter()
                .map(|v| i64::from_le_bytes(*v))
                .collect();
            Ok(Step::Ready(values, 8000))
        });
        let again = bytes.clone();
        Plan::unopened(
            1000,
            int(),
            Cell::read(bytes, move |_| {
                let codec = Arc::new(Slice);
                let page = |part| codec.leaf(part, again.clone());
                Ok(Step::Ready(
                    Arc::new(concat(
                        (0..10).map(|part| Plan::leaf(100, page(part))).collect(),
                    )),
                    8,
                ))
            }),
        )
    };
    let codec = plain();
    let group = |start| {
        structure(vec![
            leaf(&codec, 0, start, 1000),
            leaf(&codec, 1, start, 1000),
            chunk(start),
        ])
    };
    let plan = concat((0..20).map(|g| group(g * 1000)).collect());
    // Nothing survives the filter.
    let (rows, reads) = traced(&open(
        plan,
        Setup {
            filter: Some(lt(col("a"), -1)),
            projection: vec![2],
            ..Default::default()
        },
    ));
    assert!(rows.is_empty());
    let read: u32 = reads
        .iter()
        .filter(|span| span.object == 2)
        .map(|span| span.len)
        .sum();
    assert_eq!(
        read, 0,
        "bytes of an output column read before its filter ran"
    );
}

#[test]
fn split_respects_resident_deletes() {
    for ordered in [true, false] {
        let column = concat(vec![
            leaf(&plain(), 0, 0, 32768),
            leaf(&plain(), 0, 32768, 131072),
        ]);
        let plan = deleting(
            structure(vec![column]),
            Cell::ready(RowSet::from_range(65536..65537)),
        );
        let setup = Setup {
            projection: vec![0],
            ordered,
            lookahead: Lookahead::Fixed(1),
            ..Default::default()
        };
        let mut rows = host::threads(plan, setup, 2, 0, 64);
        if !ordered {
            rows.sort_unstable();
        }
        same(rows, expect(163840, &[0], |row| row != 65536));
    }
}

#[test]
fn split_leaves_pruned_children_unbuilt() {
    // With and without a live child beyond the gap. Even a discarded error would build child 2.
    for end in [98304, 131072] {
        let children = |i| {
            assert_ne!(i, 2, "built a pruned child");
            Ok(Arc::new(leaf(&plain(), 0, i as u64 * 32768, 32768)))
        };
        let column = Plan::lazy(int(), (1..=4).map(|i| i * 32768).collect(), children).unwrap();
        let plan = deleting(
            structure(vec![column]),
            Cell::ready(RowSet::from_range(65536..end)),
        );
        let scan = open(
            plan,
            Setup {
                projection: vec![0],
                workers: 2,
                lookahead: Lookahead::Fixed(1),
                ..Default::default()
            },
        );
        same(
            run(&scan),
            expect(131072, &[0], |row| !(65536..end).contains(&row)),
        );
    }
}

#[test]
fn chunk_deletes_without_field_reads() {
    for filter in [None, Some(gte(col("a"), 0))] {
        let mut plan = concat(
            (0..2)
                .map(|i| {
                    let group = structure(vec![leaf(&plain(), 0, i * 100, 100)]);
                    let deletes = if i == 0 {
                        Cell::ready(RowSet::from_range(0..10))
                    } else {
                        Cell::new(vec![metadata(0, 8)], |_| {
                            Ok(Step::Ready(RowSet::from_range(0..10), 8))
                        })
                    };
                    deleting(group, deletes)
                })
                .collect(),
        );
        plan = plan.with_evidence(evidence(vec![(0, Cell::ready(zones(0, 0, 200, 100)))]));
        let scan = open(
            plan,
            Setup {
                projection: vec![],
                filter,
                ..Default::default()
            },
        );
        assert_eq!(run(&scan).len(), 180);
        assert_eq!(scan.stats().bytes_read, 8, "only the deferred deletes");
    }
}

struct NeedsDictionary;

impl ErasedCodec for NeedsDictionary {
    fn output_type(&self) -> DType {
        int()
    }
    fn open_erased(&self, part: u32, _: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        if inputs.0.len() == 1 {
            return Ok(Step::More(vec![metadata(0, 8)]));
        }
        Plain::default().open_erased(part, 0, inputs)
    }

    fn decode_erased(&self, run: &[Piece], ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        Plain::default().decode_erased(run, ctx)
    }
}

#[test]
fn projection_wait_after_filter_compacts() {
    let codec: Arc<dyn ErasedCodec> = Arc::new(NeedsDictionary);
    let plan = structure(vec![leaf(&plain(), 0, 0, 1000), leaf(&codec, 1, 0, 1000)]);
    let resident: Lend =
        Arc::new(|span| (span.object == 1).then(|| ByteBuffer::from(vec![0; span.len as usize])));
    let scan = open(
        plan,
        Setup {
            projection: vec![1, 0],
            filter: Some(lt(col("a"), 1)),
            resident: Some(resident),
            ..Default::default()
        },
    );
    same(run(&scan), vec![vec![0, 0]]);
    assert_eq!(scan.stats().bytes_read, 8008, "filter and late dictionary");
}

/// Bytes say nothing about whose they are. In the first plan a zoned column holds a zoned child, and the
/// tables of both are made of the same minima and maxima but end at other rows. In the second the pages
/// of two columns do.
#[test]
fn tables_made_of_the_same_bytes_are_apart() {
    /// Leaves whose values are known. The part says which.
    struct Known(Vec<Vec<i64>>);
    impl ErasedCodec for Known {
        fn output_type(&self) -> DType {
            int()
        }
        fn open_erased(&self, part: u32, _: u32, _: &Inputs) -> VortexResult<Step<Opened>> {
            Ok(Step::Ready(Arc::new(self.0[part as usize].clone()), 8))
        }
        fn decode_erased(&self, run: &[Piece], ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
            Plain::default().decode_erased(run, ctx)
        }
    }
    let column = |parts: &[&[i64]]| -> Vec<ColumnPlan> {
        let codec: Arc<dyn ErasedCodec> =
            Arc::new(Known(parts.iter().map(|part| part.to_vec()).collect()));
        let leaf = |part: usize| Leaf {
            layout: 0,
            part: part as u32,
            inputs: smallvec![],
            likely: smallvec![],
            codec: Arc::clone(&codec),
        };
        (0..parts.len())
            .map(|part| Plan::leaf(parts[part].len() as u64, leaf(part)))
            .collect()
    };
    let table = |ends: &[u64], values: &[i64]| -> Cell<ZoneTable> {
        let (ends, values): (Arc<[u64]>, Vec<i64>) = (ends.into(), values.to_vec());
        Cell::new(vec![metadata(0, 24)], move |_| {
            let stats: Vec<_> = values.iter().map(|&value| zone(value, value)).collect();
            Ok(Step::Ready(
                ZoneTable::from_zones(
                    int(),
                    Arc::clone(&ends),
                    &stats,
                    &mut ExecutionCtx::new(session()),
                )
                .unwrap(),
                8,
            ))
        })
    };

    let mut child = column(&[&[0, 0, 7]]).remove(0);
    child = child.with_evidence(Evidence::zones(table(&[1, 2, 3], &[0, 0, 7])));
    let [first, last]: [ColumnPlan; 2] = column(&[&[0, 0], &[7]]).try_into().unwrap();
    let mut outer = concat(vec![first, child, last]);
    outer = outer.with_evidence(Evidence::zones(table(&[2, 4, 6], &[0, 0, 7])));
    let seven = |name| compare(CompareOperator::Eq, col(name), lit(7_i64));
    let scan = open(
        structure(vec![outer]),
        Setup {
            filter: Some(seven("a")),
            projection: vec![0],
            ..Default::default()
        },
    );
    same(run(&scan), vec![vec![7], vec![7]]);

    let columns = [&[0, 0, 7], &[0, 7, 7]].map(|values| column(&[values]).remove(0));
    let mut group = structure(columns.into());
    group = group.with_evidence(evidence(vec![
        (0, table(&[2, 3], &[0, 7])),
        (1, table(&[1, 3], &[0, 7])),
    ]));
    let filter = and(
        compare(CompareOperator::Eq, col("a"), lit(0_i64)),
        seven("b"),
    );
    let scan = open(
        group,
        Setup {
            filter: Some(filter),
            projection: vec![0, 1],
            ..Default::default()
        },
    );
    same(run(&scan), vec![vec![0, 7]]);
}

#[test]
fn ledger_counts_only_candidates() {
    let mut child = structure(vec![leaf(&plain(), 0, 0, 100)]);
    child = child.with_evidence(evidence(vec![(0, Cell::ready(zones(0, 0, 100, 50)))]));
    let plan = concat(vec![deleting(
        child,
        Cell::ready(RowSet::from_range(10..90)),
    )]);
    let scan = open(
        plan,
        Setup {
            filter: Some(lt(col("a"), 50)),
            projection: vec![0],
            ..Default::default()
        },
    );
    assert_eq!(run(&scan).len(), 10);
    let id = crate::condition::ConditionId(0);
    assert_eq!(scan.expected(id, crate::ledger::Kind::TreeZones), 0.625);
}

#[test]
fn ledger_ignores_directory_padding() {
    let mut plan = Directory::plan(
        root(1),
        vec![Cell::ready(Arc::new(structure(vec![leaf(
            &plain(),
            0,
            0,
            10,
        )])))],
    );
    let table = ZoneTable::from_zones(
        int(),
        Directory::row_ends(1),
        &[zone(0, 9)],
        &mut ExecutionCtx::new(session()),
    )
    .unwrap();
    plan = plan.with_evidence(evidence(vec![(0, Cell::ready(table))]));
    let scan = open(
        plan,
        Setup {
            filter: Some(lt(col("a"), 50)),
            projection: vec![0],
            ..Default::default()
        },
    );
    assert_eq!(run(&scan).len(), 10);
    assert_eq!(
        scan.expected(
            crate::condition::ConditionId(0),
            crate::ledger::Kind::TreeZones
        ),
        0.25
    );
}

#[test]
fn ledger_learns_the_distribution_per_purchase() {
    let ledger = crate::ledger::Ledger::default();
    let id = crate::condition::ConditionId(0);
    let kind = crate::ledger::Kind::TreeZones;
    let m = 1 << 20;
    let path = Path::from(FieldOrdinal(0));
    ledger.observed((id, 0), &path, kind, 4 * m, 0);
    ledger.observed((id, 0), &path, kind, m, m);
    assert_eq!(ledger.expected(id, kind), 1.25 / 3.);
}

#[test]
fn ledger_counts_sparse_column_candidates() {
    let mut column = leaf(&plain(), 0, 0, 100);
    column = column.with_evidence(Evidence::zones(Cell::ready(zones(0, 0, 100, 50))));
    let plan = deleting(
        structure(vec![column]),
        Cell::ready(RowSet::from_range(10..80)),
    );
    let scan = open(
        plan,
        Setup {
            filter: Some(lt(col("a"), 50)),
            projection: vec![0],
            ..Default::default()
        },
    );
    assert_eq!(run(&scan).len(), 10);
    let id = crate::condition::ConditionId(0);
    assert_eq!(scan.expected(id, crate::ledger::Kind::ColumnZones), 0.625);
}

#[test]
fn failed_zones_cannot_rule_out_nulls_for_a_dictionary() {
    let values = Cell::ready(PrimitiveArray::from_option_iter([None, Some(1_i64)]).into_array());
    let a = indexed(0, 0, 2, 2, values, int().as_nullable());
    let mut plan = structure(vec![a, leaf(&plain(), 1, 0, 2)]);
    let wrong = DType::Primitive(PType::I32, Nullability::NonNullable);
    let zone = Zone {
        null_count: Some(0),
        ..Default::default()
    };
    let table = ZoneTable::from_zones(
        wrong,
        vec![2].into(),
        &[zone],
        &mut ExecutionCtx::new(session()),
    )
    .unwrap();
    plan = plan.with_evidence(evidence(vec![(0, Cell::ready(table))]));
    let scan = open(
        plan,
        Setup {
            filter: Some(is_null(col("a"))),
            projection: vec![1],
            ..Default::default()
        },
    );
    same(run(&scan), expect(2, &[1], |row| row == 0));
}

#[test]
fn evidence_is_not_read_for_advice_before_it_has_a_bound() {
    for (value, metadata_reads) in [(None, 0), (Some(-1), 1)] {
        let mut plan = flat(0, 100_000, [100_000; 3], false);
        let table = Cell::new(vec![metadata(0, 100)], |_| {
            Ok(Step::Ready(zones(0, 0, 100_000, 100_000), 8))
        });
        plan = plan.with_evidence(evidence(vec![(0, table)]));
        let bound = dynamic(
            CompareOperator::Lt,
            move || value.map(|value: i64| value.into()),
            int(),
            true,
            col("a"),
        );
        let (rows, reads) = traced(&open(
            plan,
            Setup {
                advice: vec![bound],
                projection: vec![1],
                ..Default::default()
            },
        ));
        assert_eq!(rows.len(), if value.is_some() { 0 } else { 100_000 });
        assert_eq!(
            reads.iter().filter(|span| span.object == METADATA).count(),
            metadata_reads,
            "{reads:?}"
        );
    }
}

/// What the evidence of a field was made from is declared by the field, which is read next.
#[test]
fn what_evidence_was_made_from_stays_for_the_field() {
    let rows = 1000;
    let made = |field: usize| {
        let index = Cell::new(
            vec![Need::Bytes(Span {
                object: METADATA + field as u32,
                offset: 0,
                len: 100,
            })],
            |_| Ok(Step::Ready((), 4096)),
        );
        let of = vec![Need::Value(index.erase())];
        let table = Cell::new(of.clone(), move |_| {
            Ok(Step::Ready(zones(field, 0, rows, 100), 8))
        });
        let refine = Cell::new(of, move |_| {
            Ok(Step::Ready(
                Arc::new(pages(&plain(), field, 0, rows, 100, false)),
                8,
            ))
        });
        (table, Plan::unopened(rows, int(), refine).holding(&index))
    };
    let (tables, fields): (Vec<_>, Vec<_>) = (0..3).map(made).unzip();
    let mut plan = structure(fields);
    plan = plan.with_evidence(evidence(tables.into_iter().enumerate().collect()));
    let filter = and(lt(col("a"), 500), and(lt(col("b"), 5), lt(col("c"), 0)));
    let scan = open(
        plan,
        Setup {
            filter: Some(filter),
            memory: 1,
            ..Default::default()
        },
    );
    same(
        run(&scan),
        expect(rows, &[0, 1, 2], |row| row < 500 && row > 0 && row % 10 < 5),
    );
    let stats = scan.stats();
    assert_eq!(
        stats.bytes_read - stats.bytes_overlapping,
        3 * (100 + 500 * 8),
        "{stats:?}"
    );
}

/// Each column only knows its own statistics.
#[test]
fn tables_of_two_columns_decide_a_condition_together() {
    let filter = compare(CompareOperator::Lt, col("a"), col("c"));
    let (rows, reads) = traced(&open(
        flat(100, 1000, [100; 3], true),
        Setup {
            filter: Some(filter),
            ..Default::default()
        },
    ));
    assert_eq!((rows.len(), reads.len()), (0, 0));
}

#[test]
fn a_parked_group_leaves_its_resident_siblings_runnable() {
    let group = |start| flat(start, 1024, [1024; 3], false);
    let cell = Cell::new(vec![metadata(0, 8)], move |_| {
        Ok(Step::Ready(Arc::new(group(2048)), 8))
    });
    let blocked = Plan::unopened(1024, root(3), cell);
    let first = Cell::new(vec![metadata(16, 8)], move |_| {
        Ok(Step::Ready(Arc::new(group(0)), 8))
    });
    let plan = concat(vec![
        Plan::unopened(1024, root(3), first),
        group(1024),
        blocked,
        group(3072),
    ]);
    let scan = open(
        plan,
        Setup {
            ordered: false,
            resident: Some(Arc::new(|span| {
                (span.object != METADATA).then(|| answer(span))
            })),
            ..Default::default()
        },
    );
    let mut starts = vec![];
    loop {
        match scan.step().unwrap() {
            Progress::Output(batch) => starts.push(batch.start),
            Progress::Idle => break,
            Progress::Continue => {}
            _ => panic!("the metadata read is still queued"),
        }
    }
    assert_eq!(starts, [1024, 3072]);
    let mut rows = drain(&scan, |_| false).unwrap();
    rows.sort_unstable();
    let mut expected: Vec<_> = (0..1024)
        .chain(2048..3072)
        .map(|row| (0..3).map(|field| value(field, row)).collect::<Vec<_>>())
        .collect();
    expected.sort_unstable();
    assert_eq!(rows, expected);
}

/// Groups of one batch, each with a table of its own, and candidates with gaps between them.
#[test]
fn a_batch_is_withdrawn_when_tables_exclude_it_together() {
    let bound = Arc::new(AtomicI64::new(1 << 20));
    let live = Arc::clone(&bound);
    let advice = dynamic(
        CompareOperator::Lt,
        move || Some(live.load(SeqCst).into()),
        int(),
        true,
        col("a"),
    );
    // The first half of each group is excluded from the start.
    let group = |g: u64| {
        let starts = [(1 << 20) + g * 50, g * 50];
        let table = starts.map(|start| zone(start as i64, start as i64 + 49));
        let table = ZoneTable::from_zones(
            int(),
            vec![50, 100].into(),
            &table,
            &mut ExecutionCtx::new(session()),
        )
        .unwrap();
        let mut column = Plan::concat(
            int(),
            starts
                .map(|start| Arc::new(leaf(&plain(), 0, start, 50)))
                .into(),
        )
        .unwrap();
        column = column.with_evidence(Evidence::zones(Cell::ready(table)));
        structure(vec![column])
    };
    let scan = open(
        concat((0..4000).map(group).collect()),
        Setup {
            advice: vec![advice],
            projection: vec![0],
            lookahead: Lookahead::Fixed(1),
            ..Default::default()
        },
    );
    // The first leaves show what groups weigh, and then several go into a batch.
    let mut batches = 0;
    while batches < 2 {
        match scan.step().unwrap() {
            Progress::Output(_) => batches += 1,
            Progress::Idle => scan.reads(1).into_iter().for_each(|read| scan.serve(read)),
            _ => {}
        }
    }
    scan.until_idle();
    assert!(
        scan.stats().queued_bytes > 3 * 400,
        "one batch of several groups"
    );
    bound.store(0, SeqCst);
    assert_eq!(scan.reads(8).len(), 0);
    assert_eq!(drain(&scan, |_| false).unwrap().len(), 0);
}

#[test]
fn wide_projection_follows_covered_segments() {
    for link in [LinkEstimate::LOCAL_DISK, LinkEstimate::OBJECT_STORE] {
        for clustered in [true, false] {
            let plan = structure(
                (0..12)
                    .map(|i| concat((0..10).map(|j| leaf(&plain(), i, 100 * j, 100)).collect()))
                    .collect(),
            );
            let filter = if clustered {
                lt(col("a"), 100)
            } else {
                lt(col("b"), 1)
            };
            let filter_column = u32::from(!clustered);
            let scan = open(
                plan,
                Setup {
                    filter: Some(filter),
                    projection: (2..12).collect(),
                    link,
                    ..Default::default()
                },
            );
            scan.until_idle();
            let reads = scan.reads(128);
            assert!(!reads.is_empty());
            assert!(reads.iter().all(|r| r.span().object == filter_column));
            for r in reads {
                scan.serve(r)
            }
            let (rows, rest) = traced(&scan);
            assert_eq!(rows.len(), 100);
            let output: u32 = rest.iter().filter(|s| s.object >= 2).map(|s| s.len).sum();
            assert_eq!(output, if clustered { 8000 } else { 80000 });
        }
    }
}

#[test]
fn exposed_metadata_cost_cannot_be_paid_by_projection() {
    let costly = Cell::new(vec![metadata(0, 1024)], |_| {
        Ok(Step::Ready(zones(0, 0, 1000, 100), 8))
    });
    let plan = structure((0..64).map(|i| leaf(&plain(), i, 0, 1000)).collect())
        .with_evidence(evidence(vec![(0, costly)]));
    let scan = open(
        plan,
        Setup {
            filter: Some(lt(col("a"), 0)),
            projection: (1..64).collect(),
            link: LinkEstimate::OBJECT_STORE,
            ..Default::default()
        },
    );
    let (rows, reads) = traced(&scan);
    assert!(rows.is_empty());
    assert_eq!(reads, [span(0, 0, 1000)]);
}

#[test]
fn a_covered_leaf_can_start_while_its_sibling_is_undecided() {
    let pass = Zone {
        upper: Some(InclusiveUpper(49_i64.into())),
        ..Default::default()
    };
    let table = ZoneTable::from_zones(
        int(),
        [50, 100].into(),
        &[pass, Zone::default()],
        &mut ExecutionCtx::new(session()),
    )
    .unwrap();
    let plan =
        flat(0, 100, [100, 50, 100], false).with_evidence(evidence(vec![(0, Cell::ready(table))]));
    let scan = open(
        plan,
        Setup {
            filter: Some(lt(col("a"), 75)),
            projection: vec![1],
            ..Default::default()
        },
    );
    scan.until_idle();
    let reads = scan.reads(8);
    let first = reads.iter().map(Read::span).collect::<Vec<_>>();
    assert!(first.contains(&span(0, 0, 100)));
    assert!(first.contains(&span(1, 0, 50)));
    assert_eq!(first.len(), 2);
    for read in reads {
        scan.serve(read)
    }
    let (rows, rest) = traced(&scan);
    same(rows, expect(75, &[1], |_| true));
    assert_eq!(rest, [span(1, 50, 50)]);
}
