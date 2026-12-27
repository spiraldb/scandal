//! Same physical plan and static predicate, with and without aggregate facts.

use super::*;
use scandal::plan::{AggRequest, Emit, IntegerSum, SumWidth};
use vortex_array::aggregate_fn::fns::{count::Count, max::Max, min::Min};
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::arrays::DictArray;
use vortex_array::dtype::DecimalDType;
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_array::stats::{Precision, Stat, StatsProvider};

type Answer = [Option<i128>; 6];

fn run(plan: Plan, filter: Option<Expression>, data: &[Vec<i64>]) -> (Answer, Stats, Vec<Span>) {
    run_selected(plan, filter, data, None)
}

fn run_selected(
    plan: Plan,
    filter: Option<Expression>,
    data: &[Vec<i64>],
    rows: Option<RowSet>,
) -> (Answer, Stats, Vec<Span>) {
    run_wanted(plan, filter, data, rows, Wanted::All)
}

fn run_wanted(
    plan: Plan,
    filter: Option<Expression>,
    data: &[Vec<i64>],
    rows: Option<RowSet>,
    wanted: Wanted,
) -> (Answer, Stats, Vec<Span>) {
    let filter = filter.map(|expr| expr.bind(plan.dtype()).unwrap());
    let config = Config {
        memory: 1 << 26,
        link: MEMORY_LINK,
        ..Config::new(session())
    };
    let field = |i, func| AggRequest::top_field(plan.dtype(), FieldOrdinal(i), func).unwrap();
    let emit = Emit::scalar_aggregate(vec![
        AggRequest::row_count(),
        field(1, Count.bind(NumericalAggregateOpts::default())),
        field(1, Min.bind(Default::default())),
        field(1, Max.bind(Default::default())),
        field(1, IntegerSum.bind(SumWidth::Wide)),
        field(2, IntegerSum.bind(SumWidth::Wide)),
    ]);
    let scan = Scan::open(
        Arc::new(plan),
        Query {
            rows,
            filter,
            emit,
            ordered: matches!(wanted, Wanted::First(_)),
            wanted,
        },
        config,
    )
    .unwrap();
    let mut worker = scan.worker();
    let mut ctx = ExecutionCtx::new(session());
    let mut answer: Answer = [Some(0), Some(0), None, None, None, None];
    let mut spans = vec![];
    for _ in 0..10_000 {
        match worker.step(|| 0, 1).unwrap() {
            Progress::Output(batch) => {
                assert!(batch.rows.is_empty());
                assert_eq!(batch.array.len(), 1);
                let partial = batch.array.execute::<StructArray>(&mut ctx).unwrap();
                for (i, field) in partial.iter_unmasked_fields().enumerate() {
                    let scalar = field.execute_scalar(0, &mut ctx).unwrap();
                    if scalar.is_null() {
                        continue;
                    }
                    let value = match i {
                        0 | 1 => i128::from(scalar.as_primitive().as_::<u64>().unwrap()),
                        2 | 3 => i128::from(scalar.as_primitive().as_::<i64>().unwrap()),
                        _ => scalar
                            .as_decimal()
                            .decimal_value()
                            .unwrap()
                            .cast::<i128>()
                            .unwrap(),
                    };
                    answer[i] = Some(match (i, answer[i]) {
                        (_, None) => value,
                        (2, Some(old)) => old.min(value),
                        (3, Some(old)) => old.max(value),
                        (_, Some(old)) => old + value,
                    });
                }
            }
            Progress::Done => return (answer, scan.stats(), spans),
            Progress::Continue => {}
            Progress::Idle => panic!("aggregate stalled"),
            Progress::Reads(reads) => {
                for read in reads {
                    let span = read.span();
                    spans.push(span);
                    let bytes = if span.object >= METADATA {
                        ByteBuffer::from(vec![0; span.len as usize])
                    } else {
                        let from = span.offset as usize / 8;
                        let rows = &data[span.object as usize][from..from + span.len as usize / 8];
                        ByteBuffer::from(
                            rows.iter()
                                .flat_map(|v| v.to_le_bytes())
                                .collect::<Vec<_>>(),
                        )
                    };
                    read.complete(0, Ok(bytes));
                }
            }
        }
    }
    panic!("aggregate stalled")
}

fn wide(value: i128) -> Scalar {
    Scalar::decimal(
        DecimalValue::I128(value),
        DecimalDType::new(39, 0),
        Nullability::Nullable,
    )
}

fn facts(values: &[i64]) -> ZoneTable {
    let rows = values.len() as u64;
    let min = *values.iter().min().unwrap();
    let max = *values.iter().max().unwrap();
    let sum = values.iter().map(|&n| i128::from(n)).sum();
    let facts = Zone {
        min_exact: true,
        max_exact: true,
        sum: Some(wide(sum)),
        ..zone(min, max)
    };
    ZoneTable::from_zones(
        int(),
        [rows].into(),
        &[facts],
        &mut ExecutionCtx::new(session()),
    )
    .unwrap()
}

#[test]
fn whole_zone_mixed_or_fully_answered() {
    let data = vec![vec![1; 4], vec![i64::MAX, 1, -1, i64::MAX], vec![3; 4]];
    for n in 0..=2 {
        let mut plan = structure((0..3).map(|field| leaf(&plain(), field, 0, 4)).collect());
        plan = plan.with_evidence(evidence(
            (0..=n).map(|i| (i, Cell::ready(facts(&data[i])))).collect(),
        ));
        let (answer, stats, spans) = run(plan, Some(gte(col("a"), 1)), &data);
        let max = i128::from(i64::MAX);
        assert_eq!(
            answer,
            [
                Some(4),
                Some(4),
                Some(-1),
                Some(max),
                Some(max * 2),
                Some(12)
            ]
        );
        assert_eq!(
            (stats.reads, stats.bytes_read),
            (2 - n as u64, 32 * (2 - n as u64)),
            "{spans:?}"
        );
    }
}

#[test]
fn filtered_limit_precedes_partial_states() {
    let data = vec![vec![0, 1, 1, 0, 1, 1, 1, 1], (1..=8).collect(), vec![10; 8]];
    let group = |start| {
        let plan = structure(
            (0..3)
                .map(|field| leaf(&plain(), field, start, 4))
                .collect(),
        );
        let range = start as usize..start as usize + 4;
        plan.with_evidence(evidence(
            (0..3)
                .map(|i| (i, Cell::ready(facts(&data[i][range.clone()]))))
                .collect(),
        ))
    };
    let plan = || concat(vec![group(0), group(4)]);
    let run = |n| {
        run_wanted(
            plan(),
            Some(gte(col("a"), 1)),
            &data,
            None,
            Wanted::First(n),
        )
        .0
    };
    assert_eq!(
        run(3),
        [Some(3), Some(3), Some(2), Some(5), Some(10), Some(30)]
    );
    assert_eq!(run(0), [Some(0), Some(0), None, None, None, None]);
}

#[test]
fn selected_rows_only_use_whole_zone_answers() {
    let data = vec![vec![0; 8], (1..=8).collect(), vec![10; 8]];
    let group = |start| {
        let plan = structure(
            (0..3)
                .map(|field| leaf(&plain(), field, start, 4))
                .collect(),
        );
        let range = start as usize..start as usize + 4;
        plan.with_evidence(evidence(
            (1..=2)
                .map(|i| (i, Cell::ready(facts(&data[i][range.clone()]))))
                .collect(),
        ))
    };
    let rows = RowSet::from_indices(vec![0, 1, 2, 3, 5, 7]).unwrap();
    let (answer, _, mut reads) =
        run_selected(concat(vec![group(0), group(4)]), None, &data, Some(rows));
    assert_eq!(
        answer,
        [Some(6), Some(6), Some(1), Some(8), Some(24), Some(60)]
    );
    reads.sort_by_key(|read| read.object);
    assert_eq!(reads, [span(1, 4, 4), span(2, 4, 4)]);
}

fn late<T: Clone + Send + Sync + 'static>(object: u32, value: T) -> Cell<T> {
    let span = Span {
        object: METADATA + object,
        offset: 0,
        len: 64,
    };
    Cell::read(span, move |_| Ok(Step::Ready(value.clone(), 64)))
}

#[test]
fn late_filter_table_also_answers_measures_but_an_unrequested_cell_stays_cold() {
    let data = vec![vec![1; 32]; 3];
    let mut plan = structure((0..3).map(|field| leaf(&plain(), field, 0, 32)).collect());
    // The first step costs no bytes, but this is still an optional read.
    let other = late(2, facts(&data[2]));
    let deferred = Cell::read(None::<Cell<ZoneTable>>, move |table| match table {
        None => Ok(Step::More(other.clone())),
        Some(table) => Ok(Step::Ready((*table).clone(), 0)),
    });
    plan = plan.with_evidence(evidence(vec![(1, late(1, facts(&data[1]))), (2, deferred)]));
    let (answer, _, spans) = run(plan, Some(gte(col("b"), 1)), &data);
    assert_eq!(
        answer,
        [Some(32), Some(32), Some(1), Some(1), Some(32), Some(32)]
    );
    assert_eq!(
        spans.iter().map(|s| s.object).collect::<Vec<_>>(),
        [METADATA + 1, 2]
    );
}

#[test]
fn one_contribution_across_a_cut() {
    let n = 150_000;
    let data = vec![vec![1; n]; 3];
    let mut plan = structure(
        (0..3)
            .map(|field| leaf(&plain(), field, 0, n as u64))
            .collect(),
    );
    plan = plan.with_evidence(evidence(vec![(1, Cell::ready(facts(&data[1])))]));
    let (answer, stats, _) = run(plan, None, &data);
    let count = Some(n as i128);
    assert_eq!(answer, [count, count, Some(1), Some(1), count, count]);
    assert_eq!(
        (stats.reads, stats.bytes_read, stats.leaves_opened),
        (1, n as u64 * 8, 1)
    );
}

/// Zero encodes NULL in b and c, as in Plain. A mask bit offers a single
/// measure on b (count, min, max, sum) or the sum on c. No bit ever changes a.
struct Table {
    data: Vec<Vec<i64>>,
    width: usize,
    masks: Vec<u8>,
    deleted: Vec<u64>,
}

impl Table {
    fn plan(&self, with: bool, delayed: u8) -> Plan {
        let rows = self.data[0].len() as u64;
        let ends: Arc<[u64]> = (1..=self.masks.len())
            .map(|i| (i * self.width) as u64)
            .collect();
        let types = vec![int(), int().as_nullable(), int().as_nullable()];
        let names = root(3).as_struct_fields().names().clone();
        let dtype = DType::Struct(
            StructFields::new(names, types.clone()),
            Nullability::NonNullable,
        );
        let mut columns = vec![];
        let mut tables = vec![];
        let mut ctx = ExecutionCtx::new(session());
        for (i, ty) in types.into_iter().enumerate() {
            let codec = Arc::new(Plain {
                null_zero: i > 0,
                ..Default::default()
            });
            let pages = (0..self.masks.len())
                .map(|j| {
                    let bytes = span(i, (j * self.width) as u64, self.width as u64);
                    Arc::new(Plan::leaf(self.width as u64, codec.leaf(0, bytes)))
                })
                .collect();
            columns.push(Arc::new(Plan::concat(ty.clone(), pages).unwrap()));
            if i != 0 && !with {
                continue;
            }
            let mut zones = vec![];
            for (values, &bits) in self.data[i].chunks(self.width).zip(&self.masks) {
                let live = values.iter().copied().filter(|v| i == 0 || *v != 0);
                let (min, max) = (live.clone().min(), live.clone().max());
                let nulls = (values.len() - live.clone().count()) as u64;
                // A side without an attainment bit may be strictly outside the data.
                let min_exact = bits & 2 != 0;
                let max_exact = bits & 4 != 0;
                zones.push(if i == 0 {
                    zone(min.unwrap(), max.unwrap())
                } else {
                    Zone {
                        min: min.map(|v| if min_exact { v } else { i64::MIN }.into()),
                        upper: max
                            .map(|v| InclusiveUpper(if max_exact { v } else { i64::MAX }.into())),
                        min_exact,
                        max_exact,
                        null_count: (bits & 1 != 0).then_some(nulls),
                        sum: min
                            .filter(|_| bits & (if i == 1 { 8 } else { 16 }) != 0)
                            .map(|_| wide(live.map(i128::from).sum())),
                        ..Default::default()
                    }
                });
            }
            let table = ZoneTable::from_zones(ty, Arc::clone(&ends), &zones, &mut ctx).unwrap();
            let table = if delayed & (1 << i) != 0 {
                late(i as u32, table)
            } else {
                Cell::ready(table)
            };
            tables.push((i, table));
        }
        let deletes = (!self.deleted.is_empty()).then(|| {
            let rows = RowSet::from_indices(self.deleted.clone()).unwrap();
            if delayed & 8 != 0 {
                late(3, rows)
            } else {
                Cell::ready(rows)
            }
        });
        let plan = Plan::group(rows, dtype, Children::resident(columns))
            .unwrap()
            .with_evidence(evidence(tables));
        match deletes {
            Some(set) => Plan::deleting(Arc::new(plan), set).unwrap(),
            None => plan,
        }
    }

    fn naive(&self, lower: i64, upper: i64) -> Answer {
        self.naive_selected(lower, upper, None)
    }

    fn naive_selected(&self, lower: i64, upper: i64, selection: Option<&RowSet>) -> Answer {
        let rows = self.data[0]
            .iter()
            .enumerate()
            .filter(|(i, _)| selection.is_none_or(|s| s.contains(*i as u64)))
            .filter(|(i, a)| (lower..upper).contains(*a) && !self.deleted.contains(&(*i as u64)))
            .map(|(i, _)| i);
        let values = |j: usize| {
            rows.clone()
                .map(move |i| self.data[j][i])
                .filter(|&v| v != 0)
                .map(i128::from)
        };
        [
            Some(rows.clone().count() as i128),
            Some(values(1).count() as i128),
            values(1).min(),
            values(1).max(),
            values(1).reduce(|a, b| a + b),
            values(2).reduce(|a, b| a + b),
        ]
    }
}

#[test]
fn separate_residuals_share_a_decode() {
    let table = Table {
        data: vec![
            vec![1; 32],
            (1..=32).map(|x| if x % 8 == 0 { 0 } else { x }).collect(),
            vec![-1; 32],
        ],
        width: 8,
        masks: vec![31, 23, 14, 31],
        deleted: vec![],
    };
    for with in [false, true] {
        let (actual, stats, spans) = run(table.plan(with, 0), Some(gte(col("a"), 1)), &table.data);
        assert_eq!(actual, table.naive(1, 2));
        eprintln!(
            "with={with} reads={} bytes={} opened={}",
            stats.reads, stats.bytes_read, stats.leaves_opened
        );
        if with {
            // Only SUM(b) in the second zone and COUNT(b), SUM(c) in the third.
            assert_eq!(stats.leaves_opened, 3);
            assert_eq!(stats.bytes_read, 192, "{spans:?}");
        } else {
            assert_eq!(stats.bytes_read, 512);
        }
    }
}

#[test]
#[expect(
    clippy::needless_range_loop,
    reason = "Compare corresponding rows across the fixture arrays."
)]
fn randomized_against_rows() {
    let mut totals = [[0u64; 3]; 2];
    for seed in 1..=500u64 {
        let mut state = seed;
        let mut pick = |n: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % n
        };
        let width = 1 + pick(20) as usize;
        let mut table = Table {
            data: vec![vec![]; 3],
            width,
            masks: vec![],
            deleted: vec![],
        };
        let rate = [0, 1, 500, 999, 1000][pick(5) as usize];
        for _ in 0..1 + pick(9) {
            let center = pick(10) as i64;
            table.masks.push(pick(32) as u8);
            let all_null = pick(5) == 0;
            for _ in 0..width {
                if pick(1000) < rate {
                    table.deleted.push(table.data[0].len() as u64)
                }
                table.data[0].push(center + pick(3) as i64);
                for j in 1..3 {
                    table.data[j].push(if all_null {
                        0
                    } else {
                        match pick(10) {
                            0 => i64::MAX,
                            1 => i64::MIN,
                            2 | 3 => 0,
                            _ => pick(21) as i64 - 10,
                        }
                    });
                }
            }
        }
        let lower = pick(9) as i64;
        let upper = lower + pick(14) as i64;
        let delayed = pick(16) as u8;
        // Mix whole zones, holes and empty selections independently of
        // stored deletes and both conjuncts. The row oracle just skips them.
        let selection = (seed % 2 == 0).then(|| {
            let keep = [0, 1, 500, 999, 1000][pick(5) as usize];
            RowSet::from_ranges(
                (0..table.data[0].len() as u64)
                    .filter(|_| pick(1000) < keep)
                    .map(|i| i..i + 1),
            )
        });
        let expected = table.naive_selected(lower, upper, selection.as_ref());
        for with in [false, true] {
            let filter = and(gte(col("a"), lower), lt(col("a"), upper));
            let (actual, stats, _) = run_selected(
                table.plan(with, delayed),
                Some(filter),
                &table.data,
                selection.clone(),
            );
            assert_eq!(
                actual, expected,
                "seed {seed} with={with} delayed={delayed}"
            );
            let total = &mut totals[usize::from(with)];
            total[0] += stats.reads;
            total[1] += stats.bytes_read;
            total[2] += stats.leaves_opened;
        }
    }
    eprintln!("500 cases [reads, bytes, opens] without / with {totals:?}");
    assert!(totals[1][1] < totals[0][1]);
}

#[test]
fn fully_answered_middle_zone_is_never_read() {
    let table = Table {
        data: vec![vec![1; 24], (1..=24).collect(), vec![3; 24]],
        width: 8,
        masks: vec![0, 31, 0],
        deleted: vec![],
    };
    let (baseline, stats, _) = run(table.plan(false, 0), Some(gte(col("a"), 1)), &table.data);
    assert_eq!(baseline, table.naive(1, 2));
    assert_eq!((stats.reads, stats.bytes_read), (2, 384));
    let (actual, stats, spans) = run(table.plan(true, 0), Some(gte(col("a"), 1)), &table.data);
    assert_eq!(actual, table.naive(1, 2));
    assert_eq!(
        (stats.reads, stats.bytes_read, stats.bytes_bridged),
        (4, 256, 0),
        "{spans:?}"
    );
}

#[test]
fn deletes_disqualify_the_touched_zone_and_all_null_needs_no_decode() {
    let table = Table {
        data: vec![
            vec![1; 12],
            vec![0, 0, 0, 0, 3, -5, 0, 2, -3, 4, 1, 0],
            vec![0; 12],
        ],
        width: 4,
        masks: vec![1, 31, 31],
        deleted: vec![5],
    };
    let (actual, stats, spans) = run(table.plan(true, 0), None, &table.data);
    assert_eq!(actual, table.naive(1, 2));
    assert_eq!((stats.reads, stats.bytes_read), (2, 64), "{spans:?}");
}

#[test]
fn repeated_evidence_and_joined_groups_count_once_in_root_coordinates() {
    let data = vec![vec![1; 8], (1..=8).collect(), vec![2; 8]];
    let group = |i: usize| {
        let mut plan = structure(
            (0..3)
                .map(|field| leaf(&plain(), field, i as u64 * 4, 4))
                .collect(),
        );
        let values = &data[1][4 * i..4 * i + 4];
        // The missing measure alternates. Both groups still read b.
        let bounds = Zone {
            min_exact: i == 1,
            max_exact: i == 1,
            sum: (i == 0).then(|| wide(values.iter().copied().map(i128::from).sum())),
            ..zone(values[0], values[3])
        };
        let table = ZoneTable::from_zones(
            int(),
            [4].into(),
            &[bounds],
            &mut ExecutionCtx::new(session()),
        )
        .unwrap();
        for _ in 0..2 {
            plan = plan.with_evidence(evidence(vec![(1, Cell::ready(table.clone()))]));
        }
        plan
    };
    let (actual, stats, _) = run(concat(vec![group(0), group(1)]), None, &data);
    assert_eq!(
        actual,
        [Some(8), Some(8), Some(1), Some(8), Some(36), Some(16)]
    );
    assert_eq!(stats.leaves_opened, 4);
}

#[test]
fn two_predicates_and_measures_share_one_table_lookup() {
    let data = vec![vec![1; 32]; 3];
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let table = late(1, facts(&data[1]));
    let plan = structure((0..3).map(|i| leaf(&plain(), i, 0, 32)).collect()).with_evidence(
        Evidence::Zones(Arc::new(move |path| {
            if path != [FieldOrdinal(1)] {
                return None;
            }
            seen.fetch_add(1, SeqCst);
            Some(table.clone())
        })),
    );
    let (answer, _, spans) = run(plan, Some(and(gte(col("b"), 1), lt(col("b"), 2))), &data);
    assert_eq!(calls.load(SeqCst), 1);
    assert_eq!(
        answer,
        [Some(32), Some(32), Some(1), Some(1), Some(32), Some(32)]
    );
    assert_eq!(
        spans.iter().map(|s| s.object).collect::<Vec<_>>(),
        [METADATA + 1, 2]
    );
}

#[test]
fn grouped_dictionary_and_expression_states_survive_batch_handoff() -> VortexResult<()> {
    let keys = PrimitiveArray::from_iter([7i64, 13, 29]).into_array();
    let codes = PrimitiveArray::from_iter([1u8, 0, 1, 1]).into_array();
    let dict = DictArray::try_new(codes, keys)?.into_array();
    let plan = structure(vec![
        ColumnPlan::array(4, dict.dtype().clone(), Vec::<Span>::new(), move |_| {
            Ok(dict.clone())
        }),
        leaf(&plain(), 1, 0, 4),
        leaf(&plain(), 2, 0, 4),
    ]);
    let key = col("a").bind(plan.dtype())?;
    let arg = binary(NumericOperator::Add, col("b"), lit(2i64)).bind(plan.dtype())?;
    let requests = vec![
        AggRequest::row_count(),
        AggRequest::expr(arg, IntegerSum.bind(SumWidth::Wide)),
    ];
    let query = Query {
        rows: None,
        filter: None,
        emit: Emit::grouped_aggregate(vec![key], requests)?,
        ordered: false,
        wanted: Wanted::All,
    };
    let scan = Scan::open(Arc::new(plan), query, Config::new(session()))?;
    let mut ctx = ExecutionCtx::new(session());
    let mut groups = vec![];
    loop {
        // Every call may have a new worker.
        match scan.worker().step(|| 0, 1)? {
            Progress::Reads(reads) => {
                for read in reads {
                    assert_eq!(read.span().object, 1);
                    serve(read, 0);
                }
            }
            Progress::Output(batch) => {
                assert!(batch.rows.is_empty());
                let columns = batch.array.execute::<StructArray>(&mut ctx)?;
                for row in 0..columns.len() {
                    let mut get = |i| columns.unmasked_field(i).execute_scalar(row, &mut ctx);
                    groups.push((
                        get(0)?.as_primitive().as_::<i64>(),
                        get(1)?.as_primitive().as_::<u64>(),
                        IntegerSum::wide_value(&get(2)?)?,
                    ));
                }
            }
            Progress::Done => break,
            Progress::Continue => {}
            Progress::Idle => panic!("no outstanding reads"),
        }
    }
    groups.sort();
    assert_eq!(
        groups,
        [(Some(7), Some(1), Some(3)), (Some(13), Some(3), Some(11))]
    );
    Ok(())
}

#[test]
fn empty_reduction_emits_one_identity_across_workers_and_no_keys() -> VortexResult<()> {
    let plan = Arc::new(flat(0, 4, [4; 3], false));
    let key = col("b").bind(plan.dtype())?;
    let requests = vec![
        AggRequest::row_count(),
        AggRequest::expr(key.clone(), Min.bind(Default::default())),
    ];
    let empty = Plan::concat(plan.dtype().clone(), vec![])?;
    for (plan, keys) in [
        (Arc::new(empty), vec![]),
        (plan.clone(), vec![]),
        (plan, vec![key]),
    ] {
        let scalar = keys.is_empty();
        let emit = Emit::Aggregate {
            keys,
            measures: requests.clone(),
        };
        let filter = Some(lt(col("a"), 0).bind(plan.dtype())?);
        let query = Query {
            rows: None,
            filter,
            emit,
            ordered: false,
            wanted: Wanted::All,
        };
        let scan = Scan::open(plan.clone(), query, Config::new(session()))?;
        let mut ctx = ExecutionCtx::new(session());
        let mut count = 0;
        for mut worker in [scan.worker(), scan.worker()] {
            loop {
                match worker.step(|| 0, 1)? {
                    Progress::Reads(reads) => {
                        for read in reads {
                            serve(read, 0);
                        }
                    }
                    Progress::Output(batch) => {
                        assert!(batch.rows.is_empty());
                        let array = batch.array.execute::<StructArray>(&mut ctx)?;
                        assert_eq!(array.len(), 1);
                        assert_eq!(
                            array.unmasked_field(0).execute_scalar(0, &mut ctx)?,
                            0u64.into()
                        );
                        assert!(
                            array
                                .unmasked_field(1)
                                .execute_scalar(0, &mut ctx)?
                                .is_null()
                        );
                        count += 1;
                    }
                    Progress::Done => break,
                    Progress::Continue => {}
                    Progress::Idle => panic!("no outstanding reads"),
                }
            }
        }
        assert_eq!(count, usize::from(scalar));
    }
    Ok(())
}

#[test]
fn coincident_bounds_with_no_nulls_answer_a_constant_group() {
    let data = vec![vec![1; 4], vec![7; 4], vec![9; 4]];
    let table = |k| {
        Cell::ready(
            ZoneTable::from_zones(
                int(),
                [4].into(),
                &[zone(k, k)],
                &mut ExecutionCtx::new(session()),
            )
            .unwrap(),
        )
    };
    let plan = structure((0..3).map(|field| leaf(&plain(), field, 0, 4)).collect())
        .with_evidence(evidence(vec![(1, table(7)), (2, table(9))]));
    let (actual, stats, _) = run(plan, None, &data);
    assert_eq!(
        actual,
        [Some(4), Some(4), Some(7), Some(7), Some(28), Some(36)]
    );
    assert_eq!(stats.leaves_opened, 0);
}

#[test]
#[expect(
    clippy::needless_range_loop,
    reason = "Compare corresponding rows across the fixture arrays."
)]
fn per_side_precision_survives_mixed_zones() {
    let mut ctx = ExecutionCtx::new(session());
    let ty = DType::Utf8(Nullability::Nullable);
    let zones = [
        Zone {
            min: Some("ab".into()),
            upper: Some(InclusiveUpper("zx".into())),
            min_exact: true,
            null_count: Some(0),
            distinct_count: Some(2),
            ..Zone::default()
        },
        Zone {
            min: Some("aa".into()),
            upper: Some(InclusiveUpper("zz".into())),
            max_exact: true,
            ..Zone::default()
        },
    ];
    let table = ZoneTable::from_zones(ty, [3, 6].into(), &zones, &mut ctx).unwrap();
    assert!(table.exact_bounds().is_none());
    for i in 0..2 {
        let facts = table.claim(i, &mut ctx).unwrap();
        assert_eq!((facts.min_exact, facts.max_exact), (i == 0, i == 1));
        assert_eq!(facts.distinct_count, zones[i].distinct_count);
    }
}

#[test]
fn zero_sign_and_unknown_nans_are_not_float_answers() {
    let mut ctx = ExecutionCtx::new(session());
    for nans in [None, Some(0), Some(1)] {
        let zone = Zone {
            min: Some(0.0.into()),
            upper: Some(InclusiveUpper(8.0.into())),
            min_exact: true,
            max_exact: true,
            nan_count: nans,
            null_count: Some(0),
            ..Zone::default()
        };
        let ty = DType::Primitive(PType::F64, Nullability::Nullable);
        let table = ZoneTable::from_zones(ty, [3].into(), &[zone], &mut ctx).unwrap();
        let facts = table.claim(0, &mut ctx).unwrap();
        assert!(!facts.min_exact);
        assert!(
            table.exact_bounds().is_none(),
            "normalized zero is not an attained extremum"
        );
        assert_eq!(facts.max_exact, nans == Some(0));
    }
}

#[test]
fn decimal_sum_v2_keeps_scale_and_emits_a_nonempty_partial() -> VortexResult<()> {
    let dtype = DType::Decimal(DecimalDType::new(9, 2), Nullability::Nullable);
    let field = Plan::array(3, dtype.clone(), Vec::<Span>::new(), |_| {
        panic!("unexpected decode")
    });
    let plan = structure(vec![field]);
    let sum = vortex_array::aggregate_fn::fns::sum_v2::SumV2.bind(Default::default());
    let request = AggRequest::top_field(plan.dtype(), FieldOrdinal(0), sum)?;
    let value = Scalar::decimal(
        DecimalValue::I128(123),
        DecimalDType::new(19, 2),
        Nullability::Nullable,
    );
    let zone = Zone {
        sum: Some(value.clone()),
        null_count: Some(1),
        ..Zone::default()
    };
    let mut ctx = ExecutionCtx::new(session());
    let table = ZoneTable::from_zones(dtype, [3].into(), &[zone], &mut ctx)?;
    let plan = plan.with_evidence(evidence(vec![(0, Cell::ready(table))]));
    let query = Query {
        rows: None,
        emit: Emit::scalar_aggregate(vec![request.clone()]),
        filter: None,
        ordered: false,
        wanted: Wanted::All,
    };
    let scan = Scan::open(Arc::new(plan), query, Config::new(session()))?;
    let mut worker = scan.worker();
    let mut state = request.func().accumulator(&request.input_dtype())?;
    loop {
        match worker.step(|| 0, 1)? {
            Progress::Output(batch) => {
                let array = batch.array.execute::<StructArray>(&mut ctx)?;
                state.combine_partials(&array.unmasked_field(0).execute_scalar(0, &mut ctx)?)?;
            }
            Progress::Continue => {}
            Progress::Done => break,
            _ => panic!("expected metadata only"),
        }
    }
    assert_eq!(state.finish()?, value);
    Ok(())
}

#[test]
fn ready_statistics_on_a_column_need_no_filter() {
    let data = vec![vec![1; 4], vec![2, 7, 4, 3], vec![9; 4]];
    let plan = structure(
        (0..3)
            .map(|field| {
                leaf(&plain(), field, 0, 4)
                    .with_evidence(Evidence::zones(Cell::ready(facts(&data[field]))))
            })
            .collect(),
    );
    let (actual, stats, _) = run(plan, None, &data);
    assert_eq!(
        actual,
        [Some(4), Some(4), Some(2), Some(7), Some(16), Some(36)]
    );
    assert_eq!(stats.leaves_opened, 0);
}

#[test]
fn a_single_non_null_value_can_still_have_a_null_group() {
    let mut one = zone(7, 7);
    assert!(one.constant(3).is_some());
    one.null_count = Some(1);
    assert!(one.constant(3).is_none());
}

#[test]
fn an_exact_sum_cannot_change_scale_between_zones() {
    let decimal = |scale| {
        Scalar::decimal(
            DecimalValue::I128(123),
            DecimalDType::new(20, scale),
            Nullability::Nullable,
        )
    };
    let zones = [1, 2].map(|s| Zone {
        sum: Some(decimal(s)),
        ..Zone::default()
    });
    let dtype = DType::Decimal(DecimalDType::new(10, 1), Nullability::Nullable);
    assert!(
        ZoneTable::from_zones(
            dtype,
            [1, 2].into(),
            &zones,
            &mut ExecutionCtx::new(session())
        )
        .is_err()
    );
}

#[test]
fn grouped_keys_use_only_resident_bounds_covering_all_survivors() -> VortexResult<()> {
    for missing in [false, true] {
        let first = zone(-10, 1);
        let second = if missing {
            Zone::default()
        } else {
            zone(2, 12)
        };
        let table = ZoneTable::from_zones(
            int(),
            [2, 4].into(),
            &[first, second],
            &mut ExecutionCtx::new(session()),
        )?;
        let plan = structure(vec![leaf(&plain(), 0, 0, 4), leaf(&plain(), 1, 0, 4)]).with_evidence(
            evidence(vec![
                (0, Cell::ready(table)),
                (1, late(1, zones(1, 0, 4, 4))),
            ]),
        );
        let keys = vec![col("a").bind(plan.dtype())?, col("b").bind(plan.dtype())?];
        let emit = Emit::grouped_aggregate(keys, vec![AggRequest::row_count()])?;
        let rows = Some(RowSet::from_range(1..3));
        let query = Query {
            rows,
            filter: None,
            emit,
            ordered: false,
            wanted: Wanted::All,
        };
        let scan = Scan::open(Arc::new(plan), query, Config::new(session()))?;
        let mut seen = 0;
        loop {
            match scan.worker().step(|| 0, 1)? {
                Progress::Reads(reads) => {
                    for read in reads {
                        assert!(read.span().object < METADATA);
                        serve(read, 0);
                    }
                }
                Progress::Output(batch) => {
                    let array = batch
                        .array
                        .execute::<StructArray>(&mut ExecutionCtx::new(session()))?;
                    seen += array.len();
                    let key = array.unmasked_field(0);
                    for (stat, value) in [(Stat::Min, -10i64), (Stat::Max, 12)] {
                        let expected = if missing {
                            Precision::Absent
                        } else {
                            Precision::Inexact(value.into())
                        };
                        assert_eq!(key.statistics().get(stat), expected);
                    }
                }
                Progress::Continue => {}
                Progress::Done => break,
                Progress::Idle => panic!("no outstanding reads"),
            }
        }
        assert_eq!(seen, 2);
    }
    Ok(())
}
