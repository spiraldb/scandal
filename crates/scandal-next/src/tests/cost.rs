//! Costs that must follow the work, and the memory limit.

use super::*;

/// Time this thread was on a core, which other programs change little, or the clock where Linux does not tell.
fn busy(run: impl FnOnce()) -> f64 {
    let on_core = || {
        std::fs::read_to_string("/proc/thread-self/schedstat")
            .ok()?
            .split(' ')
            .next()?
            .parse::<f64>()
            .ok()
    };
    let (clock, before) = (Instant::now(), on_core());
    run();
    before
        .zip(on_core())
        .map_or(clock.elapsed().as_secs_f64(), |(before, after)| {
            (after - before) / 1e9
        })
}

/// Quadruples a size and returns the exponent by which the time grows, from the best of a few alternating runs.
fn growth(size: u64, run: impl Fn(u64)) -> f64 {
    let (mut small, mut large) = (f64::MAX, f64::MAX);
    for _ in 0..3 {
        small = small.min(busy(|| run(size)));
        large = large.min(busy(|| run(size * 4)));
    }
    println!(
        "{size}: {:.1} ms, {}: {:.1} ms",
        small * 1e3,
        size * 4,
        large * 1e3
    );
    (large / small).log2() / 2.0
}

fn count(scan: &Rig) -> (u64, u64) {
    let (mut rows, mut batches) = (0, 0);
    loop {
        let progress = scan.step().unwrap();
        for read in scan.reads(1024) {
            scan.serve(read);
        }
        match progress {
            Progress::Output(batch) => {
                rows += batch.array.len() as u64;
                batches += 1
            }
            Progress::Done => return (rows, batches),
            _ => {}
        }
    }
}

/// One table over all groups decides every second one true and the others false.
#[test]
fn groups_under_one_table_cost_the_same_each() {
    let run = |n: u64| {
        let codec = plain();
        let ends: Arc<[u64]> = (1..=n).map(|i| i * 10).collect();
        let stats: Vec<_> = (0..n)
            .map(|i| if i % 2 == 0 { zone(5, 5) } else { zone(-5, -5) })
            .collect();
        let table = ZoneTable::from_zones(
            int(),
            Arc::clone(&ends),
            &stats,
            &mut ExecutionCtx::new(session()),
        )
        .unwrap();
        let children = move |i| {
            Ok(Arc::new(structure(vec![leaf(
                &codec,
                0,
                i as u64 * 10,
                10,
            )])))
        };
        let mut plan = Plan::lazy(root(1), ends, children).unwrap();
        plan = plan.with_evidence(evidence(vec![(0, Cell::ready(table))]));
        assert_eq!(
            count(&open(
                plan,
                Setup {
                    filter: Some(gte(col("a"), 0)),
                    projection: vec![],
                    ..Default::default()
                }
            ))
            .0,
            n * 5
        );
    };
    let exponent = growth(4_000, run);
    assert!(exponent < 1.4, "{exponent:.2}");
}

/// One delete set for a file that is not the first of the scan.
#[test]
fn deletes_of_a_large_file_cost_the_same_per_row() {
    let run = |rows: u64| {
        let codec = plain();
        let plan = structure(vec![staggered(&codec, 0, 64, rows, 1 << 12, 1 << 12)]);
        let plan = deleting(
            plan,
            Cell::ready(RowSet::from_indices((0..rows / 64).map(|i| i * 64).collect()).unwrap()),
        );
        let plan = concat(vec![structure(vec![leaf(&codec, 0, 0, 64)]), plan]);
        // Small batches, or the cost of each would hide the cost of cutting it.
        let setup = Setup {
            projection: vec![],
            filter: Some(gte(col("a"), 0)),
            ..Default::default()
        };
        assert_eq!(count(&open(plan, setup)).0, 64 + rows - rows / 64);
    };
    let exponent = growth(1 << 18, run);
    assert!(exponent < 1.4, "{exponent:.2}");
}

/// Sixteen thousand rows a page, and 256 columns that all cut elsewhere.
#[test]
fn staggered_pages_do_not_make_slivers() {
    let (rows, page, wide) = (1 << 16, 1 << 14, 256);
    let codec = plain();
    let fields = (0..wide)
        .map(|field| {
            staggered(
                &codec,
                field as usize,
                0,
                rows,
                1 + field * (page - 1) / wide,
                page,
            )
        })
        .collect();
    let (all, batches) = count(&open(
        structure(fields),
        Setup {
            projection: (0..wide as usize).collect(),
            workers: 8,
            ..Default::default()
        },
    ));
    assert_eq!(all, rows);
    assert!(rows / batches >= 1024, "{batches} batches");
}

/// A million rows a leaf, which is read and opened once however many batches share it.
#[test]
fn a_large_leaf_is_divided_between_batches() {
    let rows = 1 << 20;
    let scan = open(
        structure(vec![leaf(&plain(), 0, 0, rows), leaf(&plain(), 1, 0, rows)]),
        Setup {
            projection: vec![0, 1],
            ..Default::default()
        },
    );
    let (all, batches) = count(&scan);
    let stats = scan.stats();
    assert_eq!(
        (all, stats.leaves_opened, stats.leaves_reopened, stats.reads),
        (rows, 2, 0, 2)
    );
    assert!((8..64).contains(&batches), "{batches} batches");
}

/// Opened leaves are 50 times their input, and one leaf of `a` spans its group. Steps of eight
/// workers interleave, and the device answers in reverse order.
#[test]
fn memory_limit_holds_for_compressed_pages() {
    let codec: Arc<dyn ErasedCodec> = Arc::new(Plain {
        inflate: 50,
        ..Default::default()
    });
    let group = |g: u64| {
        structure(vec![
            leaf(&codec, 0, g * 800, 800),
            pages(&codec, 1, g * 800, 800, 100, false),
        ])
    };
    let memory = 2_000_000;
    let setup = Setup {
        projection: vec![0, 1],
        workers: 8,
        memory,
        lookahead: Lookahead::Fixed(1 << 30),
        ..Default::default()
    };
    let scan = open(concat((0..200).map(group).collect()), setup);
    while (0..8).all(|worker| !matches!(scan.step_as(worker).unwrap(), Progress::Done)) {
        for read in scan.reads(1024).into_iter().rev() {
            scan.serve(read);
        }
    }
    let task = 800 * 8 * 50 * 2;
    assert!(
        scan.stats().peak_bytes <= memory + task,
        "{:?}",
        scan.stats()
    );
}

/// Every group has a dictionary that nobody needs once its batches are done. The limit makes the scan
/// let go of it, and without one the end of the plan that names it.
#[test]
fn shared_values_are_let_go() {
    let weight = 1 << 20;
    let (peak, stats) = dictionaries(4 * weight, weight, true);
    assert!(peak <= 8, "{peak} dictionaries at once, and 4 fit: {stats}");
    let (peak, stats) = dictionaries(1 << 40, weight, false);
    assert!(
        peak <= 40,
        "{peak} dictionaries at once, and nobody holds the groups: {stats}"
    );
}

/// The most alive at once in a scan of 300 groups.
fn dictionaries(memory: usize, weight: usize, resident: bool) -> (usize, String) {
    struct Dictionary(Arc<AtomicUsize>);
    impl Drop for Dictionary {
        fn drop(&mut self) {
            self.0.fetch_sub(1, SeqCst);
        }
    }
    let (live, peak) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let codec = plain();
    let most = Arc::clone(&peak);
    let group = move |g: u64| {
        let (live, peak) = (Arc::clone(&live), Arc::clone(&most));
        let dictionary = Cell::new(
            vec![Need::Bytes(Span {
                object: METADATA,
                offset: g << 18,
                len: 1 << 18,
            })],
            move |_| {
                peak.fetch_max(live.fetch_add(1, SeqCst) + 1, SeqCst);
                Ok(Step::Ready(Dictionary(Arc::clone(&live)), weight))
            },
        );
        let inputs = smallvec![
            Need::Bytes(span(0, g * 100, 100)),
            Need::Value(dictionary.erase())
        ];
        structure(vec![Plan::leaf(
            100,
            Leaf {
                layout: 0,
                part: 0,
                inputs,
                likely: smallvec![],
                codec: Arc::clone(&codec),
            },
        )])
    };
    let plan = if resident {
        concat((0..300).map(group).collect())
    } else {
        Plan::lazy(root(1), (1..=300).map(|g| g * 100).collect(), move |g| {
            Ok(Arc::new(group(g as u64)))
        })
        .unwrap()
    };
    let scan = open(
        plan,
        Setup {
            projection: vec![0],
            memory,
            workers: 4,
            lookahead: Lookahead::Fixed(1),
            ..Default::default()
        },
    );
    same(run(&scan), expect(300 * 100, &[0], |_| true));
    (peak.load(SeqCst), format!("{:?}", scan.stats()))
}

/// A leaf that takes most of its bytes as a value looks as large as one that reads them itself, so the
/// scan reads as far ahead.
#[test]
fn values_that_leaves_take_count_as_their_bytes() {
    let ahead = |as_value: bool| {
        let codec = plain();
        let group = |g: u64| {
            let bytes = Need::Bytes(Span {
                object: METADATA,
                offset: g << 20,
                len: 1 << 20,
            });
            let dictionary = || {
                Need::Value(
                    Cell::new(vec![bytes.clone()], |_| Ok(Step::Ready((), 1 << 20))).erase(),
                )
            };
            let inputs = smallvec![
                Need::Bytes(span(0, g * 100, 100)),
                if as_value {
                    dictionary()
                } else {
                    bytes.clone()
                }
            ];
            structure(vec![Plan::leaf(
                100,
                Leaf {
                    layout: 0,
                    part: 0,
                    inputs,
                    likely: smallvec![],
                    codec: Arc::clone(&codec),
                },
            )])
        };
        let scan = open(
            concat((0..100).map(group).collect()),
            Setup {
                projection: vec![0],
                workers: 8,
                frozen: true,
                ..Default::default()
            },
        );
        let (mut most, mut rows) = (0, 0);
        loop {
            match scan.step().unwrap() {
                Progress::Output(batch) => rows += batch.array.len(),
                Progress::Done => break,
                Progress::Continue | Progress::Reads(_) => {}
                Progress::Idle => {
                    let reads = scan.reads(usize::MAX);
                    most = most.max(reads.iter().map(|read| read.span().len as usize).sum());
                    reads.into_iter().for_each(|read| scan.serve(read));
                }
            }
        }
        assert_eq!(rows, 100 * 100);
        most
    };
    let (value, bytes) = (ahead(true), ahead(false));
    assert!(bytes > 4 << 20, "{bytes} bytes ahead for 8 workers");
    assert!(
        value * 10 >= bytes * 9,
        "{value} bytes ahead, and {bytes} if the leaves read them"
    );
}

/// Columns whose leaves rarely end together, and one with a single leaf. `built` counts the leaves made.
/// With `zoned` they carry statistics, so nobody can tell that they are leaves without a look at these.
fn ragged(
    rows: u64,
    columns: usize,
    built: &Arc<AtomicUsize>,
    spin: std::time::Duration,
    zoned: bool,
) -> Plan {
    let codec = plain();
    let fields = (0..columns).map(|field| {
        let page = if field == columns - 1 {
            rows
        } else {
            [4096, 3000, 1024][field % 3]
        };
        let ends: Arc<[u64]> = (1..=rows.div_ceil(page))
            .map(|i| (i * page).min(rows))
            .collect();
        let (codec, cuts, built) = (Arc::clone(&codec), Arc::clone(&ends), Arc::clone(built));
        let children = move |i| {
            built.fetch_add(1, SeqCst);
            std::thread::sleep(spin);
            let from = if i == 0 { 0 } else { cuts[i - 1] };
            let mut page = leaf(&codec, field, from, cuts[i] - from);
            if zoned {
                let rows = page.rows();
                page = page
                    .with_evidence(Evidence::zones(Cell::ready(zones(field, from, rows, rows))));
            }
            Ok(Arc::new(page))
        };
        Plan::lazy(int(), ends, children).unwrap()
    });
    structure(fields.collect())
}

/// Most tasks that explored at once, the rows and the scan's counters.
fn on_threads(plan: Plan, columns: usize, workers: usize) -> (u64, Stats) {
    let scan = open(
        plan,
        Setup {
            projection: (0..columns).collect(),
            ordered: false,
            workers,
            ..Default::default()
        },
    );
    let rows = std::sync::atomic::AtomicU64::new(0);
    std::thread::scope(|scope| {
        scan.workers.take().into_iter().for_each(|mut worker| {
            let rows = &rows;
            scope.spawn(move || {
                loop {
                    match worker.step(now, 4).unwrap() {
                        Progress::Reads(reads) => {
                            reads.into_iter().for_each(|read| serve(read, now()))
                        }
                        Progress::Output(batch) => {
                            rows.fetch_add(batch.array.len() as u64, SeqCst);
                        }
                        Progress::Done => break,
                        _ => std::thread::yield_now(),
                    }
                }
            });
        })
    });
    (rows.into_inner(), scan.stats())
}

#[test]
fn workers_explore_one_struct_side_by_side() {
    let rows = 1 << 20;
    let (all, stats) = on_threads(
        ragged(
            rows,
            4,
            &Arc::default(),
            std::time::Duration::from_micros(300),
            false,
        ),
        4,
        8,
    );
    assert_eq!(
        (
            all,
            stats.leaves_reopened,
            stats.bytes_read - stats.bytes_wasted
        ),
        (rows, 0, rows * 8 * 4),
        "{stats:?}"
    );
    assert!(stats.explorers >= 3, "{stats:?}");
}

/// Dividing a struct looks at what the cuts go through, and not at the leaves or columns before it again.
#[test]
fn dividing_a_struct_costs_the_same_per_leaf() {
    let visits = |rows: u64, columns: usize, zoned: bool| {
        let built = Arc::new(AtomicUsize::new(0));
        let (all, stats) = on_threads(
            ragged(rows, columns, &built, std::time::Duration::ZERO, zoned),
            columns,
            8,
        );
        assert_eq!((all, stats.leaves_reopened), (rows, 0), "{stats:?}");
        println!(
            "{rows} rows, {columns} columns: {} nodes, {} built, {} leaves",
            stats.nodes_explored,
            built.load(SeqCst),
            stats.leaves_opened
        );
        (built.load(SeqCst) as f64, stats.leaves_opened as f64)
    };
    for (rows, columns) in [
        (1 << 19, 4),
        (1 << 20, 4),
        (1 << 21, 4),
        (1 << 19, 16),
        (1 << 19, 32),
    ] {
        for zoned in [false, true] {
            let (built, leaves) = visits(rows, columns, zoned);
            assert_eq!(built, leaves, "{rows} rows, {columns} columns, {zoned}");
        }
    }
}

/// The first batch meets the goal, and what follows it is one page that waits for a read. Nothing is known
/// of that page, so nobody looks at it again to cut through it.
#[test]
fn a_page_that_is_not_open_is_built_once() {
    let ends = [1 << 15, 1 << 21];
    let built = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&built);
    let children = move |i| {
        counted.fetch_add(1, SeqCst);
        if i == 0 {
            return Ok(Arc::new(leaf(&plain(), 0, 0, ends[0])));
        }
        let bytes = Need::Bytes(Span {
            object: METADATA,
            offset: 0,
            len: 8,
        });
        let refine = Cell::new(vec![bytes], move |_| {
            Ok(Step::Ready(
                Arc::new(leaf(&plain(), 0, ends[0], ends[1] - ends[0])),
                8,
            ))
        });
        Ok(Arc::new(Plan::unopened(ends[1] - ends[0], int(), refine)))
    };
    let plan = structure(vec![Plan::lazy(int(), ends.into(), children).unwrap()]);
    let scan = open(
        plan,
        Setup {
            projection: vec![0],
            workers: 8,
            lookahead: Lookahead::Fixed(1),
            ..Default::default()
        },
    );
    assert_eq!(count(&scan).0, ends[1]);
    assert_eq!(built.load(SeqCst), 2);
}

/// Rows that come out while the host lowers a bound on one column, which no statistic decides.
fn passing(column: &str, bound: i64, tight: i64, after: usize) -> usize {
    let live = Arc::new(AtomicI64::new(bound));
    let read = Arc::clone(&live);
    let filter = dynamic(
        CompareOperator::Lt,
        move || Some(read.load(SeqCst).into()),
        int(),
        true,
        col(column),
    );
    let scan = open(
        flat(0, 200_000, [1000; 3], false),
        Setup {
            advice: vec![filter],
            ..Default::default()
        },
    );
    let mut rows = 0;
    loop {
        match scan.step().unwrap() {
            Progress::Output(batch) => rows += batch.array.len(),
            Progress::Done => return rows,
            _ => {}
        }
        if rows >= after {
            live.store(tight, SeqCst);
        }
        scan.reads(4).into_iter().for_each(|read| scan.serve(read));
    }
}

/// A row filter of no use is tried less and less often, and at once if its bound has tightened.
#[test]
fn a_dynamic_row_filter_gets_another_chance() {
    let rows = passing("b", 100, 3, 20_000);
    assert!(
        rows < 110_000,
        "{rows} rows, and 3 in 10 pass once the bound is tight"
    );
    let rows = passing("a", 60_000, 60_000, 0);
    assert!(
        (60_000..160_000).contains(&rows),
        "{rows} rows, and the first 60000 pass"
    );
}

#[test]
fn refined_plan_counts_while_exploring_its_children() {
    let footer = Cell::new(
        vec![Need::Bytes(Span {
            object: METADATA,
            offset: 0,
            len: 100,
        })],
        |_| {
            let groups = [(0, 1), (1, 100), (101, 1)]
                .map(|(start, rows)| structure(vec![leaf(&plain(), 0, start, rows)]));
            Ok(Step::Ready(Arc::new(concat(groups.into())), 100))
        },
    );
    let scan = open(
        Plan::unopened(102, root(1), footer),
        Setup {
            projection: vec![0],
            memory: 1,
            ..Default::default()
        },
    );
    assert_eq!(count(&scan).0, 102);
    // The last child still needs the plan when the middle page arrives.
    assert_eq!(scan.stats().peak_bytes, 100 + 800);
}

/// A task that waits for metadata lets others go on, and its metadata still counts.
#[test]
fn metadata_on_its_way_counts_against_the_memory() {
    let len = 1 << 20;
    // Make the optional 1 MiB table cheaper than the exact work it can avoid.
    let rows = 200_000;
    let group = |g: u64| {
        let table = Cell::new(
            vec![Need::Bytes(Span {
                object: METADATA,
                offset: g << 22,
                len,
            })],
            move |_| Ok(Step::Ready(zones(0, g * rows, rows, rows), 8)),
        );
        let mut plan = structure(vec![leaf(&plain(), 0, g * rows, rows)]);
        plan = plan.with_evidence(evidence(vec![(0, table)]));
        plan
    };
    let resident: Lend = Arc::new(|span| (span.object != METADATA).then(|| answer(span)));
    let memory = 8 * len as usize;
    let setup = Setup {
        link: MEMORY_LINK,
        filter: Some(lt(col("a"), 150)),
        projection: vec![0],
        ordered: false,
        memory,
        resident: Some(resident),
        ..Default::default()
    };
    let scan = open(concat((0..500).map(group).collect()), setup);
    scan.until_idle();
    let queued = scan.stats().queued_bytes;
    assert!(
        (2 * len as usize..=memory + len as usize).contains(&queued),
        "{queued} bytes queued with room for {memory}"
    );
    let mut rows = run(&scan);
    rows.sort_unstable();
    same(rows, expect(150, &[0], |_| true));
}

#[test]
#[ignore = "ordered admission does not count finished zero-column batches behind a blocked head"]
fn finished_empty_projections_bound_lookahead() {
    let built = Arc::new(AtomicUsize::new(0));
    let count = built.clone();
    let rows = crate::policy::BATCH_ROWS;
    let groups = move |i| {
        count.fetch_add(1, Relaxed);
        let plan = Plan::structure(rows, root(0), Children::resident(vec![]), None).unwrap();
        let delete = Need::Bytes(Span {
            object: METADATA,
            offset: 0,
            len: 1,
        });
        Ok(Arc::new(if i == 0 {
            deleting(
                plan,
                Cell::new(vec![delete], |_| Ok(Step::Ready(RowSet::empty(), 0))),
            )
        } else {
            plan
        }))
    };
    let plan = Plan::lazy(root(0), (1..=512).map(|i| i * rows).collect(), groups).unwrap();
    let scan = open(
        plan,
        Setup {
            projection: vec![],
            ..Default::default()
        },
    );
    let mut pending = vec![];
    for _ in 0..4096 {
        let step = scan.workers.borrow_mut()[0].step(now, 1).unwrap();
        match step {
            Progress::Idle => break,
            Progress::Output(_) | Progress::Done => panic!("passed the blocked head"),
            Progress::Reads(reads) => pending.extend(reads),
            Progress::Continue => {}
        }
    }
    assert_eq!(pending.len(), 1);
    assert!(
        built.load(Relaxed) < 32,
        "built {} groups",
        built.load(Relaxed)
    );
}

#[test]
fn a_single_completion_does_not_replace_the_link_preset() {
    let rows = 1 << 18;
    let scan = open(
        structure(vec![leaf(&plain(), 0, 0, rows), leaf(&plain(), 1, 0, rows)]),
        Setup {
            projection: vec![0, 1],
            link: LinkEstimate::OBJECT_STORE,
            frozen: true,
            ..Default::default()
        },
    );
    scan.until_idle();
    let mut reads = scan.reads(2);
    assert_eq!(reads.len(), 2);
    serve(reads.pop().unwrap(), 1_000_000);
    let prior = scan.stats();
    assert_eq!(
        prior.link_bytes_per_s,
        LinkEstimate::OBJECT_STORE.bytes_per_s
    );
    assert_eq!(prior.link_latency_ns, LinkEstimate::OBJECT_STORE.latency_ns);
    serve(reads.pop().unwrap(), 2_000_000);
    assert!(scan.stats().link_bytes_per_s > prior.link_bytes_per_s);
    assert_eq!(count(&scan).0, rows);
}
