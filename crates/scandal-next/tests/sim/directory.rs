//! Many files whose footers have not been read.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use scandal::plan::FieldOrdinal;
use scandal_next::scan::{Config, LinkEstimate, Lookahead, Query, Scan, Stats, Wanted};
use vortex_array::ExecutionCtx;
use vortex_array::scalar_fn::builtin::operators::{CompareOperator, FloatOrder};
use vortex_error::VortexResult;

use crate::driver::*;
use crate::study::{Shape, build, cell};
use crate::table::*;
use crate::toy::*;

const FILES: usize = 1000;
const FILE_ROWS: usize = 100;

/// Counts the footers that are asked for, whether anybody waits for them or not.
struct Watched {
    scan: Scan,
    toy: Arc<Toy>,
    footers: Arc<AtomicUsize>,
}

struct Watching {
    worker: Box<dyn Stepper>,
    toy: Arc<Toy>,
    footers: Arc<AtomicUsize>,
}

impl Engine for Watched {
    fn worker(&self) -> Box<dyn Stepper> {
        Box::new(Watching {
            worker: Engine::worker(&self.scan),
            toy: Arc::clone(&self.toy),
            footers: Arc::clone(&self.footers),
        })
    }
    fn cancel(&self) {
        Engine::cancel(&self.scan)
    }
    fn stats(&self) -> Stats {
        self.scan.stats()
    }
}

impl Stepper for Watching {
    fn step(&mut self, now: &dyn Fn() -> u64, max_reads: usize) -> VortexResult<Act> {
        let act = self.worker.step(now, max_reads)?;
        if let Act::Reads(reads) = &act {
            self.footers.fetch_add(
                reads
                    .iter()
                    .filter(|read| self.toy.is_footer(read.span))
                    .count(),
                Relaxed,
            );
        }
        Ok(act)
    }
}

struct Seen {
    footers: usize,
    reads: u64,
    bytes: u64,
    rows: usize,
    elapsed: u64,
}

fn files() -> (Table, Arc<Toy>) {
    let layout = Layout::Directory { catalog: false };
    let (table, toy) = build(
        5,
        Shape {
            files: FILES,
            groups: 2,
            pages: 2,
            page_rows: FILE_ROWS / 4,
            open: false,
            refine: false,
            layout,
            pads: [64 << 10; 6],
        },
        cell,
    );
    (table, Arc::new(toy))
}

fn scan(
    (table, toy): &(Table, Arc<Toy>),
    filter: Option<Pred>,
    ordered: bool,
    limit: Option<u64>,
    workers: usize,
    lookahead: Lookahead,
    profile: Profile,
) -> Seen {
    let session = scandal::session::new_scan_session();
    let bound = filter
        .as_ref()
        .map(|f| f.expr(FloatOrder::TotalOrder).bind(&root_dtype()).unwrap());
    let probe = Arc::new(Probe::default());
    let clock = Clock::new(Arc::clone(&probe), false);
    let bell = Bell::new(&clock);
    let ring = Arc::clone(&bell);
    let plan = toy
        .plan(
            &probe,
            Costs {
                open_ps_per_byte: 500,
                decode_ps_per_value: 2000,
            },
            &session,
        )
        .unwrap();
    let query = Query {
        rows: None,
        filter: bound,
        emit: scandal_next::fields::Path::project(plan.dtype(), vec![FieldOrdinal(ID).into()])
            .unwrap(),
        ordered,
        wanted: limit.map_or(Wanted::All, Wanted::First),
    };
    let link = if profile.latency_ns < 1_000_000 {
        LinkEstimate::LOCAL_DISK
    } else {
        LinkEstimate::OBJECT_STORE
    };
    let scan = Scan::open(
        plan,
        query,
        Config {
            lookahead,
            link,
            notify: Arc::new(move || ring.ring()),
            ..Config::new(session.clone())
        },
    )
    .unwrap();
    let setup = Setup {
        toy,
        probe: Arc::clone(&probe),
        clock,
        bell,
        workers,
        profile,
        step_ns: 1000,
        seed: 1,
        jitter: true,
        fail: None,
        cancel_at_step: None,
        max_steps: 1_000_000,
        before_step: Box::new(|_| {}),
        on_batch: Box::new(|_| {}),
    };
    let mut ctx = ExecutionCtx::new(session);
    let scan = Watched {
        scan,
        toy: Arc::clone(toy),
        footers: Arc::default(),
    };
    let out = run(&scan, setup);
    assert!(
        out.error.is_none() && out.fault.is_none(),
        "{:?} {:?}",
        out.error,
        out.fault
    );
    let ids: Vec<_> = out
        .batches
        .iter()
        .flat_map(|batch| batch_columns(&batch.array, &[ID], &mut ctx).1.remove(0))
        .map(|v| int(&v.unwrap()))
        .collect();
    let want: Vec<_> = (0..table.rows)
        .filter(|&row| {
            filter
                .as_ref()
                .is_none_or(|f| f.eval(table, row, FloatOrder::TotalOrder) == Some(true))
        })
        .map(id)
        .collect();
    if ordered {
        assert!(want.starts_with(&ids), "the first rows in order");
    }
    assert_eq!(
        ids.len(),
        limit.map_or(want.len(), |limit| want.len().min(limit as usize))
    );
    let footers = scan.footers.load(Relaxed);
    Seen {
        footers,
        reads: out.reads,
        bytes: out.bytes,
        rows: ids.len(),
        elapsed: out.elapsed,
    }
}

/// The head of the window needs its footer, and the others are read ahead of it.
#[test]
fn an_ordered_limit_reads_footers_as_far_as_its_window() {
    println!(
        "{:<10} {:<9} {:>7} {:>12} {:>8} {:>8} {:>10} {:>10}",
        "filter", "device", "workers", "lookahead", "footers", "reads", "bytes", "virtual us"
    );
    let files = files();
    let rare = || Some(Pred::Cmp(A, CompareOperator::Eq, V::I(7)));
    for (name, filter, enough) in [("none", None, 1), ("1 in 1000", rare(), 71)] {
        for profile in PROFILES {
            for workers in [1, 8] {
                for lookahead in [Lookahead::Fixed(0), Lookahead::Adaptive] {
                    let seen = scan(
                        &files,
                        filter.clone(),
                        true,
                        Some(10),
                        workers,
                        lookahead,
                        profile,
                    );
                    assert_eq!(seen.rows, 10);
                    println!(
                        "{name:<10} {:<9} {workers:>7} {:>12} {:>8} {:>8} {:>10} {:>10}",
                        profile.name,
                        format!("{lookahead:?}"),
                        seen.footers,
                        seen.reads,
                        seen.bytes,
                        seen.elapsed / 1000
                    );
                    // One file suffices without a filter. With one, each task that explores takes its share of
                    // what is left of the target, so the number of files opened side by side grows with the
                    // logarithm of a round trip in bytes.
                    let ahead = match filter {
                        Some(_) if matches!(lookahead, Lookahead::Adaptive) => {
                            if profile.latency_ns < 1_000_000 {
                                2 * workers
                            } else {
                                5 * workers
                            }
                        }
                        _ => 0,
                    };
                    assert!(
                        seen.footers <= enough + ahead,
                        "{} footers of {FILES}",
                        seen.footers
                    );
                }
            }
        }
    }
}

/// Without a limit all of them are, by several workers at once.
#[test]
fn a_full_scan_reads_every_footer_once() {
    let seen = scan(
        &files(),
        None,
        false,
        None,
        8,
        Lookahead::Adaptive,
        PROFILES[2],
    );
    assert_eq!((seen.footers, seen.rows), (FILES, FILES * FILE_ROWS));
}
