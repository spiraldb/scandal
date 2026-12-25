//! Many files whose footers have not been read.

use std::collections::BTreeSet;
use std::sync::Arc;

use scandal::plan::FieldOrdinal;
use scandal_next::condition::Conditions;
use scandal_next::scan::{Config, Lookahead, Query, Scan};
use vortex_array::ExecutionCtx;
use vortex_array::scalar_fn::builtin::operators::{CompareOperator, FloatOrder};

use crate::driver::*;
use crate::study::{Shape, build, cell};
use crate::table::*;
use crate::toy::*;

const FILES: usize = 1000;
const FILE_ROWS: usize = 100;

struct Seen { footers: usize, reads: u64, bytes: u64, rows: usize }

fn scan(filter: Option<Pred>, ordered: bool, limit: Option<u64>, workers: usize, lookahead: Lookahead, profile: Profile) -> Seen {
    let shape = Shape { files: FILES, groups: 2, pages: 2, page_rows: FILE_ROWS / 4, open: false, layout: Layout::Directory { catalog: false }, pads: [64 << 10; 6] };
    let (table, toy) = build(5, shape, cell);
    let session = scandal::session::new_scan_session();
    let bound = filter.as_ref().map(|f| f.expr(FloatOrder::TotalOrder).bind(&root_dtype()).unwrap());
    let probe = Arc::new(Probe::default());
    let clock = Clock::new(Arc::clone(&probe));
    let plan = toy.plan(&probe, Costs { open_ps_per_byte: 500, decode_ps_per_value: 2000 }, &session).unwrap();
    let query = Query {
        conditions: Arc::new(Conditions::compile(&root_dtype(), bound.as_ref(), &session).unwrap()),
        projection: vec![FieldOrdinal(ID)],
        ordered,
        limit,
    };
    let now = Arc::clone(&clock);
    let scan = Scan::open(plan, query, Config { workers, memory: 1 << 30, lookahead, clock: Arc::new(move || now.now()), link: None }).unwrap();
    let setup = Setup {
        toy: &toy,
        probe: Arc::clone(&probe),
        clock,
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
    let out = run(&scan, setup, &mut ctx);
    assert!(out.error.is_none() && out.fault.is_none(), "{:?} {:?}", out.error, out.fault);
    let ids: Vec<_> = out.batches.iter().flat_map(|batch| batch_columns(&batch.array, &[ID], &mut ctx).1.remove(0)).map(|v| int(&v.unwrap())).collect();
    let want: Vec<_> = (0..table.rows).filter(|&row| filter.as_ref().is_none_or(|f| f.eval(&table, row, FloatOrder::TotalOrder) == Some(true))).map(id).collect();
    if ordered {
        assert!(want.starts_with(&ids), "the first rows in order");
    }
    assert_eq!(ids.len(), limit.map_or(want.len(), |limit| want.len().min(limit as usize)));
    // The toy keeps no other metadata outside of the footer here.
    let footers = probe.parses.lock().keys().map(|(object, _)| *object).collect::<BTreeSet<_>>().len();
    Seen { footers, reads: out.reads, bytes: out.bytes, rows: ids.len() }
}

/// The head of the window needs its footer, and the others are read ahead of it.
#[test]
fn an_ordered_limit_reads_footers_as_far_as_its_window() {
    println!("{:<10} {:<9} {:>7} {:>12} {:>8} {:>8} {:>10}", "filter", "device", "workers", "lookahead", "footers", "reads", "bytes");
    let rare = || Some(Pred::Cmp(A, CompareOperator::Eq, V::I(7)));
    for (name, filter, enough) in [("none", None, 1), ("1 in 1000", rare(), 200)] {
        for profile in PROFILES {
            for workers in [1, 8] {
                for lookahead in [Lookahead::Fixed(0), Lookahead::Adaptive] {
                    let seen = scan(filter.clone(), true, Some(10), workers, lookahead, profile);
                    assert_eq!(seen.rows, 10);
                    println!("{name:<10} {:<9} {workers:>7} {:>12} {:>8} {:>8} {:>10}", profile.name, format!("{lookahead:?}"), seen.footers, seen.reads, seen.bytes);
                    let most = if matches!(lookahead, Lookahead::Fixed(_)) { enough } else { enough + 100 };
                    assert!(seen.footers <= most, "{} footers of {FILES}", seen.footers);
                }
            }
        }
    }
}

/// Without a limit all of them are, by several workers at once.
#[test]
fn a_full_scan_reads_every_footer_once() {
    let seen = scan(None, false, None, 8, Lookahead::Adaptive, PROFILES[2]);
    assert_eq!((seen.footers, seen.rows), (FILES, FILES * FILE_ROWS));
}
