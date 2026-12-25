//! Adaptive lookahead against fixed windows, in virtual time.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering::SeqCst};

use parking_lot::Mutex;
use scandal::plan::FieldOrdinal;
use scandal_next::condition::Conditions;
use scandal_next::scan::{Config, Lookahead, Query, Scan};
use vortex_array::ExecutionCtx;
use vortex_array::scalar_fn::builtin::operators::{CompareOperator, FloatOrder};

use crate::driver::*;
use crate::naive::Naive;
use crate::oracle::below;
use crate::table::*;
use crate::toy::*;

const WORKERS: usize = 8;
const STEP_NS: u64 = 1000;
const KB: u64 = 1024;

struct Workload {
    name: &'static str,
    table: Table,
    toy: Toy,
    filter: Option<Pred>,
    top: Option<usize>,
    projection: Vec<usize>,
    ordered: bool,
    limit: Option<u64>,
    /// Dependent round trips that no schedule can avoid.
    depth: u64,
}

struct Shape {
    files: usize,
    groups: usize,
    pages: usize,
    page_rows: usize,
    open: bool,
    /// Bytes per page of each column.
    pads: [u64; 6],
}

fn build(shape: Shape, mut cell: impl FnMut(&mut Rng, usize, usize) -> V) -> (Table, Toy) {
    let mut rng = Rng::new(42);
    let group_rows = shape.pages * shape.page_rows;
    let rows = shape.files * shape.groups * group_rows;
    let columns = (0..6).map(|f| (0..rows).map(|r| Some(cell(&mut rng, f, r))).collect()).collect();
    let table = Table { rows, columns };
    let options = Options {
        file_rows: vec![shape.groups * group_rows; shape.files],
        open: vec![shape.open; shape.files],
        group_rows,
        even_groups: true,
        columns: shape.pads.map(|pad| ColumnOptions {
            paging: Paging::Pages,
            dict: Dict::None,
            page_rows: shape.page_rows,
            even: true,
            group_zones: Place::Resident,
            page_zones: Place::Resident,
            pad,
        }),
        deletes: Place::Absent,
        deletes_on_groups: false,
        delete_one_in: 1,
        sloppy: false,
        bare_root: false,
    };
    let toy = Toy::write(&table, options, &mut rng);
    (table, toy)
}

fn cell(rng: &mut Rng, field: usize, row: usize) -> V {
    match field {
        ID => V::I(id(row)),
        A => V::I(rng.below(1000) as i64),
        B => V::I(rng.below(1_000_000) as i64),
        F => V::F((rng.below(1000) as f64).to_bits()),
        S => V::S("s".into()),
        _ => V::S("payload".into()),
    }
}

fn workloads() -> Vec<Workload> {
    let even = [64 * KB; 6];
    let wide = [64 * KB, 64 * KB, 64 * KB, 64 * KB, 64 * KB, 512 * KB];
    let shape = |pads| Shape { files: 8, groups: 4, pages: 16, page_rows: 50, open: true, pads };
    let base = |name, (table, toy)| Workload {
        name,
        table,
        toy,
        filter: None,
        top: None,
        projection: (0..6).collect(),
        ordered: false,
        limit: None,
        depth: 1,
    };
    vec![
        base("full scan", build(shape(wide), cell)),
        Workload {
            // About one page in twenty has a match.
            filter: Some(Pred::Cmp(A, CompareOperator::Eq, V::I(7))),
            projection: vec![ID, P],
            depth: 2,
            ..base("selective filter", build(shape(wide), cell))
        },
        Workload {
            filter: Some(Pred::Cmp(A, CompareOperator::Lt, V::I(500))),
            projection: vec![ID, P],
            ordered: true,
            limit: Some(500),
            depth: 1,
            ..base("ordered limit", build(shape(wide), cell))
        },
        Workload {
            top: Some(20),
            projection: vec![ID, P],
            depth: 1,
            ..base("tightening top k", build(shape(wide), cell))
        },
        Workload {
            depth: 2,
            ..base("many small files", build(Shape { files: 300, groups: 1, pages: 2, page_rows: 50, open: false, pads: even }, cell))
        },
    ]
}

struct Row {
    elapsed: u64,
    cpu: u64,
    used: u64,
    wasted: u64,
    reads: u64,
    stalled: u64,
    peak: usize,
    target: usize,
}

fn measure(w: &Workload, profile: Profile, lookahead: Option<Lookahead>, seed: u64) -> Result<Row, String> {
    let session = scandal::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let bound = Arc::new(AtomicI64::new(i64::MAX));
    let filter = match (&w.filter, w.top) {
        (Some(f), _) => Some(f.expr(FloatOrder::TotalOrder)),
        (None, Some(_)) => Some(below(B, &bound)),
        _ => None,
    };
    let filter = filter.map(|f| f.bind(&root_dtype()).unwrap());
    let conditions = Arc::new(Conditions::compile(&root_dtype(), filter.as_ref(), &session).unwrap());
    let probe = Arc::new(Probe::default());
    let clock = Clock::new(Arc::clone(&probe));
    let plan = w.toy.plan(&probe, Costs { open_ps_per_byte: 500, decode_ps_per_value: 2000 }, &session).unwrap();
    let engine: Box<dyn Engine> = if let Some(lookahead) = lookahead {
        let query = Query {
            conditions,
            projection: w.projection.iter().map(|&f| FieldOrdinal(f)).collect(),
            ordered: w.ordered,
            limit: w.limit,
        };
        let now = Arc::clone(&clock);
        let config = Config {
            workers: WORKERS,
            memory: 1 << 30,
            lookahead,
            clock: Arc::new(move || now.now()),
            retainer: None,
        };
        Box::new(Scan::open(plan, query, config).map_err(|e| e.to_string())?)
    } else {
        Box::new(Naive::new(plan, conditions, w.projection.clone(), w.limit, true))
    };
    let rows = Mutex::new(0);
    let mut best: Vec<i64> = vec![];
    let setup = Setup {
        toy: &w.toy,
        probe: Arc::clone(&probe),
        clock,
        workers: WORKERS,
        profile,
        step_ns: STEP_NS,
        seed,
        jitter: true,
        fail: None,
        cancel_at_step: None,
        max_steps: 5_000_000,
        before_step: Box::new(|_| {}),
        on_batch: Box::new(|batch| {
            let (n, columns) = batch_columns(&batch.array, &w.projection, &mut ExecutionCtx::new(session.clone()));
            *rows.lock() += n;
            let Some(k) = w.top else { return };
            for v in columns[0].iter().flatten() {
                best.push(int(w.table.columns[B][((int(v) - 7) / 3) as usize].as_ref().unwrap()));
            }
            best.sort_unstable();
            best.truncate(k);
            if best.len() == k {
                bound.store(best[k - 1], SeqCst);
            }
        }),
    };
    let out = run(&*engine, setup, &mut ctx);
    if let Some(e) = out.error.or(out.fault) {
        return Err(e);
    }
    let want = match (&w.filter, w.limit) {
        (Some(f), limit) => {
            let n = (0..w.table.rows).filter(|&r| f.eval(&w.table, r, FloatOrder::TotalOrder) == Some(true)).count();
            limit.map_or(n, |l| n.min(l as usize))
        }
        _ => w.table.rows,
    };
    if w.top.is_none() && *rows.lock() != want {
        return Err(format!("{} rows, not {want}", rows.lock()));
    }
    Ok(Row {
        elapsed: out.elapsed,
        cpu: out.cpu,
        used: probe.used_bytes(),
        wasted: out.wasted,
        reads: out.reads,
        stalled: out.stalled_io,
        peak: out.engine.peak_bytes,
        target: out.engine.lookahead_target,
    })
}

/// The bound uses the least CPU and the fewest useful bytes of any run, so it is a bound for the
/// work this engine does, not for the query.
#[test]
#[ignore = "prints a table"]
fn lookahead_study() {
    // The naive reader reads every column at once and is there only for scale.
    let settings: Vec<_> = [Some(Lookahead::Adaptive)]
        .into_iter()
        .chain((0..7).map(|i| Some(Lookahead::Fixed(64 << 10 << (2 * i)))))
        .chain([None])
        .collect();
    let label = |l: &Option<Lookahead>| match l {
        None => "naive".to_string(),
        Some(Lookahead::Adaptive) => "adaptive".to_string(),
        Some(Lookahead::Fixed(n)) if *n < 1 << 20 => format!("{} KB", n >> 10),
        Some(Lookahead::Fixed(n)) => format!("{} MB", n >> 20),
    };
    let ms = |ns: u64| ns as f64 / 1e6;
    let mb = |b: u64| b as f64 / 1e6;
    let mut verdicts = vec![];
    for w in workloads() {
        let total: u64 = w.toy.objects.iter().map(Object::len).sum();
        for profile in PROFILES {
            println!("\n{} on {} ({:.0} MB stored)", w.name, profile.name, mb(total));
            println!("{:>9} {:>10} {:>10} {:>8} {:>9} {:>6} {:>10} {:>9} {:>9}", "window", "ms", "waste MB", "used MB", "cpu ms", "reads", "stall ms", "peak MB", "target MB");
            let mut rows = vec![];
            for l in &settings {
                let run = || measure(&w, profile, *l, 1);
                let result = catch_unwind(AssertUnwindSafe(run)).unwrap_or_else(|_| Err("panic".into()));
                match result {
                    Ok(r) => {
                        println!(
                            "{:>9} {:>10.2} {:>10.1} {:>8.1} {:>9.1} {:>6} {:>10.1} {:>9.1} {:>9.1}",
                            label(l), ms(r.elapsed), mb(r.wasted), mb(r.used), ms(r.cpu), r.reads, ms(r.stalled),
                            mb(r.peak as u64), mb(r.target as u64)
                        );
                        if let Some(l) = l {
                            rows.push((*l, r));
                        }
                    }
                    Err(e) => println!("{:>9} failed: {e}", label(l)),
                }
            }
            let cpu = rows.iter().map(|r| r.1.cpu).min().unwrap_or(0) / WORKERS as u64;
            let used = rows.iter().map(|r| r.1.used).min().unwrap_or(0);
            let pipe = profile.bytes_per_s.map_or(0, |b| (u128::from(used) * 1_000_000_000 / u128::from(b)) as u64);
            // Jitter can halve a round trip.
            let bound = cpu.max(pipe).max(w.depth * profile.latency_ns / 2);
            println!("{:>9} {:>10.2}   (cpu {:.2}, bytes {:.2}, round trips {:.2})", "bound", ms(bound), ms(cpu), ms(pipe), ms(w.depth * profile.latency_ns / 2));
            let fixed = rows.iter().filter(|r| matches!(r.0, Lookahead::Fixed(_))).min_by_key(|r| r.1.elapsed);
            if let (Some((Lookahead::Adaptive, a)), Some((best, f))) = (rows.first(), fixed) {
                verdicts.push(format!(
                    "{:<18} {:<9} {:>9} {:>10.2} {:>10.2} {:>7.2} {:>9.2} {:>9.1} {:>9.1}",
                    w.name, profile.name, label(&Some(*best)), ms(a.elapsed), ms(f.elapsed),
                    a.elapsed as f64 / f.elapsed as f64, a.elapsed as f64 / bound.max(1) as f64, mb(a.wasted), mb(f.wasted)
                ));
            }
        }
    }
    println!("\n{:<18} {:<9} {:>9} {:>10} {:>10} {:>7} {:>9} {:>9} {:>9}", "workload", "device", "best", "adaptive", "best ms", "ratio", "to bound", "waste MB", "best's");
    verdicts.iter().for_each(|v| println!("{v}"));
}
