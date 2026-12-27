//! Adaptive lookahead against fixed windows, in virtual time, over many seeds.
//!
//! A seed picks both the data and the jitter. Policies are chosen on `TUNING` only. `HELD_OUT` is for
//! judging them. `STUDY_SET=held-out` selects it.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering::SeqCst};

use parking_lot::Mutex;
use scandal::plan::FieldOrdinal;
use scandal_next::condition::Advice;
use scandal_next::scan::{Config, LinkEstimate, Lookahead, Query, Scan, Wanted};
use vortex_array::ExecutionCtx;
use vortex_array::scalar_fn::builtin::operators::{CompareOperator, FloatOrder};

use crate::driver::*;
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
    memory: usize,
}

pub struct Shape {
    pub files: usize,
    pub groups: usize,
    pub pages: usize,
    pub page_rows: usize,
    pub open: bool,
    pub layout: Layout,
    /// Columns that nothing filters on are one leaf a group, with an index to refine it by.
    pub refine: bool,
    /// Bytes per page of each column.
    pub pads: [u64; 6],
}

pub fn build(
    seed: u64,
    shape: Shape,
    mut cell: impl FnMut(&mut Rng, usize, usize) -> V,
) -> (Table, Toy) {
    let mut rng = Rng::new(seed);
    let group_rows = shape.pages * shape.page_rows;
    let rows = shape.files * shape.groups * group_rows;
    let columns = (0..COLUMNS)
        .map(|f| {
            (0..rows)
                .map(|r| {
                    Some(if f <= P {
                        cell(&mut rng, f, r)
                    } else {
                        any_value(&mut rng, f)
                    })
                })
                .collect()
        })
        .collect();
    let table = Table {
        rows,
        columns,
        null_roots: None,
    };
    let options = Options {
        file_rows: vec![shape.groups * group_rows; shape.files],
        layout: shape.layout,
        open: vec![shape.open; shape.files],
        group_rows,
        even_groups: true,
        columns: std::array::from_fn(|f| ColumnOptions {
            paging: if shape.refine && f != A {
                Paging::Refine
            } else {
                Paging::Pages
            },
            dict: Dict::None,
            null_entry: false,
            superset: false,
            page_rows: shape.page_rows,
            even: true,
            group_zones: if f < LEAVES {
                Place::Resident
            } else {
                Place::Absent
            },
            page_zones: if f < LEAVES {
                Place::Resident
            } else {
                Place::Absent
            },
            pad: shape.pads.get(f).copied().unwrap_or(0),
        }),
        deletes: Place::Absent,
        deletes_on_groups: false,
        delete_one_in: 1,
        sloppy: false,
        bare_root: false,
        null_roots: false,
        twins: false,
    };
    let toy = Toy::write(&table, options, &mut rng);
    (table, toy)
}

pub fn cell(rng: &mut Rng, field: usize, row: usize) -> V {
    match field {
        ID => V::I(id(row)),
        A => V::I(rng.below(1000) as i64),
        B => V::I(rng.below(1_000_000) as i64),
        F => V::F((rng.below(1000) as f64).to_bits()),
        S => V::S("s".into()),
        _ => V::S("payload".into()),
    }
}

fn base(name: &'static str, (table, toy): (Table, Toy)) -> Workload {
    Workload {
        name,
        table,
        toy,
        filter: None,
        top: None,
        projection: (0..6).collect(),
        ordered: false,
        limit: None,
        memory: 1 << 30,
    }
}

/// One batch in a hundred survives the filter, zones exclude none, and the memory holds 62 batches with all their output.
fn wide_filter(seed: u64) -> Vec<Workload> {
    let pads = std::array::from_fn(|field| if field == A { 128 * KB } else { 800 * KB });
    let rare = |rng: &mut Rng, field, row| {
        if field == A {
            V::I(rng.below(5000) as i64)
        } else {
            cell(rng, field, row)
        }
    };
    vec![Workload {
        filter: Some(Pred::Cmp(A, CompareOperator::Eq, V::I(2500))),
        projection: vec![ID, B, F, S, P],
        memory: 256 << 20,
        ..base(
            "wide filter",
            build(
                seed,
                Shape {
                    files: 8,
                    groups: 8,
                    pages: 16,
                    page_rows: 50,
                    open: true,
                    layout: Layout::Exact,
                    refine: false,
                    pads,
                },
                rare,
            ),
        )
    }]
}

/// Zones leave one page of 512, which has the row or, being looked for between two rows, does not.
fn lookup(seed: u64) -> Vec<Workload> {
    [("lookup, found", 0), ("lookup, absent", 1)]
        .map(|(name, off)| {
            let clustered = |rng: &mut Rng, field, row| {
                if field == A {
                    V::I(2 * row as i64)
                } else {
                    cell(rng, field, row)
                }
            };
            let mut pads = [64 * KB; 6];
            pads[P] = 512 * KB;
            Workload {
                filter: Some(Pred::Cmp(
                    A,
                    CompareOperator::Eq,
                    V::I(2 * (10_000 + 25 + 50 * (seed as i64 % 100)) + off),
                )),
                projection: vec![ID, P],
                ..base(
                    name,
                    build(
                        seed,
                        Shape {
                            files: 8,
                            groups: 4,
                            pages: 16,
                            page_rows: 50,
                            open: true,
                            layout: Layout::Exact,
                            refine: false,
                            pads,
                        },
                        clustered,
                    ),
                )
            }
        })
        .into()
}

/// Output columns that can be read whole or by the page. About one page in twenty has a match. Zones
/// exclude two pages in three from the first, and none from the second.
fn refined(seed: u64) -> Vec<Workload> {
    [
        ("parquet-like", 64 * KB, 16, 7),
        ("lance-like", 1024 * KB, 8, 500),
    ]
    .map(|(name, page, pages, value)| {
        let pads = std::array::from_fn(|field| if field == A { 64 * KB } else { page });
        Workload {
            filter: Some(Pred::Cmp(A, CompareOperator::Eq, V::I(value))),
            projection: vec![ID, P],
            ..base(
                name,
                build(
                    seed,
                    Shape {
                        files: 8,
                        groups: 4,
                        pages,
                        page_rows: 50,
                        open: true,
                        layout: Layout::Exact,
                        refine: true,
                        pads,
                    },
                    cell,
                ),
            )
        }
    })
    .into()
}

fn workloads(seed: u64) -> Vec<Workload> {
    let even = [64 * KB; 6];
    let wide = [64 * KB, 64 * KB, 64 * KB, 64 * KB, 64 * KB, 512 * KB];
    let shape = |pads| Shape {
        files: 8,
        groups: 4,
        pages: 16,
        page_rows: 50,
        open: true,
        layout: Layout::Exact,
        refine: false,
        pads,
    };
    vec![
        base("full scan", build(seed, shape(wide), cell)),
        Workload {
            // About one page in twenty has a match.
            filter: Some(Pred::Cmp(A, CompareOperator::Eq, V::I(7))),
            projection: vec![ID, P],
            ..base("selective filter", build(seed, shape(wide), cell))
        },
        Workload {
            filter: Some(Pred::Cmp(A, CompareOperator::Lt, V::I(500))),
            projection: vec![ID, P],
            ordered: true,
            limit: Some(500),
            ..base("ordered limit", build(seed, shape(wide), cell))
        },
        Workload {
            top: Some(20),
            projection: vec![ID, P],
            ..base("tightening top k", build(seed, shape(wide), cell))
        },
        base(
            "many small files",
            build(
                seed,
                Shape {
                    files: 300,
                    groups: 1,
                    pages: 2,
                    page_rows: 50,
                    open: false,
                    layout: Layout::Exact,
                    refine: false,
                    pads: even,
                },
                cell,
            ),
        ),
    ]
}

#[derive(Clone, Copy)]
struct Setting {
    lookahead: Lookahead,
    /// How far the host's estimate of latency and of bandwidth is off. None is a host that only knows
    /// whether the store is local.
    off: Option<(f64, f64)>,
}

impl Setting {
    fn estimate(&self, profile: Profile) -> LinkEstimate {
        let Some((latency, bandwidth)) = self.off else {
            return if profile.latency_ns < 1_000_000 {
                LinkEstimate::LOCAL_DISK
            } else {
                LinkEstimate::OBJECT_STORE
            };
        };
        let bytes_per_s = profile.bytes_per_s.unwrap_or(100_000_000_000);
        LinkEstimate {
            latency_ns: (profile.latency_ns as f64 * latency) as u64,
            bytes_per_s: (bytes_per_s as f64 * bandwidth) as u64,
        }
    }
}

struct Row {
    reads: u64,
    wakes: u64,
    idle: u64,
    elapsed: u64,
    wasted: u64,
    bytes: u64,
    stocks: Stocks,
    stats: scandal_next::scan::Stats,
    max_target: usize,
}

fn measure(w: &Workload, profile: Profile, setting: Setting, seed: u64) -> Result<Row, String> {
    let out = simulate(
        w,
        profile,
        setting.lookahead,
        setting.estimate(profile),
        seed,
        true,
    )?;
    if std::env::var_os("STUDY_PHYSICAL").is_some() {
        let stats = &out.stats;
        println!(
            "\nphysical {seed} {} {} {} {:?} {} {} {}",
            w.name,
            profile.name,
            label(setting.lookahead),
            setting.off,
            stats.reads,
            stats.bytes_read,
            out.elapsed
        );
    }
    Ok(out)
}

fn simulate(
    w: &Workload,
    profile: Profile,
    lookahead: Lookahead,
    link: LinkEstimate,
    seed: u64,
    jitter: bool,
) -> Result<Row, String> {
    let session = scandal::session::new_scan_session();
    let bound = Arc::new(AtomicI64::new(i64::MAX));
    let filter = w
        .filter
        .as_ref()
        .map(|f| f.expr(FloatOrder::TotalOrder).bind(&root_dtype()).unwrap());
    let advice: Vec<_> = w
        .top
        .iter()
        .map(|_| Advice::new(below(B, &bound).bind(&root_dtype()).unwrap()).unwrap())
        .collect();
    let probe = Arc::new(Probe::default());
    let clock = Clock::new(Arc::clone(&probe), false);
    let bell = Bell::new(&clock);
    let plan = w
        .toy
        .plan(
            &probe,
            Costs {
                open_ps_per_byte: 500,
                decode_ps_per_value: 2000,
            },
            &session,
        )
        .unwrap();
    let engine = {
        let query = Query {
            rows: None,
            filter,
            emit: scandal_next::fields::Path::project(
                plan.dtype(),
                w.projection
                    .iter()
                    .map(|&f| FieldOrdinal(f).into())
                    .collect(),
            )
            .unwrap(),
            ordered: w.ordered,
            wanted: w.limit.map_or(Wanted::Candidates(advice), Wanted::First),
        };
        let ring = Arc::clone(&bell);
        let config = Config {
            memory: w.memory,
            lookahead,
            link,
            notify: Arc::new(move || ring.ring()),
            ..Config::new(session.clone())
        };
        Scan::open(plan, query, config).map_err(|e| e.to_string())?
    };
    let rows = Mutex::new(0);
    let mut best: Vec<i64> = vec![];
    let setup = Setup {
        toy: &w.toy,
        probe: Arc::clone(&probe),
        clock,
        bell,
        workers: WORKERS,
        profile,
        step_ns: STEP_NS,
        seed,
        jitter,
        fail: None,
        cancel_at_step: None,
        max_steps: 5_000_000,
        before_step: Box::new(|_| {}),
        on_batch: Box::new(|batch| {
            let (n, columns) = batch_columns(
                &batch.array,
                &w.projection,
                &mut ExecutionCtx::new(session.clone()),
            );
            *rows.lock() += n;
            let Some(k) = w.top else { return };
            for v in columns[0].iter().flatten() {
                best.push(int(w.table.columns[B][((int(v) - 7) / 3) as usize]
                    .as_ref()
                    .unwrap()));
            }
            best.sort_unstable();
            best.truncate(k);
            if best.len() == k {
                bound.store(best[k - 1], SeqCst);
            }
        }),
    };
    let out = run(&engine, setup);
    if let Some(e) = out.error.or(out.fault) {
        return Err(e);
    }
    let want = match (&w.filter, w.limit) {
        (Some(f), limit) => {
            let n = (0..w.table.rows)
                .filter(|&r| f.eval(&w.table, r, FloatOrder::TotalOrder) == Some(true))
                .count();
            limit.map_or(n, |l| n.min(l as usize))
        }
        _ => w.table.rows,
    };
    if w.top.is_none() && *rows.lock() != want {
        return Err(format!("{} rows, not {want}", rows.lock()));
    }
    if let Some(k) = w.top {
        let mut all: Vec<_> = w.table.columns[B]
            .iter()
            .map(|v| int(v.as_ref().unwrap()))
            .collect();
        all.sort_unstable();
        if best != all[..k] {
            return Err(format!("the top {k} are wrong: {best:?}"));
        }
    }
    Ok(Row {
        reads: out.reads,
        wakes: out.wakes,
        idle: out.idle_after_wake,
        elapsed: out.elapsed,
        wasted: out.wasted,
        bytes: out.bytes,
        stocks: out.stocks,
        stats: out.engine,
        max_target: out.max_target,
    })
}

const TUNING: std::ops::RangeInclusive<u64> = 1..=12;
const HELD_OUT: std::ops::RangeInclusive<u64> = 1001..=1024;
/// The gate: at most this many times the elapsed time of the best fixed window.
const GATE: f64 = 1.15;

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(f64::total_cmp);
    (values[(values.len() - 1) / 2] + values[values.len() / 2]) / 2.0
}

fn label(lookahead: Lookahead) -> String {
    match lookahead {
        Lookahead::Adaptive => "adaptive".to_string(),
        Lookahead::Fixed(n) if n < 1 << 20 => format!("{} KB", n >> 10),
        Lookahead::Fixed(n) => format!("{} MB", n >> 20),
    }
}

/// Results by workload, profile, setting and seed.
#[expect(
    clippy::type_complexity,
    reason = "Keep the fixture and its expected values together."
)]
fn sweep(
    workloads: fn(u64) -> Vec<Workload>,
    settings: &[Setting],
    profiles: &[Profile],
) -> (Vec<&'static str>, Vec<Vec<Vec<Vec<Row>>>>) {
    let seeds: Vec<u64> = match std::env::var("STUDY_SET").as_deref() {
        Ok("held-out") => HELD_OUT.collect(),
        Ok(other) if other != "tuning" => panic!("STUDY_SET is tuning or held-out, not {other}"),
        _ => TUNING.collect(),
    };
    println!("seeds {seeds:?}");
    let next = AtomicUsize::new(0);
    let results: Vec<Mutex<Option<Vec<Vec<Vec<Row>>>>>> =
        seeds.iter().map(|_| Mutex::new(None)).collect();
    std::thread::scope(|scope| {
        for _ in 0..seeds.len().min(12) {
            scope.spawn(|| {
                let mut at;
                while let Some(&seed) = seeds.get({
                    at = next.fetch_add(1, SeqCst);
                    at
                }) {
                    let rows = workloads(seed)
                        .iter()
                        .map(|w| {
                            profiles
                                .iter()
                                .map(|profile| {
                                    settings
                                        .iter()
                                        .map(|setting| {
                                            measure(w, *profile, *setting, seed).unwrap_or_else(
                                                |e| {
                                                    panic!(
                                                        "{} on {} with seed {seed}: {e}",
                                                        w.name, profile.name
                                                    )
                                                },
                                            )
                                        })
                                        .collect()
                                })
                                .collect()
                        })
                        .collect();
                    *results[at].lock() = Some(rows);
                }
            });
        }
    });
    let mut by_seed: Vec<_> = results
        .into_iter()
        .map(|r| r.into_inner().unwrap().into_iter())
        .collect();
    let names: Vec<_> = workloads(1).iter().map(|w| w.name).collect();
    let cells = names
        .iter()
        .map(|_| {
            // By seed, profile and setting, turned into by profile, setting and seed.
            let mut seeds: Vec<_> = by_seed
                .iter_mut()
                .map(|rows| rows.next().unwrap().into_iter())
                .collect();
            profiles
                .iter()
                .map(|_| {
                    let mut seeds: Vec<_> = seeds
                        .iter_mut()
                        .map(|rows| rows.next().unwrap().into_iter())
                        .collect();
                    settings
                        .iter()
                        .map(|_| seeds.iter_mut().map(|rows| rows.next().unwrap()).collect())
                        .collect()
                })
                .collect()
        })
        .collect();
    (names, cells)
}

/// The bandwidth changes about a third of the way through.
#[test]
#[ignore = "prints a table"]
fn changing_link_study() {
    let [_, nvme, object, _] = PROFILES;
    let links = [
        Profile {
            name: "nvme/10",
            change: Some((6_000_000, 300_000_000)),
            ..nvme
        },
        Profile {
            name: "object/10",
            change: Some((80_000_000, 100_000_000)),
            ..object
        },
        Profile {
            name: "object/50",
            change: Some((80_000_000, 20_000_000)),
            ..object
        },
        Profile {
            name: "nvme x10",
            bytes_per_s: Some(300_000_000),
            change: Some((40_000_000, 3_000_000_000)),
            ..nvme
        },
        Profile {
            name: "object x10",
            bytes_per_s: Some(100_000_000),
            change: Some((300_000_000, 1_000_000_000)),
            ..object
        },
    ];
    compare(
        workloads,
        &links,
        &[("preset", None), ("correct", Some((1.0, 1.0)))],
    );
}

/// The best fixed window is one window for all seeds of a cell, the one with the least total time.
/// Ratios to it are the median and the worst over the seeds.
#[test]
#[ignore = "prints a table"]
fn lookahead_study() {
    let estimates = [
        ("preset", None),
        ("correct", Some((1.0, 1.0))),
        ("latency x10", Some((10.0, 1.0))),
        ("latency /10", Some((0.1, 1.0))),
        ("bytes/s x10", Some((1.0, 10.0))),
        ("bytes/s /10", Some((1.0, 0.1))),
    ];
    compare(workloads, &PROFILES, &estimates);
}

#[test]
#[ignore = "prints a table"]
fn wide_filter_study() {
    compare(
        wide_filter,
        &PROFILES[1..],
        &[("correct", Some((1.0, 1.0)))],
    )
}

#[test]
#[ignore = "prints a table"]
fn lookup_study() {
    compare(lookup, &PROFILES[1..], &[("correct", Some((1.0, 1.0)))])
}

#[test]
#[ignore = "prints a table"]
fn refined_study() {
    compare(refined, &PROFILES[1..], &[("correct", Some((1.0, 1.0)))])
}

fn compare(
    workloads: fn(u64) -> Vec<Workload>,
    links: &[Profile],
    estimates: &[(&str, Option<(f64, f64)>)],
) {
    let short = std::env::var_os("STUDY_ADAPTIVE").is_some();
    let estimates = if short {
        &estimates[..estimates.len().min(2)]
    } else {
        estimates
    };
    let adaptive: Vec<_> = estimates
        .iter()
        .map(|&(_, off)| Setting {
            lookahead: Lookahead::Adaptive,
            off,
        })
        .collect();
    // Windows of another build may serve for this one, seed by seed.
    let windows = if short { 1 } else { 7 };
    let fixed: Vec<_> = (0..windows)
        .map(|i| Setting {
            lookahead: Lookahead::Fixed(64 << 10 << (2 * i)),
            off: Some((1.0, 1.0)),
        })
        .collect();
    let settings: Vec<_> = adaptive.iter().chain(&fixed).copied().collect();
    let (names, cells) = sweep(workloads, &settings, links);
    print!(
        "{:<18} {:<10} {:>7} {:>9}",
        "workload", "device", "window", "best ms"
    );
    estimates
        .iter()
        .for_each(|(name, _)| print!(" | {name:>11}    "));
    println!(" | waste MB, best's, then each");
    // To compare builds seed by seed.
    if let Ok(path) = std::env::var("STUDY_RAW") {
        let mut raw = String::new();
        for (name, profiles) in names.iter().zip(&cells) {
            for (profile, rows) in links.iter().zip(profiles) {
                for (i, rows) in rows.iter().enumerate() {
                    let setting = estimates.get(i).map_or_else(
                        || label(settings[i].lookahead),
                        |(name, _)| (*name).to_string(),
                    );
                    for (
                        seed,
                        Row {
                            elapsed,
                            wasted,
                            bytes,
                            stocks: s,
                            reads,
                            wakes,
                            idle,
                            ..
                        },
                    ) in rows.iter().enumerate()
                    {
                        raw += &format!(
                            "{name},{},{setting},{seed},{elapsed},{wasted},{bytes},{},{},{},{},{},{},{},{reads},{wakes},{idle}\n",
                            profile.name,
                            s.idle,
                            s.idle_unread,
                            s.idle_queued,
                            s.idle_unread_queued,
                            s.most_queued,
                            s.most_unread,
                            s.most_ready
                        );
                    }
                }
            }
        }
        std::fs::write(path, raw).unwrap();
    }
    let mut passes = vec![(0, 0); estimates.len()];
    for (name, profiles) in names.iter().zip(&cells) {
        for (profile, rows) in links.iter().zip(profiles) {
            let (adaptive, fixed) = rows.split_at(estimates.len());
            let best = (0..fixed.len())
                .min_by_key(|&i| fixed[i].iter().map(|r| r.elapsed).sum::<u64>())
                .unwrap();
            let mid = |rows: &[Row], value: fn(&Row) -> u64| {
                median(rows.iter().map(|r| value(r) as f64 / 1e6).collect())
            };
            print!(
                "{:<18} {:<10} {:>7} {:>9.2}",
                name,
                profile.name,
                label(settings[estimates.len() + best].lookahead),
                mid(&fixed[best], |r| r.elapsed)
            );
            for (rows, passes) in adaptive.iter().zip(&mut passes) {
                let ratios: Vec<_> = rows
                    .iter()
                    .zip(&fixed[best])
                    .map(|(a, f)| a.elapsed as f64 / f.elapsed as f64)
                    .collect();
                let worst = ratios.iter().copied().fold(0.0, f64::max);
                let over = ratios.iter().filter(|r| **r > GATE).count();
                let median = median(ratios);
                print!(" | {median:>4.2} {worst:>4.2} {over:>2}   ");
                passes.0 += usize::from(median <= GATE);
                passes.1 += usize::from(worst <= GATE);
            }
            print!(" | {:.1},", mid(&fixed[best], |r| r.wasted));
            adaptive
                .iter()
                .for_each(|rows| print!(" {:.1}", mid(rows, |r| r.wasted)));
            println!();
        }
    }
    for ((name, _), (median, worst)) in estimates.iter().zip(passes) {
        println!(
            "{name}: {median} of {} cells within {GATE} by median, {worst} by worst seed",
            names.len() * links.len()
        );
    }
}

/// Hold the preset, data and CPU cost constant. No jitter so the true delay is known.
#[test]
#[ignore = "prints a table"]
fn link_study() {
    let disk = PROFILES[1];
    let preset = LinkEstimate::LOCAL_DISK;
    let rates = [
        30_000_000,
        300_000_000,
        3_000_000_000,
        30_000_000_000,
        300_000_000_000,
    ];
    let delays = [1_000, 10_000, 100_000, 1_000_000, 10_000_000];
    println!(
        "table,delay_ns,Bps,change_ns,new_Bps,estimate_ns,estimate_Bps,target,max_target,peak,ns,reads,bytes,fixed,fixed_ns,fixed_peak"
    );
    for (name, files, concurrency) in [("full", 64, disk.concurrency), ("small", 2, 2)] {
        let shape = Shape {
            files,
            groups: 1,
            pages: 4,
            page_rows: 8,
            open: true,
            layout: Layout::Exact,
            refine: false,
            pads: [64 * KB; 6],
        };
        let w = Workload {
            memory: 64 << 20,
            ..base(name, build(1, shape, cell))
        };
        let report = |delay, rate, change| {
            let profile = Profile {
                latency_ns: delay,
                bytes_per_s: Some(rate),
                concurrency,
                change,
                ..disk
            };
            let run = |window| simulate(&w, profile, window, preset, 1, false).unwrap();
            let row = run(Lookahead::Adaptive);
            let (window, best) = (0..7)
                .map(|i| {
                    let bytes = 64 << 10 << (2 * i);
                    (bytes, run(Lookahead::Fixed(bytes)))
                })
                .min_by_key(|(_, r)| r.elapsed)
                .unwrap();
            let s = row.stats;
            let (at, after) = change.unwrap_or_default();
            println!(
                "{name},{delay},{rate},{at},{after},{},{},{},{},{},{},{},{},{window},{},{}",
                s.link_latency_ns,
                s.link_bytes_per_s,
                s.lookahead_target,
                row.max_target,
                s.peak_bytes,
                row.elapsed,
                s.reads,
                row.bytes,
                best.elapsed,
                best.stats.peak_bytes
            );
        };
        for delay in delays {
            for rate in rates {
                report(delay, rate, None);
            }
        }
        if files > 2 {
            // Switch after about half the payload (48 MiB) could have crossed the pipe.
            for (from, to) in [(rates[2], rates[0]), (rates[0], rates[2])] {
                report(
                    preset.latency_ns,
                    from,
                    Some(((48 << 20) * 1_000_000_000 / from, to)),
                );
            }
        }
    }
}
