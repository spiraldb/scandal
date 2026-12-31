//! Random scans against a brute-force answer.

#[path = "../support/shards.rs"]
mod shards;

use rustc_hash::FxHashMap as HashMap;
use std::collections::BTreeMap;
use std::fmt::Write;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, LazyLock, mpsc};
use std::time::Duration;

use parking_lot::Mutex;
use scandal::condition::{Advice, Conditions};
use scandal::plan::Emit;
use scandal::scan::{Config, LinkEstimate, Query, Scan, Wanted};
use vortex_array::ExecutionCtx;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::NumericOperator;
use vortex_array::scalar_fn::builtin::operators::{CompareOperator, FloatOrder};
use vortex_expr::{Expression, and, binary, lit, pack};
use vortex_functions::expr::dynamic;

use crate::driver::*;
use crate::naive::Naive;
use crate::table::*;
use crate::threads;
use crate::toy::*;

const UNSET: i64 = i64::MIN;

/// The advice `field op bound`, where the bound tightens and is absent at first.
#[derive(Clone, Debug)]
struct Dynamic {
    field: usize,
    less: bool,
    /// Step number and new bound.
    steps: Vec<(u64, i64)>,
}

#[derive(Debug)]
struct Case {
    seed: u64,
    options: Options,
    floats: FloatOrder,
    filter: Vec<Pred>,
    dynamic: Option<Dynamic>,
    projection: Vec<usize>,
    increment: i64,
    ordered: bool,
    limit: Option<u64>,
    workers: usize,
    memory: usize,
    /// Right or wrong, it must not change the answer.
    link: LinkEstimate,
    profile: Profile,
    jitter: bool,
    fail: bool,
    cancel_at_step: Option<u64>,
    /// Of four spans, how many the host has in memory.
    lent: u64,
}

/// What runs a case.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Host {
    /// The simulator, and [`Naive`] in place of the scan.
    Naive,
    Deterministic,
    Threads,
}

pub fn random_options(rng: &mut Rng, rows: usize) -> Options {
    let mut file_rows = vec![];
    let mut left = rows;
    let most = rng.pick(&[1, 1, 3, 12]);
    while file_rows.len() + 1 < most && left > 0 {
        let n = rng.below(left + 1);
        file_rows.push(n);
        left -= n;
    }
    file_rows.push(left);
    let all_open = rng.one_in(3);
    let places = [Place::Absent, Place::Resident, Place::Read];
    let uniform = rng.one_in(3);
    let zones = (rng.pick(&places), rng.pick(&places));
    // Statistics of the booleans say nothing about the struct.
    let place = |field: usize, place| if field < LEAVES { place } else { Place::Absent };
    let mut column = |field: usize| ColumnOptions {
        paging: rng.pick(&[
            Paging::Pages,
            Paging::Pages,
            Paging::Refine,
            Paging::Refine,
            Paging::Whole,
        ]),
        dict: if field == ID {
            Dict::None
        } else {
            rng.pick(&[Dict::None, Dict::Shared, Dict::Mixed, Dict::Nested])
        },
        null_entry: field < LEAVES && rng.one_in(4),
        superset: rng.one_in(3),
        page_rows: rng.pick(&[1, 7, 30, 100]).max(rows / 200),
        even: rng.one_in(2),
        group_zones: place(field, if uniform { zones.0 } else { rng.pick(&places) }),
        page_zones: place(field, if uniform { zones.1 } else { rng.pick(&places) }),
        pad: rng.pick(&[0, 0, 500, 100_000, 300_000]),
    };
    Options {
        columns: std::array::from_fn(&mut column),
        open: file_rows
            .iter()
            .map(|_| all_open || rng.one_in(3))
            .collect(),
        file_rows,
        layout: Layout::Exact,
        group_rows: rng.pick(&[20, 100, 500, rows.max(1)]),
        even_groups: rng.one_in(2),
        deletes: rng.pick(&[Place::Absent, Place::Absent, Place::Resident, Place::Read]),
        deletes_on_groups: rng.one_in(2),
        delete_one_in: if rng.one_in(10) {
            1
        } else {
            rng.pick(&[3, 50])
        },
        sloppy: rng.one_in(2),
        bare_root: rng.one_in(2),
        null_roots: false,
        twins: rng.one_in(2),
    }
}

fn log_uniform(rng: &mut Rng, max_bits: usize) -> u64 {
    let bits = rng.below(max_bits + 1);
    1 + rng.next() % (1 << bits)
}

impl Case {
    /// Also what a query sees of the toy.
    fn random(seed: u64, host: Host) -> (Self, Table, Toy) {
        Self::from_choices(seed, host, &[])
    }

    fn from_choices(seed: u64, host: Host, input: &[u8]) -> (Self, Table, Toy) {
        let mut rng = Rng::new(seed);
        rng.choices = Vec::from(input).into_iter();
        let rows = if Rng::new(seed ^ 0x51ae).one_in(256) {
            1 << rng.pick(&[13, 15, 17])
        } else if rng.one_in(20) {
            rng.below(2)
        } else {
            rng.pick(&[50, 300, 300, 1000, 1000, 2000])
        };
        let mut table = Table::random(&mut rng, rows);
        let mut options = random_options(&mut rng, rows);
        if rng.one_in(4) {
            options.columns.iter_mut().for_each(|c| c.dict = Dict::None);
        }
        // From a source of its own, so that a seed means the same as without it.
        let mut files = Rng::new(seed ^ 0xF11E);
        options.layout = files.pick(&[
            Layout::Exact,
            Layout::AtMost,
            Layout::Directory { catalog: false },
            Layout::Directory { catalog: true },
        ]);
        if files.one_in(4) {
            // Many files, and some of them empty.
            let mut ends: Vec<_> = (0..files.below(40))
                .map(|_| files.below(rows + 1))
                .chain([rows])
                .collect();
            ends.sort_unstable();
            let mut start = 0;
            options.file_rows = ends
                .into_iter()
                .map(|end| end - std::mem::replace(&mut start, end))
                .collect();
            options.open = options.file_rows.iter().map(|_| files.one_in(4)).collect();
        }
        if host == Host::Naive {
            // It walks the whole plan after every round trip.
            options.group_rows = options.group_rows.max(rows / 1000);
        }
        // Mostly conditions that leave some rows.
        let floats = rng.pick(&FLOAT_ORDERS);
        let mut live: Vec<_> = (0..rows).collect();
        let mut filter = vec![];
        for _ in 0..rng.pick(&[0, 1, 1, 2, 3]) {
            for attempt in 0..6 {
                let pred = Pred::random(&mut rng, 2);
                let left: Vec<_> = live
                    .iter()
                    .copied()
                    .filter(|&r| pred.eval(&table, r, floats) == Some(true))
                    .collect();
                if !left.is_empty() || attempt == 5 {
                    live = left;
                    filter.push(pred);
                    break;
                }
            }
        }
        if rng.one_in(4) {
            let by = rng.pick(&[A, X]);
            let guard = match rng.below(3) {
                0 => Pred::Cmp(by, CompareOperator::NotEq, V::I(0)),
                1 => Pred::Cmp(by, CompareOperator::Gt, V::I(rng.below(4) as i64)),
                _ => Pred::Not(Box::new(Pred::Cmp(by, CompareOperator::Eq, V::I(0)))),
            };
            let at = rng.below(filter.len() + 1);
            filter.insert(at, guard);
            let after = at + 1 + rng.below(filter.len() - at);
            filter.insert(after, Pred::Div(by, rng.pick(&OPS), rng.below(13) as i64));
        }
        let dynamic = rng.one_in(3).then(|| {
            let less = rng.one_in(2);
            let (mut step, mut bound) = (0, if less { 110 } else { -10 });
            let steps = (0..1 + rng.below(6))
                .map(|_| {
                    step += log_uniform(&mut rng, 7) - 1;
                    let by = 1 + rng.below(25) as i64;
                    bound += if less { -by } else { by };
                    (step, bound)
                })
                .collect();
            Dynamic {
                field: rng.pick(&[A, B, B, X, Z, QZ]),
                less,
                steps,
            }
        });
        let limit = (dynamic.is_none() && rng.one_in(3)).then(|| {
            if rng.one_in(10) {
                0
            } else {
                log_uniform(&mut rng, 11)
            }
        });
        let mut projection: Vec<_> = (0..FIELDS).filter(|_| rng.one_in(3)).collect();
        for i in (1..projection.len()).rev() {
            projection.swap(i, rng.below(i + 1));
        }
        // The scan does not take a nullable root yet, so only the proofs are checked with one. Nothing
        // tells its rows apart, so there is no choice among them.
        options.null_roots =
            host == Host::Naive && dynamic.is_none() && limit.is_none() && seed.is_multiple_of(3);
        projection.retain(|&f| f != ID || !options.null_roots);
        let case = Self {
            seed,
            floats,
            dynamic,
            projection,
            increment: if host == Host::Naive {
                0
            } else {
                Rng::new(seed ^ 0x931).below(8) as i64
            },
            filter,
            ordered: rng.one_in(2),
            limit,
            workers: 1 + rng.below(8),
            memory: rng.pick(&[1, 1 << 12, 1 << 16, 1 << 20, 1 << 30]),
            link: Rng::new(seed ^ 0x117C).pick(&[
                LinkEstimate::LOCAL_DISK,
                LinkEstimate::OBJECT_STORE,
                LinkEstimate {
                    latency_ns: 0,
                    bytes_per_s: 0,
                },
            ]),
            profile: rng.pick(&PROFILES),
            jitter: rng.one_in(2),
            fail: rng.one_in(8),
            cancel_at_step: rng.one_in(10).then(|| log_uniform(&mut rng, 8)),
            lent: if host == Host::Naive {
                0
            } else {
                Rng::new(seed ^ 0x1E27).pick(&[0, 0, 0, 1, 3, 4])
            },
            options,
        };
        let toy = Toy::write(&table, case.options.clone(), &mut rng);
        table.null_roots = toy.null_roots.clone();
        (case, table, toy)
    }

    fn summary(&self) -> String {
        format!(
            "{:?} {}{}{}{}{}{}lent={}/4 workers={} memory={} {}",
            self.options.layout,
            if self.ordered {
                "ordered "
            } else {
                "unordered "
            },
            self.limit.map_or(String::new(), |l| format!("limit={l} ")),
            if self.dynamic.is_some() {
                "dynamic "
            } else {
                ""
            },
            if self.fail { "fail " } else { "" },
            if self.cancel_at_step.is_some() {
                "cancel "
            } else {
                ""
            },
            if self.options.deletes != Place::Absent {
                "deletes "
            } else {
                ""
            },
            self.lent,
            self.workers,
            self.memory,
            self.profile.name,
        )
    }

    fn eligible(&self, table: &Table, toy: &Toy) -> Vec<bool> {
        (0..table.rows)
            .map(|r| {
                !toy.deleted[r]
                    && self
                        .filter
                        .iter()
                        .all(|p| p.eval(table, r, self.floats) == Some(true))
            })
            .collect()
    }

    /// Meets the bound that was in force at the end.
    fn final_bound(&self, table: &Table, row: usize, bound: i64) -> bool {
        let Some(d) = &self.dynamic else { return true };
        let Some(v) = &table.value(d.field, row) else {
            return bound == UNSET;
        };
        bound == UNSET
            || if d.less {
                int(v) < bound
            } else {
                int(v) > bound
            }
    }
}

fn dynamic_expr(field: usize, less: bool, bound: &Arc<AtomicI64>) -> Expression {
    let bound = Arc::clone(bound);
    dynamic(
        if less {
            CompareOperator::Lt
        } else {
            CompareOperator::Gt
        },
        move || {
            let v = bound.load(SeqCst);
            (v != UNSET).then(|| v.into())
        },
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        field_expr(field),
    )
}

/// Tightening less-than bound for other modules.
pub fn below(field: usize, bound: &Arc<AtomicI64>) -> Expression {
    dynamic_expr(field, true, bound)
}

pub struct Report {
    outcome: Outcome,
    expected: usize,
    lent: bool,
    twins: bool,
}

fn run_case(seed: u64, host: Host) -> Report {
    run_input(Case::random(seed, host), host, |_| {})
}

fn run_input(
    (mut case, table, toy): (Case, Table, Toy),
    host: Host,
    inject: impl FnOnce(&mut Outcome),
) -> Report {
    // Finalize the projection after applying the host's limit. When a scan
    // may choose among rows, the oracle needs their identities.
    if (case.dynamic.is_some() || case.limit.is_some()) && !case.projection.contains(&ID) {
        case.projection.push(ID);
    }
    let seed = case.seed;
    let toy = Arc::new(toy);
    let session = scandal::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let bound = Arc::new(AtomicI64::new(UNSET));
    let expr = case.filter.iter().map(|p| p.expr(case.floats)).reduce(and);
    let filter = expr.as_ref().map(|f| f.bind(&toy.dtype()).unwrap());
    let advice: Vec<_> = case
        .dynamic
        .iter()
        .map(|d| {
            Advice::new(
                dynamic_expr(d.field, d.less, &bound)
                    .bind(&toy.dtype())
                    .unwrap(),
            )
            .unwrap()
        })
        .collect();

    let probe = Arc::new(Probe::default());
    let clock = Clock::new(Arc::clone(&probe), host == Host::Threads);
    let bell = Bell::new(&clock);
    let ring = Arc::clone(&bell);
    let notify = Arc::new(move || ring.ring());
    let costs = Costs {
        open_ps_per_byte: 500,
        decode_ps_per_value: 2000,
    };
    let plan = toy.plan(&probe, costs, &session).unwrap();
    // Fail a byte at a place that scans tend to visit.
    let mut rng = Rng::new(seed ^ 0xFA11);
    let fail = case.fail.then(|| {
        let object = rng.below(toy.objects.len());
        let len = toy.objects[object].len();
        let at = if rng.one_in(3) {
            len - 1
        } else {
            rng.next() % len
        };
        (object as u32, at)
    });

    let engine: Box<dyn ScanSource> = if host != Host::Naive {
        let entries = case.projection.iter().map(|&field| {
            let mut expr = field_expr(field);
            if case.increment != 0 && matches!(field, A | B | X | Z | QZ) {
                expr = binary(NumericOperator::Add, expr, lit(case.increment));
            }
            (name(field), expr)
        });
        let project = pack(entries, Nullability::NonNullable)
            .bind(plan.dtype())
            .unwrap();
        let query = |filter| Query {
            rows: None,
            filter,
            emit: Emit::Project(project.clone()),
            ordered: case.ordered,
            wanted: case
                .limit
                .map_or_else(|| Wanted::Candidates(advice.clone()), Wanted::First),
        };
        #[cfg(feature = "audit")]
        let (device, lent) = (Arc::clone(&toy), case.lent);
        let config = Config {
            reader: notify.clone(),
            workers: case.workers,
            objects: (0..toy.objects.len())
                .map(|i| scandal::plan::Object {
                    name: i.to_le_bytes().to_vec(),
                    revision: vec![],
                })
                .collect(),
            memory: case.memory,
            link: case.link,
            #[cfg(feature = "audit")]
            resident: (lent > 0).then_some(Arc::new(move |span| {
                (Rng::new(u64::from(span.object) << 40 ^ span.offset).next() % 4 < lent)
                    .then(|| device.device(span))
            })),
            notify,
            ..Config::new(session.clone())
        };
        if let Some(expr) = expr.filter(|_| rng.one_in(4)) {
            let wrong = expr.bind(&reordered(&mut rng)).unwrap();
            assert!(
                Scan::open(
                    plan.clone(),
                    query(Some(wrong)),
                    Config {
                        ..Config::new(session.clone())
                    }
                )
                .is_err(),
                "accepted reordered schema"
            );
        }
        Box::new(Scan::open(plan, query(filter), config).unwrap())
    } else {
        let conditions = Conditions::compile(&toy.dtype(), filter.as_ref(), &advice).unwrap();
        Box::new(Naive::new(
            plan,
            conditions,
            case.projection.clone(),
            case.limit,
            toy.null_roots.clone(),
            seed.is_multiple_of(2),
            (notify, session.clone()),
        ))
    };
    let mut tighten = case.dynamic.iter().flat_map(|d| d.steps.clone()).peekable();
    let live = Arc::clone(&bound);
    let setup = Setup {
        toy: &toy,
        probe: Arc::clone(&probe),
        clock,
        bell,
        workers: case.workers,
        profile: case.profile,
        step_ns: 1000,
        seed,
        jitter: case.jitter,
        fail,
        cancel_at_step: case.cancel_at_step,
        max_steps: 300_000,
        before_step: Box::new(move |step| {
            while let Some((_, to)) = tighten.next_if(|(at, _)| *at <= step) {
                live.store(to, SeqCst);
            }
        }),
        on_batch: Box::new(|_| {}),
    };
    let mut outcome = if host == Host::Threads {
        threads::run(&*engine, setup)
    } else {
        run(&*engine, setup)
    };
    inject(&mut outcome);
    let bound = bound.load(SeqCst);
    let expected = check(&case, host, &table, &toy, &probe, &outcome, bound, &mut ctx);
    Report {
        outcome,
        expected,
        lent: case.lent > 0,
        twins: case.options.twins,
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Keep the inputs to a single turn explicit."
)]
fn check(
    case: &Case,
    host: Host,
    table: &Table,
    toy: &Toy,
    _probe: &Probe,
    out: &Outcome,
    bound: i64,
    ctx: &mut ExecutionCtx,
) -> usize {
    if let Some(fault) = &out.fault {
        panic!("{fault}");
    }
    let eligible = case.eligible(table, toy);
    let all: Vec<_> = (0..table.rows).filter(|&r| eligible[r]).collect();
    assert_eq!(out.reads_after_cancel, 0, "reads issued after cancel");
    if matches!(host, Host::Deterministic | Host::Threads) {
        // Scan counters record issues, including late and failed reads.
        assert_eq!(
            (out.engine.reads, out.engine.bytes_read),
            (out.reads, out.bytes)
        );
    }
    if let Some(error) = &out.error {
        assert!(out.reads_failed > 0, "unexpected error: {error}");
        assert!(error.contains("injected"), "the wrong error: {error}");
    }

    // Everything delivered must be right, even before an error or cancellation.
    let mut got: Vec<Vec<Option<V>>> = vec![];
    let (mut last_start, mut starts) = (0, vec![]);
    for (at, batch) in out.batches.iter().enumerate() {
        assert_eq!(batch.sequence, at as u64, "batch sequence");
        let (n, columns) = batch_columns(&batch.array, &case.projection, ctx);
        assert!(
            !case.ordered || batch.start >= last_start,
            "batch starts go back"
        );
        last_start = batch.start;
        if n > 0 {
            starts.push((got.len(), toy.row(batch.start)));
        }
        got.extend((0..n).map(|i| columns.iter().map(|c| c[i].clone()).collect()));
    }
    let want = |row: usize| -> Vec<_> {
        case.projection
            .iter()
            .map(|&f| match table.value(f, row) {
                Some(V::I(i)) if f != ID => Some(V::I(i + case.increment)),
                value => value,
            })
            .collect()
    };
    let complete = out.error.is_none() && !out.cancelled;
    let limit = case.limit.map_or(usize::MAX, |l| l as usize);
    assert!(
        got.len() <= limit,
        "{} rows over the limit {limit}",
        got.len()
    );

    if let Some(at) = case.projection.iter().position(|&f| f == ID) {
        let rows: Vec<_> = got
            .iter()
            .map(|row| {
                let v = int(row[at].as_ref().expect("an id"));
                let r = ((v - 7) / 3) as usize;
                assert!(id(r) == v && r < table.rows, "id {v} is not in the table");
                assert_eq!(*row, want(r), "contents of row {r}");
                assert!(eligible[r], "row {r} should not be output");
                r
            })
            .collect();
        for (at, start) in starts {
            assert!(
                rows.get(at).is_none_or(|row| start <= *row),
                "a batch starts at row {start}, after its first one"
            );
        }
        if case.ordered {
            assert!(rows.is_sorted(), "out of order");
        }
        let mut seen = rows.clone();
        seen.sort_unstable();
        assert!(
            seen.windows(2).all(|w| w[0] != w[1]),
            "a row was output twice"
        );
        let required = all
            .iter()
            .copied()
            .filter(|&r| case.final_bound(table, r, bound));
        // A full ordered limit answers for the rows up to its last one, an unordered one for none.
        let until = match rows.last() {
            _ if rows.len() < limit => usize::MAX,
            Some(&last) if case.ordered => last,
            _ => 0,
        };
        if complete {
            for r in required.take_while(|&r| r < until) {
                assert!(
                    seen.binary_search(&r).is_ok(),
                    "row {r} is missing ({} of {} rows)",
                    rows.len(),
                    all.len()
                );
            }
        } else if case.ordered && case.dynamic.is_none() {
            assert!(all.starts_with(&rows), "not a prefix");
        }
    } else {
        // No limit and no dynamic condition.
        let mut expected: Vec<_> = all.iter().map(|&r| want(r)).collect();
        if case.ordered {
            assert!(
                expected.starts_with(&got),
                "ordered rows differ ({} for {})",
                got.len(),
                expected.len()
            );
        } else {
            got.sort_unstable();
            expected.sort_unstable();
            // Each row delivered uses up one that was expected.
            let mut left = expected.iter();
            assert!(
                got.iter().all(|row| left.any(|r| r == row)),
                "unordered rows differ"
            );
        }
        if complete {
            assert_eq!(got.len(), expected.len(), "row count");
        }
    }
    all.len()
}

static PANICS: LazyLock<Mutex<HashMap<String, String>>> = LazyLock::new(Default::default);

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |v| v.parse().expect(name))
}

/// On its own thread, so that a step that never returns is reported too.
fn one_case(seed: u64, host: Host) -> Result<Report, String> {
    let (tx, rx) = mpsc::channel();
    let name = format!("case-{seed}-{host:?}");
    std::thread::Builder::new()
        .name(name.clone())
        .spawn(move || {
            let _ =
                tx.send(catch_unwind(AssertUnwindSafe(|| run_case(seed, host))).map_err(|_| ()));
        })
        .unwrap();
    // The naive host resolves the whole plan again in every step.
    let seconds = if host == Host::Naive { 300 } else { 60 };
    match rx.recv_timeout(Duration::from_secs(seconds)) {
        Ok(Ok(report)) => Ok(report),
        Ok(Err(())) => Err(PANICS.lock().remove(&name).unwrap_or_default()),
        Err(_) => Err(format!("no result within {seconds} s")),
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "The simulator chooses the number of independent test runners."
)]
fn run_cases(host: Host, default: u64) {
    let (start, count) = (env("SIM_SEED", 0), env("SIM_CASES", default));
    let quiet = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let thread = std::thread::current();
        let name = thread.name().unwrap_or("");
        if name.starts_with("case-") {
            PANICS
                .lock()
                .insert(name.into(), info.to_string().replace('\n', " "));
        } else {
            quiet(info);
        }
    }));
    let mut failures: BTreeMap<String, Vec<(u64, String)>> = BTreeMap::new();
    let mut totals = [0_u64; 14];
    let (mut reread, mut reparsed) = (vec![], vec![]);
    // Cases are independent, so running several at once does not change any of them.
    let next = AtomicU64::new(start);
    let results = Mutex::new(BTreeMap::new());
    std::thread::scope(|scope| {
        for _ in 0..std::thread::available_parallelism().map_or(1, |n| n.get().min(16)) {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, SeqCst);
                    if seed >= start + count {
                        break;
                    }
                    let result = one_case(seed, host);
                    results.lock().insert(seed, result);
                }
            });
        }
    });
    for (seed, result) in results.into_inner() {
        let error = match result {
            Ok(report) => {
                let out = report.outcome;
                let empty = report.expected == 0;
                let add = [
                    1,
                    out.error.is_some().into(),
                    out.cancelled.into(),
                    empty.into(),
                    out.reads_failed.min(1),
                    out.reads,
                    out.steps,
                    out.empty,
                    out.woken,
                    out.bytes,
                    out.elapsed,
                    out.cpu,
                    out.wakes,
                    out.idle_after_wake,
                ];
                totals.iter_mut().zip(add).for_each(|(t, x)| *t += x);
                if out.reparsed > 0 {
                    reparsed.push((seed, out.reparsed));
                }
                if out.reread > 0 {
                    reread.push((seed, out.reread));
                }
                continue;
            }
            Err(error) => error,
        };
        // Group by the text up to the first digit after the location.
        let text = error.split_once(": ").map_or(&*error, |x| x.1);
        let at = error
            .split_whitespace()
            .find(|w| w.contains(".rs:"))
            .unwrap_or("");
        let key = format!(
            "{at} {}",
            text.chars()
                .take_while(|c| !c.is_ascii_digit())
                .take(120)
                .collect::<String>()
        );
        failures.entry(key).or_default().push((seed, error));
    }
    let [
        ok,
        errors,
        cancelled,
        empty,
        failed,
        reads,
        steps,
        idle,
        woken,
        bytes,
        elapsed,
        cpu,
        wakes,
        after_wake,
    ] = totals;
    println!(
        "{ok} of {count} cases passed: {errors} with an error, {failed} with a failed read, {cancelled} cancelled, {empty} with no eligible row; {reads} reads, {steps} steps, {idle} of them empty, {woken} wakes"
    );
    if host == Host::Deterministic {
        println!(
            "{bytes} bytes, {elapsed} ns elapsed, {cpu} ns CPU, {after_wake} idle steps after {wakes} resumes"
        );
    }
    println!(
        "bytes read twice in {} cases, first {:?}",
        reread.len(),
        reread.iter().take(5).collect::<Vec<_>>()
    );
    println!(
        "metadata parsed twice in {} cases, first {:?}",
        reparsed.len(),
        reparsed.iter().take(5).collect::<Vec<_>>()
    );
    if failures.is_empty() {
        return;
    }
    let mut text = String::new();
    for (key, cases) in &failures {
        let seeds: Vec<_> = cases.iter().map(|c| c.0).collect();
        let (seed, error) = &cases[0];
        writeln!(
            text,
            "{} x {key}\n    seeds {seeds:?}\n    {}\n    {error}",
            cases.len(),
            Case::random(*seed, host).0.summary()
        )
        .unwrap();
    }
    if count == 1 {
        writeln!(text, "{:#?}", Case::random(start, host).0).unwrap();
    }
    panic!("{} of {count} cases failed\n{text}", count - ok);
}

/// The toy, the simulator and this oracle, without the real scan.
#[test]
fn naive_reader_matches() {
    run_cases(Host::Naive, 300);
}

#[test]
fn oracle() {
    run_cases(Host::Deterministic, 300);
}
/// Two groups with large lent projections can be explored before either
/// filter runs. Keep the usual peak bound even when two columns share a node.
#[test]
fn lent_projections_respect_the_memory_limit() {
    run_case(5985, Host::Deterministic);
}

/// The device is up to 60 times slower than the host said.
#[test]
fn reading_ahead_does_not_evict_metadata() {
    for seed in [10_293, 1_053_202, 1_054_099] {
        one_case(seed, Host::Deterministic).map(drop).unwrap();
    }
}

/// Finds races and lost wakes, and a failing seed may need several runs.
#[test]
fn oracle_on_threads() {
    run_cases(Host::Threads, 300);
}

shards::tests!(same_seed_same_run, 0_u64..40);

fn same_seed_same_run(seeds: std::ops::Range<u64>) {
    let run = |seed| {
        let out = run_case(seed, Host::Naive).outcome;
        (
            out.elapsed,
            out.cpu,
            out.steps,
            out.reads,
            out.bytes,
            out.wasted,
            out.stalled_io,
        )
    };
    for seed in seeds {
        eprintln!("seed {seed}");
        // Seeds that expect an error or cancel are as repeatable as the rest.
        assert_eq!(run(seed), run(seed), "seed {seed}");
    }
}

/// Small budgets, with subscriptions joining a blocked maker or a
/// retirement racing the return of the only frontier item.
#[test]
fn credit_pressure_does_not_strand_the_frontier() {
    for seed in [408, 567, 866, 1123, 1931] {
        run_case(seed, Host::Threads);
    }
}

#[test]
fn partial_refund_with_lent_outputs_makes_progress() {
    // A partial refund still leaves the head in debt.
    run_case(1992, Host::Deterministic);
}

#[test]
fn a_dictionary_cannot_settle_a_multi_input_test() {
    for seed in [210, 219] {
        run_case(seed, Host::Deterministic);
    }
}

/// Interpret each byte directly so mutation can change one choice at a time.
/// The scheduling switches are independent of the table generator.
fn exercise(input: &[u8]) {
    let mut bytes = input.iter().copied();
    let flags = bytes.next().unwrap_or_default();
    let workers = bytes.next().unwrap_or_default();
    let limit = bytes.next().unwrap_or_default();
    let cancel = bytes.next().unwrap_or_default();
    let (mut case, table, toy) =
        Case::from_choices(0, Host::Deterministic, input.get(4..).unwrap_or_default());
    case.workers = 1 + usize::from(workers % 8);
    case.ordered = flags & 1 != 0;
    case.jitter = flags & 2 != 0;
    case.fail = flags & 4 != 0;
    case.limit = (flags & 8 != 0).then_some(u64::from(limit));
    case.cancel_at_step = (flags & 16 != 0).then_some(u64::from(cancel));
    case.lent = u64::from((flags >> 5) % 5);
    run_input((case, table, toy), Host::Deterministic, |_| {});
}

#[test]
fn fuzzed_cases() {
    bolero::check!().for_each(|input: &[u8]| exercise(input));
}

#[test]
fn limit_on_duplicate_rows() {
    exercise(&include!("regressions/limit_on_duplicate_rows.json"));
}

#[test]
fn replay_case() {
    if let Some(file) = std::env::var_os("SCANDAL_REPLAY") {
        exercise(&std::fs::read(file).expect("read simulator input"));
    } else {
        exercise(&[0b1010_1011, 3, 1, 20, 1, 3, 5, 8]);
    }
}

#[test]
#[should_panic(expected = "reads issued after cancel")]
fn reject_read_after_cancel() {
    let host = Host::Deterministic;
    run_input(Case::random(1, host), host, |out| {
        out.reads_after_cancel += 1
    });
}

#[test]
#[should_panic(expected = "unordered rows differ")]
fn reject_wrong_partial_rows() {
    let host = Host::Deterministic;
    let (mut case, mut table, toy) = (0..100)
        .map(|seed| Case::random(seed, host))
        .find(|(_, _, toy)| toy.deleted.contains(&false))
        .unwrap();
    case.filter.clear();
    case.projection = vec![A];
    (case.ordered, case.fail) = (false, false);
    (case.limit, case.dynamic, case.cancel_at_step) = (None, None, None);
    // A value the file does not hold.
    table.columns[A].fill(Some(V::I(-1)));
    run_input((case, table, toy), host, |out| {
        out.batches.truncate(1);
        out.cancelled = true;
    });
}

#[test]
#[should_panic(expected = "batch sequence")]
fn reject_wrong_sequence() {
    let host = Host::Deterministic;
    for seed in 0..100 {
        run_input(Case::random(seed, host), host, |out| {
            if let Some(batch) = out.batches.first_mut() {
                batch.sequence += 1;
            }
        });
    }
}
