#![allow(
    clippy::cast_possible_truncation,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    reason = "Fail fast on invalid inputs to this standalone measurement tool."
)]
//! Two engines on one scan at a time, through the leaf that DataFusion executes. See docs/next/duel/real.md.
//!
//! `duel [--workers 8] [--only V-T6,P-T12] [--rounds 3] [--delay-ms 1] [--plan] [--capture] [--record]`
//!
//! A worker is a partition on its own Tokio thread. It sleeps unless the host's own wake reaches it.
//! Each arm runs its rounds in turn with the other, then once with the heap counted and once with the output checked.

#[path = "duel/advice.rs"]
mod advice;
#[path = "duel/cases.rs"]
mod cases;
#[path = "duel/heap.rs"]
mod heap;
#[path = "duel/idle.rs"]
mod idle;
#[path = "duel/make.rs"]
mod make;
#[path = "duel/record.rs"]
mod record;
#[path = "duel/same.rs"]
mod same;

use std::sync::Arc;
use std::time::Duration;

use datafusion::common::Result;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use object_store::chunked::ChunkedStore;
use object_store::local::LocalFileSystem;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use parking_lot::Mutex;
use scandal_next::scan::Engine;
use scandal_next_datafusion::{NextExec, NextTable, trace};

use advice::{Replay, Tip};
use cases::{Case, cases};
use same::Answer;

struct Args {
    workers: usize,
    delay_ns: Option<u64>,
    only: Option<Vec<String>>,
    rounds: usize,
    plan: bool,
    capture: bool,
    record: bool,
    cursor: bool,
}

fn args() -> Args {
    let mut args = Args {
        workers: 8,
        delay_ns: None,
        only: None,
        rounds: 3,
        plan: false,
        capture: false,
        record: false,
        cursor: false,
    };
    let mut raw = std::env::args().skip(1);
    while let Some(arg) = raw.next() {
        let mut value = || raw.next().expect("a value");
        match arg.as_str() {
            "--workers" => args.workers = value().parse().expect("a number"),
            "--delay-ms" => {
                args.delay_ns = Some(
                    value()
                        .parse::<u64>()
                        .expect("milliseconds")
                        .checked_mul(1_000_000)
                        .expect("delay too long"),
                )
            }
            "--rounds" => args.rounds = value().parse().expect("a number"),
            "--only" => args.only = Some(value().split(',').map(String::from).collect()),
            "--plan" => args.plan = true,
            "--capture" => args.capture = true,
            "--make" => {
                make::make().expect("two files");
                std::process::exit(0)
            }
            "--record" => args.record = true,
            // Time the cursor alone, and check its answer against the first engine's.
            "--cursor" => args.cursor = true,
            other => panic!("what is {other}"),
        }
    }
    args
}

type Slow = ThrottledStore<ChunkedStore>;

/// What the kernel has counted for the process: time in it and outside of it, sleeps, switches forced on a
/// thread, and pages mapped at first touch.
#[derive(Default, Clone, Copy)]
struct Usage {
    user: u64,
    kernel: u64,
    sleeps: u64,
    forced: u64,
    faults: u64,
}

impl Usage {
    fn now() -> Self {
        let mut raw = std::mem::MaybeUninit::<libc::rusage>::zeroed();
        // SAFETY: it fills the struct that it is given.
        let raw = unsafe {
            libc::getrusage(libc::RUSAGE_SELF, raw.as_mut_ptr());
            raw.assume_init()
        };
        let ns =
            |time: libc::timeval| time.tv_sec as u64 * 1_000_000_000 + time.tv_usec as u64 * 1000;
        Self {
            user: ns(raw.ru_utime),
            kernel: ns(raw.ru_stime),
            sleeps: raw.ru_nvcsw as u64,
            forced: raw.ru_nivcsw as u64,
            faults: raw.ru_minflt as u64,
        }
    }
    fn since(self, from: Self) -> Self {
        Self {
            user: self.user - from.user,
            kernel: self.kernel - from.kernel,
            sleeps: self.sleeps - from.sleeps,
            forced: self.forced - from.forced,
            faults: self.faults - from.faults,
        }
    }
}

fn leaves(plan: &Arc<dyn ExecutionPlan>, out: &mut Vec<Arc<dyn ExecutionPlan>>) {
    if plan.downcast_ref::<NextExec>().is_some() {
        out.push(Arc::clone(plan))
    }
    for child in plan.children() {
        leaves(child, out)
    }
}

/// The one of the leaves that the case is about, and the whole plan.
async fn plan(
    case: &Case,
    workers: usize,
    slow: Option<&Arc<Slow>>,
) -> Result<(
    SessionContext,
    Arc<dyn ExecutionPlan>,
    Arc<dyn ExecutionPlan>,
)> {
    let config = SessionConfig::new().with_target_partitions(workers);
    let state = scandal_next_datafusion::register_rules(
        SessionStateBuilder::new()
            .with_config(config)
            .with_default_features(),
    );
    let ctx = SessionContext::new_with_state(state.build());
    if let Some(slow) = slow {
        ctx.register_object_store(
            ObjectStoreUrl::parse("slow://disk")?.as_ref(),
            Arc::<Slow>::clone(slow),
        );
    }
    for (name, paths) in case.tables() {
        let table = match slow {
            Some(_) => {
                NextTable::open_in(
                    &ctx.state(),
                    paths
                        .iter()
                        .map(|path| format!("slow://disk{}", path.display())),
                )
                .await?
            }
            None => NextTable::open(paths).await?,
        };
        ctx.register_table(name, Arc::new(table.with_engine(Engine::Present)))?;
    }
    let plan = ctx.sql(case.sql).await?.create_physical_plan().await?;
    let mut found = vec![];
    leaves(&plan, &mut found);
    let is_wanted = |leaf: &&Arc<dyn ExecutionPlan>| {
        let table = leaf.downcast_ref::<NextExec>().unwrap().columns();
        table.iter().all(|name| name.starts_with(case.column()))
    };
    let leaf = found
        .iter()
        .filter(is_wanted)
        .max_by_key(|leaf| leaf.downcast_ref::<NextExec>().unwrap().hints().len())
        .expect("the leaf of the case");
    Ok((ctx, Arc::clone(leaf), plan))
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Timed,
    Heap,
    Check,
}

#[derive(Default)]
struct Sample {
    wall: u64,
    usage: Usage,
    visits: u64,
    heap: u64,
    rows: u64,
    idle: idle::Idle,
    answer: Answer,
}

async fn run(
    case: &Case,
    leaf: &NextExec,
    tips: &[Tip],
    engine: Engine,
    mode: Mode,
    ctx: &SessionContext,
) -> Result<Sample> {
    let replay = Arc::new(Replay::new(tips));
    replay.handed(0);
    let leaf = Arc::new(leaf.replay(engine, case.ordered, replay.filters.clone()));
    let partitions = leaf.properties().output_partitioning().partition_count();
    let answer = Arc::new(Mutex::new(Answer::default()));
    let last = Arc::new(tips.iter().rev().fold(vec![], |mut last: Vec<Tip>, tip| {
        if last.iter().all(|t| t.filter != tip.filter) {
            last.push(tip.clone())
        }
        last
    }));
    let handed = Arc::new(std::sync::atomic::AtomicU64::new(0));
    if mode == Mode::Heap {
        heap::begin()
    }
    trace::start();
    let (visits, usage, from) = (visits(), Usage::now(), trace::now());
    let tasks: Vec<_> = (0..partitions)
        .map(|partition| {
            let (leaf, task, replay, answer, last, handed, check) = (
                Arc::clone(&leaf),
                ctx.task_ctx(),
                Arc::clone(&replay),
                Arc::clone(&answer),
                Arc::clone(&last),
                Arc::clone(&handed),
                case.check,
            );
            tokio::spawn(async move {
                let mut stream = leaf.execute(partition, task)?;
                while let Some(batch) = stream.next().await {
                    let batch = batch?;
                    let rows = batch.num_rows() as u64;
                    handed.fetch_add(rows, std::sync::atomic::Ordering::Relaxed);
                    replay.handed(rows);
                    if mode == Mode::Check {
                        let part = Answer::of(&batch, check, &last)?;
                        answer.lock().add(part, check);
                    }
                }
                Result::<()>::Ok(())
            })
        })
        .collect();
    for task in tasks {
        task.await.expect("a worker")?;
    }
    let to = trace::now();
    if let cases::Check::Limit(n) = case.check {
        assert_eq!(handed.load(std::sync::atomic::Ordering::Relaxed), n as u64);
    }
    let sample = Sample {
        wall: to - from,
        usage: Usage::now().since(usage),
        visits: self::visits() - visits,
        ..Sample::default()
    };
    if cfg!(feature = "counts") && mode == Mode::Check && engine == Engine::Cursor {
        let stats = leaf.stats().unwrap();
        match case.name {
            "V-T8" => {
                let [before, after] = stats.cursor_decoded;
                assert!(
                    after > 0 && after < before,
                    "decode rows before {before}, after {after}"
                );
            }
            "V-C2" => assert_eq!(stats.nodes_explored, 100),
            _ => (),
        }
        println!(
            "{} cursor folds={:?} columns={:?}",
            case.name, stats.cursor_folds, stats.cursor_columns
        );
        println!(
            "{} cursor groups={} pages={} max/field={} decoded={:?} late={} rechecks={:?}",
            case.name,
            stats.nodes_explored,
            stats.leaves_opened,
            stats.cursor_max_pages,
            stats.cursor_decoded,
            stats.cursor_late,
            stats.cursor_rechecks
        );
    }
    let charged =
        (mode == Mode::Heap && engine == Engine::Cursor).then(|| leaf.stats().unwrap().peak_bytes);
    drop(leaf);
    let heap = if mode == Mode::Heap { heap::end() } else { 0 };
    if let Some(n) = charged {
        println!("{} peak charged={n} allocated={heap}", case.name)
    }
    let idle = idle::Idle::of(trace::finish(), from, to, partitions);
    if mode == Mode::Check && engine == Engine::Cursor {
        match case.name {
            "V-C2" => {
                assert!(idle.handed <= partitions as u64);
                assert!(handed.load(std::sync::atomic::Ordering::Relaxed) <= partitions as u64);
            }
            // SF1 lineitem is sorted by order key. Only one key may
            // straddle each boundary of the row intervals.
            "V-T18" => {
                assert!(handed.load(std::sync::atomic::Ordering::Relaxed) < 1_500_000 + idle.handed)
            }
            _ => (),
        }
    }
    let answer = std::mem::take(&mut *answer.lock());
    Ok(Sample {
        heap,
        idle,
        answer,
        rows: handed.load(std::sync::atomic::Ordering::Relaxed),
        ..sample
    })
}

fn visits() -> u64 {
    #[cfg(feature = "counts")]
    {
        scandal_next::counters::visits()
    }
    #[cfg(not(feature = "counts"))]
    {
        0
    }
}

fn median(samples: &[Sample], of: impl Fn(&Sample) -> u64) -> u64 {
    let mut values: Vec<_> = samples.iter().map(of).collect();
    values.sort_unstable();
    values[values.len() / 2]
}

async fn duel(case: &Case, args: &Args) -> Result<()> {
    // A case with a delay reads from an object store that has it.
    let delay = args.delay_ns.unwrap_or(case.delay_ns);
    let slow = (delay > 0 && !args.record).then(|| {
        Arc::new(Slow::new(
            ChunkedStore::new(Arc::new(LocalFileSystem::new()), 16 << 20),
            ThrottleConfig::default(),
        ))
    });
    let (ctx, leaf, whole) = plan(case, args.workers, slow.as_ref()).await?;
    let next = leaf.downcast_ref::<NextExec>().unwrap();
    if args.plan {
        println!(
            "{}\n{}\n{}",
            case.name,
            DisplayableExecutionPlan::new(whole.as_ref()).indent(false),
            DisplayableExecutionPlan::new(leaf.as_ref()).indent(true)
        )
    }
    let mut tips = advice::pin(advice::capture(&ctx, whole, next).await?, case.name)?;
    // This replay tests an arriving join filter. Use the same halfway
    // point in rows handed over for every engine and every worker count.
    if case.name == "V-T8" {
        let halfway = next.asks()?.0.rows() / 2;
        for tip in &mut tips {
            tip.after = halfway
        }
    }
    if args.capture {
        for tip in &tips {
            println!(
                "{} after {} filter {}: {:.300}",
                case.name,
                tip.after,
                tip.filter,
                tip.expr.to_string()
            )
        }
    }
    if args.record {
        return record::record(case, next, &tips);
    }
    if let Some(slow) = &slow {
        slow.config_mut(|config| config.wait_get_per_call = Duration::from_nanos(delay))
    }
    let arms = [Engine::Present, Engine::Cursor];
    let mut samples = [vec![], vec![]];
    if args.rounds == 0 {
        let mut answers = vec![];
        if let cases::Check::Top(k) = case.check {
            let full = run(case, next, &[], Engine::Present, Mode::Check, &ctx).await?;
            assert_eq!(full.answer.top.len(), k);
            println!("unbounded {:?}", full.answer);
            answers.push(full.answer);
        }
        for engine in arms {
            let sample = run(case, next, &tips, engine, Mode::Check, &ctx).await?;
            println!(
                "{} {engine:?} {} {:?} reads={} bytes={} handed={} rows={}",
                case.name,
                args.workers,
                sample.answer,
                sample.idle.reads,
                sample.idle.bytes,
                sample.idle.handed,
                sample.rows
            );
            answers.push(sample.answer);
        }
        assert!(
            answers.iter().all(|a| a == &answers[0]),
            "{} DIFFERS {answers:?}",
            case.name
        );
        return Ok(());
    }
    // One round to bring the files into memory.
    let timed = if args.cursor { 1..2 } else { 0..2 };
    for engine in &arms[timed.clone()] {
        run(case, next, &tips, *engine, Mode::Timed, &ctx).await?;
    }
    for round in 0..args.rounds {
        for arm in timed
            .clone()
            .map(|i| timed.start + (round + i) % timed.len())
        {
            samples[arm].push(run(case, next, &tips, arms[arm], Mode::Timed, &ctx).await?)
        }
    }
    let ideal = idle::Ideal::read(case.name, args.workers);
    let mut answers = vec![];
    if args.cursor {
        answers.push(
            run(case, next, &tips, Engine::Present, Mode::Check, &ctx)
                .await?
                .answer,
        )
    }
    for (arm, engine) in arms.into_iter().enumerate().skip(timed.start) {
        let heap = run(case, next, &tips, engine, Mode::Heap, &ctx).await?.heap;
        answers.push(
            run(case, next, &tips, engine, Mode::Check, &ctx)
                .await?
                .answer,
        );
        idle::print(
            case.name,
            ["first", "cursor"][arm],
            args.workers,
            &samples[arm],
            heap,
            ideal.as_ref(),
        );
    }
    assert!(
        answers.iter().all(|a| a == &answers[0]),
        "{} DIFFERS {answers:?}",
        case.name
    );
    Ok(())
}

fn main() -> Result<()> {
    let args = args();
    let threads = if args.record { 1 } else { args.workers };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()?;
    println!("{}", idle::HEAD);
    runtime
        .block_on(runtime.spawn(async move {
            let mut failed = vec![];
            for case in cases() {
                if args
                    .only
                    .as_ref()
                    .is_some_and(|only| !only.iter().any(|name| name == case.name))
                {
                    continue;
                }
                if let Err(error) = duel(&case, &args).await {
                    println!("{} FAILED {error}", case.name);
                    failed.push(case.name);
                }
            }
            assert!(failed.is_empty(), "failed scans {failed:?}");
        }))
        .expect("the runs");
    Ok(())
}
