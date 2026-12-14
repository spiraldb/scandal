//! Deterministic functional scenarios. See tests/regressions/execution.
#![allow(clippy::expect_used, clippy::panic, clippy::tests_outside_test_module)]

mod model;

use model::artifacts::{checkpoint, preserve, save};
use model::coverage::Counts;
use std::env;
use std::fs;
use std::path::Path;

use model::host::{Action, Observed};
use model::replay::{self, Record};
use model::{
    Case, Column, Contract, Control, Direction, Kind, Materialization, Node, Op, Output, Predicate,
    Schedule, Type, Value, generate, oracle,
};

const WORKED: &str = include_str!("regressions/execution/nullable.json");

fn worked() -> Case {
    serde_json::from_str(WORKED).expect("checked-in semantic case")
}

fn checked(case: &Case) -> Record {
    let r = replay::run(case);
    if let Some(f) = &r.failure {
        preserve(&r);
        panic!("seed={} {:?}: {}", case.seed, f.kind, f.detail);
    }
    r
}

fn setting(name: &str, default: u64) -> u64 {
    match env::var(name) {
        Ok(s) => s.parse().unwrap_or_else(|_| panic!("invalid {name}={s}")),
        Err(env::VarError::NotPresent) => default,
        Err(e) => panic!("{name}: {e}"),
    }
}

#[test]
fn generated_cases() {
    let start = setting("SCANDAL_CASE_START", 0);
    let count = setting("SCANDAL_CASE_COUNT", 32);
    let last = count
        .checked_sub(1)
        .and_then(|n| start.checked_add(n))
        .expect("empty or overflowing case range");
    let mut counts = Counts::empty();
    for seed in start..=last {
        for (label, variant) in generate::variants(&generate::case(seed)) {
            checkpoint(&counts, Some((&variant, label)));
            let r = checked(&variant);
            counts.record(label, &r);
        }
        counts.last_completed_seed = Some(seed);
    }
    checkpoint(&counts, None);
    let cases = counts.executed;
    eprintln!(
        "version={} generated={count} valid={cases} executed={cases} skipped=0 events={} completed={start}..={last}",
        model::VERSION,
        counts.events
    );
    eprintln!(
        "{}",
        serde_json::to_string(&counts).expect("campaign summary")
    );
}

#[test]
fn replay_case() {
    let Some(path) = env::var_os("SCANDAL_CASE") else {
        let trace = checked(&worked());
        trace.strict().expect("worked replay");
        return;
    };
    let path = Path::new(&path);
    if let Ok(meta) = fs::metadata(path) {
        assert!(
            meta.len() <= 16 * 1024 * 1024,
            "SCANDAL_CASE larger than 16 MiB"
        );
    }
    let bytes = fs::read(path)
        .unwrap_or_else(|e| panic!("cannot read SCANDAL_CASE={}: {e}", path.display()));
    let value: serde_json::Value = serde_json::from_slice(&bytes).expect("invalid case JSON");
    let strict = value.get("case").is_some();
    let r = if strict {
        let saved: Record = serde_json::from_value(value).expect("invalid event script or case");
        saved.strict().expect("strict replay divergence")
    } else {
        let case: Case = serde_json::from_value(value).expect("invalid semantic case");
        case.validate().expect("invalid case");
        replay::run(&case)
    };
    eprintln!(
        "replayed=1 seed={} events={} failure={:?}",
        r.case.seed,
        r.events.len(),
        r.failure
    );
    if let Some(f) = &r.failure {
        if !strict {
            preserve(&r);
        }
        if strict && env::var_os("SCANDAL_REDUCE").is_some() {
            let smaller = r.reduce();
            if smaller.events.len() < r.events.len()
                || serde_json::to_vec(&smaller.case).expect("case")
                    != serde_json::to_vec(&r.case).expect("case")
            {
                let artifact = save(&smaller, "reduced");
                eprintln!("shrunk=1 reduced={}", artifact.display());
            } else {
                eprintln!("shrunk=0");
            }
        }
        panic!("reproduced {:?}: {}", f.kind, f.detail);
    }
}

#[test]
fn deleted_row_and_duplicate_payloads_survive_handoff() {
    let mut c = worked();
    let row = |i, v: Option<i32>| Output {
        ordinal: Some(i),
        values: vec![v.map(Value::I32)],
    };
    let forward = vec![row(3, Some(99)), row(5, None), row(6, Some(99))];
    assert_eq!(oracle::eligible(&c), forward);
    let r = checked(&c);
    assert!(
        r.events
            .iter()
            .any(|e| matches!(e.action, Action::Retire(_)))
    );
    assert!(r.events.iter().any(|e| matches!(e.action, Action::Join(_))));
    assert!(r.interactions().parked_retirement, "{:?}", r.events);
    assert!(r.interactions().overtaken, "{:?}", r.events);
    let mut missing = r.clone();
    missing.events.pop();
    assert_eq!(
        missing.strict().expect_err("truncated").kind,
        Kind::Divergence
    );
    let mut extra = r.clone();
    extra.events.push(extra.events[0].clone());
    assert_eq!(
        extra.strict().expect_err("trailing action").kind,
        Kind::Divergence
    );
    extra.case.version += 1;
    assert_eq!(extra.strict().expect_err("version").kind, Kind::InvalidCase);
    let mut invalid = r;
    invalid.events[0].action = Action::Complete(300);
    assert_eq!(
        invalid.strict().expect_err("completion before issue").kind,
        Kind::Divergence
    );
    c.direction = Direction::Reverse;
    c.limit = Some(2);
    oracle::check(&c, &[forward[2].clone(), forward[1].clone()], false).expect("reverse prefix");
    checked(&c);
    c.limit = None;
    c.ordinal = false;
    c.direction = Direction::Unordered;
    let actual = oracle::eligible(&c);
    assert_eq!(
        actual
            .iter()
            .filter(|r| r.values[0] == Some(Value::I32(99)))
            .count(),
        2
    );
    checked(&c);
    c.limit = Some(2);
    let [value, null, _] = &actual[..] else {
        panic!("worked multiset")
    };
    for allowed in [[null, value], [value, value]] {
        oracle::check(&c, &allowed.map(Output::clone), false).expect("permitted unordered subset");
    }
    for invalid in [
        &[null.clone(), null.clone()][..],
        std::slice::from_ref(value),
    ] {
        assert_eq!(
            oracle::check(&c, invalid, false)
                .expect_err("invalid multiset")
                .kind,
            Kind::Answer
        );
    }
    checked(&c);
}

fn ints(values: impl IntoIterator<Item = i32>) -> Column {
    Column {
        ty: Type::I32,
        values: values.into_iter().map(|v| Some(Value::I32(v))).collect(),
    }
}

fn less(x: i32) -> Predicate {
    Predicate::Cmp(0, Op::Lt, Value::I32(x))
}

fn witness() -> Case {
    let mut c = worked();
    c.plan = Node::leaf(8);
    c.workers = 1;
    c.reads = 1;
    c.schedule = Schedule::default();
    c.columns = vec![ints([1; 8]), ints([0; 8])];
    c
}

#[test]
fn controls_detect_and_reduce_a_single_divergence() {
    for (control, kind) in [
        (Control::WrongPayload, Kind::Answer),
        (Control::SuppressWake, Kind::Stalled),
        (Control::ExtraByte, Kind::Conservation),
    ] {
        let mut c = witness();
        c.control = control;
        let trace = replay::run(&c);
        assert!(trace.failed_as(kind), "{control:?}: {trace:?}");
        let smaller = trace.reduce();
        assert_eq!(smaller.case.rows(), 1);
        assert!(
            smaller
                .strict()
                .expect("negative control replay")
                .failed_as(kind)
        );
        if env::var_os("SCANDAL_SAVE_CONTROLS").is_some() {
            save(&trace, &format!("{control:?}"));
            save(&smaller, &format!("{control:?}-minimal"));
        }
    }
}

#[test]
fn registration_after_completion_and_cancellation_before_ack() {
    let mut c = witness();
    c.schedule.late_registration = true;
    let r = checked(&c);
    assert!(
        r.events
            .iter()
            .any(|e| e.observed == Some(Observed::AlreadyAwake))
    );
    c.schedule.late_registration = false;
    c.schedule.handoff = true;
    let only = checked(&c).interactions();
    assert!(only.parked_retirement && only.replaced);
    c.contract = Contract::CancelAfterIssue;
    let r = checked(&c);
    assert!(r.events.iter().any(|e| e.observed == Some(Observed::Late)));
    assert!(r.interactions().cancellation_wake && r.interactions().delivery_after_cancel);
    r.strict().expect("replay cancellation");
}

#[test]
fn skewed_masks_and_resident_proofs_have_witnesses() {
    let mut c = witness();
    c.columns = vec![ints(0..1000), ints((0..1000).map(|i| i % 3))];
    let zoned = Node::Zoned {
        zones: vec![31, 32, 63, 64, 65, 999],
        child: Box::new(Node::leaf(1000)),
    };
    for n in [0, 1, 500, 999, 1000] {
        c.predicate = less(n);
        assert_eq!(oracle::eligible(&c).len(), n as usize);
        c.plan = Node::leaf(1000);
        let plain = checked(&c);
        c.plan = zoned.clone();
        let zoned = checked(&c);
        if n == 0 {
            let reads = |r: &Record| {
                r.events
                    .iter()
                    .filter(|e| matches!(e.action, Action::Issue(_)))
                    .count()
            };
            assert!(reads(&plain) > 0);
            assert_eq!(reads(&zoned), 0);
        }
    }
}

#[test]
fn materialization_and_coalescing_change_physical_reads() {
    let mut c = witness();
    c.predicate = less(0);
    c.reads = 4;
    let dictionary = |on| Node::Columns {
        rows: 8,
        cuts: vec![],
        dict: vec![false, on, on],
    };
    let extents = |case: &Case| {
        let mut spans: Vec<_> = checked(case)
            .events
            .into_iter()
            .filter_map(|e| match e.observed {
                Some(Observed::Read { offset, bytes }) => Some(offset..offset + bytes),
                _ => None,
            })
            .collect();
        spans.sort_by_key(|span| span.start);
        spans
    };
    // Each cell is a validity byte and four bytes: ordinals, then c0, then c1.
    c.materialization = Materialization::Late;
    assert_eq!(extents(&c), vec![40..80]);
    c.plan = dictionary(true);
    // With no matching dictionary entry, the values alone reject the page.
    assert_eq!(extents(&c), vec![80..85]);
    let mut mixed = c.clone();
    mixed.columns[0].values[3] = Some(Value::I32(-1));
    let reads = extents(&mixed);
    assert!(
        reads.contains(&(40..80)) && reads.contains(&(80..90)),
        "{reads:?}"
    );
    c.plan = dictionary(false);
    c.materialization = Materialization::Eager;
    assert_eq!(extents(&c), vec![0..40, 40..80, 80..120]);
    c.merge = 65536;
    assert_eq!(extents(&c), vec![0..120]);
}

#[test]
fn the_only_worker_can_leave_across_a_storage_callback() {
    let mut c = witness();
    c.schedule.handoff = true;
    for gap in [
        &[Action::Join(1), Action::Complete(0)][..],
        &[Action::Complete(0), Action::Join(1)],
        &[
            Action::Join(1),
            Action::Poll(1),
            Action::Register(1, 1),
            Action::Complete(0),
        ],
    ] {
        let mut script = vec![
            Action::Poll(0),
            Action::Register(0, 0),
            Action::Issue(0),
            Action::Retire(0),
        ];
        script.extend_from_slice(gap);
        let record = replay::after(&c, &script);
        assert_eq!(record.failure, None, "{:?}", record.events);
        assert!(record.interactions().parked_retirement);
        assert_eq!(
            record.interactions().completed_after_handoff,
            gap[0] == Action::Join(1)
        );
        if gap.len() == 4 {
            assert_eq!(record.events[6].observed, Some(Observed::Parked));
        }
        record.strict().expect("handoff replay");
    }
}

#[test]
fn ordered_output_survives_independent_compute_and_return_order() {
    let mut c = witness();
    c.plan = Node::Partitions(vec![Node::leaf(4), Node::leaf(4)]);
    c.materialization = Materialization::Eager;
    c.merge = 65536;
    c.schedule.offload = true;
    c.schedule.newest_first = true;
    let r = checked(&c);
    let seen = r.interactions();
    assert!(
        seen.reversed_execution && seen.reversed_return && seen.parked_return,
        "{:?}",
        r.events
    );
    r.strict().expect("replay reversed offload");

    // Hold the first result through the second execution. Return the
    // suffix first, regardless of the order the deque issued the morsels.
    let mut script = Vec::new();
    let mut issued = Vec::new();
    for event in &r.events {
        if matches!(event.action, Action::Execute(_)) {
            break;
        }
        script.push(event.action);
        if let Some(Observed::Compute { ticket, row }) = event.observed {
            issued.push((row, ticket));
        }
    }
    issued.sort_unstable();
    let [(0, prefix), (4, suffix)] = issued[..] else {
        panic!("expected both partitions before execution: {:?}", r.events);
    };
    script.extend([
        Action::Execute(prefix),
        Action::Execute(suffix),
        Action::Return(suffix),
        Action::Return(prefix),
    ]);
    let held = replay::after(&c, &script);
    assert_eq!(held.failure, None, "{:?}", held.events);
    assert_eq!(held.events[script.len() - 2].observed, Some(Observed::Ok));
    assert!(held.interactions().held_result);
    held.strict().expect("deferred return replay");

    script.pop();
    script.push(Action::Return(suffix));
    assert!(replay::after(&c, &script).failed_as(Kind::Divergence));
    c.limit = Some(5);
    checked(&c).strict().expect("ordered LIMIT prefix");
}
