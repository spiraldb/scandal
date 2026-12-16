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
    Budget, Case, Column, Contract, Control, Direction, Kind, Materialization, Node, Op, Output,
    Predicate, Schedule, Type, Value, generate, oracle,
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
    #[cfg(all(feature = "merge", feature = "probe"))]
    model::generate::OPERATORS.set(true);
    let start = setting("SCANDAL_CASE_START", 0);
    let count = setting("SCANDAL_CASE_COUNT", 256);
    let last = count
        .checked_sub(1)
        .and_then(|n| start.checked_add(n))
        .expect("empty or overflowing case range");
    let mut counts = Counts::empty();
    for (index, seed) in (start..=last).enumerate() {
        for (label, variant) in generate::variants(&generate::case(seed)) {
            assert_eq!(variant.seed, seed, "wrong seed for {label}");
            checkpoint(&counts, Some((&variant, label)));
            let r = checked(&variant);
            counts.record(label, &r);
        }
        counts.finish_seed(seed, index + 1);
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

/// Coverage-guided search over generator decisions: every input is a valid
/// case. Plain `cargo test` runs a few random inputs; for libFuzzer (the
/// pinned stable toolchain, not Ohm) run `cargo install cargo-bolero` then
/// `cargo +1.100.0 bolero test fuzzed_cases -p scandal --rustc-bootstrap -T 20min -s leak -l 4096 --engine-args=-len_control=0`.
#[test]
fn fuzzed_cases() {
    #[cfg(all(feature = "merge", feature = "probe"))]
    model::generate::OPERATORS.set(true);
    bolero::check!()
        .with_iterations(256)
        .for_each(|bytes: &[u8]| {
            checked(&generate::from_bytes(bytes));
        });
}

#[test]
fn replay_case() {
    let Some(path) = env::var_os("SCANDAL_CASE") else {
        // Every checked-in case is a permanent regression: it must pass and
        // its own trace must replay strictly.
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/regressions/execution");
        for entry in fs::read_dir(dir).expect("regression corpus") {
            let path = entry.expect("regression entry").path();
            eprintln!("regression {}", path.display());
            let bytes = fs::read(&path).expect("regression case");
            let case: Case = serde_json::from_slice(&bytes)
                .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            case.validate().expect("valid regression case");
            checked(&case).strict().expect("strict regression replay");
        }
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

#[path = "generated_execution/named.rs"]
mod named;
