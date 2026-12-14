//! Matched, independently reset Parquet domains. A single row group and
//! two equal-prior comparisons make the AND order a cold-start control.
//! Check the actual dispatch sequence in every trial, including timing runs.
//!
//! Run the ignored test with --nocapture. SCANDAL_SCALE scales each of the
//! 24 rows (default 1024). SCANDAL_PAIRS sets the number of mirrored pairs
//! (default 4). SCANDAL_SEED shuffles domains. SCANDAL_DELAY_MS=30 delays each
//! dispatch wave by 30 ms. SCANDAL_OBSERVE=1 emits a separate diagnostic trace.
#![allow(clippy::tests_outside_test_module)]

#[path = "acquisition/fixture.rs"]
mod fixture;
#[path = "acquisition/runner.rs"]
mod runner;
#[cfg(feature = "page-trace")]
#[path = "predicate_work/trace.rs"]
mod trace;

use std::env;
use std::time::Duration;

use scandal::operator::scan::EvidencePolicy;
use vortex_error::{VortexResult, vortex_err};

use fixture::Fixture;
use runner::Sample;

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum Case {
    BFirst,
    AFirst,
    Positive,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum First {
    A,
    B,
}

#[derive(Copy, Clone)]
struct Trial {
    domain: usize,
    first: First,
    shared: bool,
    policy: EvidencePolicy,
    delay: Duration,
    observe: bool,
}

fn run_domain(
    domain: usize,
    case: Case,
    scale: usize,
    delay: Duration,
    observe: bool,
    report: bool,
) -> VortexResult<()> {
    let fixture = Fixture::write(case, scale, true)?;
    let decoded = Fixture::write(case, scale, false)?;
    let mut policies = [
        EvidencePolicy::Adaptive,
        EvidencePolicy::WaitForEvidence,
        EvidencePolicy::SkipOptionalEvidence,
    ];
    policies.rotate_left(domain % 3);
    for shared in [false, true] {
        if case == Case::Positive && shared {
            continue;
        }
        let trial = Trial {
            domain,
            first: First::A,
            shared,
            policy: EvidencePolicy::Adaptive,
            delay,
            observe,
        };
        let reference = decoded.scan(trial)?;
        if report {
            reference.report(&decoded, trial);
        }
        for (i, policy) in policies.into_iter().enumerate() {
            let mut orders = [First::A, First::B];
            if (domain + i).is_multiple_of(2) {
                orders.reverse();
            }
            let mut samples = [Sample::default(), Sample::default()];
            for first in orders {
                if case == Case::Positive && first == First::B {
                    continue;
                }
                let trial = Trial {
                    policy,
                    first,
                    ..trial
                };
                let sample = fixture.scan(trial)?;
                if report {
                    sample.report(&fixture, trial);
                }
                samples[usize::from(first == First::B)] = sample;
            }
            let [a, b] = samples;
            match case {
                Case::AFirst => assert!(a.bytes < b.bytes),
                Case::BFirst => assert!(b.bytes < a.bytes),
                Case::Positive => {
                    assert_eq!(a.rows, 24 * scale);
                    assert_eq!(a.rows, reference.rows);
                    assert!(a.bytes < reference.bytes);
                }
            }
        }
    }
    Ok(())
}

#[test]
fn independent_page_cuts() -> VortexResult<()> {
    for (i, case) in [Case::BFirst, Case::AFirst, Case::Positive]
        .into_iter()
        .enumerate()
    {
        run_domain(i, case, 1, Duration::ZERO, true, false)?;
    }
    Ok(())
}

fn setting(name: &str, default: usize) -> VortexResult<usize> {
    match env::var(name) {
        Ok(value) => value.parse().map_err(|e| vortex_err!("{name}: {e}")),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(e) => Err(vortex_err!("{name}: {e}")),
    }
}

#[test]
#[ignore = "matched physical reads and end-to-end fixed-order timings"]
fn matched_orders() -> VortexResult<()> {
    let scale = setting("SCANDAL_SCALE", 1024)?;
    let pairs = setting("SCANDAL_PAIRS", 4)?;
    let mut seed = setting("SCANDAL_SEED", 152)?;
    let delay = Duration::from_millis(u64::try_from(setting("SCANDAL_DELAY_MS", 0)?)?);
    assert!(delay.is_zero() || delay == Duration::from_millis(30));
    let observe = setting("SCANDAL_OBSERVE", 0)? == 1;
    assert!((1..=2048).contains(&scale) && (1..=4096).contains(&pairs));
    let mut domains = [Case::AFirst, Case::BFirst].repeat(pairs);
    for i in (1..domains.len()).rev() {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        domains.swap(i, (seed >> 8) % (i + 1));
    }
    domains.push(Case::Positive);
    println!(
        "acquisition,domain,case,scale,project_a,stats,first,policy,delay_ms,observe,rows,reads,bytes,waves,a_pages,b_pages,row_pages,rate_pages,unique_pages,peak_reads,sampled_segment_bytes,first_ns,wall_ns"
    );
    for (domain, case) in domains.into_iter().enumerate() {
        run_domain(domain, case, scale, delay, observe, true)?;
    }
    Ok(())
}
