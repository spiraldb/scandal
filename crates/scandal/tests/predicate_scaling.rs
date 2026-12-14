//! Run the same precompiled requests as the Divan allocation benchmark.
#![allow(clippy::tests_outside_test_module)]

#[path = "predicate_scaling/fixture.rs"]
mod fixture;

use std::time::Instant;
use vortex_error::VortexResult;

use fixture::{Evidence, Fixture, Inputs, WIDTHS};

#[test]
fn verify_predicate_scaling() -> VortexResult<()> {
    for &width in WIDTHS {
        for inputs in [Inputs::Shared, Inputs::SharedFilter, Inputs::Disjoint] {
            for evidence in [Evidence::Proven, Evidence::Partial, Evidence::Plain] {
                let fixture = Fixture::new(width, inputs, evidence)?;
                fixture.verify()?;
                fixture.scan()?;
            }
        }
    }
    Ok(())
}

#[test]
#[ignore = "paired wall samples without an allocation profiler"]
fn predicate_scaling() -> VortexResult<()> {
    println!("inputs,evidence,predicates,trial,scans,wall_ns");
    for &width in WIDTHS {
        for inputs in [Inputs::Shared, Inputs::SharedFilter, Inputs::Disjoint] {
            for evidence in [Evidence::Proven, Evidence::Partial, Evidence::Plain] {
                let fixture = Fixture::new(width, inputs, evidence)?;
                fixture.verify()?;
                fixture.scan()?;
                let scans = 128 / width;
                for trial in 0..7 {
                    let start = Instant::now();
                    for _ in 0..scans {
                        fixture.scan()?;
                    }
                    println!(
                        "{inputs:?},{evidence:?},{width},{trial},{scans},{}",
                        start.elapsed().as_nanos()
                    );
                }
            }
        }
    }
    Ok(())
}

#[test]
#[ignore = "Linux CPU samples for the dense controls and shared-slot scaling cliff"]
fn predicate_cpu() -> VortexResult<()> {
    let cpu = || -> VortexResult<u64> {
        std::fs::read_to_string("/proc/thread-self/schedstat")?
            .split_whitespace()
            .next()
            .ok_or_else(|| vortex_error::vortex_err!("no schedstat"))?
            .parse::<u64>()
            .map_err(|e| vortex_error::vortex_err!("{e}"))
    };
    println!("inputs,predicates,scans,wall_ns,cpu_ns");
    for &width in WIDTHS {
        for inputs in [Inputs::Disjoint, Inputs::Shared, Inputs::SharedFilter] {
            let fixture = Fixture::new(width, inputs, Evidence::Plain)?;
            fixture.verify()?;
            fixture.scan()?;
            let scans = if width < 8 { 1024 } else { 256 };
            let start = Instant::now();
            let before = cpu()?;
            for _ in 0..scans {
                fixture.scan()?;
            }
            println!(
                "{inputs:?},{width},{scans},{},{}",
                start.elapsed().as_nanos(),
                cpu()? - before
            );
        }
    }
    Ok(())
}
