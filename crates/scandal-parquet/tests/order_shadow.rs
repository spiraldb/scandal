//! Offline first-choice experiment. Each alternative goes through a real
//! Scan. Only the current policy updates the history used for later choices.
//! See docs/performance/evidence/order.md for the held-out comparison.
#![allow(clippy::tests_outside_test_module)]

#[path = "order_shadow/fixture.rs"]
mod fixture;
#[path = "order_shadow/runner.rs"]
mod runner;
#[path = "order_shadow/selection.rs"]
mod selection;

use std::sync::Arc;
use std::time::{Duration, Instant};

use scandal::morsel::ConjunctEwmaTable;
use vortex_error::VortexResult;

use fixture::{Domain, Fixture, Stream};
use selection::{Decision, label};

const COLUMNS: [&str; 4] = ["a", "b", "c", "d"];

fn permutations(order: &mut [usize], start: usize, all: &mut Vec<Vec<usize>>) {
    if start == order.len() {
        all.push(order.to_vec());
    } else {
        for i in start..order.len() {
            order.swap(i, start);
            permutations(order, start + 1, all);
            order.swap(i, start);
        }
    }
}

#[derive(Clone, Copy)]
enum Policy {
    Fixed(usize),
    Ewma,
    Shadow,
}

fn trial(rep: usize, stream: Stream, delay: Duration) -> VortexResult<()> {
    let width = stream.width();
    let mut canonical = (0..width).collect::<Vec<_>>();
    let mut orders = Vec::new();
    permutations(&mut canonical, 0, &mut orders);
    assert_eq!(orders.len(), (1..=width).product::<usize>());
    let history = Arc::new(ConjunctEwmaTable::new());

    for (index, domain) in Domain::sequence(stream).enumerate() {
        let fixture = Fixture::write(domain, rep, delay)?;
        // All comparisons are infallible open, single-column predicates.
        // ScanProgram::compile assigns every one the same cold prior.
        let current = history.ordered_conjuncts_with_priors(width, 0, &[900; 4]);
        let start = Instant::now();
        let decision = Decision::new(
            &fixture.file,
            &current,
            stream.project_a(),
            stream.input_count(),
        )?;
        let plan_ns = start.elapsed().as_nanos();

        // Decide before any scan on this domain, even when the EWMA run
        // happens to come first. Fixed and shadow runs have private tables.
        let mut runs: Vec<_> = (0..orders.len()).map(Policy::Fixed).collect();
        runs.extend([Policy::Ewma, Policy::Shadow]);
        let offset = (rep * 5 + index) % runs.len();
        runs.rotate_left(offset);
        if (rep + index).is_multiple_of(2) {
            runs.reverse();
        }
        for (slot, policy) in runs.into_iter().enumerate() {
            let (name, order, planning) = match policy {
                Policy::Fixed(i) => ("fixed", orders[i].as_slice(), 0),
                Policy::Ewma => ("ewma", current.as_slice(), 0),
                Policy::Shadow => ("shadow", decision.order.as_slice(), plan_ns),
            };
            let request = match policy {
                Policy::Ewma => fixture.request(&canonical)?,
                _ => fixture.request(order)?,
            };
            let shared = matches!(policy, Policy::Ewma).then(|| Arc::clone(&history));
            let sample = fixture.scan(request, shared, delay)?;
            sample.check(order, stream);
            if !delay.is_zero() {
                println!(
                    "order,{rep},{stream:?},{index},{},{slot},{name},{},{},{},{planning},{}",
                    if domain.mirror { "A" } else { "B" },
                    label(order),
                    label(&current),
                    decision.potential_ns,
                    sample.csv(),
                );
            }
        }
    }
    Ok(())
}

#[test]
fn legal_orders_dispatch_and_return_the_scalar_answer() -> VortexResult<()> {
    for stream in Stream::ALL {
        trial(0, stream, Duration::ZERO)?;
    }
    Ok(())
}

#[test]
#[ignore = "1400 real scans with 30 ms dependent reads"]
fn measure_orders() -> VortexResult<()> {
    println!(
        "order,rep,stream,domain,mirror,slot,policy,chosen,current,potential_ns,plan_ns,rows,reads,cold_bytes,waves,dict_hits,dispatch,first_ns,wall_ns"
    );
    for rep in 0..10 {
        let mut streams = Stream::ALL;
        streams.rotate_left(rep % Stream::ALL.len());
        for stream in streams {
            trial(rep, stream, Duration::from_millis(30))?;
        }
    }
    Ok(())
}
