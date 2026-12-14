//! Allocation counts per precompiled scan. Wall samples without the global
//! profiler live in the companion scandal integration test.
#![allow(clippy::expect_used)]

#[path = "../../scandal/tests/predicate_scaling/fixture.rs"]
mod fixture;

use divan::{AllocProfiler, Bencher};
use fixture::{Evidence, Fixture, Inputs, WIDTHS};

#[global_allocator]
static ALLOC: AllocProfiler = AllocProfiler::system();

fn main() {
    divan::main();
}

fn measure(bencher: Bencher<'_, '_>, width: usize, inputs: Inputs, evidence: Evidence) {
    let fixture = Fixture::new(width, inputs, evidence).expect("precompile");
    fixture.verify().expect("verify proof coverage and order");
    bencher.bench_local(|| fixture.scan().expect("scan"));
}

#[divan::bench(args = WIDTHS)]
fn shared_proven(bencher: Bencher<'_, '_>, width: usize) {
    measure(bencher, width, Inputs::Shared, Evidence::Proven);
}

#[divan::bench(args = WIDTHS)]
fn shared_partial(bencher: Bencher<'_, '_>, width: usize) {
    measure(bencher, width, Inputs::Shared, Evidence::Partial);
}

#[divan::bench(args = WIDTHS)]
fn shared_plain(bencher: Bencher<'_, '_>, width: usize) {
    measure(bencher, width, Inputs::Shared, Evidence::Plain);
}

#[divan::bench(args = WIDTHS)]
fn shared_filter_proven(bencher: Bencher<'_, '_>, width: usize) {
    measure(bencher, width, Inputs::SharedFilter, Evidence::Proven);
}

#[divan::bench(args = WIDTHS)]
fn shared_filter_partial(bencher: Bencher<'_, '_>, width: usize) {
    measure(bencher, width, Inputs::SharedFilter, Evidence::Partial);
}

#[divan::bench(args = WIDTHS)]
fn shared_filter_plain(bencher: Bencher<'_, '_>, width: usize) {
    measure(bencher, width, Inputs::SharedFilter, Evidence::Plain);
}

#[divan::bench(args = WIDTHS)]
fn disjoint_proven(bencher: Bencher<'_, '_>, width: usize) {
    measure(bencher, width, Inputs::Disjoint, Evidence::Proven);
}

#[divan::bench(args = WIDTHS)]
fn disjoint_partial(bencher: Bencher<'_, '_>, width: usize) {
    measure(bencher, width, Inputs::Disjoint, Evidence::Partial);
}

#[divan::bench(args = WIDTHS)]
fn disjoint_plain(bencher: Bencher<'_, '_>, width: usize) {
    measure(bencher, width, Inputs::Disjoint, Evidence::Plain);
}
