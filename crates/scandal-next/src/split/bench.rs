---cargo
[package]
edition = "2024"
[dependencies]
scandal-next = { path = "../.." }
scandal = { path = "../../../scandal", default-features = false }
divan = "0.1.21"
sqlparser = { version = "0.63", features = ["visitor"] }
vortex-array = { git = "https://github.com/vortex-data/vortex", rev = "f76cabae2ba99fb8d7291ffa7b9dd59b1b2e712f", default-features = false }
vortex-expr = { git = "https://github.com/vortex-data/vortex", rev = "f76cabae2ba99fb8d7291ffa7b9dd59b1b2e712f", default-features = false }
vortex-functions = { git = "https://github.com/vortex-data/vortex", rev = "f76cabae2ba99fb8d7291ffa7b9dd59b1b2e712f", default-features = false }
---
// Run from workspace root with cargo +ohm -Zscript crates/scandal-next/src/split/bench.rs --bench
use std::collections::HashSet;
use std::sync::LazyLock;

use scandal_next::split::{Child, Expressions, Node};
use vortex_array::dtype::{DType, Nullability::NonNullable, PType};

#[path = "tests/queries.rs"]
mod fixture;
use fixture::{Query, queries};

const CB: &str = include_str!("../../../../benchmarks/sql/clickbench_queries.sql");
const TPCH: &str = include_str!("../../../scandal-next-datafusion/examples/queries/tpch.sql");
static CLICK: LazyLock<Vec<Query>> = LazyLock::new(|| queries(CB, true));
static TPC: LazyLock<Vec<Query>> = LazyLock::new(|| queries(TPCH, false));



impl Query {
    fn split<const COUNT: bool>(&self) -> [usize; 4] {
        let mut ids = Expressions::default();
        let mut seen = HashSet::new();
        let mut counts = [0; 4];
        for (phase, exprs) in [&self.filters, &self.outputs].into_iter().enumerate() {
            for e in exprs {
                let split = ids.split(Node::Struct, &self.schema, e, &|_| true).unwrap();
                for p in split.parts {
                    let Child::Field(i) = p.child else { unreachable!() };
                    if !seen.insert((i, p.id)) { continue }
                    let values = self.schema.as_struct_fields().field_by_index(i).unwrap();
                    let node = Node::Dict { codes: &DType::Primitive(PType::U32, NonNullable), values: &values, entries: 1000 };
                    let dict = ids.split(node, &values, &p.expr, &|_| true).unwrap();
                    if COUNT {
                        for entry in dict.parts.iter().filter(|p| p.child == Child::Values) {
                            let kind = if entry.expr.is_root() { 2 } else if entry.fallible { 3 } else { phase };
                            counts[kind] += 1;
                        }
                    }
                    divan::black_box(dict);
                }
                divan::black_box(split.residual);
            }
        }
        counts
    }
}

#[divan::bench(args = 1..=43)]
fn clickbench(b: divan::Bencher, query: usize) {
    let q = &CLICK[query - 1];
    b.bench(|| q.split::<false>());
}

#[divan::bench(args = 1..=22)]
fn tpch(b: divan::Bencher, query: usize) {
    let q = &TPC[query - 1];
    b.bench(|| q.split::<false>());
}

fn main() {
    for (suite, queries) in [("CB", &*CLICK), ("H", &*TPC)] {
        for (i, query) in queries.iter().enumerate() {
            let [f, o, raw, selected] = query.split::<true>();
            println!("{suite} {} {f}/{o}/{raw}/{selected}", i+1);
        }
    }
    divan::main();
}

