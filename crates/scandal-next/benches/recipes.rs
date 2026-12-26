//! 64K rows. Run --test for work counts, RECIPE_CPU=1 under quiet.sh for paired CPU.
use std::hint::black_box;
use std::fs;

use scandal::kernel::{RowSet, eval_codes_mask, project::execute_projected_array};
use scandal_next::recipes::{Recipe, Residual, entries, narrow};
use scandal_next::selection::Rows;
use scandal_next::split::{Expressions, Node};
use scandal_next_core::seam::{Inputs, Selection, Step, Value};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray, Primitive};
use vortex_array::dtype::Nullability::NonNullable;
use vortex_array::optimizer::ArrayOptimizer;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_expr::{ArrayExprExt, gt, lit, pack, root};
use vortex_mask::Mask;

const N: usize = 65536;
const CASES: [&str; 4] = ["entries", "conjunct", "narrow", "project"];

fn fixture(case: &str, new: bool) -> impl FnMut() + '_ {
    let session = scandal::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let values = PrimitiveArray::from_iter(0..N as i32).into_array();
    let codes = PrimitiveArray::from_iter((0..N as u32).map(|i| i ^ 13)).into_array();
    let expr = gt(root(), lit(32767i32)).bind(values.dtype()).unwrap();
    let project = pack([("x",root()), ("hit", gt(root(),lit(32767i32)))], NonNullable)
        .bind(values.dtype()).unwrap();
    let all = Rows::all(0..N as u64);
    let half = Rows::from(RowSet::from_mask(0, Mask::from_iter((0..N).map(|i| i%2 == 0))).unwrap());
    let split = Expressions::default().split(Node::Dict {
        codes: codes.dtype(), values: values.dtype(), entries: N as u64,
    }, values.dtype(), &expr, &|_| true).unwrap();
    let direct = Expressions::default().split(Node::Leaf, values.dtype(), &project, &|_| true).unwrap();
    let compute = entries(session.clone(), expr.clone());
    let run = |recipe: &Recipe, under: &Rows, inputs: &[Value]| {
        let Step::Ready(value, _) = recipe(Inputs { scratch: &mut Default::default(),
            under, rows: 0..N as u64, values: &inputs.iter().map(Some).collect::<Vec<_>>(), bytes: &[],
        }).unwrap() else { unreachable!() };
        value
    };
    let input = vec![Value::new(values.clone())];
    let table = run(&compute, &all, &input);
    let hits = values.clone().apply_bound(&expr).unwrap().execute::<BoolArray>(&mut ctx).unwrap()
        .to_mask_fill_null_false(&mut ctx).unwrap();
    let (recipe, under, inputs) = match case {
        "entries" => (compute, all.clone(), input),
        "conjunct" => (Residual::new(split, vec![1,1]).unwrap().conjunct(session),
                       all.clone(), vec![Value::new(codes.clone()), table]),
        "narrow" => (narrow(session, all.clone()), half.clone(), input),
        "project" => (Residual::new(direct, vec![]).unwrap().project(session), all.clone(), input),
        _ => unreachable!(),
    };
    if std::env::args().any(|a| a == "--test") && new {
        let result = run(&recipe, &under, &inputs);
        let output = match case {
            "entries" => {
                // Observe the opaque table through the consuming recipe.
                let split = Expressions::default().split(Node::Dict {
                    codes: codes.dtype(), values: values.dtype(), entries: N as u64,
                }, values.dtype(), &expr, &|_| true).unwrap();
                let filter = Residual::new(split, vec![1,1]).unwrap().conjunct(scandal::session::new_scan_session());
                let rows = run(&filter, &all, &[Value::new(codes.clone()), result]);
                assert_eq!(rows.downcast_ref::<Rows>().unwrap().count(), hits.true_count() as u64);
                hits.len()
            }
            "conjunct" => {
                let expected = eval_codes_mask(&codes, &hits, &mut ctx).unwrap();
                let rows = result.downcast_ref::<Rows>().unwrap();
                assert_eq!(rows.as_set(), &all.as_set().try_intersect_by_rank(&expected).unwrap());
                rows.count() as usize
            }
            _ => {
                let a = result.downcast_ref::<ArrayRef>().unwrap();
                let expected = if case == "narrow" {
                    values.filter(all.as_set().subset_positional_mask(half.as_set())).unwrap()
                } else { values.clone().apply_bound(&project).unwrap() };
                assert_eq!(a.len(), expected.len());
                for i in [0, a.len()/2, a.len()-1] {
                    assert_eq!(a.execute_scalar(i, &mut ctx).unwrap(), expected.execute_scalar(i, &mut ctx).unwrap());
                }
                a.len()
            }
        };
        eprintln!("{case}: both {N} inputs -> {output} outputs, zero reads and decodes");
    }
    move || {
        if new {
            black_box(run(&recipe, &under, &inputs));
            return
        }
        // Present kernels, excluding the scan's ledger, locks and proof summaries.
        match case {
            "entries" => {
                black_box(values.clone().apply_bound(&expr).unwrap().execute::<BoolArray>(&mut ctx).unwrap()
                    .to_mask_fill_null_false(&mut ctx).unwrap());
            }
            "conjunct" => {
                let primitive = codes.as_opt::<Primitive>().unwrap();
                let indices = primitive.as_slice::<u32>();
                assert!(indices.iter().map(|&i| i as u64).max().unwrap() < N as u64);
                let mask = eval_codes_mask(&codes, &hits, &mut ctx).unwrap();
                black_box(all.as_set().try_intersect_by_rank(&mask).unwrap());
            }
            "narrow" => {
                let mask = all.as_set().subset_positional_mask(half.as_set());
                black_box(values.filter(mask).unwrap().optimize_ctx(&mut ctx).unwrap()
                    .execute::<Canonical>(&mut ctx).unwrap().into_array());
            }
            "project" => {
                black_box(execute_projected_array(values.clone().apply_bound(&project).unwrap(), &mut ctx).unwrap());
            }
            _ => unreachable!(),
        }
    }
}

#[divan::bench(args = CASES)]
fn present(b: divan::Bencher, case: &str) {
    b.counter(divan::counter::ItemsCount::new(N)).bench_local(fixture(case, false));
}

#[divan::bench(args = CASES)]
fn recipe(b: divan::Bencher, case: &str) {
    b.counter(divan::counter::ItemsCount::new(N)).bench_local(fixture(case, true));
}

fn cpu() -> u64 {
    fs::read_to_string("/proc/thread-self/schedstat").unwrap().split_whitespace().next().unwrap().parse().unwrap()
}

fn main() {
    if std::env::var_os("RECIPE_CPU").is_none() { return divan::main() }
    for case in CASES {
        let mut pair = [fixture(case, false), fixture(case, true)];
        for run in &mut pair { run() }
        for r in 0..5 {
            let mut ns = [0; 2];
            for i in [r%2, 1-r%2] {
                let start = cpu();
                for _ in 0..2048 { pair[i]() }
                ns[i] = (cpu() - start) / 2048;
            }
            println!("{case} {ns:?}");
        }
    }
}
