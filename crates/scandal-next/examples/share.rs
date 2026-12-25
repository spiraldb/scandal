//! Resident D58 experiment. Linux process CPU clock. See docs/next/rounds/share.md.
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering::Relaxed};
use std::sync::{Barrier, OnceLock};
use std::time::Instant;
use vortex_array::arrays::{DictArray, PrimitiveArray, VarBinViewArray};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::builders::VarBinViewBuilder;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::kernel::SupportsFn;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::{Arity, ChildName, EmptyOptions, ExecutionArgs, ScalarFnId, ScalarFnVTable};
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_error::VortexResult;
use vortex_expr::{ArrayExprExt, ScalarFnExprExt, and, eq, gt_eq, lit, lt, root};
use vortex_functions::expr::{byte_length, in_list_of, like};
use vortex_session::{VortexSession, registry::CachedId};

static COUNT: AtomicBool = AtomicBool::new(false);
static LIVE: AtomicIsize = AtomicIsize::new(0);
static PEAK: AtomicIsize = AtomicIsize::new(0);
#[global_allocator]
static ALLOC: Meter = Meter;
struct Meter;
// SAFETY: all allocations and frees use System with the original layout.
unsafe impl GlobalAlloc for Meter {
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if COUNT.load(Relaxed) && !ptr.is_null() {
            let n = layout.size() as isize;
            PEAK.fetch_max(LIVE.fetch_add(n, Relaxed) + n, Relaxed);
        }
        ptr
    }
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if COUNT.load(Relaxed) && !ptr.is_null() {
            let n = layout.size() as isize;
            PEAK.fetch_max(LIVE.fetch_add(n, Relaxed) + n, Relaxed);
        }
        ptr
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let new = unsafe { System.realloc(ptr, layout, size) };
        if COUNT.load(Relaxed) && !new.is_null() {
            let delta = size as isize - layout.size() as isize;
            PEAK.fetch_max(LIVE.fetch_add(delta, Relaxed) + delta, Relaxed);
        }
        new
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if COUNT.load(Relaxed) { LIVE.fetch_sub(layout.size() as isize, Relaxed); }
        unsafe { System.dealloc(ptr, layout) }
    }
}

fn cpu() -> u64 {
    unsafe extern "C" { fn clock_gettime(id: i32, ts: *mut [u64; 2]) -> i32; }
    let mut ts = [0; 2];
    // SAFETY: Linux x86_64 timespec, CLOCK_PROCESS_CPUTIME_ID.
    assert_eq!(unsafe { clock_gettime(2, &mut ts) }, 0);
    ts[0] * 1_000_000_000 + ts[1]
}

// f76caba has Lower only. Register an infallible ASCII transform for this fixture.
#[derive(Clone)]
struct Upper;
impl ScalarFnVTable for Upper {
    type Options = EmptyOptions;
    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("share.upper");
        *ID
    }
    fn arity(&self, _: &EmptyOptions) -> Arity { Arity::Exact(1) }
    fn child_name(&self, _: &EmptyOptions, _: usize) -> ChildName { ChildName::from("input") }
    fn return_dtype(&self, _: &EmptyOptions, args: &[DType]) -> VortexResult<DType> {
        Ok(args[0].clone())
    }
    fn supports(&self, _: SupportsFn<'_>, _: &EmptyOptions, args: &[DType]) -> bool {
        matches!(args, [DType::Utf8(_)])
    }
    fn is_strict(&self, _: &EmptyOptions) -> bool { true }
    fn is_infallible(&self, _: &EmptyOptions) -> bool { true }
    fn execute(&self, _: &EmptyOptions, args: &dyn ExecutionArgs, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let input = args.get(0)?.execute::<VarBinViewArray>(ctx)?;
        let mut out = VarBinViewBuilder::with_capacity_in(input.dtype().clone(), input.len(), ctx.allocator().clone());
        let mut tmp = Vec::new();
        let views = input.resolved_views();
        for i in 0..input.len() {
            tmp.clear();
            tmp.extend(views.bytes(i).iter().map(u8::to_ascii_uppercase));
            out.append_value(&tmp);
        }
        Ok(out.finish_into_varbinview().into_array())
    }
}

struct Case<'a> {
    values: &'a ArrayRef,
    codes: &'a [PrimitiveArray],
    rows: PrimitiveArray,
    expr: BoundExpression,
}

#[derive(Default)]
struct Run {
    claimed: AtomicBool,
    table: OnceLock<(ArrayRef, Vec<u32>)>,
    prepare: AtomicUsize,
    ready: Vec<OnceLock<ArrayRef>>,
    next: AtomicUsize,
    output: Vec<OnceLock<Canonical>>,
}

impl Case<'_> {
    fn build(&self, used: bool, ctx: &mut ExecutionCtx) -> (ArrayRef, Vec<u32>) {
        let mut map = Vec::new();
        let mut values = self.values.clone();
        if used {
            map.resize(values.len(), u32::MAX);
            let mut ids = Vec::new();
            for batch in self.codes {
                let codes = batch.as_slice::<u32>();
                for &i in self.rows.as_slice::<u32>() {
                    let id = codes[i as usize];
                    let slot = &mut map[id as usize];
                    if *slot == u32::MAX {
                        *slot = ids.len() as u32;
                        ids.push(id);
                    }
                }
            }
            values = values.take(PrimitiveArray::from_iter(ids).into_array()).unwrap()
                .execute::<Canonical>(ctx).unwrap().into_array();
        }
        let result = values.apply_bound(&self.expr).unwrap().execute::<Canonical>(ctx).unwrap();
        (result.into_array(), map)
    }

    fn worker(&self, mode: usize, run: &Run, ctx: &mut ExecutionCtx) {
        if mode != 0 && !run.claimed.swap(true, Relaxed) {
            run.table.set(self.build(mode == 2, ctx)).unwrap();
        }
        // While the key is outstanding, prepare selected code arrays for other batches.
        loop {
            let i = run.prepare.fetch_add(1, Relaxed);
            let Some(batch) = self.codes.get(i) else { break };
            let codes = if self.rows.len() == batch.len() {
                batch.clone().into_array()
            } else {
                batch.take(self.rows.clone().into_array()).unwrap().execute::<Canonical>(ctx).unwrap().into_array()
            };
            run.ready[i].set(codes).unwrap();
        }
        let shared = (mode != 0).then(|| run.table.wait());
        loop {
            let i = run.next.fetch_add(1, Relaxed);
            let Some(slot) = run.output.get(i) else { break };
            let mut codes = run.ready[i].wait().clone();
            let result = if let Some((table, map)) = shared {
                if !map.is_empty() {
                    let raw = codes.execute::<PrimitiveArray>(ctx).unwrap();
                    codes = PrimitiveArray::from_iter(raw.as_slice::<u32>().iter().map(|&c| map[c as usize])).into_array();
                }
                table.take(codes).unwrap()
            } else {
                DictArray::new(codes, self.values.clone()).into_array().apply_bound(&self.expr).unwrap()
            };
            slot.set(result.execute::<Canonical>(ctx).unwrap()).unwrap();
        }
    }
}

fn check(a: &Canonical, b: &Canonical) {
    match a {
        Canonical::Bool(x) => assert_eq!(x.to_bit_buffer(), b.as_bool().to_bit_buffer()),
        Canonical::Primitive(x) => assert_eq!(x.as_slice::<u64>(), b.as_primitive().as_slice::<u64>()),
        Canonical::VarBinView(x) => {
            let (left, right) = (x.resolved_views(), b.as_varbinview().resolved_views());
            assert_eq!(x.len(), b.as_varbinview().len());
            for i in 0..x.len() { assert_eq!(left.bytes(i), right.bytes(i)); }
        }
        _ => unreachable!(),
    }
}

impl Case<'_> {
    fn measure(&self, op: &str, workers: usize, trials: usize) {
        let gate = Barrier::new(workers);
        let mut reference = Vec::new();
        let mut peaks = [0; 3];
        let batches = self.codes.len();
        let n = self.rows.len();
        let rows = (n * batches) as f64;
        let d = self.values.len();
        // One untimed check with allocation accounting, then rotate the order.
        for round in 0..=trials {
            for j in 0..3 {
                let mode = (j + round) % 3;
                let run = Run {
                    ready: (0..batches).map(|_| OnceLock::new()).collect(),
                    output: (0..batches).map(|_| OnceLock::new()).collect(),
                    ..Run::default()
                };
                let (work, wall) = std::thread::scope(|scope| {
                    for _ in 1..workers {
                        scope.spawn(|| {
                            let mut ctx = VortexSession::empty().create_execution_ctx();
                            gate.wait();
                            gate.wait();
                            self.worker(mode, &run, &mut ctx);
                            gate.wait();
                            gate.wait();
                        });
                    }
                    let mut ctx = VortexSession::empty().create_execution_ctx();
                    gate.wait();
                    PEAK.store(0, Relaxed);
                    LIVE.store(0, Relaxed);
                    COUNT.store(round == 0, Relaxed);
                    let start = cpu();
                    let now = Instant::now();
                    gate.wait();
                    self.worker(mode, &run, &mut ctx);
                    gate.wait();
                    let elapsed = now.elapsed().as_nanos();
                    let cost = cpu() - start;
                    COUNT.store(false, Relaxed);
                    gate.wait();
                    (cost as f64 / rows, elapsed as f64 / rows)
                });
                if round == 0 {
                    peaks[mode] = PEAK.load(Relaxed);
                    if trials == 0 {
                        let entries = run.table.get().map_or(0, |t| t.0.len());
                        println!("{op},{d},{batches},{n},{workers},{mode},0,{entries},,,{}", peaks[mode]);
                    }
                    if mode == 0 {
                        reference = run.output;
                    } else {
                        for (a,b) in reference.iter().zip(&run.output) { check(a.wait(), b.wait()); }
                        if mode == 2 { reference.clear(); }
                    }
                } else {
                    let entries = run.table.get().map_or(0, |t| t.0.len());
                    println!("{op},{d},{batches},{n},{workers},{mode},{round},{entries},{work:.6},{wall:.6},{}", peaks[mode]);
                }
            }
        }
    }
}

fn label(i: u32) -> String {
    format!("item-{:07}-{}", i, if i % 2 == 0 { "xray" } else { "abc" })
}

fn main() {
    let trials = std::env::args().nth(1).map_or(9, |s| s.parse().unwrap());
    let mut seed = 37u64;
    println!("op,d,batches,selected_per_batch,workers,mode,trial,table_entries,cpu_ns,wall_ns,peak_bytes");
    for d in [10u32, 1024, 65536, 1048576] {
        let codes: Vec<_> = (0..128).map(|_| PrimitiveArray::from_iter((0..16384).map(|_| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            ((seed >> 32) as u32) % d
        }))).collect();
        for strings in [true, false] {
            let values = if strings {
                VarBinViewArray::from_iter_str((0..d).map(label)).into_array()
            } else {
                PrimitiveArray::from_iter(0..d).into_array()
            };
            let item = |i| if strings { Scalar::from(label(i)) } else { Scalar::from(i) };
            let mut ops = vec![
                ("eq", eq(root(), lit(item(d / 2)))),
                ("in", in_list_of(root(), values.dtype().clone(), (0..10).map(|i| item(i*d/10)).collect()).unwrap()),
                ("range", and(gt_eq(root(), lit(item(d/4))), lt(root(), lit(item(3*d/4))))),
            ];
            if strings {
                ops.extend([("like", like(root(), lit("%x%"))), ("len", byte_length(root())),
                            ("upper", Upper.new_expr(EmptyOptions, [root()]))]);
            }
            for (name, expr) in ops {
                let op = format!("{}_{name}", if strings { "str" } else { "int" });
                for batches in [8, 128] {
                    for n in [16384u32, 1638, 16] {
                        let case = Case {
                            values: &values, codes: &codes[..batches],
                            rows: PrimitiveArray::from_iter((0..n).map(|i| i*16384/n)),
                            expr: expr.bind(values.dtype()).unwrap(),
                        };
                        for workers in [1, 16] { case.measure(&op, workers, trials); }
                    }
                }
            }
        }
    }
}
