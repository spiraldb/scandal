//! Resident D62 experiment. Linux process CPU clock. See docs/next/rounds/share.md.
use parking_lot::Mutex;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering::Relaxed};
use std::sync::{Barrier, OnceLock};
use std::time::Instant;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ChunkedArray, DictArray, PrimitiveArray, VarBinViewArray};
use vortex_array::builders::VarBinViewBuilder;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::kernel::SupportsFn;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::{
    Arity, ChildName, EmptyOptions, ExecutionArgs, ScalarFnId, ScalarFnVTable,
};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_buffer::{BitBuffer, BufferMut};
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
        if COUNT.load(Relaxed) {
            LIVE.fetch_sub(layout.size() as isize, Relaxed);
        }
        unsafe { System.dealloc(ptr, layout) }
    }
}

fn cpu() -> u64 {
    unsafe extern "C" {
        fn clock_gettime(id: i32, ts: *mut [u64; 2]) -> i32;
    }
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
    fn arity(&self, _: &EmptyOptions) -> Arity {
        Arity::Exact(1)
    }
    fn child_name(&self, _: &EmptyOptions, _: usize) -> ChildName {
        ChildName::from("input")
    }
    fn return_dtype(&self, _: &EmptyOptions, args: &[DType]) -> VortexResult<DType> {
        Ok(args[0].clone())
    }
    fn supports(&self, _: SupportsFn<'_>, _: &EmptyOptions, args: &[DType]) -> bool {
        matches!(args, [DType::Utf8(_)])
    }
    fn is_strict(&self, _: &EmptyOptions) -> bool {
        true
    }
    fn is_infallible(&self, _: &EmptyOptions) -> bool {
        true
    }
    fn execute(
        &self,
        _: &EmptyOptions,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let input = args.get(0)?.execute::<VarBinViewArray>(ctx)?;
        let mut out = VarBinViewBuilder::with_capacity_in(
            input.dtype().clone(),
            input.len(),
            ctx.allocator().clone(),
        );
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

// Within a run (one dictionary and expression), the range ordinal is the key.
// Publish a single Vortex take source after every key has been filled.
enum Parts {
    Bits(BufferMut<u8>),
    Lengths(BufferMut<u64>),
    Views(Vec<Option<ArrayRef>>),
}

impl Parts {
    fn insert(&mut self, key: usize, start: usize, part: Canonical) {
        match self {
            Self::Bits(bits) => {
                let src = part.as_bool().to_bit_buffer();
                let bytes = src.byte_aligned_bytes().unwrap();
                bits.as_mut_slice()[start / 8..start / 8 + bytes.len()].copy_from_slice(bytes);
            }
            Self::Lengths(lengths) => {
                let src = part.as_primitive().as_slice::<u64>();
                lengths.as_mut_slice()[start..start + src.len()].copy_from_slice(src);
            }
            Self::Views(chunks) => chunks[key] = Some(part.into_array()),
        }
    }

    fn finish(self, d: usize) -> ArrayRef {
        match self {
            Self::Bits(bits) => BoolArray::from(BitBuffer::new(bits.freeze(), d)).into_array(),
            Self::Lengths(lengths) => {
                PrimitiveArray::new(lengths.freeze(), Validity::NonNullable).into_array()
            }
            Self::Views(chunks) => {
                ChunkedArray::from_iter(chunks.into_iter().map(Option::unwrap)).into_array()
            }
        }
    }
}

#[derive(Default)]
struct Run {
    claim: AtomicUsize,
    parts: Mutex<(usize, Option<Parts>)>,
    table: OnceLock<ArrayRef>,
    prepare: AtomicUsize,
    ready: Vec<OnceLock<ArrayRef>>,
    next: AtomicUsize,
    output: Vec<OnceLock<Canonical>>,
}

impl Case<'_> {
    fn build(&self, width: usize, run: &Run, ctx: &mut ExecutionCtx) {
        let d = self.values.len();
        let count = d.div_ceil(width);
        loop {
            let key = run.claim.fetch_add(1, Relaxed);
            if key >= count {
                break;
            }
            let start = key * width;
            let values = if count == 1 {
                self.values.clone()
            } else {
                self.values.slice(start..(start + width).min(d)).unwrap()
            };
            let part = values
                .apply_bound(&self.expr)
                .unwrap()
                .execute::<Canonical>(ctx)
                .unwrap();
            if count == 1 {
                run.table.set(part.into_array()).unwrap();
                break;
            }
            // Only the copy into the final allocation is serialized.
            let mut state = run.parts.lock();
            let parts = state.1.get_or_insert_with(|| match &part {
                Canonical::Bool(_) => Parts::Bits(BufferMut::zeroed(d.div_ceil(8))),
                Canonical::Primitive(_) => Parts::Lengths(BufferMut::zeroed(d)),
                Canonical::VarBinView(_) => Parts::Views(vec![None; count]),
                _ => unreachable!(),
            });
            parts.insert(key, start, part);
            state.0 += 1;
            if state.0 == count {
                let table = state.1.take().unwrap().finish(d);
                drop(state);
                run.table.set(table).unwrap();
                break;
            }
        }
    }

    fn worker(&self, width: usize, run: &Run, ctx: &mut ExecutionCtx) {
        if width != 0 {
            self.build(width, run, ctx);
        }
        // Park selected codes in batch slots while other workers finish their ranges.
        loop {
            let i = run.prepare.fetch_add(1, Relaxed);
            let Some(batch) = self.codes.get(i) else {
                break;
            };
            let codes = if self.rows.len() == batch.len() {
                batch.clone().into_array()
            } else {
                batch
                    .take(self.rows.clone().into_array())
                    .unwrap()
                    .execute::<Canonical>(ctx)
                    .unwrap()
                    .into_array()
            };
            run.ready[i].set(codes).unwrap();
        }
        // All gathers need the complete table. No unclaimed key or batch remains.
        let shared = (width != 0).then(|| run.table.wait());
        loop {
            let i = run.next.fetch_add(1, Relaxed);
            let Some(slot) = run.output.get(i) else { break };
            let codes = run.ready[i].wait().clone();
            let result = if let Some(table) = shared {
                table.take(codes).unwrap()
            } else {
                DictArray::new(codes, self.values.clone())
                    .into_array()
                    .apply_bound(&self.expr)
                    .unwrap()
            };
            slot.set(result.execute::<Canonical>(ctx).unwrap()).unwrap();
        }
    }
}

fn check(a: &Canonical, b: &Canonical) {
    match a {
        Canonical::Bool(x) => assert_eq!(x.to_bit_buffer(), b.as_bool().to_bit_buffer()),
        Canonical::Primitive(x) => {
            assert_eq!(x.as_slice::<u64>(), b.as_primitive().as_slice::<u64>())
        }
        Canonical::VarBinView(x) => {
            let (left, right) = (x.resolved_views(), b.as_varbinview().resolved_views());
            assert_eq!(x.len(), b.as_varbinview().len());
            for i in 0..x.len() {
                assert_eq!(left.bytes(i), right.bytes(i));
            }
        }
        _ => unreachable!(),
    }
}

impl Case<'_> {
    fn execute(&self, run: &Run, width: usize, workers: usize, count: bool) -> (f64, f64) {
        let gate = Barrier::new(workers);
        let rows = (self.rows.len() * self.codes.len()) as f64;
        std::thread::scope(|scope| {
            for _ in 1..workers {
                scope.spawn(|| {
                    let mut ctx = VortexSession::empty().create_execution_ctx();
                    gate.wait();
                    gate.wait();
                    self.worker(width, run, &mut ctx);
                    gate.wait();
                    gate.wait();
                });
            }
            let mut ctx = VortexSession::empty().create_execution_ctx();
            gate.wait();
            PEAK.store(0, Relaxed);
            LIVE.store(0, Relaxed);
            COUNT.store(count, Relaxed);
            let start = cpu();
            let now = Instant::now();
            gate.wait();
            self.worker(width, run, &mut ctx);
            gate.wait();
            let elapsed = now.elapsed().as_nanos();
            let cost = cpu() - start;
            COUNT.store(false, Relaxed);
            gate.wait();
            (cost as f64 / rows, elapsed as f64 / rows)
        })
    }

    fn measure(&self, op: &str, workers: usize, trials: usize) {
        let mut reference = Vec::new();
        let mut peaks = [0; 4];
        let batches = self.codes.len();
        let n = self.rows.len();
        let d = self.values.len();
        // One untimed check with allocation accounting, then rotate the order.
        for round in 0..=trials {
            for j in 0..4 {
                let mode = (j + round) % 4;
                let width = [0, d, 16384, 65536][mode];
                let mut run = Run {
                    ready: (0..batches).map(|_| OnceLock::new()).collect(),
                    output: (0..batches).map(|_| OnceLock::new()).collect(),
                    ..Run::default()
                };
                let (work, wall) = self.execute(&run, width, workers, round == 0);
                let entries = run.table.get().map_or(0, |t| t.len());
                if round == 0 {
                    peaks[mode] = PEAK.load(Relaxed);
                    if trials == 0 {
                        println!(
                            "{op},{d},{batches},{n},{workers},{mode},0,{entries},,,{},,",
                            peaks[mode]
                        );
                    }
                    if mode == 0 {
                        reference = run.output;
                    } else {
                        for (a, b) in reference.iter().zip(&run.output) {
                            check(a.wait(), b.wait());
                        }
                        if mode == 3 {
                            reference.clear();
                        }
                    }
                } else {
                    // Replay dense gathers on the already built table and selected codes.
                    // The claim and prepare cursors stay exhausted.
                    let gather = if mode != 0
                        && d >= 65536
                        && batches == 128
                        && n == 16384
                        && matches!(op, "int_eq" | "str_len" | "str_upper")
                    {
                        run.next.store(0, Relaxed);
                        for slot in &mut run.output {
                            slot.take();
                        }
                        let (cpu, wall) = self.execute(&run, width, workers, false);
                        format!("{cpu:.6},{wall:.6}")
                    } else {
                        ",".to_owned()
                    };
                    println!(
                        "{op},{d},{batches},{n},{workers},{mode},{round},{entries},{work:.6},{wall:.6},{},{gather}",
                        peaks[mode]
                    );
                }
            }
        }
    }
}

fn label(i: u32) -> String {
    format!(
        "item-{:07}-{}",
        i,
        if i.is_multiple_of(2) { "xray" } else { "abc" }
    )
}

fn main() {
    let trials = std::env::args().nth(1).map_or(9, |s| s.parse().unwrap());
    let mut seed = 37u64;
    println!(
        "op,d,batches,selected_per_batch,workers,mode,trial,table_entries,cpu_ns,wall_ns,peak_bytes,gather_cpu_ns,gather_wall_ns"
    );
    for d in [10u32, 1024, 65536, 262144, 1048576] {
        let codes: Vec<_> = (0..128)
            .map(|_| {
                PrimitiveArray::from_iter((0..16384).map(|_| {
                    seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                    ((seed >> 32) as u32) % d
                }))
            })
            .collect();
        for strings in [true, false] {
            let values = if strings {
                VarBinViewArray::from_iter_str((0..d).map(label)).into_array()
            } else {
                PrimitiveArray::from_iter(0..d).into_array()
            };
            let item = |i| {
                if strings {
                    Scalar::from(label(i))
                } else {
                    Scalar::from(i)
                }
            };
            let mut ops = vec![
                ("eq", eq(root(), lit(item(d / 2)))),
                (
                    "in",
                    in_list_of(
                        root(),
                        values.dtype().clone(),
                        (0..10).map(|i| item(i * d / 10)).collect(),
                    )
                    .unwrap(),
                ),
                (
                    "range",
                    and(
                        gt_eq(root(), lit(item(d / 4))),
                        lt(root(), lit(item(3 * d / 4))),
                    ),
                ),
            ];
            if strings {
                ops.extend([
                    ("like", like(root(), lit("%x%"))),
                    ("len", byte_length(root())),
                    ("upper", Upper.new_expr(EmptyOptions, [root()])),
                ]);
            }
            for (name, expr) in ops {
                let op = format!("{}_{name}", if strings { "str" } else { "int" });
                for batches in [8, 128] {
                    let mut selections = vec![16384u32, 1638, 16];
                    for quarters in [1, 2, 3, 4, 6, 8, 16] {
                        let divisor = 4 * batches as u32;
                        let n = d * quarters / divisor;
                        if d * quarters % divisor == 0 && n <= 16384 && !selections.contains(&n) {
                            selections.push(n);
                        }
                    }
                    for n in selections {
                        let case = Case {
                            values: &values,
                            codes: &codes[..batches],
                            rows: PrimitiveArray::from_iter((0..n).map(|i| i * 16384 / n)),
                            expr: expr.bind(values.dtype()).unwrap(),
                        };
                        case.measure(&op, 16, trials);
                    }
                }
            }
        }
    }
}
