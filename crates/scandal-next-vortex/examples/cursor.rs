#![allow(
    clippy::cast_possible_truncation,
    clippy::panic,
    clippy::unwrap_used,
    reason = "Fail fast on invalid inputs to this standalone measurement tool."
)]
//! cursor CASE WORKERS [rounds|check]. The image and
//! footer are warm. Time includes plan placement, wakes and seat flush.
#[allow(dead_code)]
#[path = "../../scandal-next-compare/src/queries.rs"]
mod queries;

use arrow_array::Array;
use rustix::time::{ClockId, clock_gettime};
use scandal::plan::{AggRequest, Emit, FieldOrdinal};
use scandal_next::fields::Path;
use scandal_next::plan::Shape;
use scandal_next::plan::{Object, Plan};
use scandal_next::scan::{Config, Scan};
use scandal_next::scan::{Progress, Query, Wanted};
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Barrier, Mutex, OnceLock};
use std::thread;
use std::time::Instant;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, fns::sum_v2::SumV2};
use vortex_array::arrays::ChunkedArray;
use vortex_array::arrays::{StructArray, struct_::StructArrayExt};
use vortex_array::scalar::{NumericOperator, Scalar};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_arrow::ExecuteArrowExt;
use vortex_buffer::ByteBuffer;
use vortex_expr::{Expression, and, eq, lit};
use vortex_expr::{binary, col};
use vortex_functions::expr::{in_list_of, like};
use vortex_session::VortexSession;

fn cpu() -> u64 {
    if std::env::var_os("CALLGRIND").is_some() {
        return 0;
    }
    let t = clock_gettime(ClockId::ProcessCPUTime);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

fn q6(plan: &Plan, session: &VortexSession) -> (Query, AggRequest) {
    let dtype = plan.dtype();
    let filter = queries::cases()
        .into_iter()
        .find(|c| c.name == "q6")
        .unwrap()
        .filter(dtype, session)
        .unwrap();
    let revenue = binary(
        NumericOperator::Mul,
        col("l_extendedprice"),
        col("l_discount"),
    )
    .bind(dtype)
    .unwrap();
    let sum = AggRequest::expr(revenue, SumV2.bind(Default::default()));
    let emit = Emit::scalar_aggregate(vec![sum.clone()]);
    (
        Query {
            filter,
            emit,
            ordered: false,
            wanted: Wanted::All,
            rows: None,
        },
        sum,
    )
}

fn answer(arrays: Vec<ArrayRef>, req: &AggRequest, session: &VortexSession) -> Scalar {
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut acc = req.func().accumulator(&req.input_dtype()).unwrap();
    for array in arrays {
        let s = array.execute::<StructArray>(&mut ctx).unwrap();
        let partial = s.unmasked_field(0).execute_scalar(0, &mut ctx).unwrap();
        acc.combine_partials(&partial).unwrap();
    }
    acc.partial_scalar().unwrap()
}

#[inline(never)]
#[expect(
    clippy::disallowed_types,
    reason = "Preserve poison detection in the threaded test harness."
)]
fn measure(
    plan: Arc<Plan>,
    query: Query,
    mut config: Config,
    bytes: Vec<ByteBuffer>,
    workers: usize,
    check: bool,
    wide: bool,
) -> Vec<ArrayRef> {
    let bells: Arc<Vec<OnceLock<thread::Thread>>> =
        Arc::new((0..workers).map(|_| OnceLock::new()).collect());
    let rings = Arc::new(AtomicU64::new(0));
    let wake = {
        let (bells, rings) = (Arc::clone(&bells), Arc::clone(&rings));
        move |i: usize| {
            rings.fetch_add(1, Relaxed);
            bells[i].get().unwrap().unpark();
        }
    };
    let reads = Arc::new(AtomicU64::new(0));
    let volume = Arc::new(AtomicU64::new(0));
    config.workers = workers;
    config.ring = Some(Arc::new(wake));
    if wide {
        config.reads = 128;
    }
    config.objects = (0..bytes.len())
        .map(|i| Object {
            name: i.to_le_bytes().to_vec(),
            revision: vec![0],
        })
        .collect();
    let fetch = {
        let (reads, volume) = (Arc::clone(&reads), Arc::clone(&volume));
        move |object: usize, start: usize, len: usize| {
            reads.fetch_add(1, Relaxed);
            volume.fetch_add(len as u64, Relaxed);
            bytes[object].slice_unaligned(start..start + len)
        }
    };
    let epoch = Instant::now();
    let now = move || epoch.elapsed().as_nanos() as u64;
    let barrier = Barrier::new(workers + 1);
    let mut arrays = Vec::new();
    let output = Arc::new(Mutex::new(vec![]));
    let batches = Arc::new(AtomicU64::new(0));
    let deliver = {
        let (output, batches) = (Arc::clone(&output), Arc::clone(&batches));
        move |start: u64, array: ArrayRef| {
            batches.fetch_add(1, Relaxed);
            if check {
                output.lock().unwrap().push((start, array))
            }
        }
    };
    let mut takes = 0;
    let mut idle = 0;
    let setup = now();
    let setup_cpu = cpu();
    let scan = Scan::open(plan, query, config).unwrap();
    let setup = now() - setup;
    let setup_cpu = cpu() - setup_cpu;
    let (start, before) = thread::scope(|scope| {
        let mut joins = vec![];
        for seat in 0..workers {
            let (bells, barrier) = (&bells, &barrier);
            let (mut worker, scan, fetch) = (scan.worker(), &scan, &fetch);
            let deliver = &deliver;
            joins.push(scope.spawn(move || {
                let mut local = vec![];
                let mut count = 0u64;
                let mut parked = 0u64;
                let seed = RandomState::new();
                bells[seat].set(thread::current()).unwrap();
                barrier.wait();
                barrier.wait();
                loop {
                    if check && seed.hash_one(count).is_multiple_of(3) {
                        thread::yield_now()
                    }
                    let progress = worker.step(now).unwrap();
                    while let Some(read) = scan.next_read(now()) {
                        let s = read.span();
                        read.complete(
                            now(),
                            Ok(fetch(s.object as usize, s.offset as usize, s.len as usize)),
                        );
                    }
                    match progress {
                        Progress::Output(b) => {
                            if wide {
                                deliver(b.start, b.array)
                            } else {
                                local.push(b.array)
                            }
                            count += 1;
                        }
                        Progress::Continue => count += 1,
                        Progress::Done => break,
                        Progress::Idle => {
                            let start = now();
                            thread::park();
                            parked += now() - start;
                        }
                    }
                }
                (local, count, parked)
            }));
        }
        barrier.wait();
        let start = now();
        let before = cpu();
        barrier.wait();
        for join in joins {
            let (local, count, parked) = join.join().unwrap();
            takes += count;
            idle += parked;
            arrays.extend(local);
        }
        (start, before)
    });
    let (elapsed, cost) = {
        drop(scan);
        (now() - start + setup, cpu() - before + setup_cpu)
    };
    println!(
        "{workers} {elapsed} {cost} {takes} {} {idle} {} {} {}",
        rings.load(Relaxed),
        arrays.len() + batches.load(Relaxed) as usize,
        reads.load(Relaxed),
        volume.load(Relaxed)
    );
    if wide && check {
        let mut sorted = output.lock().unwrap();
        sorted.sort_unstable_by_key(|b| b.0);
        let mut next = 0;
        for (start, a) in sorted.drain(..) {
            assert_eq!(start, next);
            next += a.len() as u64;
            arrays.push(a);
        }
        assert_eq!(next, 2_000_000);
    }
    arrays
}

const SF1: &str = "/mnt/nvme/scandal-sprint.i49MJvUK/tpchgen_sf1/vortex";

fn open(path: &str, session: &VortexSession) -> (Arc<Plan>, ByteBuffer) {
    object(path, session, 0)
}

fn object(path: &str, session: &VortexSession, id: u32) -> (Arc<Plan>, ByteBuffer) {
    let bytes = ByteBuffer::from(std::fs::read(path).unwrap());
    let reader = if path.ends_with(".parquet") {
        scandal_next_parquet::open
    } else {
        scandal_next_vortex::open
    };
    let footer = reader(id, bytes.len() as u64, session);
    let plan = scandal_next::seam::load(&footer, session, |s| {
        let start = s.offset as usize;
        Ok(bytes.slice_unaligned(start..start + s.len as usize))
    })
    .unwrap();
    (Arc::clone(&(*plan)), bytes)
}

fn project(plan: &Plan, names: &[&str], filter: Expression) -> Query {
    let dtype = plan.dtype();
    let paths = names
        .iter()
        .map(|name| FieldOrdinal(dtype.as_struct_fields().find(name).unwrap()).into())
        .collect();
    Query {
        filter: Some(filter.bind(dtype).unwrap()),
        emit: Path::project(dtype, paths).unwrap(),
        ordered: false,
        wanted: Wanted::All,
        rows: None,
    }
}

// In Q2 both build sides finish before the first row. Bind their exact
// key sets once, using the same files as the replay.
fn q2(session: &VortexSession) -> Expression {
    let keys = |table: &str, field: &str, filter: Expression| {
        let (plan, bytes) = open(&format!("{SF1}/{table}.vortex"), session);
        let query = project(&plan, &[field], filter);
        let mut ctx = ExecutionCtx::new(session.clone());
        let mut values = vec![];
        for batch in measure(
            plan,
            query,
            Config::new(session.clone()),
            vec![bytes],
            1,
            false,
            false,
        ) {
            let batch = batch.execute::<StructArray>(&mut ctx).unwrap();
            let a = batch.unmasked_field(0);
            for i in 0..a.len() {
                values.push(a.execute_scalar(i, &mut ctx).unwrap())
            }
        }
        values
    };
    let member = |name: &'static str, v: Vec<Scalar>| {
        in_list_of(col(name), v[0].dtype().clone(), v).unwrap()
    };
    let region = keys("region", "r_regionkey", eq(col("r_name"), lit("EUROPE")));
    let nation = keys("nation", "n_nationkey", member("n_regionkey", region));
    let supplier = keys("supplier", "s_suppkey", member("s_nationkey", nation));
    let part = keys(
        "part",
        "p_partkey",
        and(
            eq(col("p_size"), lit(15i32)),
            like(col("p_type"), lit("%BRASS")),
        ),
    );
    and(member("ps_partkey", part), member("ps_suppkey", supplier))
}

fn rows(arrays: Vec<ArrayRef>, session: &VortexSession) -> Vec<Vec<Scalar>> {
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut rows = vec![];
    for a in arrays {
        let s = a.execute::<StructArray>(&mut ctx).unwrap();
        for i in 0..s.len() {
            rows.push(
                s.iter_unmasked_fields()
                    .map(|a| a.execute_scalar(i, &mut ctx).unwrap())
                    .collect::<Vec<_>>(),
            );
        }
    }
    rows.sort_unstable_by(|a, b| a.partial_cmp(b).unwrap());
    rows
}

fn wide_table(session: &VortexSession) -> (Arc<Plan>, Vec<ByteBuffer>) {
    let mut groups = vec![];
    let mut files = vec![];
    for i in 0..2 {
        let (p, b) = object(
            &format!("/mnt/nvme/clickbench_partitioned/parquet/hits_{i}.parquet"),
            session,
            i,
        );
        files.push(b);
        let Shape::Concat { row_ends, .. } = p.shape() else {
            unreachable!()
        };
        groups.extend((0..row_ends.len()).map(|g| p.get(g).unwrap()));
    }
    (
        Arc::new(Plan::concat(groups[0].dtype().clone(), groups).unwrap()),
        files,
    )
}

// Compare each column in source order, independent of batch boundaries.
fn compare_wide(first: &[ArrayRef], other: &[ArrayRef], session: &VortexSession) {
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut field = |chunks: &[ArrayRef], i| {
        let parts = chunks
            .iter()
            .map(|a| {
                a.clone()
                    .execute::<StructArray>(&mut ctx)
                    .unwrap()
                    .unmasked_field(i)
                    .clone()
            })
            .collect::<Vec<_>>();
        let dtype = parts[0].dtype().clone();
        ChunkedArray::try_new(parts, dtype)
            .unwrap()
            .into_array()
            .execute_arrow(None, &mut ctx)
            .unwrap()
    };
    assert_eq!(first[0].dtype().as_struct_fields().nfields(), 105);
    for i in 0..105 {
        assert!(
            field(first, i).to_data() == field(other, i).to_data(),
            "column {i}"
        );
    }
}

fn main() {
    let args = std::env::args().collect::<Vec<_>>();
    let workers = args[2].parse().unwrap();
    let mode = args.get(3).map_or("check", String::as_str);
    let session = scandal::session::new_scan_session();
    vortex_layout::initialize(&session);
    vortex_file::register_default_encodings(&session);
    let case = args[1].as_str();
    let path = match case {
        "P-hits" => String::new(),
        "P-T6" => "/mnt/nvme/scandal-sprint.i49MJvUK/tpchgen_sf1/parquet/lineitem.parquet".into(),
        "V-T6" => format!("{SF1}/lineitem.vortex"),
        "V-T2" => format!("{SF1}/partsupp.vortex"),
        "V-LIKE" => "/mnt/nvme/clickbench_partitioned/vortex-file-compressed/hits_0.vortex".into(),
        _ => panic!("unknown case"),
    };
    let wide = case == "P-hits";
    let (plan, bytes) = if wide {
        wide_table(&session)
    } else {
        let (p, b) = open(&path, &session);
        (p, vec![b])
    };
    let filters = (case == "V-T2").then(|| q2(&session));
    let mut expected = None;
    let check = mode == "check";
    let mut reference = vec![];
    for round in 0..if check { 3 } else { mode.parse().unwrap() } {
        let (query, req) = match case {
            "P-hits" => {
                let names = (0..105).map(|i| FieldOrdinal(i).into()).collect();
                let emit = Path::project(plan.dtype(), names).unwrap();
                (
                    Query {
                        filter: None,
                        rows: None,
                        ordered: false,
                        wanted: Wanted::All,
                        emit,
                    },
                    None,
                )
            }
            "V-T2" => (
                project(
                    &plan,
                    &["ps_partkey", "ps_suppkey", "ps_supplycost"],
                    filters.clone().unwrap(),
                ),
                None,
            ),
            "V-LIKE" => (
                project(&plan, &["RegionID"], like(col("SearchPhrase"), lit("%a%"))),
                None,
            ),
            _ => {
                let (q, r) = q6(&plan, &session);
                (q, Some(r))
            }
        };
        let mut config = Config::new(session.clone());
        if check {
            config.batch_rows = [usize::MAX, 8191, 3001][round]
        }
        let arrays = measure(
            Arc::clone(&plan),
            query,
            config,
            bytes.clone(),
            workers,
            check,
            wide,
        );
        if wide {
            if check {
                if reference.is_empty() {
                    reference = arrays;
                    continue;
                }
                compare_wide(&reference, &arrays, &session);
                eprintln!("2M x 105 equal");
            }
            continue;
        }
        let result = match req {
            Some(r) => vec![vec![answer(arrays, &r, &session)]],
            None => rows(arrays, &session),
        };
        if check {
            eprintln!("{} rows, first {:?}", result.len(), result.first())
        }
        assert!(!result.is_empty());
        assert!(
            &result == expected.get_or_insert_with(|| result.clone()),
            "different rows"
        );
    }
}
