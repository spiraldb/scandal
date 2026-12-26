//! Run with cargo +ohm test -p scandal-next-vortex --test lattice_work -- --ignored --nocapture


// Use the exact query definitions, footer loader and value comparison of the study.
use std::ops::Range;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::Array;
use arrow_schema::{DataType, Field};
use scandal::plan::{AggRequest, Emit, FieldOrdinal};
use scandal_next::fields::Path;
use scandal_next::lattice::{Bytes, Engine, Lattice, Object, Serial};
use scandal_next::plan::Plan;
use scandal_next::scan::{Config, Progress, Query, Scan, Wanted};
use scandal_next::seam::core::{Frontier, Name, Span};
use vortex_array::aggregate_fn::{AggregateFnVTableExt, fns::sum::Sum};
use vortex_array::arrays::{ChunkedArray, StructArray};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail};
use vortex_expr::{col, lit, lt};
use vortex_functions::expr::like;
use vortex_session::VortexSession;

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use scandal::kernel::RowSet;
use scandal::kernel::group_by::{GroupScratch, eval_grouped_partials};
use scandal_next::lattice::Facts;
use scandal_next::seam::core::{Ask, Made, Region, Standings, Work, Selection, Scope, Inputs, Layout, Recipes, Step};

struct File {
    session: VortexSession,
    bytes: ByteBuffer,
    plan: Arc<Plan>,
}


fn drive(scan: &Scan, file: &ByteBuffer) -> VortexResult<Vec<ArrayRef>> {
    let mut worker = scan.worker();
    let mut out = vec![];
    loop {
        match worker.step(|| 0, 64)? {
            Progress::Output(batch) => out.push(batch.array),
            Progress::Reads(reads) => for read in reads {
                let span = read.span();
                let start = span.offset as usize;
                read.complete(0, Ok(file.slice_unaligned(start..start + span.len as usize)));
            },
            Progress::Continue => {}
            Progress::Idle => vortex_bail!("single worker stalled"),
            Progress::Done => return Ok(out),
        }
    }
}

impl File {
    fn open(path: &str) -> VortexResult<Self> {
        let session = scandal::session::new_scan_session();
        vortex_layout::initialize(&session);
        vortex_file::register_default_encodings(&session);
        let bytes = ByteBuffer::from(std::fs::read(path)?);
        let open = if path.ends_with(".parquet") { scandal_next_parquet::open } else { scandal_next_vortex::open };
        let footer = open(0, bytes.len() as u64, &session);
        let scan = Scan::load(&footer, Config::new(session.clone()));
        drive(&scan, &bytes)?;
        let plan = scan.value(&footer).unwrap().as_ref().clone();
        Ok(Self { session, bytes, plan })
    }

    fn query(&self, case: &str) -> VortexResult<Query> {
        let dtype = self.plan.dtype();
        let fields = dtype.as_struct_fields();
        let hits = fields.find("WatchID").is_some();
        let (id, key, value, text, pattern, one, half) = if hits {
            ("WatchID","CounterID","RegionID","SearchPhrase","%a%",4658028103342584113i64,6916001508030715687i64)
        } else {
            ("l_orderkey","l_returnflag","l_linenumber","l_shipmode","%AIR%",60000,3000000)
        };
        let filter = match case {
            "one" | "half" => {
                let n = Scalar::from(if case == "one" { one } else { half });
                Some(lt(col(id),lit(n.cast(&fields.field(id).unwrap())?)).bind(dtype)?)
            }
            "like" => Some(like(col(text),lit(pattern)).bind(dtype)?),
            _ => None,
        };
        let project = |fields: Vec<usize>| Path::project(dtype, fields.into_iter().map(|i| FieldOrdinal(i).into()).collect());
        let emit = match case {
            "full" => project((0..fields.nfields()).collect())?,
            "count" => Emit::scalar_aggregate(vec![AggRequest::row_count()]),
            "sum" => group(dtype, key, value)?,
            _ => project(vec![fields.find(value).unwrap()])?,
        };
        Ok(Query { rows:None, filter, emit, ordered: true, wanted: Wanted::All })
    }

    fn check(&self, case: &str, a: Vec<ArrayRef>, b: Vec<ArrayRef>) -> VortexResult<usize> {
        let mut ctx = ExecutionCtx::new(self.session.clone());
        let n = a.iter().map(|v| v.len()).sum::<usize>();
        if case == "sum" || case == "count" {
            let mut merge = |arrays: Vec<ArrayRef>| -> VortexResult<BTreeMap<String,i128>> {
                let mut sums = BTreeMap::new();
                for array in arrays {
                    let batch = array.execute::<StructArray>(&mut ctx)?;
                    for i in 0..batch.len() {
                        let field = usize::from(case == "sum");
                        let key = if field == 0 { String::new() } else {
                            batch.unmasked_field(0).execute_scalar(i,&mut ctx)?.to_string()
                        };
                        let value = batch.unmasked_field(field).execute_scalar(i,&mut ctx)?;
                        *sums.entry(key).or_default() += value.as_primitive().as_::<i64>().unwrap() as i128;
                    }
                }
                Ok(sums)
            };
            let sums = merge(b)?;
            assert_eq!(sums,merge(a)?);
            return Ok(sums.len())
        }
        assert_eq!(n,b.iter().map(|v| v.len()).sum::<usize>());
        if n == 0 { return Ok(0) }
        let mut arrow = |arrays: Vec<ArrayRef>| {
            let dtype = arrays[0].dtype().clone();
            let schema = self.session.arrow().to_arrow_schema(&dtype).unwrap();
            let field = Field::new("",DataType::Struct(schema.fields().clone()),false);
            ChunkedArray::try_new(arrays,dtype).unwrap().into_array().execute_arrow(Some(&field), &mut ctx)
        };
        assert!(arrow(a)?.to_data() == arrow(b)?.to_data(), "{case} values differ");
        Ok(n)
    }
}

fn group(dtype: &DType, key: &str, value: &str) -> VortexResult<Emit> {
    let req = AggRequest::expr(col(value.to_owned()).bind(dtype)?,Sum.bind(Default::default()));
    Emit::grouped_aggregate(vec![col(key.to_owned()).bind(dtype)?],vec![req])
}

#[derive(Default)]
struct Cost {
    ops: [u64; 6],
    selected: Vec<Range<u64>>,
}

#[derive(Default)]
struct Visits { decoded: AtomicU64, evaluated: AtomicU64, zones: AtomicU64 }

struct Calls(Scope<Engine>, Arc<Visits>);
impl Recipes<Engine> for Calls {
    fn run(&self, slot: u32, input: Inputs<'_,Engine>) -> VortexResult<Step> {
        let n = input.under.count();
        match self.0.layout().get(slot).unwrap().work {
            Work::Decode(_) => { self.1.decoded.fetch_add(n,Relaxed); }
            Work::Eval(..) => { self.1.evaluated.fetch_add(n,Relaxed); }
            _ => {}
        }
        let step = self.0.run(slot,input)?;
        if let Step::Ready(value,_) = &step
            && value.downcast_ref::<scandal_next::plan::Value>()
                    .is_some_and(|v| v.is::<scandal_next::condition::ZoneTable>()) {
            self.1.zones.fetch_add(1,Relaxed);
        }
        Ok(step)
    }
}
struct Trace(Lattice, Mutex<Cost>, Arc<Visits>);

impl Frontier<Engine> for Trace {
    type Facts = Facts;
    fn open(&self) -> (Range<u64>,Facts) { self.0.open() }
    fn split(&self,r:&Region,f:Facts,at:u64) -> (Facts,Facts) { self.0.split(r,f,at) }
    fn next(&self,r:&Region,f:&mut Facts,m:&[Made<'_,Engine>],v:&dyn Standings) -> Ask<Engine> {
        let ask = self.0.next(r,f,m,v);
        let mut cost = self.1.lock().unwrap();
        match &ask {
            Ask::Enter(scope) => {
                let layout = scope.layout();
                let mut copy = Layout::new(layout.at(),layout.node(),layout.rows().clone());
                for (_,name) in layout.sources() { copy.source(name); }
                for i in 0..layout.len() {
                    let slot = layout.get(i as u32).unwrap();
                    copy.slot(slot.work,slot.rows.clone(),slot.inputs,slot.spans);
                    let op = match slot.work {
                        Work::Cell(_) => 0, Work::Open(_) => 1, Work::Decode(_) => 2,
                        Work::Eval(..) => 3, Work::Emit => 4, Work::Narrow(_) => 5,
                    };
                    cost.ops[op] += 1;
                }
                let Ask::Enter(s) = ask else { unreachable!() };
                return Ask::Enter(copy.with(Box::new(Calls(s,self.2.clone()))));
            }
            Ask::Close(rows,Some(_)) => rows.as_set().visit_runs(|run| cost.selected.push(run)),
            _ => {}
        }
        ask
    }
}

fn measure_work(file: &File, q: Query) -> VortexResult<(Vec<ArrayRef>, RowSet, RowSet, String)> {
    let mut l = Lattice::new(b"file",file.plan.clone(),q,file.session.clone())?;
    l.sources.push(Object { name: vec![0], revision: vec![0] });
    let trace = Trace(l,Mutex::default(),Arc::default());
    let mut spans = vec![];
    let mut fetch = |_: Name<'_>, s: &Span| {
        spans.push(s.bytes.clone());
        Ok(Bytes(file.bytes.slice_unaligned(s.bytes.start as usize..s.bytes.end as usize)))
    };
    let out = Serial { fetch: &mut fetch, pick: None, clock: &|| 0 }.run(&trace).unwrap();
    let arrays = out.batches.into_iter().map(|b| b.unwrap().value.downcast_ref::<ArrayRef>().unwrap().clone()).collect();
    let c = out.counts;
    let cost = trace.1.into_inner().unwrap();
    let [cell,open,decode,eval,emit,narrow] = cost.ops;
    let s = format!("{}/{}/{open}/{decode}/{eval} cells={cell} emit={emit} narrow={narrow} recipes={} D={} E={} Z={}",c.reads,c.bytes,c.recipes,trace.2.decoded.load(Relaxed),trace.2.evaluated.load(Relaxed),trace.2.zones.load(Relaxed));
    spans.sort_by_key(|r|r.start);
    let bytes = RowSet::from_ranges(spans);
    assert_eq!(bytes.len(),c.bytes);
    Ok((arrays, RowSet::from_ranges(cost.selected), bytes,s))
}

#[test]
#[ignore = "uses local whole files"]
fn work() -> VortexResult<()> {
    for (name,path) in [
        ("HP","/mnt/nvme/clickbench_partitioned/parquet/hits_0.parquet"),
        ("HV","/mnt/nvme/clickbench_partitioned/vortex-file-compressed/hits_0.vortex"),
        ("LP","/mnt/nvme/scandal-sprint.i49MJvUK/tpchgen_sf1/parquet/lineitem.parquet"),
        ("LV","/mnt/nvme/scandal-sprint.i49MJvUK/tpchgen_sf1/vortex/lineitem.vortex"),
    ] {
        let f = File::open(path)?;
        for case in ["full","one","half","like","count","sum"] {
            let (a,sel,bytes,s) = measure_work(&f,f.query(case)?)?;
            let mut q = f.query(case)?;
            q.filter = None;
            q.rows = Some(sel);
            // Grouping control uses both columns and the same partial grouping kernel,
            // bypassing all optional zone evidence for the two expressions.
            let mut agg = None;
            if case == "sum" {
                let fields = f.plan.dtype().as_struct_fields();
                let (key,val) = if name.starts_with('H') { ("CounterID","RegionID") } else { ("l_returnflag","l_linenumber") };
                q.emit = Path::project(f.plan.dtype(),[key,val].map(|n|FieldOrdinal(fields.find(n).unwrap()).into()).to_vec())?;
                let Emit::Project(e) = &q.emit else { unreachable!() };
                agg = Some(group(e.dtype(),key,val)?);
            }
            let (mut b,_,oracle,t) = measure_work(&f,q)?;
            if let Some(Emit::Aggregate {keys,measures}) = agg {
                let mut ctx = ExecutionCtx::new(f.session.clone());
                let mut scratch = GroupScratch::default();
                for a in &mut b { *a = eval_grouped_partials(a,&keys,&measures,&mut scratch,&mut ctx)?; }
            }
            let n = f.check(case,a,b)?;
            if let Some(filter) = match case {
                "one" | "half" => Some(if name.starts_with('H') { "WatchID" } else { "l_orderkey" }),
                "like" => Some(if name.starts_with('H') { "SearchPhrase" } else { "l_shipmode" }),
                _ => None,
            } {
                // Establish which bytes belong to neither output nor a full scan of the predicate.
                let mut all = f.query(case)?;
                all.filter = None;
                let idx = f.plan.dtype().as_struct_fields().find(filter).unwrap();
                all.emit = Path::project(f.plan.dtype(),vec![FieldOrdinal(idx).into()])?;
                let (_,_,inputs,u) = measure_work(&f,all)?;
                let payload = inputs.union(&oracle);
                println!("BASE {name} {case} {u} extra={} saved={}",bytes.difference(&payload).len(),payload.difference(&bytes).len());
            }
            println!("WORK {name} {case} {n} {s} -> {t} minus={} plus={}",bytes.difference(&oracle).len(),oracle.difference(&bytes).len());
        }
    }
    Ok(())
}
