//! Resolve the footer once. Default modes replay one in-memory file on one worker.
//! Enable join-counts for recipe and codec counts, leave it off for timings.
//! join-counts, join-time and join-profile compare both engines on the Tokio file device.
//! lattice FILE [counts|cpu|profile|present|serial] [full|unordered|one|half|like|count|sum]
#[path = "lattice/large.rs"]
mod large;
#[path = "lattice/replay.rs"]
mod replay;
#[path = "lattice/join.rs"]
mod join;

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::Array;
use arrow_schema::{DataType, Field};
use rustix::time::{ClockId, clock_gettime};
use scandal::plan::{AggRequest, Emit, FieldOrdinal};
#[cfg(feature = "join-counts")]
use scandal_next::counters;
use scandal_next::fields::Path;
use scandal_next::lattice::{Bytes, Engine, Lattice, Object, Serial};
use scandal_next::plan::Plan;
use scandal_next::scan::{Config, Progress, Query, Scan, Wanted};
use scandal_next::seam::core::{Frontier, Name, Span};
use scandal_next::seam::core::serial::Counts;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, fns::sum::Sum};
use vortex_array::arrays::{ChunkedArray, StructArray};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::{col, lit, lt};
use vortex_functions::expr::like;
use vortex_session::VortexSession;

fn cpu() -> u64 {
    let t = clock_gettime(ClockId::ThreadCPUTime);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

struct File {
    session: VortexSession,
    bytes: ByteBuffer,
    plan: Arc<Plan>,
}

type Output = (Vec<ArrayRef>, Counts);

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
        let plan = Arc::clone(&*scandal_next::seam::load(&footer, &session, |s| {
            let start = s.offset as usize;
            Ok(bytes.slice_unaligned(start..start + s.len as usize))
        })?);
        Ok(Self { session, bytes, plan })
    }

    fn query(&self, case: &str) -> VortexResult<Query> {
        self.query_with_bounds(case,Self::thresholds(self.plan.rows()))
    }

    fn query_with_bounds(&self, case: &str, bounds: (i64,i64)) -> VortexResult<Query> {
        let dtype = self.plan.dtype();
        let fields = dtype.as_struct_fields();
        let hits = fields.find("WatchID").is_some();
        let (id, key, value, text, pattern, one, half) = if hits {
            ("WatchID","CounterID","RegionID","SearchPhrase","%a%",4658028103342584113i64,6916001508030715687i64)
        } else {
            let (one,half) = bounds;
            ("l_orderkey","l_returnflag","l_linenumber","l_shipmode","%AIR%",one,half)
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
            "fixed" => project([id,key,value,"UserID"].map(|name|fields.find(name).unwrap()).into())?,
            "four" => project([id,key,value,text].map(|name|fields.find(name).unwrap()).into())?,
            "top" => project(vec![fields.find(id).unwrap()])?,
            "full" | "unordered" => project((0..fields.nfields()).collect())?,
            "count" => Emit::scalar_aggregate(vec![AggRequest::row_count()]),
            "sum" => group(dtype, key, value)?,
            _ => project(vec![fields.find(value).unwrap()])?,
        };
        Ok(Query { rows:None, filter, emit, ordered: case != "unordered", wanted: Wanted::All })
    }

    fn present(&self, case: &str) -> VortexResult<Output> {
        Scan::take_recipe_calls();
        let scan = Scan::open(self.plan.clone(), self.query(case)?, Config::new(self.session.clone()))?;
        let arrays = drive(&scan, &self.bytes)?;
        let stats = scan.stats();
        Ok((arrays, Counts { reads: stats.reads, bytes: stats.bytes_read,
            recipes: Scan::take_recipe_calls().unwrap_or_default(), ..Counts::default() }))
    }

    fn frontier(&self, case: &str) -> VortexResult<Lattice> {
        let query = self.query(case)?;
        let mut l = Lattice::new(b"file",self.plan.clone(),query,self.session.clone())?;
        l.sources.push(Object { name: vec![0], revision: vec![0] });
        Ok(l)
    }

    fn run(&self, l: &impl Frontier<Engine>) -> VortexResult<Output> {
        let mut fetch = |_: Name<'_>, s: &Span| Ok(Bytes(self.bytes.slice_unaligned(s.bytes.start as usize..s.bytes.end as usize)));
        let out = Serial { fetch: &mut fetch, pick: None, clock: &|| 0 }.run(l).map_err(|e| vortex_err!("{e:?}"))?;
        let arrays = out.batches.into_iter().map(|b| {
            let b = b.map_err(|e| vortex_err!("{e:?}"))?;
            Ok(b.value.downcast_ref::<ArrayRef>().unwrap().clone())
        }).collect::<VortexResult<_>>()?;
        Ok((arrays,out.counts))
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

#[inline(never)]
fn measure(file: &File, case: &str, serial: bool) -> VortexResult<Output> {
    if serial { file.run(&file.frontier(case)?) } else { file.present(case) }
}

fn main() -> VortexResult<()> {
    let mut args = std::env::args().skip(1);
    let path = args.next().expect("file");
    let mode = args.next().unwrap_or_else(|| "counts".into());
    let only = args.next();
    #[cfg(feature = "remote")]
    if let Some(profile) = mode.strip_prefix("remote-") {
        return join::remote::run(&path,profile,only.as_deref())
    }
    if mode.starts_with("join-") {
        let paths = if std::path::Path::new(&path).is_dir() {
            let ext = if path.ends_with("parquet") { "parquet" } else { "vortex" };
            (0..std::env::var("JOIN_FILES").map_or(100,|n| n.parse().unwrap())).map(|i|format!("{path}/hits_{i}.{ext}")).collect()
        } else { vec![path] };
        return join::run(&File::table(&paths)?,&paths,&mode,only.as_deref())
    }
    let file = File::open(&path)?;
    for case in ["full","one","half","like","count","sum"] {
        if only.as_deref().is_some_and(|c| c != case) { continue }
        match mode.as_str() {
            "profile" => replay::profile(&file,case)?,
            "counts" => {
                #[cfg(feature = "join-counts")]
                counters::start(|| 0);
                let (a,p) = measure(&file,case,false)?;
                #[cfg(feature = "join-counts")]
                let present = counters::take();
                let (b,s) = measure(&file,case,true)?;
                #[cfg(feature = "join-counts")]
                let serial = counters::take();
                #[cfg(feature = "join-counts")]
                eprintln!("{case} decodes {}/{} batches {}/{}",present.decodes,serial.decodes,a.len(),b.len());
                if case == "sum" {
                    for (side,arrays) in [("present",&a),("serial",&b)] {
                        let mut sizes = BTreeMap::new();
                        for batch in arrays { *sizes.entry(batch.len()).or_insert(0usize) += 1; }
                        eprintln!("{side} batches by partial row count {sizes:?}");
                    }
                }
                let n = file.check(case,a,b)?;
                #[cfg(feature = "join-counts")]
                println!("{case} {n} {}/{}/{} {}/{}/{} regions {}",p.reads,p.bytes,p.recipes,s.reads,s.bytes,s.recipes,s.regions);
                #[cfg(not(feature = "join-counts"))]
                println!("{case} {n} reads {}/{} bytes {}/{} regions {}",p.reads,s.reads,p.bytes,s.bytes,s.regions);
            }
            "cpu" => for i in 0..4 {
                for serial in [i%2==1,i%2==0] {
                    let start = cpu();
                    drop(measure(&file,case,serial)?);
                    if i > 0 { println!("{case} {serial} {}",cpu()-start); }
                }
            },
            "present" | "serial" => drop(measure(&file,case,mode=="serial")?),
            _ => vortex_bail!("unknown mode"),
        }
    }
    Ok(())
}

#[cfg(test)]
mod order_tests {
    use super::*;
    use scandal_next::plan::Children;
    use vortex_array::dtype::{Nullability, StructFields};

    #[test]
    fn both_delivery_modes_project_the_whole_table() {
        let dtype = DType::Struct(StructFields::new(
            ["l_linenumber", "other"].into_iter().collect(),
            vec![DType::Bool(Nullability::NonNullable); 2],
        ), Nullability::NonNullable);
        let file = File {
            session: scandal::session::new_scan_session(),
            bytes: Vec::<u8>::new().into(),
            plan: Arc::new(Plan::structure(4, dtype, Children::new(|_| unreachable!()), None).unwrap()),
        };
        let full = file.query("full").unwrap();
        let any = file.query("unordered").unwrap();
        assert!(full.ordered && !any.ordered);
        let (Emit::Project(a), Emit::Project(b)) = (full.emit, any.emit) else { panic!() };
        assert_eq!(a, b);
    }
}
