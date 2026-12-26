//! A directory is one scan. Resolve footers before the paired interval.
use std::collections::BinaryHeap;
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};

use arrow_array::Int64Array;
use arrow_schema::DataType;
use scandal_next::condition::Advice;
use scandal_next::scan::{Config, Progress, Query, Scan, Wanted};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_array::arrays::{StructArray, struct_::StructArrayExt};
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_arrow::ExecuteArrowExt;
use vortex_error::{VortexResult, vortex_bail};
use vortex_expr::col;
use vortex_functions::expr::dynamic;
use vortex_session::VortexSession;

use super::{File, Plan};

#[test]
fn top_keeps_multiplicity_across_workers_and_ignores_stale_candidates() {
    let top = Top::default();
    top.merge((50..200).rev());
    top.merge(0..50);
    top.merge([3,101,99].into_iter());
    assert_eq!(top.bound.load(Relaxed),98);
    assert_eq!(top.result(),(0..=3).chain(3..99).collect::<Vec<_>>());
}

#[test]
fn lineitem_bounds_scale_with_the_table() {
    assert_eq!(File::thresholds(179_998_372),(1_800_000,90_000_000));
    assert_eq!(File::thresholds(59_986_052),(600_000,30_000_000));
}

impl File {
    pub(super) fn thresholds(rows:u64) -> (i64,i64) {
        let scale = ((rows+3_000_000)/6_000_000).max(1) as i64;
        (60_000*scale,3_000_000*scale)
    }

    pub(super) fn table(paths:&[String]) -> VortexResult<Self> {
        let session = scandal::session::new_scan_session();
        vortex_layout::initialize(&session);
        vortex_file::register_default_encodings(&session);
        let mut plans = Vec::new();
        for (i,path) in paths.iter().enumerate() {
            let f = std::fs::File::open(path)?;
            let open = if path.ends_with(".parquet") { scandal_next_parquet::open } else { scandal_next_vortex::open };
            let footer = if let Ok(indices) = std::env::var("JOIN_LEAVES") {
                let leaves = indices.split(',').map(str::parse).collect::<Result<Vec<_>,_>>().expect("physical leaf numbers");
                scandal_next_parquet::open_projected(i.try_into()?,f.metadata()?.len(),&session,leaves)
            } else { open(i.try_into()?,f.metadata()?.len(),&session) };
            let scan = Scan::load(&footer,Config::new(session.clone()));
            let mut worker = scan.worker();
            loop {
                match worker.step(||0,64)? {
                    Progress::Reads(reads) => for read in reads {
                        let span = read.span();
                        assert_eq!(span.object as usize,i);
                        let mut buf = vec![0;span.len as usize];
                        f.read_exact_at(&mut buf,span.offset)?;
                        read.complete(0,Ok(buf.into()));
                    },
                    Progress::Continue => {}
                    Progress::Done => break,
                    _ => vortex_bail!("footer stalled"),
                }
            }
            plans.push(scan.value(&footer).unwrap().as_ref().clone());
        }
        let plan = if plans.len() == 1 { plans.pop().unwrap() } else {
            Arc::new(Plan::concat(plans[0].dtype().clone(),plans)?)
        };
        Ok(Self { session,bytes:Vec::<u8>::new().into(),plan })
    }
}

pub(super) struct Top {
    heap: Mutex<BinaryHeap<i64>>,
    bound: AtomicI64,
}

impl Default for Top {
    fn default() -> Self { Self { heap:Mutex::default(),bound:AtomicI64::new(i64::MAX) } }
}

impl Top {
    pub fn query(self:&Arc<Self>, file:&File) -> VortexResult<Query> {
        let mut q = file.query("top")?;
        let dtype = file.plan.dtype();
        let fields = dtype.as_struct_fields();
        let key = if fields.find("WatchID").is_some() { "WatchID" } else { "l_orderkey" };
        let ty = fields.field(key).unwrap();
        let target = ty.clone();
        let top = self.clone();
        let expr = dynamic(CompareOperator::Lte,move || {
            let n = top.bound.load(Relaxed);
            (n != i64::MAX).then(|| Scalar::from(n).cast(&target).unwrap().into_value().unwrap())
        },ty,true,col(key));
        q.wanted = Wanted::Candidates(vec![Advice::new(expr.bind(dtype)?)?]);
        q.ordered = false;
        Ok(q)
    }

    fn merge(&self, values:impl Iterator<Item=i64>) {
        let mut heap = self.heap.lock().unwrap();
        for v in values {
            if heap.len() < 100 { heap.push(v); }
            else if v < *heap.peek().unwrap() { *heap.peek_mut().unwrap() = v; }
        }
        if heap.len() == 100 { self.bound.store(*heap.peek().unwrap(),Relaxed); }
    }

    pub fn add(&self, array:ArrayRef,session:&VortexSession) -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(session.clone());
        let batch = array.execute::<StructArray>(&mut ctx)?;
        let keys = batch.unmasked_field(0).clone().execute_arrow(None,&mut ctx)?;
        let keys = arrow_cast::cast(&keys,&DataType::Int64)?;
        let keys = keys.as_any().downcast_ref::<Int64Array>().unwrap();
        let limit = self.bound.load(Relaxed);
        self.merge(keys.iter().flatten().filter(|v| *v < limit));
        Ok(())
    }

    pub fn bound(&self) -> i64 { self.bound.load(Relaxed) }

    pub fn result(&self) -> Vec<i64> { self.heap.lock().unwrap().clone().into_sorted_vec() }
}
