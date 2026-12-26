//! Check each reader on the cursor with one and more workers, against the first engine.

#[path = "../../../scandal-next/tests/support/image.rs"]
pub(super) mod image;

use std::sync::Arc;

use bytes::Bytes;
use scandal::plan::FieldOrdinal;
use scandal::kernel::RowSet;
use scandal_next::fields::Path;
use scandal_next::plan::{Directory, Plan, Shape, ColumnPlan, Need};
use scandal_next::counters;
use scandal_next::scan::{Query, Scan, Wanted};
use vortex_array::ArrayRef;
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_expr::Expression;
use vortex_session::VortexSession;

use crate::common::{Open, Rng, resolve, run};

#[derive(Clone, Copy, Debug, Default)]
pub struct Counts { pub reads: u64, pub bytes: u64, pub decodes: u64 }

impl std::ops::AddAssign for Counts {
    fn add_assign(&mut self, other: Self) {
        (self.reads, self.bytes, self.decodes) = (self.reads + other.reads, self.bytes + other.bytes, self.decodes + other.decodes);
    }
}

#[derive(Debug, Default)]
pub struct Present {
    reads: u64,
    bytes: u64,
    recipes: Option<u64>,
    extra_reads: usize,
    extra_bytes: usize,
}

/// Compare the same directory and query, including the cost of the footer.
pub fn compare(
    total: &mut Present, seed: u64, rng: &mut Rng, open: Open, file: &Bytes,
    filter: Option<&Expression>, projection: &[usize], session: &VortexSession,
) -> VortexResult<(Vec<ArrayRef>,Vec<ArrayRef>,Counts)> {
    compare_reads(total,seed,rng,open,file,filter,projection,session,|_,_| {})
}

pub fn compare_reads(
    total: &mut Present, seed: u64, rng: &mut Rng, open: Open, file: &Bytes,
    filter: Option<&Expression>, projection: &[usize], session: &VortexSession,
    observe: impl FnOnce(&[std::ops::Range<u64>], &[std::ops::Range<u64>]),
) -> VortexResult<(Vec<ArrayRef>,Vec<ArrayRef>,Counts)> {
    let dtype = resolve(&open(0,file.len() as u64,session),file,rng,session)?.dtype().clone();
    let plan = Arc::new(Directory::plan(dtype,vec![open(0,file.len() as u64,session)]));
    let mut reads = vec![];
    let columns = projection.iter().map(|&i| FieldOrdinal(i).into()).collect();
    Scan::take_recipe_calls();
    let (baseline,stats) = run(|s| reads.push(s.offset..s.offset + u64::from(s.len)),rng,plan,
        std::slice::from_ref(file),filter,columns,Wanted::All,session)?;
    if let Some(n) = Scan::take_recipe_calls() {
        assert!(n >= stats.leaves_opened);
        *total.recipes.get_or_insert(0) += n;
    }
    total.reads += stats.reads;
    total.bytes += stats.bytes_read;
    let mut fetched = vec![];
    let (batches,counts) = measured(&mut fetched,None,rng,open,file,filter,projection,session)?;
    observe(&reads,&fetched);
    if counts.reads > stats.reads || counts.bytes > stats.bytes_read {
        total.extra_reads += usize::from(counts.reads > stats.reads);
        total.extra_bytes += usize::from(counts.bytes > stats.bytes_read);
        let added = RowSet::from_ranges(fetched).difference(&RowSet::from_ranges(reads));
        if !added.is_empty() {
            let file_plan = resolve(&open(0,file.len() as u64,session),file,&mut Rng(1),session)?;
            if matches!(file_plan.shape(), Shape::Struct { .. }) {
                for i in 0..file_plan.dtype().as_struct_fields().nfields() {
                    let mut ranges = vec![];
                    leaves(file_plan.field(i)?.as_ref(),&mut ranges)?;
                    let set = RowSet::from_ranges(ranges);
                    println!("field {i} {:?} added {}",set.bounds(),added.intersect(&set).len());
                }
            }
        }
        println!("extra {seed} {projection:?} {}/{} -> {}/{} outside {} {:?} {:?}",
            stats.reads,stats.bytes_read,counts.reads,counts.bytes,added.len(),added.bounds(),filter.map(ToString::to_string));
    }
    Ok((baseline.into_iter().map(|b| b.array).collect(),batches,counts))
}

/// The batches in the order of their rows, and what the run did. Reads land one at a time, in an
/// order that `rng` gives, or each when it is issued.
#[allow(dead_code)]
pub fn scan(
    rng: &mut Rng, open: Open, file: &Bytes, filter: Option<&Expression>, projection: &[usize], session: &VortexSession,
) -> VortexResult<(Vec<ArrayRef>, Counts)> {
    let at_once = rng.below(2) == 0;
    ordered(rng, open, file, filter, projection, session, at_once)
}

pub fn ordered(
    rng: &mut Rng, open: Open, file: &Bytes, filter: Option<&Expression>, projection: &[usize],
    session: &VortexSession, at_once: bool,
) -> VortexResult<(Vec<ArrayRef>, Counts)> {
    measured(&mut vec![],Some(at_once),rng,open,file,filter,projection,session)
}

fn measured(
    fetched: &mut Vec<std::ops::Range<u64>>, at_once: Option<bool>,
    rng: &mut Rng, open: Open, file: &Bytes, filter: Option<&Expression>, projection: &[usize], session: &VortexSession,
) -> VortexResult<(Vec<ArrayRef>, Counts)> {
    let footer = open(0, file.len() as u64, session);
    // The type of the table, as if from a catalog.
    let dtype = resolve(&footer, file, rng, session)?.dtype().clone();
    let plan = Arc::new(Directory::plan(dtype.clone(), vec![open(0, file.len() as u64, session)]));
    run_plan(rng,plan,file,filter,projection,session,at_once,fetched)
}

#[allow(dead_code)]
pub fn on(rng: &mut Rng, plan: Arc<Plan>, file: &Bytes, filter: Option<&Expression>, projection: &[usize],
    session: &VortexSession, at_once: bool) -> VortexResult<(Vec<ArrayRef>, Counts)> {
    run_plan(rng,plan,file,filter,projection,session,Some(at_once),&mut vec![])
}

fn run_plan(rng: &mut Rng, plan: Arc<Plan>, file: &Bytes, filter: Option<&Expression>, projection: &[usize],
    session: &VortexSession, at_once: Option<bool>, fetched: &mut Vec<std::ops::Range<u64>>) -> VortexResult<(Vec<ArrayRef>, Counts)> {
    let dtype = plan.dtype().clone();
    let at_once = at_once.unwrap_or_else(|| rng.below(2) == 0);
    let mut order = Rng(rng.next());
    let mut first = None;
    for workers in [1,2,8,32] {
        let query = Query {
            rows: None,
            filter: filter.map(|filter| filter.bind(&dtype)).transpose()?,
            emit: Path::project(&dtype, projection.iter().map(|&field| FieldOrdinal(field).into()).collect())?,
            ordered: true,
            wanted: Wanted::All,
        };
        let mut landed = vec![];
        let mut pick = |flying: usize| order.below(flying);
        let setup = image::Setup { sources: image::one(b"file"), workers,
            pick: if at_once { None } else { Some(&mut pick) }, ..Default::default() };
        counters::start(|| 0);
        let mut answer = image::scan(plan.clone(), query, session, setup, |name, span| {
            assert_eq!(name.object, b"file");
            landed.push(span.clone());
            Ok(ByteBuffer::from(file.slice(span.start as usize..span.end as usize)))
        })?;
        let counts = Counts { reads: answer.reads, bytes: answer.bytes, decodes: counters::take().decodes };
        assert_eq!(answer.bytes,RowSet::from_ranges(landed.clone()).len(),"duplicate bytes with {workers} workers");
        answer.batches.sort_by_key(|batch| batch.sequence);
        let rows: Vec<u64> = answer.batches.iter().flat_map(|batch| batch.positions()).collect();
        let batches: Vec<_> = answer.batches.into_iter().map(|batch| batch.array).collect();
        let Some((_, _, expected, want, _)) = &first else {
            let array = batches.iter().map(|a| crate::common::arrow(a.clone(),session)).collect::<Vec<_>>();
            first = Some((batches, counts, rows, array, fetched.extend(landed)));
            continue
        };
        assert_eq!(&rows,expected,"workers {workers}");
        let got = batches.iter().map(|a| crate::common::arrow(a.clone(),session)).collect::<Vec<_>>();
        let joined = |parts: &[arrow_array::ArrayRef]| parts.iter().map(|a| a.len()).sum::<usize>();
        assert_eq!(joined(&got),joined(want),"workers {workers}");
        if !got.is_empty() {
            let all = |parts: &[arrow_array::ArrayRef]| arrow_select::concat::concat(&parts.iter().map(|a| a.as_ref()).collect::<Vec<_>>()).unwrap();
            let (a,b) = (all(&got),all(want));
            assert!(a.as_ref() == b.as_ref() || crate::common::same_rows(&a, &b), "workers {workers}");
        }
    }
    let (batches, counts, ..) = first.unwrap();
    Ok((batches, counts))
}

fn leaves(plan: &ColumnPlan, ranges: &mut Vec<std::ops::Range<u64>>) -> VortexResult<()> {
    match plan.shape() {
        Shape::Concat { row_ends,.. } => for i in 0..row_ends.len() { leaves(plan.get(i)?.as_ref(),ranges)?; },
        Shape::Leaf(l) => for need in l.inputs() {
            if let Need::Bytes(b) = need { ranges.push(b.offset..b.offset+u64::from(b.len)); }
        },
        Shape::Dict { codes,values } => { leaves(codes,ranges)?; leaves(values,ranges)?; }
        _ => {}
    }
    Ok(())
}
