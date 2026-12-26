//! Check each reader on Serial and threaded workers with fresh planner histories.

#[path = "../../../scandal-next-core/tests/driver/mod.rs"]
pub(super) mod driver;

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use scandal::plan::FieldOrdinal;
use scandal::kernel::RowSet;
use scandal_next::fields::Path;
use scandal_next::plan::{Directory, Plan, Shape, ColumnPlan, Need};
use scandal_next::scan::{Query, Scan, Wanted};
use scandal_next::seam::core::serial::{Counts, Serial};
use scandal_next::seam::core::{Name, Span};
use scandal_next::lattice::{Bytes as Buffer, Engine, Lattice, Object};
use vortex_array::ArrayRef;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::Expression;
use vortex_session::VortexSession;

use crate::common::{Open, Rng, resolve, run};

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
    let object = Object { name: b"file".to_vec(), revision: b"0".to_vec() };
    let make = || -> VortexResult<Lattice> {
        let query = Query {
            rows: None,
            filter: filter.map(|filter| filter.bind(&dtype)).transpose()?,
            emit: Path::project(&dtype, projection.iter().map(|&field| FieldOrdinal(field).into()).collect())?,
            ordered: true,
            wanted: Wanted::All,
        };
        let mut frontier = Lattice::new(b"table", plan.clone(), query, session.clone())?;
        frontier.sources.push(Object { name: object.name.clone(), revision: object.revision.clone() });
        Ok(frontier)
    };
    let frontier = make()?;
    let mut fetch = |name: Name<'_>, span: &Span| {
        assert_eq!(name.source(), span.source);
        fetched.push(span.bytes.clone());
        Ok(Buffer(ByteBuffer::from(file.slice(span.bytes.start as usize..span.bytes.end as usize))))
    };
    let at_once = at_once.unwrap_or_else(|| rng.below(2) == 0);
    let mut order = Rng(rng.next());
    let mut pick = |flying: usize| order.below(flying);
    let serial = Serial::<Engine> { fetch: &mut fetch, pick: if at_once { None } else { Some(&mut pick) }, clock: &|| 0 };
    let outcome = serial.run(&frontier).map_err(|broken| vortex_err!("{broken:?}"))?;
    let reference = RowSet::from_ranges(fetched.clone());
    for workers in [1,2,8,32] {
        let landed = Mutex::new(vec![]);
        let (actual,bytes,recipes) = driver::run_order(&make()?,workers,!at_once,|name,span| {
            landed.lock().unwrap().push(span.bytes.clone());
            assert_eq!(name,Name { object: b"file",revision: b"0" });
            Ok(Buffer(ByteBuffer::from(file.slice(span.bytes.start as usize..span.bytes.end as usize))))
        });
        let ranges = RowSet::from_ranges(landed.into_inner().unwrap());
        assert_eq!(bytes,ranges.len(),"duplicate bytes with {workers} workers");
        // Completion order changes which optional evidence wins and which
        // eligible projection pages can be decoded in the same run.
        if filter.is_none() { assert_eq!(ranges,reference,"workers {workers}"); }
        if ranges != reference || recipes != outcome.counts.recipes {
            eprintln!("{workers} workers, immediate {at_once}, {projection:?}, bytes +{}/-{}, recipes {recipes} vs {}",
                ranges.difference(&reference).len(),reference.difference(&ranges).len(),outcome.counts.recipes);
        }
        assert_eq!(actual.len(),outcome.batches.len());
        for (got,want) in actual.iter().zip(&outcome.batches) {
            let (got,want) = (got.as_ref().unwrap(),want.as_ref().unwrap());
            assert_eq!(got.rows,want.rows);
            let a = crate::common::arrow(got.value.downcast_ref::<ArrayRef>().unwrap().clone(),session);
            let b = crate::common::arrow(want.value.downcast_ref::<ArrayRef>().unwrap().clone(),session);
            assert!(a.as_ref() == b.as_ref() || crate::common::same_rows(&a, &b), "workers {workers}");
        }
    }
    fetched.sort_by_key(|r| r.start);
    assert!(fetched.windows(2).all(|w| w[0].end <= w[1].start));
    let mut batches = vec![];
    for batch in outcome.batches {
        match batch {
            Ok(batch) => batches.push(batch.value.downcast_ref::<ArrayRef>().ok_or_else(|| vortex_err!("a batch holds no array"))?.clone()),
            Err(failure) => vortex_bail!("{failure:?}"),
        }
    }
    Ok((batches, outcome.counts))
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
