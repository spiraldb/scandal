//! Cursor execution over the same bound scan as the lattice control.
use super::{Lattice, Output, Shape, ZoneTable};
use scandal::kernel::AccumulatorSet;
use scandal::kernel::group_by::group_by_field_names;
use scandal::plan::IntegerSum;
use scandal_next_core::cursor::Cursor;
use std::sync::Arc;
use std::task::Poll;
use vortex_array::ArrayRef;
mod pages;
use pages::{page_at,overlaps};
use arc_swap::ArcSwapOption;
use super::{Book,Bytes,Engine,Goal,ConditionId};
use scandal_next_core::{Bank,Worker};
use scandal_next_core::seam::Failure;
use std::sync::atomic::{AtomicUsize,Ordering::AcqRel};
use crate::plan::{ColumnPlan,Span};
use parking_lot::Mutex;
use scandal::kernel::RowSet;
use scandal::kernel::project::execute_projected_array;
use scandal::compile::apply_bound_rebound;
use scandal_next_core::cursor::{Push,Slot,Stretch};
use scandal_next_core::seam::Decl;
use std::ops::Range;
use std::sync::OnceLock;
use vortex_buffer::ByteBuffer;
use vortex_array::arrays::{BoolArray,bool::BoolArrayExt};
use vortex_expr::ArrayExprExt;
use vortex_error::VortexResult;

pub type Zones = Cursor<Arc<ZoneTable>, Option<AccumulatorSet>,Engine>;

impl Lattice {
    /// Whole visible, reorderable measure supplied by one resident table.
    pub fn zones(&self, workers: usize, ring: impl Fn(usize) + Send + Sync + 'static,
                 handoff_zones: usize) -> Arc<Zones> {
        assert!(self.query.conditions.is_empty() && self.query.rows.is_none());
        assert!(matches!(self.plan.shape(), Shape::Struct { .. }));
        assert_eq!(self.limit, u64::MAX);
        let Output::Aggregate { keys, requests, .. } = self.query.aggregate().unwrap() else { unreachable!() };
        assert!(keys.is_empty() && requests.len() == 1 && requests[0].func().is::<IntegerSum>());
        let field = requests[0].top_field_ordinal().unwrap();
        let table = self.plan.zone_cells(&[field],false)
            .find_map(|(_,cell)| cell.ready()?.downcast::<ZoneTable>().ok()).unwrap();
        assert_eq!(table.row_ends().last(), Some(&self.plan.rows()));
        let zones = 0..table.row_ends().len();
        Arc::new(Cursor::new((0..workers).map(|_| None).collect(), ring, table, zones, 10*handoff_zones,self.plan.rows()))
    }

    pub fn poll_zones(&self, scan: &Zones, seat: &mut Worker<Arc<Zones>>) -> Poll<Result<bool,Failure<Engine>>> {
        let Output::Aggregate { requests, .. } = self.query.aggregate().unwrap() else { unreachable!() };
        seat.run_one(|table, indices, state, _| {
            let mut ctx = self.ctx.clone();
            if state.is_none() { *state = Some(AccumulatorSet::try_new(requests)?) }
            let acc = state.as_mut().unwrap();
            let ends = table.row_ends();
            for i in indices {
                let len = ends[i] - i.checked_sub(1).map_or(0, |j| ends[j]);
                let zone = table.claim(i, &mut ctx)?;
                let partial = zone.partial(&requests[0],len,self.plan.rows()).unwrap();
                acc.merge_partial(0,&partial)?;
                let strip = Stretch::<()>::new(ends[i]-len..ends[i],Arc::default(),0);
                strip.settle((), |_,_| unreachable!());
                scan.delivered(&strip);
            }
            Ok(())
        }, |_,_| {})
    }

    pub fn zone_partials(scan: Arc<Zones>) -> impl Iterator<Item=ArrayRef> {
        Arc::into_inner(scan).unwrap().into_seats().flatten().map(|mut state|
            state.flush_partials(group_by_field_names(0,1)).unwrap())
    }
}

#[cfg(test)]
mod tests;

type Read<'a> = dyn Fn(Span) -> ByteBuffer + Sync + 'a;
type Decoded = (RowSet,Mutex<Option<ArrayRef>>);
type User = (Option<ConditionId>,usize);
type Page = Slot<Decoded,User>;
type Decision = Stretch<RowSet,Decoded,User>;
type Column = (Decl,Arc<ColumnPlan>,Arc<[Page]>,OnceLock<VortexResult<Arc<crate::condition::Dictionary>>>);
type Strip = (Decision, Mutex<(RowSet,Vec<ConditionId>,usize)>, AtomicUsize);
type Proofs = OnceLock<Vec<(ConditionId,RowSet,RowSet)>>;
type Seat = (Book,Option<AccumulatorSet>,Vec<ArrayRef>);

impl Lattice {
    /// Read supplies an already addressable span of the pinned image.
    /// A seat returns its arrays only after all drivers leave the scan.
    pub fn cursors(self, workers:usize, ring:impl Fn(usize)+Send+Sync+'static,
        read:impl Fn(Span)->ByteBuffer+Sync+Send+'static,
    ) -> (Vec<impl FnMut(&dyn Fn()->u64)->Poll<Result<bool,Failure<Engine>>> + Send>,
          impl FnOnce()->Vec<ArrayRef>) {
        self.drive_cursors(workers,ring,read,None,|_,_| unreachable!())
    }

    /// With a private bank, a dense group owns its allowance until the
    /// host has accepted its entire projection. Never park a half pack.
    pub fn drive_cursors(self, workers:usize, ring:impl Fn(usize)+Send+Sync+'static,
        read:impl Fn(Span)->ByteBuffer+Sync+Send+'static, bank:Option<Bank<Engine>>,
        deliver:impl Fn(u64,ArrayRef)+Send+Sync+'static,
    ) -> (Vec<impl FnMut(&dyn Fn()->u64)->Poll<Result<bool,Failure<Engine>>> + Send>,
          impl FnOnce()->Vec<ArrayRef>) {
        assert!(self.query.rows.is_none() && self.limit==u64::MAX && self.batch>0);
        assert!(self.query.conditions.iter().all(|c| !c.can_fail() && c.input.columns.len()==1));
        let columns = self.columns().expect("image columns");
        let projected = self.query.projected;
        assert!(projected>0);
        let proofs = (0..columns.len()).map(|_| Proofs::new()).collect::<Vec<_>>();
        let mut ends = columns.iter().flat_map(|c| c.2.iter().map(|p| p.rows.end)).collect::<Vec<_>>();
        ends.sort_unstable();
        ends.dedup();
        let known:Arc<[_]> = columns[..projected].iter().map(|c| c.2.clone()).collect();
        let mut strips = Vec::new();
        let mut start = 0;
        for end in ends {
            while start < end {
                let rows = start..start.saturating_add(self.batch).min(end);
                let strip = Stretch::new(rows.clone(),known.clone(),0);
                start = rows.end;
                strips.push((strip,Mutex::new((RowSet::from_range(rows),vec![],0)),AtomicUsize::new(projected)));
            }
        }
        let funded = ArcSwapOption::empty();
        let refunds: Vec<Mutex<Option<Box<dyn FnOnce()+Send>>>> =
            (0..strips.len()).map(|_| Mutex::default()).collect();
        if bank.is_some() {
            assert!(self.query.conditions.is_empty() && self.query.aggregate().is_none());
            assert!(columns.iter().all(|col| col.2.iter().map(|p| &p.rows).eq(strips.iter().map(|s| &s.0.rows))));
        }
        let scan = Arc::new(Cursor::new((0..workers).map(|_| Seat::default()).collect(),
                                        ring,Goal::Describe,0..columns.len(),1,self.plan.rows())
            .with_idle(|op| matches!(op,Goal::Visible(1))));
        let drain = scan.clone();
        let finish = move || {
            let mut out = vec![];
            for (_,state,arrays) in Arc::into_inner(drain).expect("drivers still live").into_seats() {
                if let Some(mut state) = state {
                    out.push(state.flush_partials(group_by_field_names(0,state.export_partials().unwrap().len())).unwrap());
                }
                out.extend(arrays);
            }
            out
        };
        let seats:Vec<_> = (0..workers).map(|_| scan.seat().unwrap()).collect();
        let poll = Arc::new(move |worker:&mut Worker<Arc<Cursor<Goal,Seat,Engine>>>, clock:&dyn Fn()->u64| {
            let tests = &self.query.conditions;
            let resume = |(id,i):(Option<ConditionId>,usize),col,push:&Push<'_,Goal>| {
                let op = id.map_or(Goal::Emit(col),Goal::Test);
                push(op,i..i+1,1)
            };
            // A test takes a snapshot, then intersects its answer with
            // whatever was learned while it ran. Only this stretch is
            // locked, never across dispatch, decode or evaluation.
            let choose = |i:usize, rates:&Book, push:&Push<'_,Goal>, spare:bool, mask:Option<RowSet>| {
                let (strip,state,_) = &strips[i];
                let mut state = state.lock();
                if strip.decided().is_some() { return }
                if let Some(hits) = mask {
                    state.0 = state.0.intersect(&hits);
                    state.2 -= 1;
                }
                if spare && (state.2!=1 || state.1.is_empty()) { return }
                if !spare && state.2!=0 && !state.0.is_empty() { return }
                if !state.0.is_empty() && !state.1.is_empty() {
                    state.2 += 1;
                    let best = state.1.iter().enumerate().max_by(|(_,a),(_,b)| {
                        let price = |id| {
                            let (cost,saved,_) = rates.filter(Goal::Test(id),0);
                            saved/cost.unwrap_or(1.).max(f64::EPSILON)
                        };
                        price(**a).total_cmp(&price(**b))
                    }).unwrap().0;
                    let id = state.1.swap_remove(best);
                    let col = tests.get(id).input.columns[0];
                    let column = &columns[col];
                    let j = page_at(column,strip.rows.start);
                    drop(state);
                    column.2[j].require((Some(id),i), || push(Goal::Open(column.0),j..j+1,1),
                                        |user| resume(user,col,push));
                } else {
                    let live = std::mem::take(&mut state.0);
                    strip.settle(live, |col,run| push(Goal::Emit(col),run,1))
                }
            };
            worker.run_one(|goal,range,seat,push| {
                for i in range {
                    match *goal {
                        Goal::Describe => {
                            proofs[i].set(self.proofs(&columns,i,&read)).unwrap();
                        }
                        Goal::Visible(1) => choose(i,&seat.0,push,true,None),
                        Goal::Visible(_) => {
                            if let Some(b) = &bank {
                                *refunds[i].lock() = Some(Box::new(b.fund_handoff()));
                                funded.store(Some(Arc::new(pages::issue(&columns,i,&read)?)));
                            }
                            let (strip,state,_) = &strips[i];
                            let mut state = state.lock();
                            for (id,accept,reject) in proofs.iter().flat_map(|p| p.get().unwrap()) {
                                state.0 = state.0.difference(reject);
                                if !state.0.difference(accept).is_empty() { state.1.push(*id) }
                            }
                            assert!(state.0.bounds().is_none_or(|r| r.end<=strip.rows.end));
                            drop(state);
                            choose(i,&seat.0,push,false,None)
                        }
                        Goal::Open(key) => {
                            let col = key.index() as usize;
                            let column = &columns[col];
                            let page = &column.2[i];
                            let users = overlaps(&strips,&page.rows);
                            let rows = RowSet::union_all(strips[users].iter().map(|(s,_,_)|
                                s.decided().cloned().unwrap_or_else(|| RowSet::from_range(s.rows.clone()))));
                            page.land(self.decode(column,i,rows,&read)?, |user| resume(user,col,push));
                        }
                        Goal::Test(id) => {
                            let (strip,state,_) = &strips[i];
                            let under = state.lock().0.clone();
                            if under.is_empty() { continue }
                            let c = tests.get(id);
                            let start = clock();
                            let n = under.len();
                            let batch = c.input.build(n as usize,|col|
                                selected(&columns[col],&strip.rows,&under))?;
                            let mut ctx = self.ctx.clone();
                            let mask = batch.apply_bound(c.expr())?.execute::<BoolArray>(&mut ctx)
                                ?.to_mask_fill_null_false(&mut ctx)?;
                            let hits = under.try_intersect_by_rank(&mask)?;
                            seat.0.filtered((Goal::Test(id),0),n,n-hits.len(),clock().saturating_sub(start));
                            choose(i,&seat.0,push,false,Some(hits))
                        }
                        Goal::Emit(col) => {
                            let column = &columns[col];
                            let page = &column.2[i];
                            let users = overlaps(&strips,&page.rows);
                            if bank.is_some() {
                                let image = funded.load();
                                let spans = image.as_ref().unwrap();
                                let selected = RowSet::from_range(page.rows.clone());
                                let data = self.decode(column,i,selected,&|s| pages::landed(spans,s))?;
                                page.land(data, |_| unreachable!());
                            } else if page.value.get().is_none() {
                                page.require((None,i),|| push(Goal::Open(column.0),i..i+1,1),
                                             |user| resume(user,col,push));
                                continue
                            }
                            for j in users {
                                if strips[j].2.fetch_sub(1,AcqRel)==1 {
                                    push(Goal::Reduce(0),j..j+1,1);
                                }
                            }
                        }
                        Goal::Reduce(_) => {
                            self.handoff(&columns,&strips[i].0,seat)?;
                            if bank.is_some() {
                                let batch = seat.2.pop().unwrap();
                                for col in &columns {
                                    col.2[i].value.get().unwrap().1.lock().take();
                                }
                                funded.store(None);
                                deliver(strips[i].0.rows.start,batch);
                                refunds[i].lock().take().unwrap()();
                                if i+1<strips.len() { push(Goal::Visible(0),i+1..i+2,1) }
                            }
                            scan.delivered(&strips[i].0);
                        }
                        _ => unreachable!(),
                    }
                }
                Ok(())
            }, |goal,push| match goal {
                Goal::Describe => push(Goal::Visible(0),0..if bank.is_some() { 1 } else { strips.len() },1),
                Goal::Visible(0) if workers>1 && tests.len()>1 =>
                    push(Goal::Visible(1),0..strips.len(),1),
                _ => (),
            })
        });
        let drivers = seats.into_iter().map(|mut worker| {
            let poll = poll.clone();
            move |clock:&dyn Fn()->u64| poll(&mut worker,clock)
        }).collect();
        (drivers,finish)
    }

    fn handoff(&self, columns:&[Column], strip:&Decision, seat:&mut Seat) -> VortexResult<()> {
        self.handoff_rows(columns,strip,strip.decided().unwrap(),seat)
    }

    fn handoff_rows(&self,columns:&[Column],strip:&Decision,rows:&RowSet,seat:&mut Seat) -> VortexResult<()> {
        if rows.is_empty() { return Ok(()) }
        let (input,out) = self.query.projection.as_ref().unwrap();
        let batch = input.build(rows.len() as usize,|col| selected(&columns[col],&strip.rows,rows))?;
        let mut ctx = self.ctx.clone();
        match out {
            Output::Aggregate { requests,keys,.. } => {
                assert!(keys.is_empty());
                if seat.1.is_none() { seat.1 = Some(AccumulatorSet::try_new(requests)?) }
                let acc = seat.1.as_mut().unwrap();
                acc.accumulate_batch(&batch,&mut ctx)?;
            }
            Output::Project(expr) => {
                let projected = apply_bound_rebound(batch,expr)?;
                seat.2.push(execute_projected_array(projected,&mut ctx)?);
            }
            _ => unimplemented!("unnest"),
        }
        Ok(())
    }
}

fn selected(column:&Column, span:&Range<u64>, rows:&RowSet) -> VortexResult<ArrayRef> {
    let page = &column.2[page_at(column,span.start)];
    let (under,array) = page.value.get().unwrap();
    let array = array.lock().as_ref().unwrap().clone();
    if rows == under { return Ok(array) }
    if under.len()==page.rows.end-page.rows.start {
        let part = array.slice((span.start-page.rows.start) as usize..(span.end-page.rows.start) as usize)?;
        if rows.len()==span.end-span.start { return Ok(part) }
        return part.filter(rows.slice_to_mask(span.clone()).expect("page mask"))
    }
    array.filter(under.subset_positional_mask(rows))
}

#[path = "../device/mod.rs"]
pub(crate) mod device;
