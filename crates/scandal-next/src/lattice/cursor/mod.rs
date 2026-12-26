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
mod dense;
mod planning;
use pages::page_at;
use planning::{Planning,pages as covering,selected};
use std::cell::RefCell;
use std::sync::atomic::{AtomicUsize,Ordering::AcqRel};
use arc_swap::ArcSwapOption;
use super::{Book,Bytes,Engine,Goal,ConditionId};
use scandal_next_core::Bank;
use crate::plan::{ColumnPlan,Span};
use parking_lot::Mutex;
use scandal::kernel::RowSet;
use scandal::kernel::project::execute_projected_array;
use scandal::compile::apply_bound_rebound;
use scandal_next_core::cursor::{Slot,Stretch};
use scandal_next_core::seam::Decl;
use std::ops::Range;
use std::sync::OnceLock;
use vortex_buffer::ByteBuffer;
use vortex_array::arrays::{BoolArray,bool::BoolArrayExt};
use vortex_expr::ArrayExprExt;

pub type Zones = Cursor<Arc<ZoneTable>, Option<AccumulatorSet>>;

impl Lattice {
    /// Whole visible, reorderable measure supplied by one resident table.
    pub fn zones(&self, workers: usize, ring: impl Fn(usize) + Send + Sync + 'static,
                 handoff_zones: usize) -> Zones {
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
        Cursor::new((0..workers).map(|_| None).collect(), ring, table, zones, 10*handoff_zones)
    }

    pub fn poll_zones(&self, scan: &Zones, seat: usize) -> Poll<Result<bool,()>> {
        let Output::Aggregate { requests, .. } = self.query.aggregate().unwrap() else { unreachable!() };
        scan.run_one(seat, |table, indices, state, _| {
            let mut ctx = self.ctx.clone();
            let acc = state.get_or_insert_with(|| AccumulatorSet::try_new(requests).unwrap());
            let ends = table.row_ends();
            for i in indices {
                let len = ends[i] - i.checked_sub(1).map_or(0, |j| ends[j]);
                let zone = table.claim(i, &mut ctx).unwrap();
                let partial = zone.partial(&requests[0],len,self.plan.rows()).unwrap();
                acc.merge_partial(0,&partial).unwrap();
            }
        }, |_,_| {})
    }

    pub fn zone_partials(scan: Zones) -> impl Iterator<Item=ArrayRef> {
        scan.into_seats().flatten().map(|mut state|
            state.flush_partials(group_by_field_names(0,1)).unwrap())
    }
}

#[cfg(test)]
mod tests;

type Read<'a> = dyn Fn(Span) -> ByteBuffer + Sync + 'a;
type User = (Option<ConditionId>,usize,Arc<AtomicUsize>);
type Decoded = Mutex<Option<(RowSet,ArrayRef,u64)>>;
type Page = Slot<Decoded,User>;
type Column = (Decl,Arc<ColumnPlan>,Vec<Page>,Slot<Mutex<Option<Arc<crate::condition::Dictionary>>>>);
type Strip = (Stretch<RowSet>, Mutex<(RowSet,Vec<ConditionId>,Vec<ConditionId>)>, Slot<()>);
type Proofs = OnceLock<Vec<(ConditionId,RowSet,RowSet)>>;
type Seat = (Option<AccumulatorSet>,Vec<ArrayRef>);

impl Lattice {
    /// Read supplies an already addressable span of the pinned image.
    /// A seat returns its arrays only after all drivers leave the scan.
    pub fn cursors(self, workers:usize, ring:impl Fn(usize)+Send+Sync+'static,
        read:impl Fn(Span)->ByteBuffer+Sync+Send+'static,
    ) -> (impl Fn(usize,&dyn Fn()->u64)->Poll<Result<bool,()>> + Send + Sync,
          impl FnOnce()->Vec<ArrayRef>) {
        self.drive_cursors(workers,ring,read,None,|_,_| unreachable!())
    }

    /// With a private bank, a dense group owns its allowance until the
    /// host has accepted its entire projection. Never park a half pack.
    pub fn drive_cursors(self, workers:usize, ring:impl Fn(usize)+Send+Sync+'static,
        read:impl Fn(Span)->ByteBuffer+Sync+Send+'static, bank:Option<Bank<Engine>>,
        deliver:impl Fn(u64,ArrayRef)+Send+Sync+'static,
    ) -> (impl Fn(usize,&dyn Fn()->u64)->Poll<Result<bool,()>> + Send + Sync,
          impl FnOnce()->Vec<ArrayRef>) {
        assert!(self.query.rows.is_none() && self.limit==u64::MAX && self.batch>0);
        assert!(self.query.conditions.iter().all(|c| !c.can_fail() && c.input.columns.len()==1));
        let columns = self.columns();
        let projected = self.query.projected;
        assert!(projected>0);
        let proofs = (0..columns.len()).map(|_| Proofs::new()).collect::<Vec<_>>();
        let strips = Planning::new(&columns,projected,bank.is_some());
        if bank.is_some() {
            assert!(self.query.conditions.is_empty() && self.query.aggregate().is_none());
        }
        let dense = bank.map(|b| dense::Dense::new(b,strips.len(),projected));
        let costs = Arc::new(planning::Costs::new());
        let grain = costs.clone();
        let evidence:Vec<_> = (0..columns.len()).filter(|&i| {
            if self.query.conditions.iter().any(|c| c.input.columns.contains(&i)) { return true }
            proofs[i].set(vec![]).unwrap();
            false
        }).collect();
        let scan = Arc::new(Cursor::new((0..workers).map(|_| Seat::default()).collect(),
                                        ring,Goal::Describe,0..evidence.len().max(1),1)
            .with_grain(move |op| grain.grain(op))
            .with_idle(|op| matches!(op,Goal::Visible(1))));
        let drain = scan.clone();
        let finish = move || {
            let mut out = vec![];
            for (state,arrays) in Arc::into_inner(drain).expect("drivers still live").into_seats() {
                if let Some(mut state) = state {
                    out.push(state.flush_partials(group_by_field_names(0,state.export_partials().unwrap().len())).unwrap());
                }
                out.extend(arrays);
            }
            out
        };
        let rates = Mutex::new(Book::default());
        let poll = move |seat, clock:&dyn Fn()->u64| {
            let tests = &self.query.conditions;
            let accepted = |id| &proofs[tests.get(id).input.columns[0]].get().unwrap()
                .iter().find(|p| p.0==id).unwrap().1;
            let local = RefCell::new(Vec::new());
            let enqueue = |op,i| local.borrow_mut().push((op,i));
            let next = || local.borrow_mut().pop();
            let resume = |(id,i,left):User,col| {
                if left.fetch_sub(1,AcqRel)!=1 { return }
                let op = id.map_or(Goal::Emit(col),Goal::Test);
                enqueue(op,i)
            };
            // A test takes a snapshot, then intersects its answer with
            // whatever was learned while it ran. Only this stretch is
            // locked, never across dispatch, decode or evaluation.
            let choose = |i:usize, spare:bool, mask:Option<(ConditionId,RowSet)>| {
                let (strip,state,_) = &strips[i];
                let mut state = state.lock();
                if strip.decided.get().is_some() { return }
                if let Some((id,hits)) = mask {
                    state.0 = state.0.intersect(&hits);
                    state.2.retain(|&active| active!=id);
                }
                if spare && (state.0.is_empty() || state.2.len()!=1 || state.1.is_empty()) { return }
                if !spare && !state.2.is_empty() { return }
                if !state.0.is_empty() && !state.1.is_empty() {
                    let rates = rates.lock();
                    let rows = state.0.len() as f64;
                    let price = |id| {
                        let column = &columns[tests.get(id).input.columns[0]];
                        let pages = covering(column,&strip.rows);
                        let missing = column.2[pages].iter().filter(|p| p.value.get().is_none()).count();
                        let (fixed,unit) = rates.recipe(Goal::Test(id),0.).unwrap_or((0.,3.));
                        if missing==0 { return (fixed,unit*rows) }
                        let (setup,open) = rates.recipe(Goal::Open(column.0),0.)
                            .unwrap_or((3.*rows/missing as f64,0.));
                        (fixed+setup*missing as f64,(unit+open)*rows)
                    };
                    let benefit = |id| {
                        let (fixed,variable) = price(id);
                        rates.filter(Goal::Test(id),0).1/(fixed+variable).max(f64::EPSILON)
                    };
                    let best = state.1.iter().enumerate().rev().max_by(|(_,a),(_,b)|
                        benefit(**a).total_cmp(&benefit(**b))).unwrap().0;
                    let id = state.1[best];
                    if spare {
                        let active = state.2[0];
                        let (_,reject,empty) = rates.filter(Goal::Test(active),0);
                        let (setup,work) = price(id);
                        let (start,running) = price(active);
                        let waste = work*reject + setup*empty.unwrap_or(0.);
                        let saved = (setup+work-waste).min(start+running);
                        if saved <= waste + costs.floor() as f64 { return }
                    }
                    drop(rates);
                    state.1.remove(best);
                    state.2.push(id);
                    let col = tests.get(id).input.columns[0];
                    let column = &columns[col];
                    let needed = state.0.difference(accepted(id));
                    drop(state);
                    let pages:Vec<_> = covering(column,&strip.rows)
                        .filter(|&j| needed.overlaps_range(column.2[j].rows.clone())).collect();
                    if pages.is_empty() { enqueue(Goal::Test(id),i); return }
                    let left = Arc::new(AtomicUsize::new(pages.len()));
                    for j in pages {
                        column.2[j].require((Some(id),i,left.clone()), || enqueue(Goal::Open(column.0),j),
                                            |user| resume(user,col));
                    }
                } else {
                    let live = state.0.clone();
                    drop(state);
                    for column in &columns[projected..] {
                        for page in &column.2[covering(column,&strip.rows)] {
                            if page.cover(&strip.rows) && let Some(data) = page.value.get() {
                                data.lock().take();
                            }
                        }
                        pages::release_entries(column,&strip.rows);
                    }
                    strip.settle(live, |col| {
                        for j in covering(&columns[col],&strip.rows) {
                            if columns[col].2[j].cover(&strip.rows) { enqueue(Goal::Emit(col),j) }
                        }
                    })
                }
            };
            let before = clock();
            scan.run_one(seat, |goal,range,seat,push| {
                let begin = clock();
                let units = range.len();
                let floor = costs.begin(begin.saturating_sub(before));
                if let Some(dense) = &dense {
                    match *goal {
                        Goal::Describe => dense.fill(&columns,&read,push,floor),
                        Goal::Emit(i) => for rank in range {
                            let col = dense.decode(&self,&columns,i,rank,clock);
                            if strips[i].2.cover(&(col as u64..col as u64+1)) {
                                let strip = &strips[i].0;
                                strip.settle(RowSet::from_range(strip.rows.clone()), |_| {});
                                self.handoff(&columns,strip,seat);
                                for column in &columns { column.2[i].value.get().unwrap().lock().take(); }
                                let mut start = strip.rows.start;
                                for batch in seat.1.drain(..) {
                                    let end = start + batch.len() as u64;
                                    deliver(start,batch);
                                    start = end;
                                }
                                assert_eq!(start,strip.rows.end);
                                dense.release(i);
                                dense.fill(&columns,&read,push,floor);
                            }
                        },
                        _ => unreachable!(),
                    }
                    return
                }
                // A continuation stays in this take. Only parallel prefixes
                // and optional work need a place in the shared queues.
                let mut offer = matches!(goal,Goal::Visible(0)) && workers>1 && tests.len()>1;
                let spare = range.clone();
                for first in range {
                    enqueue(*goal,first);
                    while let Some((op,i)) = next() {
                        match op {
                            Goal::Describe => {
                                if let Some(&col) = evidence.get(i) {
                                    proofs[col].set(self.proofs(&columns,col,&read)).unwrap();
                                }
                            }
                            Goal::Visible(1) => choose(i,true,None),
                            Goal::Visible(_) => {
                                let (strip,state,_) = &strips[i];
                                let mut state = state.lock();
                                for (id,accept,reject) in proofs.iter().flat_map(|p| p.get().unwrap()) {
                                    state.0 = state.0.difference(reject);
                                    if !state.0.difference(accept).is_empty() { state.1.push(*id) }
                                }
                                assert!(state.0.bounds().is_none_or(|r| r.end<=strip.rows.end));
                                drop(state);
                                choose(i,false,None);
                                if offer {
                                    offer = false;
                                    push(Goal::Visible(1),spare.clone(),1);
                                }
                            }
                            Goal::Open(key) => {
                                let col = key.index() as usize;
                                let column = &columns[col];
                                let page = &column.2[i];
                                let rows = strips.selection(page);
                                let start = clock();
                                let count = rows.len();
                                let data = self.decode(column,i,rows,&read);
                                let elapsed = clock().saturating_sub(start);
                                rates.lock().filtered((op,0),count,0,elapsed);
                                page.land(data, |user| resume(user,col));
                            }
                            Goal::Test(id) => {
                                let (strip,state,_) = &strips[i];
                                let under = state.lock().0.difference(accepted(id));
                                if under.is_empty() {
                                    choose(i,false,Some((id,accepted(id).clone())));
                                    continue
                                }
                                let c = tests.get(id);
                                let start = clock();
                                let n = under.len();
                                let batch = c.input.build(n as usize,|col|
                                    Ok(selected(&columns[col],&strip.rows,&under))).unwrap();
                                let mut ctx = self.ctx.clone();
                                let mask = batch.apply_bound(c.expr()).unwrap().execute::<BoolArray>(&mut ctx)
                                    .unwrap().to_mask_fill_null_false(&mut ctx).unwrap();
                                let hits = under.try_intersect_by_rank(&mask).unwrap();
                                rates.lock().filtered((Goal::Test(id),0),n,n-hits.len(),clock().saturating_sub(start));
                                choose(i,false,Some((id,hits.union(accepted(id)))))
                            }
                            Goal::Emit(col) => {
                                let column = &columns[col];
                                let page = &column.2[i];
                                let users = strips.users(&page.rows);
                                if page.value.get().is_none() {
                                    page.require((None,i,Arc::new(AtomicUsize::new(1))),|| enqueue(Goal::Open(column.0),i),
                                                 |user| resume(user,col));
                                    continue
                                }
                                for j in users {
                                    let span = &strips[j].0.rows;
                                    let base = col as u64*(span.end-span.start);
                                    let start = page.rows.start.max(span.start)-span.start;
                                    let end = page.rows.end.min(span.end)-span.start;
                                    if strips[j].2.cover(&(base+start..base+end)) {
                                        enqueue(Goal::Reduce(0),j);
                                    }
                                }
                            }
                            Goal::Reduce(_) => {
                                self.handoff(&columns,&strips[i].0,seat);
                                let span = &strips[i].0.rows;
                                for column in &columns[..projected] {
                                    for page in &column.2[covering(column,span)] {
                                        let mut data = page.value.get().unwrap().lock();
                                        if let Some((_,_,left)) = data.as_mut() {
                                            *left -= span.end.min(page.rows.end)-span.start.max(page.rows.start);
                                            if *left == 0 { data.take(); }
                                        }
                                    }
                                    pages::release_entries(column,span);
                                }
                            }
                            _ => unreachable!(),
                        }
                    }
                }
                costs.sample(goal,clock().saturating_sub(begin),units);
            }, |goal,push| match goal {
                Goal::Describe if dense.is_none() => push(Goal::Visible(0),0..strips.len(),1),
                _ => (),
            })
        };
        (poll,finish)
    }

    fn handoff(&self, columns:&[Column], strip:&Stretch<RowSet>, seat:&mut Seat) {
        let rows = strip.decided.get().unwrap();
        if rows.is_empty() { return }
        let (input,out) = self.query.projection.as_ref().unwrap();
        let batch = input.build(rows.len() as usize,|col| Ok(selected(&columns[col],&strip.rows,rows))).unwrap();
        let mut ctx = self.ctx.clone();
        match out {
            Output::Aggregate { requests,keys,.. } => {
                assert!(keys.is_empty());
                let acc = seat.0.get_or_insert_with(|| AccumulatorSet::try_new(requests).unwrap());
                acc.accumulate_batch(&batch,&mut ctx).unwrap();
            }
            Output::Project(expr) => {
                let projected = apply_bound_rebound(batch,expr).unwrap();
                let array = execute_projected_array(projected,&mut ctx).unwrap();
                for start in (0..array.len()).step_by(self.batch as usize) {
                    let end = start.saturating_add(self.batch as usize).min(array.len());
                    seat.1.push(array.slice(start..end).unwrap());
                }
            }
            _ => unimplemented!("unnest"),
        }
    }
}
