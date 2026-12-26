//! Drive cursor work through the host device. A group owns its column
//! slots. Its last row handoff drops the directory for the whole group.
use super::*;
use planning::{overlaps,unit,floor};
pub(super) type Image = dyn Fn(Span)->ByteBuffer + Send + Sync;
pub(super) type Deliver = dyn Fn(u64,ArrayRef) + Send + Sync;
type Host = (SegQueue<Box<Drive>>, Arc<Cancel>,Arc<dyn Fn()->Stats + Send + Sync>);
use crate::plan::{AnyCell, Plan};
use crate::scan::{Batch, Config, Progress, Query, Stats};
use crossbeam_queue::SegQueue;
use rustc_hash::FxHashMap;
use scandal::kernel::group_by::{GroupScratch,eval_grouped_partials};
use scandal_next_core::cursor::Input;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::*};
use vortex_error::{VortexError, VortexResult, vortex_err};

mod io;
mod advice;
use io::{Args, Wants};

type Op = (usize, Goal);
type Scan = Cursor<Op, (Seat,GroupScratch), Engine>;
type PlanInputs = OnceLock<(Arc<ColumnPlan>, Args)>;
type Tests = Vec<(ConditionId,RowSet,RowSet)>;

pub(crate) type Drive = dyn FnMut(&dyn Fn()->u64) -> VortexResult<Progress> + Send;
pub(crate) type Cancel = dyn Fn(VortexError) + Send + Sync;

impl Lattice {
    pub(crate) fn device(plan: Arc<Plan>, query: Query, config: Config)
        -> VortexResult<Host> {
        let ordered = query.ordered;
        let notify = config.notify.clone();
        Self::new(b"cursor",plan,query,config.session.clone())?.drive(config,ordered,move |_| notify(),None)
    }

    pub(super) fn drive(self, config:Config, ordered:bool, ring:impl Fn(usize)+Send+Sync+'static,
        image:Option<(Arc<Image>,Option<Bank<Engine>>,Arc<Deliver>)>) -> VortexResult<Host> {
        let lattice = self;
        let (read,bank,deliver) = match image {
            Some((read,bank,deliver)) => (Some(read),bank,Some(deliver)),
            None => (None,Some(Bank::new(config.memory,1,|_| unreachable!())),None),
        };
        let flat = read.is_some() && bank.is_some();
        let costs = Arc::new(std::array::from_fn::<_,4,_>(|_| AtomicU64::new(u64::MAX)));
        let grain = costs.clone();
        assert!(lattice.query.rows.is_none());
        let limited = lattice.limit != u64::MAX;
        let needed = AtomicU64::new(lattice.limit);
        let through = AtomicUsize::new(usize::MAX);
        assert!(lattice.query.conditions.iter().all(|c| !c.can_fail()), "fallible test");
        let workers = config.workers;
        let scan = Arc::new(Cursor::new((0..workers).map(|_| (Seat::default(),GroupScratch::default())).collect(),
            ring, (0,Goal::Describe), 0..1, 1, lattice.plan.rows())
            .with_grain(move |(_,goal)| unit(&grain,*goal).map_or(1,
                |cost| floor(&grain).div_ceil(cost.load(Relaxed)) as usize))
            .with_idle(|(_,goal)| matches!(goal,Goal::Visible(1))));
        let stop = scan.clone();
        let cancel = move |e| stop.fail(Failure::Format(e));
        let wants = Arc::new(Wants::new());
        let slots = config.bank.as_ref().map_or(workers,|b| b.budget().lock().unwrap().cursor_slots());
        let reads = Arc::new([AtomicU64::new(0),AtomicU64::new(0)]);
        let issue = read.is_none().then(|| io::issuer(config,scan.clone(),wants.clone(),reads.clone()));
        let advertise = move |pending:Args, queue:&Wants| {
            if let Some(read) = &read {
                for (span,slot) in pending { slot.land(Bytes(read(span)),|resume| resume()) }
            } else if !pending.is_empty() { queue.push(pending) }
        };
        let decoded = Arc::new([AtomicU64::new(0),AtomicU64::new(0)]);
        let late = Arc::new(AtomicU64::new(0));
        let pages:Arc<Vec<Counts>> = Arc::new(lattice.query.columns.iter().map(|_|Arc::default()).collect());
        let folds = Arc::new(std::array::from_fn::<_,4,_>(|_| AtomicU64::new(0)));
        let planned = Arc::new(AtomicU64::new(0));
        let stats = {
            let folds = folds.clone();
            let (pages,decoded,late,planned) = (pages.clone(),decoded.clone(),late.clone(),planned.clone());
            move || Stats {
                reads:reads[0].load(Relaxed), bytes_read:reads[1].load(Relaxed),
                nodes_explored:planned.load(Relaxed),
                leaves_opened:pages.iter().map(|v| v[0].load(Relaxed)).sum(),
                cursor_max_pages:pages.iter().map(|v| v[0].load(Relaxed)).max().unwrap_or(0),
                cursor_decoded:std::array::from_fn(|i| decoded[i].load(Relaxed)),
                cursor_columns:pages.iter().map(|c| std::array::from_fn(|i| c[i].load(Relaxed))).collect(),
                cursor_folds: std::array::from_fn(|i| folds[i].load(Relaxed)),
                cursor_late:late.load(Relaxed),
                ..Stats::default()
            }
        };
        let output = SegQueue::new();
        let sequence = AtomicU64::new(0);
        let drain = AtomicUsize::new(0);
        let groups = if flat { vec![0] } else { lattice.groups_at_root() };
        let dense = bank.is_some() && lattice.query.conditions.is_empty() && !limited && lattice.query.aggregate().is_none();
        let active: Vec<_> = (0..groups.len()).map(|_| ArcSwapOption::empty()).collect();
        let window = if ordered || limited || dense { 1 } else { workers.min(groups.len()) };
        // Even a lone caller can keep all device slots busy. Split that
        // window among files already in progress.
        let ahead = workers.max(slots.div_ceil(window));
        let moving = lattice.query.conditions.iter().any(|c| c.is_advice());
        let next = AtomicUsize::new(window);
        let drivers: Vec<_> = (0..workers).map(|_| scan.seat().unwrap()).collect();
        let poll = Arc::new(move |worker:&mut Worker<Arc<Scan>>, now:&dyn Fn()->u64| {
            let error = |e: &Failure<Engine>| match e {
                Failure::Format(cause) => cause.clone(),
                _ => vortex_err!("cursor failed: {e:?}"),
            };
            if let Some(e) = scan.failure() { return Err(error(e)) }
            let batch = |(start,rows,array,sequence)| Progress::Output(Batch {
                start,rows,array,sequence,
            });
            if let Some(out) = output.pop() { return Ok(batch(out)) }
            let polled = now();
            let result = worker.run_io(|&(g,goal),range,(seat,scratch),push,after| {
                let begin = now();
                costs[0].fetch_min(begin.saturating_sub(polled),Relaxed);
                let units = range.len();
                let send = |op,r| push((g,op),r,1);
                let base = groups[g];
                if goal == Goal::Describe {
                    if g == 0 && window > 1 {
                        for j in 1..window { push((j,Goal::Describe),0..1,1) }
                    }
                    planned.fetch_add(1,Relaxed);
                    let root = match lattice.plan.shape() {
                        Shape::Concat { .. } if !flat => lattice.plan.get(g)?,
                        _ => lattice.plan.clone(),
                    };
                    let cols = lattice.columns_of(&root,&pages)?;
                    let funded = dense && dense::aligned(&cols);
                    let strips = lattice.stretches(&cols,root.rows(),funded);
                    let grants:Vec<_> = (0..strips.len()).map(|_| Mutex::new(None::<dense::Grant>)).collect();
                    let prefix = (AtomicUsize::new(0),AtomicUsize::new(0));
                    let known:Arc<[_]> = cols[..lattice.query.projected].iter().map(|c| c.2.clone()).collect();
                    let users:Vec<Vec<_>> = cols.iter().map(|c| c.2.iter()
                        .map(|p| AtomicUsize::new(overlaps(&strips,&p.rows).len())).collect()).collect();
                    let inputs = cols.iter().map(|c| (0..c.2.len()).map(|_| PlanInputs::new())
                        .collect::<Vec<_>>()).collect::<Vec<_>>();
                    let mut spans = vec![];
                    let tables = lattice.zone_inputs(&root,&cols,&mut spans);
                    let keys: Vec<Mutex<FxHashMap<Span,Input<Bytes>>>> =
                        cols.iter().map(|_| Mutex::default()).collect();
                    let args = arguments(spans, &mut FxHashMap::default());
                    let remaining = AtomicUsize::new(strips.len());
                    let proofs = OnceLock::<Tests>::new();
                    let missing:Vec<Vec<_>> = strips.iter().map(|_| lattice.query.conditions.iter()
                        .map(|c| AtomicUsize::new(c.input.columns.len())).collect()).collect();
                    let applied:Vec<Vec<_>> = strips.iter().map(|_| lattice.query.conditions.iter()
                        .map(|_| AtomicU64::new(0)).collect()).collect();
                    let projected = lattice.query.projected;
                    let overlap = if moving {
                        cols.iter().take(projected).flat_map(|c| c.2.iter())
                            .map(|p| overlaps(&strips,&p.rows).len()).max().unwrap_or(1)
                    } else { 1 };
                    let group = Arc::new((cols,strips,inputs,keys,tables,args,proofs,remaining,root.rows(),missing,applied,overlap,
                        known,users,funded,grants,prefix));
                    active[g].store(Some(group.clone()));
                    let mut pending = vec![];
                    io::fetch(after,&mut pending,(g,Goal::Entries),0,&group.5);
                    advertise(pending,&wants);
                    return Ok(())
                }
                let Some(group) = active[g].load_full() else { return Ok(()) };
                let (cols,strips,inputs,keys,tables,args,proofs,remaining,rows,missing,applied,overlap,
                    known,retained,funded,grants,prefix) = &*group;
                let at = |i:usize| strips[i].1.get_or_init(|| {
                    let range = strips[i].0.clone();
                    let n:usize = cols[..known.len()].iter().map(|c| covering(c,&range).len()).sum();
                    (Decision::new(range.clone(),known.clone(),0),Mutex::new((RowSet::from_range(range),vec![],vec![])),
                        AtomicUsize::new(n+usize::from(ordered && i>0)))
                });
                let refill = || -> VortexResult<Range<usize>> {
                    if prefix.1.fetch_add(1,AcqRel)!=0 { return Ok(0..0) }
                    let first = prefix.0.load(Relaxed);
                    loop {
                        let start = prefix.0.load(Relaxed);
                        let mut end = start;
                        while end<strips.len() {
                            let Some(grant) = dense::reserve(bank.as_ref().unwrap(),cols,end)? else { break };
                            *grants[end].lock() = Some(grant);
                            end+=1;
                        }
                        if start<end {
                            prefix.0.store(end,Relaxed);
                        }
                        if prefix.1.fetch_sub(1,AcqRel)==1 { return Ok(first..end) }
                    }
                };
                let tests = &lattice.query.conditions;
                let projected = lattice.query.projected;
                // When advice can change, let delivery refill the window.
                // It must at least span the largest page that can hold the
                // head interval back, even for a single polling caller.
                let ahead = if limited { 1 } else if moving {
                    (*overlap).max(slots.div_ceil(window))
                } else { ahead };
                let users = |page:&Page| {
                    let mut users = overlaps(strips,&page.rows);
                    users.end = users.end.min(through.load(Acquire));
                    users
                };
                let resume = |(id,i):(Option<ConditionId>,usize),col| {
                    if id.is_none_or(|id| missing[i][id.0 as usize].fetch_sub(1,AcqRel) == 1) {
                        send(id.map_or(Goal::Emit(col), Goal::Test),i..i+1)
                    }
                };
                // Publish all new wants of a take together. In particular a
                // dense handoff never exposes a half-built list of columns.
                let mut fields = vec![];
                let mut choose = |i:usize, spare:bool, hits:Option<(ConditionId,RowSet)>| {
                    let (strip,state,_) = at(i);
                    let mut state = state.lock();
                    if strip.decided().is_some() { return }
                    if let Some((id,hits)) = hits {
                        state.0 = state.0.intersect(&hits);
                        state.2.retain(|&active|active!=id);
                    }
                    if spare && (state.0.is_empty() || state.2.len()!=1 || state.1.is_empty()) { return }
                    if !spare && !state.2.is_empty() { return }
                    if !state.0.is_empty() && !state.1.is_empty() {
                        let Some(best) = lattice.choose_test(strip,&state,cols,spare,floor(&costs)) else { return };
                        let id = state.1.remove(best);
                        state.2.push(id);
                        let needed = state.0.difference(&proofs.get().unwrap()[id.0 as usize].1);
                        drop(state);
                        let mut need = vec![];
                        for &col in &tests.get(id).input.columns {
                            for j in covering(&cols[col],&strip.rows) {
                                if needed.overlaps_range(cols[col].2[j].rows.clone()) { need.push((col,j)) }
                            }
                        }
                        missing[i][id.0 as usize].store(need.len(),Release);
                        if need.is_empty() { send(Goal::Test(id),i..i+1) }
                        for (col,j) in need {
                            cols[col].2[j].require((Some(id),i),|| fields.push((col,j)),|u| resume(u,col));
                        }
                    } else {
                        let mut ready = vec![];
                        if limited {
                            // Decisions follow the prefix, independent of the
                            // outstanding output reads of earlier intervals.
                            let left = needed.load(Acquire);
                            state.0 = state.0.delivery_prefix(left,false);
                            let left = left-state.0.len();
                            needed.store(left,Release);
                            if left == 0 {
                                through.store(i+1,Release);
                                remaining.fetch_sub(strips.len()-i-1,AcqRel);
                                // The entire unexplored suffix is now known
                                // not to contribute. Settle it in one step.
                                let known = cols[..projected].iter().map(|c| c.2.clone()).collect();
                                let tail = Stretch::new(strip.rows.end..lattice.plan.rows()-base,known,0);
                                tail.settle((),|col,run| {
                                    let end = run.end.min(cols[col].2.partition_point(|p| p.rows.start < strip.rows.end));
                                    if run.start < end { ready.push((col,run.start..end)) }
                                });
                                scan.delivered(&tail);
                            }
                        }
                        strip.settle(state.0.clone(), |col,run| ready.push((col,run)));
                        drop(state);
                        if tests.iter().any(|c| c.is_advice()) {
                            ready.sort_by_key(|(col,_)| !tests.iter().any(|c|
                                c.is_advice() && c.input.columns.contains(col)));
                        }
                        for (col,run) in ready {
                            for j in run {
                                let page = &cols[col].2[j];
                                if users(page).all(|k| !at(k).0.decided().unwrap().overlaps_range(page.rows.clone())) {
                                    send(Goal::Emit(col),j..j+1)
                                } else {
                                    page.require((None,j), || fields.push((col,j)), |u| resume(u,col));
                                }
                            }
                        }
                        if projected == 0 && (!ordered || i==0) { send(Goal::Reduce(0),i..i+1) }
                        let j = i+ahead;
                        if !*funded && !moving && j < strips.len() && needed.load(Acquire)>0 { send(Goal::Visible(0),j..j+1) }
                    }
                };
                for i in range {
                    match goal {
                        Goal::Entries => {
                            proofs.set(lattice.judge(*rows,tables,args)?).unwrap();
                            if *funded { send(Goal::Visible(0),refill()?) } else { send(Goal::Visible(0),0..strips.len().min(ahead)); }
                        }
                        Goal::Visible(1) => choose(i,true,None),
                        Goal::Visible(_) => {
                            let mut state = at(i).1.lock();
                            for (id,accept,reject) in proofs.get().unwrap() {
                                state.0 = state.0.difference(reject);
                                if tests.get(*id).is_usable() && !state.0.difference(accept).is_empty() { state.1.push(*id) }
                            }
                            drop(state);
                            choose(i,false,None);
                            if workers > 1 && tests.len() > 1 { send(Goal::Visible(1), i..i+1) }
                        }
                        Goal::Open(key) => {
                            let col = key.index() as usize;
                            let column = &cols[col];
                            let page = &column.2[i];
                            let users = users(page);
                            let selected = users.map(|j| lattice.current(at(j),cols,&applied[j],&late).map(|r| r.intersect(&RowSet::from_range(page.rows.clone()))))
                                .collect::<VortexResult<Vec<_>>>()?;
                            let rows = RowSet::union_all(selected);
                            let (plan,args) = inputs[col][i].get().unwrap();
                            if rows.is_empty() {
                                page.land(Mutex::new(None), |user| resume(user,col));
                                continue
                            }
                            let advised = tests.iter().any(|c| c.is_advice() && c.is_usable());
                            decoded[advised as usize].fetch_add(rows.len(),Relaxed);
                            pages[col][0].fetch_add(1,Relaxed);
                            let n = rows.len();
                            let start = now();
                            let decoded = lattice.decode_page(column,plan,page.rows.start,rows,&|s| io::bytes(args,s))?;
                            let elapsed = now().saturating_sub(start);
                            column.4[1].fetch_add(n,Relaxed);
                            column.4[2].fetch_add(decoded.lock().as_ref().unwrap().1.nbytes() as u64,Relaxed);
                            column.4[6].fetch_add(elapsed,Relaxed);
                            if !tests.is_empty() { lattice.sample(goal,n,0,elapsed) }
                            page.land(decoded,|user| resume(user,col));
                        }
                        Goal::Test(id) => {
                            let (strip,state,_) = at(i);
                            let accepted = &proofs.get().unwrap()[id.0 as usize].1;
                            let under = state.lock().0.difference(accepted);
                            if under.is_empty() {
                                choose(i,false,Some((id,accepted.clone())));
                                continue
                            }
                            let c = tests.get(id);
                            let start = now();
                            let n = under.len();
                            let batch = c.input.build(n as usize,|col|
                                selected(&cols[col],&strip.rows,&under))?;
                            let version = c.generation();
                            let mask = c.filter(&batch,&mut lattice.ctx.clone())?;
                            applied[i][id.0 as usize].store(version,Release);
                            let hits = under.try_intersect_by_rank(&mask)?;
                            lattice.sample(goal,n,n-hits.len(),now().saturating_sub(start));
                            choose(i,false,Some((id,hits.union(accepted))))
                        }
                        Goal::Emit(col) => {
                            let column = &cols[col];
                            let page = &column.2[i];
                            let users = users(page);
                            for j in users {
                                if at(j).2.fetch_sub(1,AcqRel) == 1 {
                                    send(Goal::Reduce(0),j..j+1);
                                }
                            }
                        }
                        Goal::Reduce(_) => {
                            let strip = &at(i).0;
                            let live = lattice.current(at(i),cols,&applied[i],&late)?;
                            if let Some((input,Output::Aggregate { keys,requests,.. })) = &lattice.query.projection
                                && !keys.is_empty() && !live.is_empty() {
                                let batch = input.build(live.len() as usize, |col|
                                    selected(&cols[col],&strip.rows,&live))?;
                                let started = now();
                                let array = eval_grouped_partials(&batch,keys,requests,scratch,&mut lattice.ctx.clone())?;
                                folds[0].fetch_add(1,Relaxed);
                                folds[1].fetch_add(array.len() as u64,Relaxed);
                                folds[2].fetch_add(now().saturating_sub(started),Relaxed);
                                output.push((base+strip.rows.start,RowSet::empty(),array,sequence.fetch_add(1,Relaxed)));
                            } else {
                                lattice.handoff_rows(cols,strip,&live,seat)?;
                            }
                            if let Some(array) = seat.1.pop() {
                                let rows = live.shifted_forward(base)?;
                                for start in (0..array.len()).step_by(lattice.batch as usize) {
                                    let end = start.saturating_add(lattice.batch as usize).min(array.len());
                                    let slice = if end-start==array.len() { array.clone() } else { array.slice(start..end)? };
                                    if let Some(deliver) = &deliver && flat {
                                        deliver(base+strip.rows.start+start as u64,slice);
                                    } else {
                                        let positions = if start==0 { rows.delivery_prefix(end as u64,false) }
                                            else { rows.difference(&rows.delivery_prefix(start as u64,false)).delivery_prefix((end-start) as u64,false) };
                                        output.push((base+strip.rows.start,positions,slice,sequence.fetch_add(1,Relaxed)));
                                    }
                                }
                            }
                            for (col,column) in cols.iter().enumerate() {
                                for j in covering(column,&strip.rows) {
                                    if retained[col][j].fetch_sub(1,AcqRel)==1
                                        && let Some(value) = column.2[j].value.get() { value.lock().take(); }
                                }
                            }
                            if *funded {
                                drop(grants[i].lock().take());
                                for next in refill()? { choose(next,false,None) }
                            }
                            folds[3].fetch_add(now().saturating_sub(begin),Relaxed);
                            scan.delivered(strip);
                            // A predecessor is just one more prerequisite,
                            // independent of the last arriving column.
                            if ordered && i+1 < strips.len().min(through.load(Acquire)) && at(i+1).2.fetch_sub(1,AcqRel) == 1 {
                                send(Goal::Reduce(0),i+1..i+2);
                            }
                            let left = remaining.fetch_sub(1,AcqRel)-1;
                            if moving && left > 0 {
                                // Independent pages can refill together. A
                                // crossing page needs the sliding window.
                                let done = strips.len()-left;
                                if *overlap == 1 && done.is_multiple_of(ahead) {
                                    send(Goal::Visible(0),done..(done+ahead).min(strips.len()));
                                } else if *overlap > 1 && i+ahead < strips.len() {
                                    send(Goal::Visible(0),i+ahead..i+ahead+1);
                                }
                            }
                            if left == 0 {
                                active[g].store(None);
                                let j = next.fetch_add(1,Relaxed);
                                if j < groups.len() && needed.load(Acquire)>0 { push((j,Goal::Describe),0..1,1) }
                            }
                        }
                        _ => unreachable!(),
                    }
                }
                let mut pending = vec![];
                for (col,i) in fields {
                    let column = &cols[col];
                    let mut spans = vec![];
                    let data = pages::codes(&column.1);
                    let plan = match data.shape() {
                        Shape::Concat { .. } => data.get(i)?,
                        _ => data.clone(),
                    };
                    let plan = plan::page_inputs(plan,&mut spans)?;
                    if let Shape::Dict { values,.. } = column.1.shape() {
                        pages::needs(values.entries().erase().inputs(), &mut spans);
                    }
                    let args = arguments(spans, &mut keys[col].lock());
                    let (_,args) = inputs[col][i].get_or_init(|| (plan,args));
                    io::fetch(after,&mut pending,(g,Goal::Open(column.0)),i,args);
                }
                advertise(pending,&wants);
                if let Some(unit) = unit(&costs,goal) {
                    unit.fetch_min((now().saturating_sub(begin)/units as u64).max(1),Relaxed);
                }
                Ok(())
            },|_,_| {});
            if let Some(e) = scan.failure() { return Err(error(e)) }
            if !wants.is_empty() && issue.as_ref().unwrap()(now(),result.is_pending()) { return Ok(Progress::Continue) }
            match result {
                Poll::Pending => Ok(Progress::Idle),
                Poll::Ready(Err(e)) => Err(error(&e)),
                Poll::Ready(Ok(true)) => Ok(Progress::Continue),
                Poll::Ready(Ok(false)) => {
                    if let Some(out) = output.pop() { return Ok(batch(out)) }
                    loop {
                        let i = drain.fetch_add(1,Relaxed);
                        if i >= workers { return Ok(Progress::Done) }
                        if let Some(mut acc) = scan.drain(i).0.0 {
                            let names = group_by_field_names(0,acc.export_partials()?.len());
                            return Ok(batch((0,RowSet::empty(),acc.flush_partials(names)?,sequence.fetch_add(1,Relaxed))))
                        }
                    }
                }
            }
        });
        let seats = SegQueue::<Box<Drive>>::new();
        for mut worker in drivers {
            let poll = poll.clone();
            seats.push(Box::new(move |now| poll(&mut worker, now)));
        }
        Ok((seats,Arc::new(cancel),Arc::new(stats)))
    }
}

mod plan;
use plan::arguments;

#[cfg(test)]
mod tests;
