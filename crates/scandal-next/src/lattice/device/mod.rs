//! Drive cursor work through the host device. A group owns its column
//! slots. Its last row handoff drops the directory for the whole group.
use super::*;
use planning::{overlaps,unit,floor};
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
use scandal_next_core::{Estimate,Link,stage::{Role,Marks}};
use std::collections::VecDeque;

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
        image:Option<(Bank<Engine>,Arc<Deliver>)>) -> VortexResult<Host> {
        let lattice = self;
        let flat = image.is_some();
        let (bank,deliver) = image.map_or_else(|| (Bank::new(config.memory,1,|_|unreachable!()),None),|(b,d)|(b,Some(d)));
        let costs = Arc::new(std::array::from_fn::<_,3,_>(|_| AtomicU64::new(u64::MAX)));
        let grain = costs.clone();
        assert!(lattice.query.rows.is_none());
        let tests = &lattice.query.conditions;
        let prefix = lattice.limit != u64::MAX;
        let speculative = prefix || tests.iter().any(|c| c.is_advice());
        let width = AtomicUsize::new(if speculative {1} else {usize::MAX});
        let generation = AtomicU64::new(0);
        let history = Mutex::new(VecDeque::<Arc<AtomicU64>>::new());
        let front = SegQueue::<(u64,Input<()>)>::new();
        let needed = AtomicU64::new(lattice.limit);
        let until = AtomicU64::new(u64::MAX);
        assert!(lattice.query.conditions.iter().all(|c| !c.can_fail()), "fallible test");
        let workers = config.workers;
        let scan = Arc::new(Cursor::new((0..workers).map(|_| (Seat::default(),GroupScratch::default())).collect(),
            ring, (0,Goal::Describe), 0..1, 1, lattice.plan.rows())
            .with_grain(move |(_,goal)| unit(&grain,*goal).map_or(1,
                |cost| floor(&grain).div_ceil(cost.load(Relaxed)) as usize)));
        let stop = scan.clone();
        let cancel = move |e| stop.fail(Failure::Format(e));
        let wants:Arc<Wants> = Arc::default();
        let slots = config.bank.as_ref().unwrap().budget().lock().unwrap().cursor_slots();
        let reads = Arc::new([AtomicU64::new(0),AtomicU64::new(0)]);
        let link = Arc::new(Link::new(Estimate { latency_ns:config.link.latency_ns,bytes_per_s:config.link.bytes_per_s }));
        let flying = Arc::new(AtomicUsize::new(0));
        let issue = io::issuer(config,scan.clone(),wants.clone(),reads.clone(),link.clone(),flying.clone(),slots);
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
        let active:Vec<_> = groups.iter().map(|_| ArcSwapOption::empty()).collect();
        let boundaries:Vec<_> = (0..=groups.len()).map(|_|AtomicUsize::new(0)).collect();
        let host_gap = AtomicU64::new(1);
        let last_host = AtomicU64::new(0);
        let drivers: Vec<_> = (0..workers).map(|_| scan.seat().unwrap()).collect();
        let poll = Arc::new(move |worker:&mut Worker<Arc<Scan>>, role:&mut Option<Role>, now:&dyn Fn()->u64| {
            let error = |e: &Failure<Engine>| match e {
                Failure::Format(cause) => cause.clone(),
                _ => vortex_err!("cursor failed: {e:?}"),
            };
            if let Some(e) = scan.failure() { return Err(error(e)) }
            let batch = |(start,rows,array,sequence)| Progress::Output(Batch {
                start,rows,array,sequence,
            });
            let polled = now();
            if let Some(out) = output.pop() {
                let prev = last_host.swap(polled,Relaxed);
                if prev>0 && polled>prev { host_gap.store(polled-prev,Relaxed) }
                return Ok(batch(out))
            }
            let tests = &lattice.query.conditions;
            if speculative {
                let version = tests.iter().map(|c|c.generation()).sum();
                if generation.fetch_max(version,AcqRel)<version { width.store(1,Release) }
            }
            let schedule = |idle:bool,role:&mut Option<Role>| {
                let bytes = wants.1.load(Relaxed);
                if bytes==0 && front.is_empty() { return false }
                let flights = flying.load(Acquire);
                let wait = link.mean_ns(slots).max(1);
                let movement = costs[0].load(Relaxed).min(wait);
                let plan = costs[2].load(Relaxed).min(wait);
                let mut wanted = Marks::new(1,1,plan,wait,movement);
                wanted.cover_ns = bytes.saturating_mul(1_000_000_000)/link.estimate().bytes_per_s.max(1);
                let io = Marks::new(flights as u64+u64::from(scan.available()),workers,wait.div_ceil(slots as u64),wait,movement);
                let cpu = Marks::new(output.len() as u64,workers,host_gap.load(Relaxed),0,movement);
                let can_issue = bytes!=0 && flights<slots;
                let can_plan = !front.is_empty() && flights+wants.0.len()<slots;
                *role = Role::choose(*role,[(Role::Explore,can_plan.then_some(wanted)),(Role::Io,can_issue.then_some(io)),
                    (Role::Cpu,(!idle).then_some(cpu))]);
                if *role==Some(Role::Io) && issue(polled) { return true }
                if can_plan && (*role==Some(Role::Explore) || idle) && let Some((start,gate))=front.pop() {
                    let mut path = history.lock();
                    while path.front().is_some_and(|p| p.load(Acquire)==u64::MAX) { path.pop_front(); }
                    let head = path.front().is_none_or(|p|p.load(Acquire)>start);
                    let admit = head || path.len()<width.load(Acquire) || start>=until.load(Acquire);
                    drop(path);
                    if admit { gate.land((),|f|f()); return true }
                    front.push((start,gate));
                }
                idle && can_issue && issue(polled)
            };
            if schedule(!scan.available(),role) { return Ok(Progress::Continue) }
            let polled = now();
            let result = worker.run_io(|&(g,goal),range,(seat,scratch),push,after,delay| {
                let begin = now();
                costs[0].fetch_min(begin.saturating_sub(polled),Relaxed);
                let units = range.len();
                let send = |op,r| push((g,op),r,1);
                let base = groups[g];
                if base>=until.load(Acquire) { return Ok(()) }
                let expose = |g,op,i,start| {
                    let gate = Arc::new(Slot::new(start..start));
                    delay((g,op),i,gate.clone());
                    front.push((start,gate));
                };
                if goal == Goal::Describe {
                    planned.fetch_add(1,Relaxed);
                    let root = match lattice.plan.shape() {
                        Shape::Concat { .. } if !flat => lattice.plan.get(g)?,
                        _ => lattice.plan.clone(),
                    };
                    let cols = lattice.columns_of(&root,&pages)?;
                    let strips = lattice.stretches(&cols,root.rows());
                    let grants:Vec<_> = strips.iter().map(|_| Mutex::new(None::<dense::Grant>)).collect();
                    let marks:Vec<_> = strips.iter().map(|_|Arc::new(AtomicU64::new(0))).collect();
                    let gates:Vec<_> = strips.iter().map(|_|AtomicUsize::new(0)).collect();
                    let through = AtomicUsize::new(strips.len());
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
                    let group = Arc::new((cols,strips,inputs,keys,tables,args,proofs,remaining,root.rows(),missing,applied,
                        known,users,grants,marks,gates,through));
                    active[g].store(Some(group.clone()));
                    let mut pending = vec![];
                    io::fetch(after,&mut pending,(g,Goal::Entries),0,&group.5);
                    io::offer(&wants,pending);
                    return Ok(())
                }
                let Some(group) = active[g].load_full() else { return Ok(()) };
                let (cols,strips,inputs,keys,tables,args,proofs,remaining,rows,missing,applied,
                    known,retained,grants,marks,gates,through) = &*group;
                let at = |i:usize| strips[i].1.get_or_init(|| {
                    let range = strips[i].0.clone();
                    let n:usize = cols[..known.len()].iter().map(|c| covering(c,&range).len()).sum();
                    (Decision::new(range.clone(),known.clone()),Mutex::new((RowSet::from_range(range),vec![])),
                        AtomicUsize::new(n))
                });
                let projected = lattice.query.projected;
                // Each ordered boundary joins two arrivals: the predecessor
                // and this stretch. Tests and handoffs have independent bits.
                let signal = |i:usize,op:Goal| {
                    let (bit,chain) = if op==Goal::Rank { (1,prefix) } else { (2,ordered) };
                    let (file,index,gate) = if i==strips.len() { (g+1,0,&boundaries[g+1]) }
                        else { (g,i,if i==0 {&boundaries[g]} else {&gates[i]}) };
                    if !chain || base==0 && i==0 || gate.fetch_or(bit,AcqRel)&bit!=0 {
                        push((file,op),index..index+1,1)
                    }
                };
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
                let mut prefetch = vec![];
                let mut choose = |i:usize, hits:Option<RowSet>| {
                    let (strip,state,_) = at(i);
                    let mut state = state.lock();
                    if strip.decided().is_some() { return }
                    if let Some(hits) = hits { state.0 = state.0.intersect(&hits); }
                    if !state.0.is_empty() && !state.1.is_empty() {
                        let Some(best) = lattice.choose_test(strip,&state,cols) else { return };
                        let id = state.1.remove(best);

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
                        if prefix && goal!=Goal::Rank { signal(i,Goal::Rank); return }
                        if prefix {
                            // Decisions follow the prefix, independent of the
                            // outstanding output reads of earlier intervals.
                            let left = needed.load(Acquire);
                            state.0 = state.0.delivery_prefix(left,false);
                            let left = left-state.0.len();
                            needed.store(left,Release);
                            if left == 0 {
                                until.store(base+strip.rows.end,Release);
                                through.store(i+1,Release);
                                remaining.fetch_sub(strips.len()-i-1,AcqRel);
                                // The entire unexplored suffix is now known
                                // not to contribute. Settle it in one step.
                                let known = cols[..projected].iter().map(|c| c.2.clone()).collect();
                                let tail = Stretch::new(strip.rows.end..lattice.plan.rows()-base,known);
                                tail.settle((),|col,run| {
                                    let end = run.end.min(cols[col].2.partition_point(|p| p.rows.start < strip.rows.end));
                                    if run.start < end { ready.push((col,run.start..end)) }
                                });
                                scan.delivered(&tail);
                            }
                        }
                        strip.settle(state.0.clone(), |col,run| ready.push((col,run)));
                        let required = cols[..projected].iter().filter_map(|c| c.2.get(page_at(c,strip.rows.end-1)))
                            .map(|p|p.rows.end).max().unwrap_or(strip.rows.end);
                        marks[i].store(base+required,Release);
                        if !state.0.is_empty() {
                            for (col,c) in cols[..projected].iter().enumerate() {
                                for j in covering(c,&strip.rows) {
                                    if c.2[j].rows.end>strip.rows.end && state.0.overlaps_range(c.2[j].rows.clone()) {
                                        prefetch.push((col,j));
                                    }
                                }
                            }
                        }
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
                        if projected==0 { signal(i,Goal::Reduce(0)) }
                        if prefix && needed.load(Acquire)>0 && (i+1<strips.len() || g+1<groups.len()) {
                            signal(i+1,Goal::Rank)
                        }
                    }
                };
                for i in range {
                    match goal {
                        Goal::Entries => {
                            proofs.set(lattice.judge(*rows,tables,args)?).unwrap();
                            send(Goal::Visible(0),0..1);
                        }
                        Goal::Rank => if i<through.load(Acquire) { choose(i,None) },
                        Goal::Visible(_) => {
                            if i>=through.load(Acquire) { continue }
                            let span = &strips[i].0;
                            let required = history.lock().front().is_none_or(|p|p.load(Acquire)>base+span.start);
                            let Some(grant) = dense::reserve(&bank,cols,span,required)? else {
                                expose(g,goal,i,base+span.start);
                                continue
                            };
                            *grants[i].lock() = Some(grant);
                            history.lock().push_back(marks[i].clone());
                            let mut state = at(i).1.lock();
                            for (id,accept,reject) in proofs.get().unwrap() {
                                state.0 = state.0.difference(reject);
                                if tests.get(*id).is_usable() && !state.0.difference(accept).is_empty() { state.1.push(*id) }
                            }
                            drop(state);
                            choose(i,None);
                            if i+1<strips.len() { expose(g,goal,i+1,base+span.end) }
                            else if g+1<groups.len() { expose(g+1,Goal::Describe,0,base+span.end) }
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
                            if !tests.is_empty() { seat.2.push((goal,n,0,elapsed)) }
                            page.land(decoded,|user| resume(user,col));
                        }
                        Goal::Test(id) => {
                            if i>=through.load(Acquire) { continue }
                            let (strip,state,_) = at(i);
                            let accepted = &proofs.get().unwrap()[id.0 as usize].1;
                            let under = state.lock().0.difference(accepted);
                            if under.is_empty() {
                                choose(i,Some(accepted.clone()));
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
                            seat.2.push((goal,n,n-hits.len(),now().saturating_sub(start)));
                            choose(i,Some(hits.union(accepted)))
                        }
                        Goal::Emit(col) => {
                            let column = &cols[col];
                            let page = &column.2[i];
                            let users = users(page);
                            for j in users {
                                if at(j).2.fetch_sub(1,AcqRel) == 1 {
                                    signal(j,Goal::Reduce(0));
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
                            drop(grants[i].lock().take());
                            folds[3].fetch_add(now().saturating_sub(begin),Relaxed);
                            lattice.publish_samples(&mut seat.2);
                            scan.delivered(strip);
                            marks[i].store(u64::MAX,Release);
                            if speculative { let _ = width.try_update(AcqRel,Acquire,|w|Some(w.saturating_mul(2))); }
                            if ordered && (i+1<through.load(Acquire) || i+1==strips.len() && g+1<groups.len()) {
                                signal(i+1,Goal::Reduce(0))
                            }
                            if remaining.fetch_sub(1,AcqRel)==1 { active[g].store(None) }
                        }
                        _ => unreachable!(),
                    }
                }
                let mut pending = vec![];
                for ((col,i),open) in fields.into_iter().map(|f|(f,true)).chain(prefetch.into_iter().map(|f|(f,false))) {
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
                    if open { io::fetch(after,&mut pending,(g,Goal::Open(column.0)),i,args); }
                    else { for (s,slot) in args {
                        slot.require(Box::new(||{}),||pending.push((*s,slot.clone())),|f|f());
                    } }
                }
                io::offer(&wants,pending);
                if let Some(unit) = unit(&costs,goal) {
                    unit.fetch_min((now().saturating_sub(begin)/units as u64).max(1),Relaxed);
                }
                Ok(())
            },|_,_| {});
            if let Some(e) = scan.failure() { return Err(error(e)) }
            if result.is_pending() && schedule(true,role) { return Ok(Progress::Continue) }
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
            let mut role = None;
            seats.push(Box::new(move |now| poll(&mut worker,&mut role,now)));
        }
        Ok((seats,Arc::new(cancel),Arc::new(stats)))
    }
}

mod plan;
use plan::arguments;

#[cfg(test)]
mod tests;
