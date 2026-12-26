//! Drive cursor work through the host device. A group owns its column
//! slots. Its last row handoff drops the directory for the whole group.
use super::*;
use planning::overlaps;
pub(super) type Deliver = dyn Fn(u64,ArrayRef) + Send + Sync;
type Host = (SegQueue<Box<Drive>>, Arc<Cancel>,Arc<dyn Fn()->Stats + Send + Sync>);
use crate::plan::{AnyCell, Inputs, Need, Plan, Step};
use crate::scan::{Batch, Config, Progress, Query, Stats};
use crossbeam_queue::SegQueue;
use rustc_hash::FxHashMap;
use scandal::kernel::group_by::eval_grouped_partials;
use scandal::kernel::project::execute_projected_array;
use scandal::compile::apply_bound_rebound;
use scandal_next_core::cursor::Input;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};
use vortex_error::{VortexError, VortexResult, vortex_err};

mod io;
mod advice;
use io::{Args, Wants};
use scandal_next_core::{Estimate,Link,stage::{Role,Marks}};
use std::collections::VecDeque;

type Op = (usize, Goal);
type Scan = Cursor<Op, Seat, Engine>;
type PlanInputs = Mutex<Option<(Arc<ColumnPlan>, Args)>>;
type Tests = Vec<(ConditionId,RowSet,RowSet)>;

pub(crate) type Drive = dyn FnMut(&dyn Fn()->u64) -> VortexResult<Progress> + Send;
pub(crate) type Cancel = dyn Fn(VortexError) + Send + Sync;

impl Lattice {
    pub(crate) fn device(plan: Arc<Plan>, query: Query, config: Config)
        -> VortexResult<Host> {
        let ordered = query.ordered;
        let notify = config.notify.clone();
        let mut lattice = Self::new(b"cursor",plan,query,config.session.clone())?;
        lattice.batch = config.batch_rows.max(1) as u64;
        lattice.drive(config,ordered,move |_| notify(),None)
    }

    pub(super) fn drive(self, config:Config, ordered:bool, ring:impl Fn(usize)+Send+Sync+'static,
        deliver:Option<Arc<Deliver>>) -> VortexResult<Host> {
        let lattice = self;
        let budget = config.bank.as_ref().unwrap().budget().clone();
        let costs = Arc::new(std::array::from_fn::<_,3,_>(|_| AtomicU64::new(u64::MAX)));
        let grain = costs.clone();
        let tests = &lattice.query.conditions;
        let advice:Vec<_> = (0..lattice.query.projected).map(|col|tests.iter()
            .find(|c|c.is_advice() && c.input.columns.contains(&col)).map(|c|c.id())).collect();
        let first = advice.iter().flatten().copied().next();
        let prefix = lattice.limit != u64::MAX;
        let speculative = prefix || tests.iter().any(|c| c.is_advice());
        let width = AtomicUsize::new(if speculative {config.workers} else {usize::MAX});

        let history = Mutex::new(VecDeque::<(u64,Arc<AtomicU64>)>::new());
        // If the last user of a page is itself waiting for a page
        // crossing the next boundary, the head needs that decision too.
        let exposure = move |path:&VecDeque<(u64,Arc<AtomicU64>)>, start| {
            let (mut through,mut ahead) = (0,0usize);
            for (at,mark) in path {
                let end = mark.load(Acquire);
                if end==u64::MAX { continue }
                // Before settlement the first candidate is the bet.
                // A decided handoff and its dependencies cost no window.
                if *at<through || through==0 && ahead==0 && end>0 {
                    through = through.max(end);
                } else {
                    ahead += 1;
                    if !speculative { break }
                }
            }
            (through>start || through==0 && ahead==0,ahead)
        };
        let front = SegQueue::<(u64,Option<usize>,Input<()>)>::new();
        let needed = AtomicU64::new(lattice.limit);
        let until = AtomicU64::new(u64::MAX);
        if lattice.query.expands() { return Err(vortex_err!("unsupported cursor input: unnest")) }
        if tests.iter().any(|c| c.can_fail()) { return Err(vortex_err!("unsupported cursor input: fallible test")) }
        if lattice.query.columns.iter().any(|f| f.path.len()!=1 || f.dtype.is_struct()
            || f.dtype.is_list() || f.dtype.is_fixed_size_list()) {
            return Err(vortex_err!("unsupported cursor input: nested field"))
        }
        let workers = config.workers;
        let scan = Arc::new(Cursor::new((0..workers).map(|_| Seat::default()).collect(),
            ring, (0,Goal::Describe), 0..1, 1, lattice.plan.rows())
            .with_grain(move |(_,goal)| if matches!(goal,Goal::Reduce(_)) {
                grain[0].load(Relaxed).saturating_mul(10).div_ceil(grain[1].load(Relaxed)) as usize
            } else { 1 }));
        let stop = scan.clone();
        let cancel = move |e| stop.fail(Failure::Format(e));
        let wants:Arc<Wants> = Arc::default();
        let slots = budget.lock().unwrap().cursor_slots();
        let reads = Arc::new([AtomicU64::new(0),AtomicU64::new(0)]);
        let link = Arc::new(Link::new(Estimate { latency_ns:config.link.latency_ns,bytes_per_s:config.link.bytes_per_s }));
        let flying = Arc::new(AtomicUsize::new(0));
        let wait_memory = Arc::new(AtomicBool::new(false));
        let wait_slot = Arc::new(AtomicBool::new(false));
        let wake:Arc<dyn Fn()+Send+Sync> = {
            let (mem,io,notify) = (wait_memory.clone(),wait_slot.clone(),config.notify.clone());
            Arc::new(move || { mem.store(false,Release); io.store(false,Release); notify() })
        };
        let notify = config.notify.clone();
        let issue = io::issuer(config,scan.clone(),wants.clone(),reads.clone(),link.clone(),flying.clone(),slots,
            wait_slot.clone(),wake.clone());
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
        let groups = lattice.groups_at_root();
        let planning = AtomicUsize::new(0);
        let opening:Vec<Mutex<Option<(Arc<Plan>,Vec<Need>,Args)>>> = groups.iter().map(|_|Mutex::default()).collect();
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
            let batch = |(start,rows,array,sequence,_charge)| Progress::Output(Batch {
                start,rows,array,sequence,
            });
            let polled = now();
            if let Some(out) = output.pop() {
                let prev = last_host.swap(polled,Relaxed);
                if prev>0 && polled>prev { host_gap.store(polled-prev,Relaxed) }
                return Ok(batch(out))
            }
            let tests = &lattice.query.conditions;
            let proof_version = || tests.iter().map(|c| c.generation()).sum::<u64>();
            let admit = |start,file:Option<usize>| {
                let mut path = history.lock();
                while path.front().is_some_and(|(_,p)| p.load(Acquire)==u64::MAX) { path.pop_front(); }
                let (head,ahead) = exposure(&path,start);
                let row_file = planning.load(Acquire);
                let lead = file.unwrap_or_default().saturating_sub(row_file);
                if start>=until.load(Acquire) || head && lead==0 { return true }
                if prefix {
                    let from = path.front().map_or(groups[row_file].1,|p|p.0);
                    let book = lattice.ledger.rates.load();
                    let survive = tests.iter().map(|c|1.-book.filter(Goal::Test(c.id()),0).1).product::<f64>();
                    if start.saturating_sub(from) as f64*survive >= needed.load(Acquire) as f64 { return false }
                }
                lead<slots && ahead.saturating_add(lead)<width.load(Acquire) && !wait_memory.load(Acquire)
            };
            let schedule = |idle:bool,role:&mut Option<Role>| {
                let bytes = wants.1.load(Relaxed);
                if bytes==0 && front.is_empty() { return false }
                let flights = flying.load(Acquire);
                let wait = link.mean_ns(slots).max(1);
                let movement = costs[0].load(Relaxed).min(wait);
                let plan = costs[2].load(Relaxed).min(wait);
                let mut wanted = Marks::new(1,1,plan,wait,movement);
                wanted.cover_ns = bytes.saturating_mul(1_000_000_000)/link.estimate().bytes_per_s.max(1);
                let io = Marks::new(flights as u64+scan.stock().min(slots) as u64,workers,wait.div_ceil(slots as u64),wait,movement);
                let cpu = Marks::new(output.len() as u64,workers,host_gap.load(Relaxed),0,movement);
                let can_issue = bytes!=0 && flights<slots && !wait_slot.load(Acquire);
                let can_plan = !front.is_empty() && flights+wants.0.len()<slots && (idle || io.below_low());
                // Keep the neighbours of an offer together while a flight
                // covers the next planning turn. An idle worker may still issue.
                let refill = can_plan && flights>0 && wanted.below_low();
                *role = Role::choose(*role,[(Role::Explore,can_plan.then_some(wanted)),(Role::Io,(can_issue && !refill).then_some(io)),
                    (Role::Cpu,(!idle).then_some(cpu))]);
                if *role==Some(Role::Io) && issue(polled) { return true }
                if can_plan && (*role==Some(Role::Explore) || idle) {
                  for _ in 0..front.len() {
                    let Some((start,file,gate)) = front.pop() else { break };
                    if admit(start,file) { gate.land((),|f|f()); return true }
                    front.push((start,file,gate));
                  }
                }
                idle && can_issue && issue(polled)
            };
            if schedule(!scan.available(),role) { return Ok(Progress::Continue) }
            let polled = now();
            let result = worker.run_io(|&(g,goal),range,seat,push,after,delay| {
                let begin = now();
                costs[0].fetch_min(begin.saturating_sub(polled),Relaxed);
                let mut units = range.len();
                let send = |op,r| push((g,op),r,1);
                let Some(&(file,base)) = groups.get(g) else { return Ok(()) };
                if lattice.plan.rows()==0 || base>=until.load(Acquire) { return Ok(()) }
                let expose = |g,op,i,start| {
                    let gate = Arc::new(Slot::new(start..start));
                    delay((g,op),i,gate.clone());
                    front.push((start,(op==Goal::Describe).then_some(g),gate));
                };
                let end = groups.get(g+1).map_or(lattice.plan.rows(),|p|p.1);
                // The footer and the last exposure in the preceding file
                // can arrive in either order. Only their join advances rows.
                let begin_file = |k:usize| {
                    if k==0 || boundaries[k].fetch_or(4,AcqRel)&4!=0 {
                        expose(k,Goal::Visible(0),0,groups[k].1);
                    }
                };
                if goal == Goal::Describe {
                    let (mut root,mut needs,mut args) = match opening[g].lock().take() {
                        Some(turn) => turn,
                        None => {
                            planned.fetch_add(1,Relaxed);
                            let child = match lattice.plan.shape() {
                                Shape::Concat { .. } => lattice.plan.get(file)?,
                                _ => lattice.plan.clone(),
                            };
                            if g+1<groups.len() {
                                expose(g+1,goal,0,end);
                            }
                            (child,vec![],vec![])
                        }
                    };
                    let selected_rows = lattice.query.rows.as_ref().map(|set|
                        set.intersect(&RowSet::from_range(base..end)).shifted_back(base));
                    let skip = selected_rows.as_ref().is_some_and(RowSet::is_empty);
                    while !skip && let Some(cell) = root.refinement() {
                        let cell = cell.erase();
                        let more = if needs.is_empty() && !cell.inputs().is_empty() { cell.inputs().to_vec() }
                        else {
                            let values = pages::inputs(&needs,&|s|io::bytes(&args,s),&lattice.ctx,&mut vec![])?;
                            match cell.parse_in(&Inputs(&values),Some(lattice.ctx.session()))? {
                                Step::Ready(value,_) => {
                                    root = root.refined(value.downcast_ref::<Arc<Plan>>().unwrap().clone())?;
                                    needs.clear();
                                    continue
                                }
                                Step::More(more) => more,
                            }
                        };
                        let mut spans = vec![];
                        pages::needs(&more,&mut spans);
                        needs.extend(more);
                        let wave = arguments(spans,&mut FxHashMap::default());
                        args.extend(wave.iter().cloned());
                        *opening[g].lock() = Some((root,needs,args));
                        let mut pending = (vec![],0);
                        io::fetch(after,&mut pending,Some((g,goal)),0,&wave);
                        io::offer(&wants,pending);
                        return Ok(())
                    }
                    let rows = if skip { 0 } else { root.rows() };
                    let cols = if rows==0 { vec![] } else { lattice.columns_of(&root,&pages)? };
                    let mut strips = lattice.stretches(&cols,rows);
                    if strips.is_empty() { strips.push((0..0,OnceLock::new())) }
                    let grants:Vec<_> = strips.iter().map(|_| Mutex::new(None::<(Arc<dyn Send+Sync>,Option<bool>)>)).collect();
                    let marks:Vec<_> = strips.iter().map(|_|Arc::new(AtomicU64::new(0))).collect();
                    let gates:Vec<_> = strips.iter().map(|_|AtomicUsize::new(0)).collect();
                    let through = AtomicUsize::new(strips.len());
                    let known:Arc<[_]> = cols.iter().take(lattice.query.projected).map(|c| c.2.clone()).collect();
                    let users:Vec<Vec<_>> = cols.iter().map(|c| c.2.iter()
                        .map(|p| (AtomicUsize::new(overlaps(&strips,&p.rows).len()),Mutex::new(None))).collect()).collect();
                    let inputs = cols.iter().map(|c| (0..c.2.len()).map(|_| PlanInputs::default())
                        .collect::<Vec<_>>()).collect::<Vec<_>>();
                    let mut spans = vec![];
                    let tables = if cols.is_empty() { vec![] } else { lattice.zone_inputs(&root,&cols,&mut spans)? };
                    let keys = Mutex::new(FxHashMap::default());
                    let args = arguments(spans, &mut FxHashMap::default());
                    let remaining = AtomicUsize::new(strips.len());
                    let proofs = ArcSwapOption::<(u64,Tests)>::empty();
                    let deferred:Vec<Mutex<Vec<(usize,Range<usize>)>>> = strips.iter().map(|_|Mutex::default()).collect();
                    let missing:Vec<_> = strips.iter().map(|_|AtomicUsize::new(0)).collect();
                    let applied:Vec<Vec<_>> = strips.iter().map(|_| lattice.query.conditions.iter()
                        .map(|_| AtomicU64::new(0)).collect()).collect();
                    let group = Arc::new((cols,strips,inputs,keys,tables,args,proofs,remaining,rows,missing,applied,
                        known,users,grants,marks,gates,through,deferred,selected_rows));
                    active[g].store(Some(group.clone()));
                    let mut pending = (vec![],0);
                    io::fetch(after,&mut pending,Some((g,Goal::Entries)),0,&group.5);
                    io::offer(&wants,pending);
                    return Ok(())
                }
                let Some(group) = active[g].load_full() else { return Ok(()) };
                let (cols,strips,inputs,keys,tables,args,proofs,remaining,rows,missing,applied,
                    known,retained,grants,marks,gates,through,deferred,selected_rows) = &*group;
                let at = |i:usize| strips[i].1.get_or_init(|| {
                    let range = strips[i].0.clone();
                    let n:usize = cols[..known.len()].iter().map(|c| covering(c,&range).len()).sum();
                    let mut live = RowSet::from_range(range.clone());
                    if let Some(rows) = selected_rows { live = live.intersect(rows); }
                    (Decision::new(range,known.clone()),Mutex::new((live,vec![])),
                        AtomicUsize::new(n))
                });
                let projected = known.len();
                let first = first.filter(|_| *rows>0);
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
                    if id.is_none() || missing[i].fetch_sub(1,AcqRel)==1 {
                        send(id.map_or(Goal::Emit(col), Goal::Test),i..i+1)
                    }
                };
                // Publish all new wants of a take together. In particular a
                // dense handoff never exposes a half-built list of columns.
                let mut fields = vec![];
                let mut prefetch = vec![];
                let mut choose = |fields:&mut Vec<(usize,usize)>,i:usize, hits:Option<RowSet>| {
                    let (strip,state,_) = at(i);
                    let mut state = state.lock();
                    if strip.decided().is_some() { return }
                    // When every remaining test has always left survivors,
                    // offer the whole handoff together. Its page counts
                    // still decide when decoding may start.
                    let book = lattice.ledger.rates.load();
                    if matches!(goal,Goal::Visible(_)) && !state.0.is_empty() && !state.1.is_empty() {
                        let whole = !speculative && state.1.iter().all(|&id|book.filter(Goal::Test(id),0).2==Some(0.));
                        for (col,c) in cols.iter().enumerate() {
                            if !whole && !advice.get(col).is_some_and(Option::is_some) { continue }
                            for j in covering(c,&strip.rows) {
                                if state.0.overlaps_range(c.2[j].rows.clone()) { prefetch.push((col,j)) }
                            }
                        }
                    }
                    if let Some(hits) = hits { state.0 = state.0.intersect(&hits); }
                    if !state.0.is_empty() && !state.1.is_empty() {
                        let Some(best) = lattice.choose_test(strip,&state,cols) else { return };
                        let id = state.1.remove(best);

                        let needed = state.0.difference(&proofs.load().as_ref().unwrap().1[id.0 as usize].1);
                        drop(state);
                        let mut need = vec![];
                        for &col in &tests.get(id).input.columns {
                            for j in covering(&cols[col],&strip.rows) {
                                if needed.overlaps_range(cols[col].2[j].rows.clone()) { need.push((col,j)) }
                            }
                        }
                        missing[i].store(need.len(),Release);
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
                        // The unused addresses in a directory slot contain no
                        // rows. Rank settles them, or a finished prefix owns them.
                        if i+1==strips.len() && base+rows<end && (!prefix || needed.load(Acquire)>0) {
                            let gap = Stretch::<()>::new(base+rows..end,Arc::default());
                            gap.settle((),|_,_|unreachable!());
                            scan.delivered(&gap);
                        }
                        if first.is_some() {
                            let n:usize = advice.iter().enumerate().filter(|(_,id)|id.is_some())
                                .map(|(col,_)|covering(&cols[col],&strip.rows).len()).sum();
                            missing[i].store(n+1,Release);
                        }
                        strip.settle(state.0.clone(), |col,run| ready.push((col,run)));
                        let required = cols[..projected].iter().filter_map(|c| c.2.get(page_at(c,strip.rows.end-1)))
                            .map(|p|p.rows.end).max().unwrap_or(strip.rows.end);
                        marks[i].store(base+required,Release);
                        if !state.0.is_empty() {
                            for (col,c) in cols[..projected].iter().enumerate() {
                                if first.is_some() && advice[col].is_none() { continue }
                                for j in covering(c,&strip.rows) {
                                    if c.2[j].rows.end>strip.rows.end && state.0.overlaps_range(c.2[j].rows.clone()) {
                                        prefetch.push((col,j));
                                    }
                                }
                            }
                        }
                        drop(state);
                        if let Some(id) = first {
                            let (early,late) = ready.into_iter().partition(|(col,_)|advice[*col].is_some());
                            *deferred[i].lock() = late;
                            ready = early;
                            if missing[i].fetch_sub(1,AcqRel)==1 { send(Goal::Advice(id),i..i+1) }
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
                        if projected==0 { signal(i,Goal::Groups) }
                        if prefix && needed.load(Acquire)>0 && (i+1<strips.len() || g+1<groups.len()) {
                            signal(i+1,Goal::Rank)
                        }
                    }
                };
                // Divide the survivors evenly. Do not build a separate group
                // table for a tail smaller than the split grain.
                let pieces = |n:u64| match lattice.query.aggregate() {
                    Some(Output::Aggregate { keys,.. }) if !keys.is_empty() => (n/crate::policy::SPLIT_ROWS).max(1),
                    _ => 1,
                };
                // A planning take fills the free part of a flight. No
                // piece of its offer can be issued until it is complete.
                let start = range.start;
                // A bet is made one at a time. Revisit the marks after
                // each one even while the delivery window has room.
                let stop = if matches!(goal,Goal::Visible(_)) && !speculative { strips.len() } else { range.end };
                for i in start..stop {
                    match goal {
                        Goal::Entries => {
                            let version = proof_version();
                            proofs.store(Some(Arc::new((version,lattice.judge(*rows,tables,args)?))));
                            begin_file(g);
                        }
                        Goal::Rank => if i<through.load(Acquire) { choose(&mut fields,i,None) },
                        Goal::Visible(_) => {
                            if i>=through.load(Acquire) { break }
                            let span = &strips[i].0;
                            if i>start && (i-start+flying.load(Acquire)+wants.0.len()>=slots ||
                                !admit(base+span.start,None)) {
                                expose(g,goal,i,base+span.start);
                                break
                            }
                            units = i-start+1;
                            let required = exposure(&history.lock(),base+span.start).0;
                            let mut charge = 0;
                            for (col,column) in cols.iter().enumerate() {
                                for j in covering(column,span) {
                                    let page = &column.2[j];
                                    if page.rows.start<span.start { continue }
                                    let mut input = inputs[col][j].lock();
                                    if input.is_none() {
                                        let mut spans = vec![];
                                        let data = pages::codes(&column.1);
                                        let plan = if matches!(data.shape(),Shape::Concat { .. }) { data.get(j)? } else { data.clone() };
                                        let plan = plan::page_inputs(plan,&mut spans)?;
                                        if let Shape::Dict { values,.. } = column.1.shape() { pages::needs(values.entries().erase().inputs(),&mut spans); }
                                        *input = Some((plan,arguments(spans,&mut keys.lock())));
                                    }
                                    let (plan,args) = input.as_ref().unwrap();
                                    charge += 2*plan.rows() as usize*plan.dtype().element_size().unwrap_or(16)
                                        +args.iter().map(|(s,_)|s.len as usize).sum::<usize>();
                                }
                            }
                            let grant = {
                                let bank = budget.lock().unwrap();
                                bank.fund_handoff(charge.max(1),required).or_else(|| {
                                    wait_memory.store(true,Release);
                                    bank.on_release(&wake);
                                    bank.fund_handoff(charge.max(1),required)
                                })
                            };
                            let Some(grant) = grant else {
                                expose(g,goal,i,base+span.start);
                                break
                            };
                            wait_memory.store(false,Release);
                            let grant:Arc<dyn Send+Sync> = Arc::new(grant);
                            // The starting stretch bought this page. A later
                            // user can outlive its buyer.
                            for (col,c) in cols.iter().enumerate() {
                                let j = page_at(c,span.end-1);
                                let rows = &c.2[j].rows;
                                if span.start<=rows.start && rows.end>span.end {
                                    *retained[col][j].1.lock() = Some(grant.clone());
                                }
                            }
                            let version = proof_version();
                            let mut path = history.lock();
                            let ahead = speculative && !required && path.iter().any(|(_,p)|p.load(Acquire)!=u64::MAX);
                            *grants[i].lock() = Some((grant,ahead.then_some(false)));
                            path.push_back((base+span.start,marks[i].clone()));
                            drop(path);
                            let mut state = at(i).1.lock();
                            // The same resident evidence can exclude a different
                            // set of pages after a delivery. Only the planner writes.
                            if proofs.load().as_ref().unwrap().0!=version {
                                proofs.store(Some(Arc::new((version,lattice.judge(*rows,tables,args)?))));
                            }
                            for (id,accept,reject) in &proofs.load().as_ref().unwrap().1 {
                                applied[i][id.0 as usize].store(tests.get(*id).generation(),Release);
                                state.0 = state.0.difference(reject);
                                if tests.get(*id).is_usable() && !state.0.difference(accept).is_empty() { state.1.push(*id) }
                            }
                            drop(state);
                            choose(&mut fields,i,None);
                            if i+1==stop && stop<strips.len() { expose(g,goal,stop,base+span.end) }
                            if i+1==strips.len() && g+1<groups.len() {
                                planning.store(g+1,Release);
                                begin_file(g+1);
                            }
                        }
                        Goal::Open(key) => {
                            let col = key.index() as usize;
                            let column = &cols[col];
                            let page = &column.2[i];
                            let users = users(page);
                            let selected = users.map(|j| lattice.current(at(j),cols,&applied[j],&late).map(|r| r.intersect(&RowSet::from_range(page.rows.clone()))))
                                .collect::<VortexResult<Vec<_>>>()?;
                            let rows = RowSet::union_all(selected);
                            let (plan,args) = inputs[col][i].lock().take().unwrap();
                            if rows.is_empty() {
                                page.land(Mutex::new(None), |user| resume(user,col));
                                continue
                            }
                            let advised = tests.iter().any(|c| c.is_advice() && c.is_usable());
                            decoded[advised as usize].fetch_add(rows.len(),Relaxed);
                            pages[col][0].fetch_add(1,Relaxed);
                            let n = rows.len();
                            let start = now();
                            let decoded = lattice.decode_page(column,&plan,page.rows.start,rows,&|s| io::bytes(&args,s))?;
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
                            let facts = proofs.load();
                            let accepted = &facts.as_ref().unwrap().1[id.0 as usize].1;
                            let live = state.lock().0.clone();
                            let under = live.difference(accepted);
                            if under.is_empty() {
                                choose(&mut fields,i,Some(accepted.clone()));
                                continue
                            }
                            let c = tests.get(id);
                            let start = now();
                            let n = under.len();
                            let version = c.generation();
                            let hits = lattice.filter_pages(id,cols,&strip.rows,&under)?;
                            let before = applied[i][id.0 as usize].swap(version,AcqRel);
                            if c.is_advice() && version>before && hits.is_empty() && n==live.len()
                                && let Some((_,Some(lost))) = grants[i].lock().as_mut() { *lost = true; }
                            seat.2.push((goal,n,n-hits.len(),now().saturating_sub(start)));
                            choose(&mut fields,i,Some(hits.union(accepted)))
                        }
                        Goal::Advice(_) => {
                            for (col,run) in std::mem::take(&mut *deferred[i].lock()) {
                                for j in run {
                                    let page = &cols[col].2[j];
                                    let mut used = false;
                                    for k in users(page) {
                                        used |= lattice.current(at(k),cols,&applied[k],&late)?.overlaps_range(page.rows.clone());
                                    }
                                    if used { page.require((None,j),||fields.push((col,j)),|u|resume(u,col)) }
                                    else { send(Goal::Emit(col),j..j+1) }
                                }
                            }
                        }
                        Goal::Emit(col) => {
                            let column = &cols[col];
                            let page = &column.2[i];
                            let users = users(page);
                            for j in users {
                                if let Some(id) = advice[col] && missing[j].fetch_sub(1,AcqRel)==1 {
                                    send(Goal::Advice(id),j..j+1)
                                }
                                if at(j).2.fetch_sub(1,AcqRel) == 1 {
                                    signal(j,Goal::Groups);
                                }
                            }
                        }
                        Goal::Groups => {
                            let live = lattice.current(at(i),cols,&applied[i],&late)?;
                            let pieces = pieces(live.len()) as usize;
                            at(i).2.store(pieces,Release);
                            send(Goal::Reduce(i),0..pieces);
                        }
                        Goal::Reduce(index) => {
                            let (strip,state,left) = at(index);
                            let live = state.lock().0.clone();
                            if !live.is_empty() {
                                let (input,out) = lattice.query.projection.as_ref().unwrap();
                                let count = pieces(live.len());
                                let rows = if count==1 { live } else {
                                    let n = live.len().div_ceil(count);
                                    let start = i as u64*n;
                                    live.delivery_prefix(start+n,false).difference(&live.delivery_prefix(start,false))
                                };
                                let span = rows.bounds().unwrap();
                                let batch = input.build(rows.len() as usize,|col|selected(&cols[col],&span,&rows))?;
                                let mut ctx = lattice.ctx.clone();
                                match out {
                                    Output::Aggregate { keys,requests,.. } if keys.is_empty() => {
                                        if seat.0.is_none() { seat.0 = Some(AccumulatorSet::try_new(requests)?) }
                                        seat.0.as_mut().unwrap().accumulate_batch(&batch,&mut ctx)?;
                                    }
                                    Output::Aggregate { keys,requests,.. } => {
                                        let started = now();
                                        let array = eval_grouped_partials(&batch,keys,requests,&mut seat.1,&mut ctx)?;
                                        folds[0].fetch_add(1,Relaxed);
                                        folds[1].fetch_add(array.len() as u64,Relaxed);
                                        folds[2].fetch_add(now().saturating_sub(started),Relaxed);
                                        output.push((base+span.start,RowSet::empty(),array,sequence.fetch_add(1,Relaxed),grants[index].lock().clone()));
                                    }
                                    Output::Project(expr) => {
                                        let array = execute_projected_array(apply_bound_rebound(batch,expr)?,&mut ctx)?;
                                        let rows = rows.shifted_forward(base)?;
                                        for start in (0..array.len()).step_by(lattice.batch as usize) {
                                            let end = start.saturating_add(lattice.batch as usize).min(array.len());
                                            let slice = if end-start==array.len() { array.clone() } else { array.slice(start..end)? };
                                            let positions = rows.delivery_prefix(end as u64,false).difference(&rows.delivery_prefix(start as u64,false));
                                            let at = positions.bounds().unwrap().start;
                                            if let Some(deliver) = &deliver { deliver(at,slice) }
                                            else { output.push((at,positions,slice,sequence.fetch_add(1,Relaxed),grants[index].lock().clone())) }
                                        }
                                        if array.len() as u64>lattice.batch { notify() }
                                    }
                                    _ => unimplemented!("unnest"),
                                }
                            }
                            if left.fetch_sub(1,AcqRel)!=1 { continue }
                            let i = index;
                            for (col,column) in cols.iter().enumerate() {
                                for j in covering(column,&strip.rows) {
                                    if retained[col][j].0.fetch_sub(1,AcqRel)==1 {
                                        retained[col][j].1.lock().take();
                                        if let Some(value) = column.2[j].value.get() { value.lock().take(); }
                                        inputs[col][j].lock().take();
                                    }
                                }
                            }
                            let (_,ahead) = grants[i].lock().take().unwrap();
                            folds[3].fetch_add(now().saturating_sub(begin),Relaxed);
                            lattice.publish_samples(&mut seat.2);
                            scan.delivered(strip);
                            marks[i].store(u64::MAX,Release);
                            if speculative {
                                // A newer test removed the last candidate, or a
                                // later hint erased an already settled handoff.
                                let lost = ahead.is_some_and(|cut|cut ||
                                    !strip.decided().unwrap().is_empty() && state.lock().0.is_empty());
                                let _ = width.try_update(AcqRel,Acquire,|w|Some(if lost { (w/2).max(workers) } else { w.saturating_mul(2) }));
                            }
                            if ordered && (i+1<through.load(Acquire) || i+1==strips.len() && g+1<groups.len()) {
                                signal(i+1,Goal::Groups)
                            }
                            if remaining.fetch_sub(1,AcqRel)==1 { active[g].store(None) }
                        }
                        _ => unreachable!(),
                    }
                }
                let mut pending = (vec![],0);
                for ((col,i),open) in fields.into_iter().map(|f|(f,true)).chain(prefetch.into_iter().map(|f|(f,false))) {
                    let column = &cols[col];
                    let input = inputs[col][i].lock();
                    let Some((_,args)) = input.as_ref() else { assert!(!open); continue };
                    io::fetch(after,&mut pending,open.then_some((g,Goal::Open(column.0))),i,args);
                }
                io::offer(&wants,pending);
                let elapsed = (now().saturating_sub(begin)/units as u64).max(1);
                if matches!(goal,Goal::Reduce(_)) { costs[1].fetch_min(elapsed,Relaxed); }
                if matches!(goal,Goal::Visible(_)) { costs[2].fetch_min(elapsed,Relaxed); }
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
                        if let Some(mut acc) = scan.drain(i).0 {
                            let names = group_by_field_names(0,acc.export_partials()?.len());
                            return Ok(batch((0,RowSet::empty(),acc.flush_partials(names)?,sequence.fetch_add(1,Relaxed),None)))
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
