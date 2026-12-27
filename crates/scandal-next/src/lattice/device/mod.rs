//! Drive cursor work through the host device. A group owns its column
//! slots. Its last row handoff drops the directory for the whole group.
use super::*;
use planning::overlaps;
type Host = (SegQueue<Box<Drive>>, Arc<Cancel>,Arc<dyn Fn()->Stats + Send + Sync>);
use crate::plan::{Need, Plan};
use crate::scan::{Batch, Config, Progress, Stats};
#[cfg(test)]
use crate::scan::Query;
use crossbeam_queue::SegQueue;
use rustc_hash::FxHashMap;
use scandal::kernel::group_by::eval_grouped_partials;
use scandal::kernel::project::execute_projected_array;
use scandal::compile::apply_bound_rebound;
use scandal_next_core::cursor::{Await,Input,Push};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};
use vortex_error::{VortexError, VortexResult, vortex_ensure, vortex_err};

mod io;
use io::{Args, Wants};
use scandal_next_core::Link;
use std::collections::VecDeque;

type Op = (usize, Goal);
type Scan = Cursor<Op, Seat, Engine>;
type PlanInputs = Mutex<Option<(Arc<ColumnPlan>, Args, usize, Vec<Arc<pages::Shared>>)>>;
type Tests = Vec<(ConditionId,RowSet,RowSet)>;

pub(crate) type Drive = dyn FnMut(&dyn Fn()->u64) -> VortexResult<Progress> + Send;
pub(crate) type Cancel = dyn Fn(VortexError) + Send + Sync;

mod file;
mod plan;
pub(super) mod records;
use records::Records;
use file::File;
pub(super) use file::Strip;

type Grant = Arc<dyn Send+Sync>;
type Path = VecDeque<(u64,Arc<AtomicU64>)>;
type Expose<'a> = dyn Fn(usize,Goal,usize,u64)+'a;
type SendWork<'a> = Push<'a,Op>;
type Fields = Vec<(usize,usize,bool)>;
/// Cost to take a turn, unreported work and when this seat left with output.
type Habit = (u64,[u64;2],Option<u64>);

/// The first sample as it is, then each new one counts as much as all before it.
fn halfway(mean:u64,ns:u64) -> u64 { if mean==0 { ns } else { mean.midpoint(ns) } }

struct Device {
    lattice:Lattice, scan:Arc<Scan>, workers:usize, ordered:bool, prefix:bool, speculative:bool,
    advice:Vec<Option<ConditionId>>, records:Arc<Records>,
    groups:Vec<plan::Group>, active:Vec<ArcSwapOption<File>>, boundaries:Vec<AtomicUsize>,
    opening:Vec<Mutex<Option<(Arc<Plan>,Args)>>>, planning:AtomicUsize,
    front:SegQueue<(u64,Option<usize>,Input<()>)>, history:Mutex<Path>, width:AtomicUsize,
    needed:AtomicU64, until:AtomicU64, budget:scandal_next_core::Budget<Engine>,
    wait_slot:Arc<AtomicBool>, wait_memory:Arc<AtomicBool>, wake:Arc<dyn Fn()+Send+Sync>,
    notify:Arc<dyn Fn()+Send+Sync>, objects:Vec<crate::lattice::Object>,
    busy:AtomicBool,
    wants:Wants, link:Arc<Link>, flying:Arc<AtomicUsize>, capacity:usize, spent:[AtomicU64;2], grown:Vec<[AtomicU64;2]>, landed:Arc<AtomicU64>,
    output:SegQueue<(Batch,Option<Grant>)>, sequence:AtomicU64, drain:AtomicUsize,
    // Time away with one batch, on the seat that handed it over.
    host:AtomicU64,
}
impl Lattice {
    pub(crate) fn drive(self, config:Config, ordered:bool, ring:impl Fn(usize)+Send+Sync+'static) -> VortexResult<Host> {
        vortex_ensure!(config.workers>0,"the host has to state its workers");
        let mut lattice = self;
        if let Some(heap) = config.top_k { lattice.top_k(heap) }
        let groups = lattice.enter(ordered)?;
        if !lattice.plan.is_dense() { lattice.query.drop_deleted()? }
        let budget = config.bank.as_ref().unwrap().budget().clone();
        let tests = &lattice.query.conditions;
        let advice:Vec<_> = (0..lattice.query.projected).map(|col|tests.iter()
            .find(|c|c.is_advice() && c.input.columns.contains(&col)).map(|c|c.id())).collect();
        let prefix = lattice.limit != u64::MAX;
        let speculative = prefix || tests.iter().any(|c| c.is_advice());
        let width = AtomicUsize::new(if speculative {config.workers} else {usize::MAX});

        if let Some(reason) = lattice.cursor_gap() {
            return Err(vortex_err!("unsupported cursor input: {reason}"))
        }
        let workers = config.workers;
        let scan = Arc::new(Cursor::new((0..workers).map(|_| Seat::default()).collect(),
            ring, (0,Goal::Describe), 0..1, 1, lattice.plan.rows()));
        let capacity = budget.lock().unwrap().cursor_slots();
        let records = Arc::new(Records::new(lattice.query.columns.len()));
        let wait_memory = Arc::new(AtomicBool::new(false));
        let wait_slot = Arc::new(AtomicBool::new(false));
        let wake:Arc<dyn Fn()+Send+Sync> = {
            let (mem,io,notify) = (wait_memory.clone(),wait_slot.clone(),config.notify.clone());
            Arc::new(move || { mem.store(false,Release); io.store(false,Release); notify() })
        };
        let notify = config.notify.clone();
        // The bytes that each column was read in, and those it takes decoded.
        let grown = lattice.query.columns.iter().map(|_|Default::default()).collect();
        let device = Arc::new(Device {
            needed:AtomicU64::new(lattice.limit), until:AtomicU64::new(u64::MAX),
            active:groups.iter().map(|_|ArcSwapOption::empty()).collect(),
            opening:groups.iter().map(|_|Mutex::default()).collect(),
            boundaries:(0..=groups.len()).map(|_|AtomicUsize::new(0)).collect(),
            lattice,ordered,scan,workers,prefix,speculative,advice,records:records.clone(),groups,width,
            planning:Default::default(),front:Default::default(),history:Default::default(),
            budget,wait_slot,wait_memory,wake,notify,objects:config.objects,capacity,spent:Default::default(),grown,landed:Default::default(),link:Default::default(),
            busy:Default::default(),wants:Default::default(),flying:Default::default(),
            output:Default::default(),sequence:Default::default(),drain:Default::default(),host:Default::default(),
        });
        let seats = SegQueue::<Box<Drive>>::new();
        let scan = device.scan.clone();
        // The scan ends by letting go of the device. A step holds on to it until it returns.
        let root = Arc::new(ArcSwapOption::new(Some(device)));
        for _ in 0..workers {
            let (root,scan) = (root.clone(),scan.clone());
            let mut worker = scan.seat().unwrap();
            let mut role = Habit::default();
            seats.push(Box::new(move |now| {
                let step = root.load().as_ref().map(|d|d.poll(&mut worker,&mut role,now));
                match step {
                    Some(Ok(Progress::Done)) => root.store(None),
                    Some(Err(e)) => { scan.fail(Failure::Format(e)); root.store(None) }
                    Some(step) => return step,
                    None => (),
                }
                match scan.failure() {
                    None => Ok(Progress::Done),
                    Some(Failure::Format(cause)) => Err(cause.clone()),
                    Some(e) => Err(vortex_err!("cursor failed: {e:?}")),
                }
            }));
        }
        Ok((seats,Arc::new(move |e| { scan.fail(Failure::Format(e)); root.store(None) }),Arc::new(move || records.snapshot())))
    }
}

/// Every worker has left, or the scan has ended. Reads that wait for a reader are not worth one.
impl Drop for Device {
    fn drop(&mut self) { self.scan.cancel() }
}

impl Device {
    fn proof_version(&self) -> u64 { self.lattice.query.conditions.iter().map(|c|c.generation()).sum() }

    fn exposure(&self, path:&Path, start:u64) -> (bool,usize) {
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
                if !self.speculative { break }
            }
        }
        (through>start || through==0 && ahead==0,ahead)
    }
    fn admit(&self,start:u64,file:Option<usize>) -> bool {
        let mut path = self.history.lock();
        while path.front().is_some_and(|(_,p)| p.load(Acquire)==u64::MAX) { path.pop_front(); }
        let (head,ahead) = self.exposure(&path,start);
        let row_file = self.planning.load(Acquire);
        let lead = file.unwrap_or_default().saturating_sub(row_file);
        if start>=self.until.load(Acquire) || head && lead==0 { return true }
        if self.prefix {
            let from = path.front().map_or(self.groups[row_file].2,|p|p.0);
            let book = self.lattice.ledger.rates.load();
            let survive = self.lattice.query.conditions.iter().map(|c|book.filter(Goal::Test(c.id()),0))
                .filter(|(_,_,seen)|!self.lattice.query.deletes || seen.is_some()).map(|(_,cut,_)|1.-cut).product::<f64>();
            if start.saturating_sub(from) as f64*survive >= self.needed.load(Acquire) as f64 { return false }
        }
        lead<self.capacity && ahead.saturating_add(lead)<self.width.load(Acquire) && !self.wait_memory.load(Acquire)
    }
    /// Ready work has already been bought. Reserve the next turn for each
    /// consumer, then cover the time until a replacement can land.
    fn cover(&self) -> (u64,u64) {
        let [spent,units] = self.spent.each_ref().map(|n|n.load(Relaxed));
        let unit = spent.checked_div(units).unwrap_or(0);
        let read = spent.checked_div(self.landed.load(Relaxed)).unwrap_or(0);
        (unit,read)
    }

    fn need(&self,wait:u64) -> usize {
        let (unit,read) = self.cover();
        let ready = self.scan.stock();
        let deficit = self.workers.saturating_sub(ready);
        let reserve = ready.saturating_sub(self.workers) as u64;
        let uncovered = wait.saturating_mul(self.workers as u64).saturating_sub(reserve.saturating_mul(unit));
        let extra = if read==0 { 0 } else { uncovered.div_ceil(read) as usize };
        // Until a bound arrives, none of the observed work includes its
        // pruning. Replace a missing turn but risk only one further read.
        let unpriced = self.speculative && self.advice.iter().any(Option::is_some) && self.proof_version()==0;
        let extra = if unpriced { extra.min(1) } else { extra };
        deficit.saturating_add(extra).min(self.capacity).saturating_sub(self.flying.load(Acquire))
    }

    fn schedule(&self,idle:bool,(movement,_,_):&mut Habit,polled:u64) -> bool {
        let wanted = !self.wants.is_empty();
        if !wanted && self.front.is_empty() { return false }
        let wait = self.link.wait_ns(polled).saturating_add(*movement);
        if wanted && self.issue(polled,wait,*movement) { return true }
        if self.front.is_empty() { return false }
        if !idle || self.flying.load(Acquire)>0 || wanted {
            let plan = self.lattice.ledger.rates.load().recipe(Goal::Visible(0),0.).map_or(0,|(begun,each)|(begun+each) as u64);
            if self.need(wait.saturating_add(plan))<=self.wants.len() { return false }
        }
        for _ in 0..self.front.len() {
            let Some((start,file,gate)) = self.front.pop() else { break };
            if self.admit(start,file) { gate.land((),|f|f()); return true }
            self.front.push((start,file,gate));
        }
        false
    }
    fn rank(&self,rows:&mut RowSet,end:u64) -> bool {
        if !self.prefix { return false }
        let left = self.needed.load(Acquire);
        *rows = rows.delivery_prefix(left,false);
        let left = left-rows.len();
        self.needed.store(left,Release);
        if left==0 { self.until.store(end,Release) }
        left==0
    }
    fn enqueue(&self,start:u64,rows:RowSet,array:ArrayRef,credit:Option<Grant>) {
        let sequence = self.sequence.fetch_add(1,Relaxed);
        self.output.push((Batch {start,rows,array,sequence},credit))
    }
    fn resize_window(&self,lost:bool) {
        if !self.speculative { return }
        let _ = self.width.try_update(AcqRel,Acquire,|w|Some(if lost { (w/2).max(self.workers) } else { w.saturating_mul(2) }));
    }
    fn advance(&self,k:usize,expose:&Expose<'_>) {
        if k>=self.groups.len() { return }
        self.planning.store(k,Release);
        self.begin_file(k,expose)
    }
    fn begin_file(&self,k:usize,expose:&Expose<'_>) {
        if k==0 || self.boundaries[k].fetch_or(4,AcqRel)&4!=0 {
            expose(k,Goal::Visible(0),0,self.groups[k].2);
        }
    }
    fn poll(&self,worker:&mut Worker<Arc<Scan>>,role:&mut Habit,now:&dyn Fn()->u64) -> VortexResult<Progress> {
        // The caller tells a failure from the end.
        if self.scan.failure().is_some() { return Ok(Progress::Done) }
        let polled = now();
        if let Some(left) = role.2.take() {
            self.host.store(halfway(self.host.load(Relaxed),polled.saturating_sub(left)),Relaxed);
        }
        if let Some(out) = self.output.pop() {
            role.2 = Some(polled);
            return Ok(Progress::Output(out.0))
        }
        if self.schedule(!self.scan.available(),role,polled) { return Ok(Progress::Continue) }
        let polled = now();
        let (movement,own,_) = role;
        let result = worker.run_io(|&(g,goal),range,seat,push,after,delay| {
            let begin = now();
            *movement = halfway(*movement,begin.saturating_sub(polled));
            let Some(&(_,_,base)) = self.groups.get(g) else { return Ok(()) };
            if self.lattice.plan.rows()==0 || base>=self.until.load(Acquire) { return Ok(()) }
            let expose = |g,op,i,start| {
                let gate = Arc::new(Slot::new(start..start));
                delay((g,op),i,gate.clone());
                self.front.push((start,(op==Goal::Describe).then_some(g),gate));
            };
            if goal==Goal::Describe { return self.describe(g,&expose,after) }
            let Some(file) = self.active[g].load_full() else { return Ok(()) };
            let mut fields = vec![];
            let units = file.run(self,goal,range,push,&expose,&mut fields,seat,now)?;
            file.offer(self,fields,after);
            let took = now().saturating_sub(begin);
            if matches!(goal,Goal::Visible(_)) {
                seat.2.push((goal,units as u64,0,took));
                self.lattice.publish_samples(&mut seat.2);
            } else if goal!=Goal::Entries {
                own[0] += took;
                own[1] += 1;
                // The first tells at once, then each at its handoffs.
                if matches!(goal,Goal::Reduce(_)) || self.spent[1].load(Relaxed)==0 {
                    for (all,own) in self.spent.iter().zip(own) { all.fetch_add(std::mem::take(own),Relaxed); }
                }
            }
            Ok(())
        },|&(g,op),push| {
            if let Goal::Reduce(i) = op && let Some(file) = self.active[g].load_full()
                && file.retire(self,push,i) { self.active[g].store(None) }
        });
        if self.scan.failure().is_some() { return Ok(Progress::Done) }
        match result {
            Poll::Pending if self.schedule(true,role,now()) => Ok(Progress::Continue),
            Poll::Pending => Ok(Progress::Idle),
            Poll::Ready(Err(_)) => Ok(Progress::Done),
            Poll::Ready(Ok(true)) => Ok(Progress::Continue),
            Poll::Ready(Ok(false)) => self.finish(),
        }
    }
    fn finish(&self) -> VortexResult<Progress> {
        if let Some((out,_)) = self.output.pop() { return Ok(Progress::Output(out)) }
        loop {
            let i = self.drain.fetch_add(1,Relaxed);
            if i>=self.workers { return Ok(Progress::Done) }
            if let Some(mut acc) = self.scan.drain(i).0 {
                let names = group_by_field_names(0,acc.export_partials()?.len());
                return Ok(Progress::Output(Batch {start:0,rows:RowSet::empty(),array:acc.flush_partials(names)?,
                    sequence:self.sequence.fetch_add(1,Relaxed)}))
            }
        }
    }
}

#[cfg(test)]
mod tests;
