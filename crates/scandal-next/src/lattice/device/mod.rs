//! Drive cursor work through the host device. A group owns its column
//! slots. Its last row handoff drops the directory for the whole group.
use super::*;
use planning::overlaps;
type Host = (SegQueue<(usize,Box<Drive>)>, Arc<dyn Outside>);

/// What a host does with a scan from anywhere, next to stepping its workers.
pub(crate) trait Outside: Send+Sync {
    fn next_read(&self,now:u64) -> Option<Flight>;
    fn more_reads(&self) -> usize;
    fn cancel(&self,error:VortexError);
    fn stats(&self) -> Stats;
    #[cfg(test)]
    fn drawn(&self) -> usize;
}
/// The device goes when the scan ends. The records and the cause stay.
struct Outer { root:Arc<ArcSwapOption<Device>>, scan:Arc<Scan>, records:Arc<Records> }

impl Outside for Outer {
    fn next_read(&self,now:u64) -> Option<Flight> { self.root.load_full()?.next_read(now) }
    fn more_reads(&self) -> usize { self.root.load_full().map_or(0,|d| d.ask.told(|| d.more())) }
    fn cancel(&self,e:VortexError) { self.scan.fail(Failure::Format(e)); self.root.store(None) }
    fn stats(&self) -> Stats { self.records.snapshot() }
    #[cfg(test)]
    fn drawn(&self) -> usize { self.root.load_full().map_or(0,|d| d.memory.drawn()) }
}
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
use vortex_error::{VortexError, VortexResult, vortex_err};

mod io;
use io::{Args, Wants};
pub(crate) use io::Flight;
use scandal_next_core::{Estimate,Link,cursor::{Ask,Memory},stage::{Role,Marks}};
use std::collections::VecDeque;

type Op = (usize, Goal);
type Scan = Cursor<Op, Seat, Engine>;
type PlanInputs = Mutex<Option<(Arc<ColumnPlan>, Args, usize, Vec<Arc<pages::Shared>>)>>;
type Tests = Vec<(ConditionId,RowSet,RowSet)>;

pub(crate) type Drive = dyn FnMut(&dyn Fn()->u64) -> VortexResult<Progress> + Send;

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

struct Device {
    lattice:Lattice, scan:Arc<Scan>, workers:usize, ordered:bool, prefix:bool, speculative:bool,
    advice:Vec<Option<ConditionId>>, records:Arc<Records>,
    groups:Vec<plan::Group>, active:Vec<ArcSwapOption<File>>, boundaries:Vec<AtomicUsize>,
    opening:Vec<Mutex<Option<(Arc<Plan>,Args)>>>, planning:AtomicUsize,
    front:SegQueue<(u64,Option<usize>,Input<()>)>, history:Mutex<Path>, width:AtomicUsize,
    needed:AtomicU64, until:AtomicU64, memory:Memory,
    wait_memory:Arc<AtomicBool>, wake:Arc<dyn Fn()+Send+Sync>,
    notify:Arc<dyn Fn()+Send+Sync>,
    /// What is wanted, how many reads the host says it can have under way, and those that are.
    wants:Wants, reads:usize, flying:AtomicUsize, outstanding:AtomicU64, link:Link,
    /// A worker found nothing to do since the last offer, so whatever is wanted is worth a read.
    ask:Ask, stuck:AtomicBool, costs:Arc<[AtomicU64;3]>,
    output:SegQueue<(Batch,Option<Grant>)>, sequence:AtomicU64, drain:AtomicUsize, host_gap:AtomicU64, last_host:AtomicU64,
}
impl Lattice {
    pub(crate) fn drive(self, config:Config, ordered:bool, ring:impl Fn(usize)+Send+Sync+'static) -> VortexResult<Host> {
        let mut lattice = self;
        if let Some(heap) = config.top_k { lattice.top_k(heap) }
        let groups = lattice.enter(ordered)?;
        if !lattice.plan.is_dense() { lattice.query.drop_deleted()? }
        let costs = Arc::new(std::array::from_fn::<_,3,_>(|_| AtomicU64::new(u64::MAX)));
        let grain = costs.clone();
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
            ring, (0,Goal::Describe), 0..1, 1, lattice.plan.rows())
            .with_grain(move |(_,goal)| if matches!(goal,Goal::Reduce(_)) {
                grain[0].load(Relaxed).saturating_mul(10).div_ceil(grain[1].load(Relaxed)) as usize
            } else { 1 }));
        let records = Arc::new(Records::new(lattice.query.columns.len()));
        let link = Link::new(Estimate { latency_ns:config.link.latency_ns,bytes_per_s:config.link.bytes_per_s });
        let wait_memory = Arc::new(AtomicBool::new(false));
        let wake:Arc<dyn Fn()+Send+Sync> = {
            let (mem,notify) = (wait_memory.clone(),config.notify.clone());
            Arc::new(move || { mem.store(false,Release); notify() })
        };
        let (notify,reader) = (config.notify.clone(),config.reader.clone());
        let device = Arc::new(Device {
            needed:AtomicU64::new(lattice.limit), until:AtomicU64::new(u64::MAX),
            active:groups.iter().map(|_|ArcSwapOption::empty()).collect(),
            opening:groups.iter().map(|_|Mutex::default()).collect(),
            boundaries:(0..=groups.len()).map(|_|AtomicUsize::new(0)).collect(),
            lattice,ordered,scan,workers,prefix,speculative,advice,records:records.clone(),groups,width,
            planning:Default::default(),front:Default::default(),history:Default::default(),
            memory:Memory::new(config.memory),wait_memory,wake,notify,reads:config.reads.max(1),costs,link,
            ask:Ask::new(move || reader()),stuck:Default::default(),outstanding:Default::default(),wants:Default::default(),flying:Default::default(),
            output:Default::default(),sequence:Default::default(),drain:Default::default(),
            host_gap:AtomicU64::new(1),last_host:Default::default(),
        });
        let seats = SegQueue::<(usize,Box<Drive>)>::new();
        let scan = device.scan.clone();
        // The scan ends by letting go of the device. A step holds on to it until it returns.
        let root = Arc::new(ArcSwapOption::new(Some(device)));
        for seat in 0..workers {
            let (root,scan) = (root.clone(),scan.clone());
            let mut worker = scan.seat().unwrap();
            let mut role = None;
            seats.push((seat,Box::new(move |now| {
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
            })));
        }
        Ok((seats,Arc::new(Outer { root,scan,records })))
    }
}

/// Every worker has left, or the scan has ended. Nothing that is still wanted is read.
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
        lead<self.reads && ahead.saturating_add(lead)<self.width.load(Acquire) && !self.wait_memory.load(Acquire)
    }
    /// Cover of what is wanted and of what is under way, and whether a worker may plan further.
    fn marks(&self,bytes:u64,flights:usize,idle:bool) -> (Marks,Marks,bool) {
        let wait = self.link.mean_ns(self.reads).max(1);
        let movement = self.costs[0].load(Relaxed).min(wait);
        let plan = self.costs[2].load(Relaxed).min(wait);
        let mut wanted = Marks::new(1,1,plan,wait,movement);
        wanted.cover_ns = bytes.saturating_mul(1_000_000_000)/self.link.estimate().bytes_per_s.max(1);
        let io = Marks::new(flights as u64+self.scan.stock().min(self.reads) as u64,self.workers,wait.div_ceil(self.reads as u64),wait,movement);
        let can_plan = !self.front.is_empty() && flights+self.wants.offers.load(Acquire)<self.reads && (idle || io.below_low());
        (wanted,io,can_plan)
    }
    fn schedule(&self,idle:bool,role:&mut Option<Role>) -> bool {
        let bytes = self.wants.bytes.load(Acquire);
        if bytes==0 && self.front.is_empty() { return false }
        let (wanted,_,can_plan) = self.marks(bytes,self.flying.load(Acquire),idle);
        let movement = self.costs[0].load(Relaxed);
        let cpu = Marks::new(self.output.len() as u64,self.workers,self.host_gap.load(Relaxed),0,movement);
        *role = Role::choose(*role,[(Role::Explore,can_plan.then_some(wanted)),(Role::Io,None),(Role::Cpu,(!idle).then_some(cpu))]);
        if can_plan && (*role==Some(Role::Explore) || idle) {
          for _ in 0..self.front.len() {
            let Some((start,file,gate)) = self.front.pop() else { break };
            if self.admit(start,file) { gate.land((),|f|f()); return true }
            self.front.push((start,file,gate));
          }
        }
        if bytes!=0 {
            if idle { self.stuck.store(true,Release) }
            self.changed()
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
    fn poll(&self,worker:&mut Worker<Arc<Scan>>,role:&mut Option<Role>,now:&dyn Fn()->u64) -> VortexResult<Progress> {
        // The caller tells a failure from the end.
        if self.scan.failure().is_some() { return Ok(Progress::Done) }
        let polled = now();
        if let Some(out) = self.output.pop() {
            let prev = self.last_host.swap(polled,Relaxed);
            if prev>0 && polled>prev { self.host_gap.store(polled-prev,Relaxed) }
            worker.leave();
            return Ok(Progress::Output(out.0))
        }
        if self.schedule(!self.scan.available(),role) { return Ok(Progress::Continue) }
        let polled = now();
        let result = worker.run_io(|&(g,goal),range,seat,push,after,delay| {
            let begin = now();
            self.costs[0].fetch_min(begin.saturating_sub(polled),Relaxed);
            let Some(&(_,_,base)) = self.groups.get(g) else { return Ok(()) };
            if self.lattice.plan.rows()==0 || base>=self.until.load(Acquire) { return Ok(()) }
            let expose = |g,op,i,start| {
                let gate = Arc::new(Slot::new(start..start));
                delay((g,op),i,gate.clone());
                self.front.push((start,(op==Goal::Describe).then_some(g),gate));
                self.scan.nudge();
            };
            if goal==Goal::Describe { return self.describe(g,&expose,after) }
            let Some(file) = self.active[g].load_full() else { return Ok(()) };
            let mut fields = vec![];
            let units = file.run(self,goal,range,push,&expose,&mut fields,seat,now)?;
            self.offer(g,file.offer(fields,after));
            let elapsed = (now().saturating_sub(begin)/units.max(1) as u64).max(1);
            if matches!(goal,Goal::Reduce(_)) { self.costs[1].fetch_min(elapsed,Relaxed); }
            if matches!(goal,Goal::Visible(_)) { self.costs[2].fetch_min(elapsed,Relaxed); }
            Ok(())
        },|&(g,op),push| {
            if let Goal::Reduce(i) = op && let Some(file) = self.active[g].load_full()
                && file.retire(self,push,i) { self.active[g].store(None) }
        });
        if self.scan.failure().is_some() { return Ok(Progress::Done) }
        match result {
            Poll::Pending if self.schedule(true,role) => Ok(Progress::Continue),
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
