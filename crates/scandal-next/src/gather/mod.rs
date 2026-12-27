//! A stream of ordered requests over one pinned projection. Only an immutable
//! prefix is visible to a Scan. Later arrivals cannot invalidate a decision.
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::*};

use arc_swap::ArcSwapOption;
use arrow_array::RecordBatch;
use parking_lot::Mutex;
use scandal::FieldOrdinal;
use scandal::kernel::RowSet;
use scandal_next_core::work::Charge;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult, vortex_ensure, vortex_err};

use crate::fields::Path;
use crate::plan::{Plan, Span};
use crate::scan::{Config, Memory, Progress, Query, Read, Scan, Wanted, Worker};

mod resident;
mod scatter;
use resident::Resident;
use scatter::{Part, Ready};

pub enum Delivery {
    Pending,
    Done,
    /// The consumer holds the charge until it releases the batch and its aliases.
    Batch(u64, RecordBatch, Charge),
}

struct Request {
    id: u64,
    rows: Arc<[u64]>,
    cancelled: bool,
}

#[derive(Default)]
struct Queue {
    requests: VecDeque<Request>,
    storage: Option<Charge>,
    ended: bool,
    highest_id: u64,
    // Length of the prefix being prepared, scanned or drained.
    sealed: usize,
    ready: Option<Ready>,
    failure: Option<VortexError>,
    measured: Option<usize>,
}

struct Window {
    scan: Scan,
    keep: bool,
    seats: Vec<Mutex<Worker>>,
    // Count a turn until its output has been deposited. A peer can see
    // Done between taking an output and depositing it here.
    turns: AtomicUsize,
    parts: Mutex<Vec<Part>>,
    order: Vec<(u64, usize)>,
    credit: Mutex<Charge>,
}

pub struct Gather {
    plan: Arc<Plan>,
    columns: Vec<Path>,
    config: Config,
    bank: Arc<Memory>,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    queue: Mutex<Queue>,
    current: ArcSwapOption<Window>,
    decoded: AtomicU64,
    width: usize,
    resident: Arc<Mutex<Resident>>,
    keep: Arc<dyn Fn(Span, &ByteBuffer) + Send + Sync>,
}

impl Gather {
    /// Physical root positions. One output per request. Invisible positions
    /// are errors in this prototype. The host loans immutable inputs.
    pub fn open(
        plan: Arc<Plan>,
        columns: &[usize],
        mut config: Config,
        clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    ) -> VortexResult<Self> {
        vortex_ensure!(config.workers > 0 && !columns.is_empty(), "empty projection or no workers");
        let bank = config.bank.get_or_insert_with(|| Memory::new(config.memory)).clone();
        let columns: Vec<Path> = columns.iter().map(|&i| FieldOrdinal(i).into()).collect();
        Path::project(plan.dtype(), columns.clone())?;
        let fields = plan.dtype().as_struct_fields();
        let width = columns.iter().filter_map(|p| fields.field_by_index(p[0].0))
            .map(|t| t.element_size().unwrap_or(size_of::<u128>())).sum();
        let resident = Arc::new(Mutex::new(Resident::default()));
        let keep = {
            let map = resident.clone();
            let bank = bank.clone();
            Arc::new(move |span, data: &ByteBuffer| map.lock().keep(&bank, span, data))
        };
        let host = config.resident.take();
        let map = resident.clone();
        config.resident = Some(Arc::new(move |s| {
            host.as_ref().and_then(|f| f(s)).or_else(|| map.lock().lend(s))
        }));
        Ok(Self {
            plan, columns, config, bank, clock, width, resident, keep,
            current: ArcSwapOption::empty(),
            queue: Mutex::default(),
            decoded: AtomicU64::new(0),
        })
    }

    pub fn announce(&self, id: u64, rows: Arc<[u64]>) -> VortexResult<()> {
        let mut q = self.queue.lock();
        if let Some(e) = &q.failure {
            return Err(e.clone());
        }
        vortex_ensure!(!q.ended, "input closed");
        // Increasing IDs are common when announcing an entire epoch.
        if id <= q.highest_id {
            vortex_ensure!(!q.requests.iter().any(|r| r.id == id), "duplicate batch id");
        }
        vortex_ensure!(!rows.is_empty() && rows.iter().all(|&i| i < self.plan.rows()), "empty or invalid positions");
        // The queue allocation survives a pop. Its credit must too: a
        // concurrent scan can spend the last free byte before the caller
        // replaces the delivered batch at the same lookahead.
        if q.requests.len() == q.requests.capacity() {
            let grow = q.requests.len().max(1);
            let credit = q.storage.get_or_insert_with(|| self.bank.empty());
            vortex_ensure!(credit.extend(grow * size_of::<Request>()), "announcement budget exhausted");
            q.requests.reserve_exact(grow);
        }
        q.highest_id = q.highest_id.max(id);
        q.requests.push_back(Request { id, rows, cancelled: false });
        drop(q);
        (self.config.notify)();
        Ok(())
    }

    pub fn end(&self) {
        self.queue.lock().ended = true;
        (self.config.notify)();
    }

    pub fn cancel(&self, id: u64) {
        let mut q = self.queue.lock();
        let Some(i) = q.requests.iter().position(|r| r.id == id) else { return };
        if i >= q.sealed {
            q.requests.remove(i);
        } else {
            q.requests[i].cancelled = true;
            if q.requests.iter().take(q.sealed).all(|r| r.cancelled) {
                if let Some(old) = self.current.swap(None) {
                    q.discard();
                    drop(q);
                    old.scan.cancel(vortex_err!("gather cancelled"));
                    (self.config.notify)();
                    return;
                }
                if q.ready.take().is_some() {
                    q.discard();
                }
            }
        }
        drop(q);
        (self.config.notify)();
    }

    pub fn more_reads(&self) -> usize {
        self.current.load().as_ref().map_or(0, |w| w.scan.more_reads())
    }

    pub fn next_read(&self, now: u64) -> Option<Read> {
        let current = self.current.load();
        let w = current.as_ref()?;
        let mut read = w.scan.next_read(now)?;
        if w.keep && read.object().is_none() && self.config.objects.is_empty() {
            read.keep = Some(self.keep.clone());
        }
        Some(read)
    }

    pub fn decoded(&self) -> u64 {
        self.decoded.load(Relaxed)
    }

    /// The first request starts alone. Subsequently amortize a scan over
    /// every announced batch that fits alongside a scan working set.
    fn start(&self) -> VortexResult<bool> {
        let mut q = self.queue.lock();
        if let Some(e) = &q.failure {
            return Err(e.clone());
        }
        if q.sealed != 0 || q.requests.is_empty() {
            return Ok(false);
        }
        let width = q.measured.unwrap_or(self.width);
        let per_row = width + size_of::<(u64, usize)>() + size_of::<(usize, usize)>()
            + size_of::<u64>();
        let head = q.requests[0].rows.len();
        let first = head.saturating_mul(per_row);
        let metadata = q.requests.capacity() * size_of::<Request>();
        vortex_ensure!(first.saturating_add(metadata) <= self.bank.capacity(), "batch exceeds gather budget");
        let demand = q.requests.iter().map(|r| r.rows.len()).sum::<usize>();
        // A known reuse within one scan also saves decode and planning.
        // Prefer that to keeping bytes for an unknown future request.
        let fits = demand.saturating_mul(per_row + width) <= self.bank.available();
        if first > self.bank.available() || (q.measured.is_some() && !fits) {
            self.resident.lock().clear();
        }
        let Some(mut credit) = self.bank.take(first, false, &self.config.notify, || {}) else {
            return Ok(false);
        };
        let mut n = head;
        let mut count = 1;
        for req in q.requests.iter().skip(1) {
            let bytes = req.rows.len().saturating_mul(per_row);
            // Allow space for input as well as output. Always try the oldest request.
            if q.measured.is_none() || bytes > self.bank.available().saturating_sub((n + req.rows.len()) * width) {
                break;
            }
            if !credit.extend(bytes) {
                break;
            }
            count += 1;
            n += req.rows.len();
        }
        q.sealed = count;
        let inputs: Vec<_> = q.requests.iter().take(count).map(|r| r.rows.clone()).collect();
        drop(q);
        let mut order = Vec::with_capacity(n);
        for rows in inputs {
            for &row in rows.iter() {
                order.push((row, order.len()));
            }
        }
        order.sort_unstable();
        let rows = RowSet::from_indices(order.iter().map(|x| x.0).collect())?;
        let query = Query {
            rows: Some(rows), filter: None, ordered: false, wanted: Wanted::All,
            emit: Path::project(self.plan.dtype(), self.columns.clone())?,
        };
        let scan = Scan::open(self.plan.clone(), query, self.config.clone())?;
        let seats = (0..self.config.workers).map(|_| Mutex::new(scan.worker())).collect();
        let mut q = self.queue.lock();
        if q.requests.iter().take(q.sealed).all(|r| r.cancelled) {
            q.discard();
        } else {
            self.current.store(Some(Arc::new(Window {
                keep: !q.ended || (fits && q.sealed < q.requests.len()),
                seats, scan, order, turns: AtomicUsize::new(0), parts: Mutex::default(),
                credit: Mutex::new(credit),
            })));
        }
        drop(q);
        (self.config.notify)();
        Ok(true)
    }

    /// Returns false when this seat needs a wake. Latch before calling.
    pub fn turn(&self, seat: usize) -> VortexResult<bool> {
        let result = self.step(seat);
        if let Err(e) = &result {
            self.fail(e);
        }
        result
    }

    fn fail(&self, error: &VortexError) {
        let mut q = self.queue.lock();
        if q.failure.is_some() {
            return;
        }
        q.failure = Some(error.clone());
        q.ready = None;
        q.release();
        let old = self.current.swap(None);
        drop(q);
        if let Some(w) = old {
            w.scan.cancel(error.clone());
        }
        self.resident.lock().clear();
        (self.config.reader)();
        (self.config.notify)();
    }

    fn step(&self, seat: usize) -> VortexResult<bool> {
        let Some(w) = self.current.load_full() else { return self.start() };
        let Some(worker) = w.seats.get(seat) else { return Err(vortex_err!("unknown gather seat")) };
        const CLOSED: usize = 1;
        const TURN: usize = 2;
        if w.turns.try_update(AcqRel, Acquire, |n| (n & CLOSED == 0).then_some(n + TURN)).is_err() {
            return Ok(false);
        }
        let progress = worker.lock().step(&*self.clock);
        let result = match progress {
            Ok(Progress::Done) => {
                w.turns.fetch_or(CLOSED, AcqRel);
                Ok(false)
            }
            Ok(Progress::Output(batch)) => Part::new(batch, &self.config.session, &w.credit).map(|part| {
                w.parts.lock().push(part);
                true
            }),
            Ok(Progress::Continue) => Ok(true),
            Ok(Progress::Idle) => Ok(false),
            Err(e) => Err(e),
        };
        if let Err(e) = result {
            // Leave this turn counted until failure retires the window.
            // Otherwise a peer can publish a partial result as complete.
            return if self.live(&w) { Err(e) } else { Ok(true) };
        }
        if w.turns.fetch_sub(TURN, AcqRel) == TURN + CLOSED && self.live(&w) {
            let ready = Ready::new(&w)?;
            let mut q = self.queue.lock();
            if self.live(&w) {
                self.decoded.fetch_add(w.scan.stats().column_work.iter().map(|c| c[2]).sum(), Relaxed);
                q.measured = Some(ready.width.max(self.width));
                q.ready = Some(ready);
                self.current.store(None);
            }
            drop(q);
            (self.config.notify)();
            return Ok(true);
        }
        result
    }

    fn live(&self, w: &Arc<Window>) -> bool {
        self.current.load().as_ref().is_some_and(|c| Arc::ptr_eq(c, w))
    }

    /// A single consumer drains in announcement order.
    pub fn pop(&self) -> VortexResult<Delivery> {
        let result = self.deliver();
        if let Err(e) = &result {
            self.fail(e);
        }
        result
    }

    fn deliver(&self) -> VortexResult<Delivery> {
        let mut q = self.queue.lock();
        if let Some(e) = &q.failure {
            return Err(e.clone());
        }
        while let Some(ready) = q.ready.as_ref() {
            let req = q.requests.front().unwrap();
            let n = req.rows.len();
            let result = if req.cancelled {
                q.ready.as_mut().unwrap().skip(n);
                None
            } else {
                let bytes = n.saturating_mul(ready.width.max(self.width));
                if bytes > self.bank.available() {
                    self.resident.lock().clear();
                    let held = ready.reserved + q.requests.capacity() * size_of::<Request>();
                    vortex_ensure!(bytes <= self.bank.capacity().saturating_sub(held),
                        "gather output and permutation exceed budget");
                }
                let Some(credit) = self.bank.take(bytes, false, &self.config.notify, || {}) else {
                    return Ok(Delivery::Pending);
                };
                Some(q.ready.as_mut().unwrap().next(n, credit)?)
            };
            let req = q.requests.pop_front().unwrap();
            q.sealed -= 1;
            if q.sealed == 0 {
                q.ready = None;
                (self.config.notify)();
            }
            if let Some((batch, credit)) = result {
                return Ok(Delivery::Batch(req.id, batch, credit));
            }
        }
        if q.ended && q.requests.is_empty() {
            q.release();
            self.resident.lock().clear();
            return Ok(Delivery::Done);
        }
        Ok(Delivery::Pending)
    }
}

impl Queue {
    fn release(&mut self) {
        self.requests = VecDeque::new();
        self.storage = None;
        self.sealed = 0;
    }

    fn discard(&mut self) {
        self.requests.drain(..self.sealed);
        self.sealed = 0;
    }
}
