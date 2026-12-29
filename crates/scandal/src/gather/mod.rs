//! Pull requested lanes from a pinned row plan. A worker owns a block
//! for one turn. Decoding and delivery never hold the announcement lock.
mod block;
mod output;
#[cfg(test)]
mod tests;

use crate::decode::scope::Scope;
use crate::kernel::RowSet;
use crate::plan::{Plan, Shape, Span};
use crate::reads::{Driver, Reads};
use crate::scan::Config;
pub use crate::scan::Read;
use block::{Block, Hit};
use crossbeam_queue::SegQueue;
use output::Batch;
pub use output::Delivery;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use scandal_core::work::Charge;
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{
    Arc, Weak,
    atomic::{AtomicBool, AtomicU64, Ordering::*},
};
use std::task::Poll;
use vortex_array::{ExecutionCtx, dtype::DType};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult, vortex_ensure};

// Slot waiters can test urgency under the pull queue without taking
// ownership of a block or acquiring the announcement lock.
type User = Arc<(Weak<Block>, Arc<[Weak<Batch>]>, Box<[u32]>)>;

// Inputs use the pinned root namespace. Decoded values use field
// number and absolute physical rows within this Gather, across waves.
enum Held {
    Input(ByteBuffer),
    // Rows spent on fine units while this parent has consecutive users.
    // The same next-use and credit rules retire this count and paid data.
    Visits(u64),
    Column(vortex_array::ArrayRef, RowSet),
}

impl Held {
    fn wanted(&self, batch: &Batch, (_, start, end): Key) -> bool {
        if let Self::Column(_, lanes) = self
            && lanes.len() != end - start
        {
            batch
                .positions
                .iter()
                .any(|&r| r >= start && lanes.contains(r - start))
        } else {
            batch.touches(start..end)
        }
    }

    fn bytes(&self) -> u64 {
        match self {
            Self::Visits(_) => size_of::<u64>() as u64,
            Self::Input(b) => b.len() as u64,
            Self::Column(a, rows) => a.nbytes() + rows.memory_bytes() as u64,
        }
    }
}

type Key = (usize, u64, u64);
type Paid = (Held, Charge);

// The last interested batch owns the block. A later announcement can
// take over when that batch leaves. No rank survives a queue change.
type Recent = FxHashMap<Key, (Paid, Weak<Batch>)>;

// Scatter can finish many batches on one landing. Let the same
// workers compact them independently before the consumer polls.
enum Ready {
    Block(Weak<Block>),
    Batch(Weak<Batch>),
}

pub struct Gather {
    recent: Mutex<Recent>,
    deletes: AtomicBool,
    inputs: SegQueue<Paid>,
    active: AtomicBool,
    head: std::sync::atomic::AtomicPtr<Batch>,
    plan: Arc<Plan>,
    columns: Vec<usize>,
    widths: Vec<AtomicU64>,
    projection: Option<Vec<usize>>,
    position: Option<vortex_array::dtype::FieldName>,
    ctx: ExecutionCtx,
    scope: Arc<Scope<User>>,
    io: Reads<User>,
    depth: usize,
    workers: usize,
    batch_rows: usize,
    expansion: AtomicU64,
    notify: Arc<dyn Fn() + Send + Sync>,
    order: Mutex<VecDeque<Arc<Batch>>>,
    // One strong reference per unfinished Work, including parked blocks.
    blocks: Arc<()>,
    ready: SegQueue<Ready>,
    parked: SegQueue<Ready>,
    epoch: AtomicU64,
    cached: AtomicU64,
    ended: AtomicBool,
    failure: std::sync::OnceLock<VortexError>,
    future: arc_swap::ArcSwap<Vec<Weak<Batch>>>,
    prefix: AtomicU64,
    waves: AtomicU64,
    covered: AtomicU64,
    output_bytes: AtomicU64,
    delivered: AtomicU64,
    decoded: AtomicU64,
    pages: AtomicU64,
    packed: AtomicU64,
}

impl Gather {
    pub fn open(plan: Arc<Plan>, columns: Vec<usize>, config: Config) -> VortexResult<Arc<Self>> {
        Self::open_with_position(plan, columns, config, None)
    }

    /// A named position is the virtual field immediately after the payload.
    pub fn open_with_position(
        plan: Arc<Plan>,
        columns: Vec<usize>,
        mut config: Config,
        mut position: Option<vortex_array::dtype::FieldName>,
    ) -> VortexResult<Arc<Self>> {
        let (memory, link) = config.resources();
        let workers = config.workers.max(1);
        let mut scope = Scope::execution(&mut config, &plan, link.clone());
        let notify = match config.ring {
            Some(ring) => Arc::new(move || {
                for seat in 0..workers {
                    ring(seat)
                }
            }) as Arc<dyn Fn() + Send + Sync>,
            None => config.notify,
        };
        vortex_ensure!(plan.dtype().is_struct(), "expected projected fields");
        let fields = plan.dtype().as_struct_fields();
        vortex_ensure!(
            columns
                .iter()
                .all(|&i| i < fields.names().len() + usize::from(position.is_some())),
            "unknown field"
        );
        // Request each field once. Restore duplicate outputs at handoff.
        let address = fields.names().len();
        let mut columns = columns;
        let mut indices = FxHashMap::default();
        let mut projection = Vec::with_capacity(columns.len());
        columns.retain(|&i| {
            if i == address {
                projection.push(usize::MAX);
                return false;
            }
            let n = indices.len();
            let index = *indices.entry(i).or_insert(n);
            projection.push(index);
            index == n
        });
        if !projection.contains(&usize::MAX) {
            position = None;
        } else {
            for index in &mut projection {
                if *index == usize::MAX {
                    *index = columns.len();
                }
            }
        }
        let projection = (projection.len() != columns.len()).then_some(projection);
        scope.list(plan.objects());
        scope.hold(plan.held().to_vec());
        Ok(Arc::new_cyclic(|weak: &Weak<Self>| {
            let weak = weak.clone();
            let wake = Arc::new(move || {
                if let Some(g) = weak.upgrade() {
                    g.guarded(|| {
                        g.retry();
                        g.changed();
                        (g.notify)();
                    });
                }
            });
            let io = Reads::new(memory, wake, link, config.reader, Arc::default());
            scope.resident = Some(io.loans(scope.names.clone(), scope.resident.take()));
            Self {
                plan,
                widths: columns.iter().map(|_| AtomicU64::new(1)).collect(),
                columns,
                projection,
                position,
                active: false.into(),
                head: Default::default(),
                recent: Default::default(),
                deletes: false.into(),
                inputs: Default::default(),
                scope: Arc::new(scope),
                ctx: ExecutionCtx::new(config.session),
                io,
                depth: config.reads.max(1),
                workers: config.workers.max(1),
                expansion: 0.into(),
                notify,
                batch_rows: config.batch_rows.clamp(1, u32::MAX as usize),
                order: Default::default(),
                blocks: Arc::new(()),
                ready: Default::default(),
                parked: Default::default(),
                epoch: 0.into(),
                cached: 0.into(),
                ended: false.into(),
                failure: Default::default(),
                future: Default::default(),
                prefix: 0.into(),
                waves: 0.into(),
                covered: 0.into(),
                output_bytes: 0.into(),
                delivered: 0.into(),
                decoded: 0.into(),
                pages: 0.into(),
                packed: 0.into(),
            }
        }))
    }

    /// For Directory plans use file index * Directory::STRIDE + physical row.
    /// Positions are lent until cancellation or handoff. IDs identify live batches.
    pub fn announce(&self, id: u64, positions: Arc<[u64]>) -> VortexResult<()> {
        self.guard(|| self.enqueue(id, positions))
    }

    fn enqueue(&self, id: u64, positions: Arc<[u64]>) -> VortexResult<()> {
        vortex_ensure!(positions.len() <= self.batch_rows, "batch too large");
        let batch = Arc::new(Batch::new(id, positions, self));
        let mut order = self.order.lock();
        if let Some(e) = self.failure.get().cloned() {
            return Err(e);
        }
        vortex_ensure!(!self.ended.load(Acquire), "input closed");
        vortex_ensure!(!order.iter().any(|b| b.id == id), "duplicate batch id");
        if order.is_empty() {
            self.head.store(Arc::as_ptr(&batch).cast_mut(), Release);
        }
        order.push_back(batch);
        drop(order);
        (self.notify)();
        Ok(())
    }

    pub fn end(&self) {
        self.guarded(|| self.close());
    }

    fn close(&self) {
        // Serialize the end of input against the last announcement.
        let order = self.order.lock();
        self.ended.store(true, Release);
        drop(order);
        (self.notify)();
    }

    pub fn cancel(&self, id: u64) {
        self.guarded(|| self.remove(id));
    }

    fn remove(&self, id: u64) {
        let mut q = self.order.lock();
        if let Some(i) = q.iter().position(|b| b.id == id) {
            let batch = q.remove(i).unwrap();
            if i == 0 {
                self.advance(&q);
            }
            let old = self.retire(&q, &batch);
            drop(q);
            drop(old);
            batch.cancelled.store(true, Release);
            let blocks = std::mem::take(&mut *batch.blocks.lock());
            for block in blocks {
                block.withdraw(Arc::as_ptr(&batch))
            }
            drop(batch);
            if i == 0 {
                self.retry();
            }
            self.io.blocked.store(false, Release);
            self.changed();
            (self.notify)();
        }
    }

    fn advance(&self, q: &VecDeque<Arc<Batch>>) {
        self.head.store(
            q.front()
                .map_or(std::ptr::null_mut(), |b| Arc::as_ptr(b).cast_mut()),
            Release,
        );
        self.active
            .store(q.front().is_some_and(|b| b.admitted.load(Acquire)), Release);
    }

    fn admit(self: &Arc<Self>) -> VortexResult<bool> {
        let q = self.order.lock();
        let Some(head) = q.front() else {
            return Ok(false);
        };
        if head.admitted.load(Acquire) {
            return Ok(false);
        }
        let mut users = vec![];
        let mut groups = FxHashMap::<usize, Vec<Hit>>::default();
        let fields = self.plan.dtype().as_struct_fields();
        // Before delivery only fixed widths are known. Learn actual
        // output (including duplicates) separately from packed sources.
        let done = self.delivered.load(Relaxed) as usize;
        let width = if done == 0 {
            self.columns
                .iter()
                .filter_map(|&i| fields.field_by_index(i)?.element_size())
                .sum()
        } else {
            (self.output_bytes.load(Relaxed) as usize).div_ceil(done)
        };
        let packed = self.packed.load(Relaxed) as usize;
        // Only the output and its scatter map survive a full wave.
        // Source arrays and slot tables are temporary, like codec scratch.
        let marks = self.columns.len() * size_of::<(u32, u64)>().max(size_of::<Hit>());
        let estimate = marks.saturating_add(width);
        // The first prefix buys a sample without delaying a lookup.
        // For each subsequent pass, estimate how much input and decode
        // the head would share with the backlog at observed block size.
        let waves = self.waves.load(Relaxed).max(1) as usize;
        let issued = &self.io.traffic.issued;
        let wire = issued[1].load(Relaxed) as usize;
        // Without a host width start with one pull per worker, then
        // use observed pulls per wave. Never seed a prefix with MAX.
        let pulls = issued[0].load(Relaxed) as usize;
        let depth = match self.depth {
            usize::MAX if pulls == 0 => self.workers,
            usize::MAX => pulls.div_ceil(waves),
            width => width,
        };
        let setup = pulls.saturating_mul(self.io.link.scatter_gap(depth) as usize);
        let excess = (self.decoded() as usize)
            .saturating_sub(packed)
            .saturating_add(wire.saturating_sub(packed))
            .saturating_add(setup)
            / waves;
        let covered = self.covered.load(Relaxed) as usize / waves;
        let file = (self.plan.rows() as usize)
            .saturating_mul(self.columns.len())
            .max(1);
        let shared = excess.saturating_mul(covered.min(file)) / file;
        let backlog = q.iter().map(|b| b.positions.len()).sum::<usize>();
        let capacity = self.io.memory.capacity().max(1);
        // The packed backlog competes with one pass worth of work.
        // Stop extending the lead when the first delivery would have
        // to wait for more bytes than the prefix saves.
        let extra = (shared / width.max(1)).min(backlog.saturating_mul(shared) / capacity);
        let mut lead = head
            .positions
            .len()
            .saturating_add(depth.max((self.prefix.load(Relaxed) as usize).saturating_add(extra)));
        // Prefer sharing a decode among known subscribers to holding
        // reproducible bytes for an unannounced one.
        let mut rows = 0;
        for batch in q.iter() {
            if batch.positions.len() > lead - rows {
                break;
            }
            rows += batch.positions.len();
        }
        let need = rows.saturating_mul(estimate).saturating_add(head.unfunded);
        drop(q);
        self.make_room(need);
        let q = self.order.lock();
        if q.front().is_none_or(|b| b.admitted.load(Acquire)) {
            return Ok(false);
        }
        let mut working = self.io.memory.available();
        for batch in q.iter() {
            // Charge the map now and the actual array at publication.
            let rows = batch.positions.len();
            let estimate = rows.saturating_mul(estimate);
            if !users.is_empty() && (rows > lead || estimate > working) {
                break;
            }
            lead = lead.saturating_sub(rows);
            working = working.saturating_sub(estimate);
            let cost = rows * marks + batch.unfunded;
            let mut credit = self.io.memory.empty();
            if !credit.extend(cost) {
                if !users.is_empty() {
                    break;
                }
                credit = self.io.memory.borrow(cost);
            }
            *batch.credit.lock() = Some(credit);
            batch.admitted.store(true, Release);
            users.push(Arc::downgrade(batch));
        }
        if !users.is_empty() {
            self.active.store(true, Release);
            self.waves.fetch_add(1, Relaxed);
            self.prefix.store(
                q.iter()
                    .take(users.len())
                    .map(|b| b.positions.len() as u64)
                    .sum(),
                Relaxed,
            );
            self.future.store(Arc::new(
                q.iter().skip(users.len()).map(Arc::downgrade).collect(),
            ));
        }
        drop(q);
        if users.is_empty() {
            return Ok(false);
        }
        let users: Arc<[_]> = users.into();
        let (ranges, parts) = self.resident();
        for (i, user) in users.iter().enumerate() {
            let Some(batch) = user.upgrade() else {
                continue;
            };
            if batch.positions.is_empty() {
                batch.publish(self)?;
                continue;
            }
            if batch.route(self, &ranges, &parts) {
                continue;
            }
            for (j, &row) in batch.positions.iter().enumerate() {
                if row >= self.plan.rows() {
                    batch.exclude(self, j as u32);
                    continue;
                }
                let (group, lane) = match self.plan.shape() {
                    Shape::Concat { row_ends, .. } => locate(row_ends, row),
                    _ => (0, row),
                };
                groups.entry(group).or_default().push(Hit {
                    batch: i as u32,
                    ordinal: j as u32,
                    lane,
                });
            }
        }
        let scope = Arc::new(Scope::below(&self.scope));
        for (index, hits) in groups {
            let group = match self.plan.shape() {
                Shape::Concat { .. } => self.plan.get(index)?,
                _ => self.plan.clone(),
            };
            Block::route(self, &users, &scope, group, hits)?;
        }
        (self.notify)();
        Ok(true)
    }

    fn fail(&self, e: VortexError) -> VortexError {
        let abandoned = {
            let mut q = self.order.lock();
            if let Some(old) = self.failure.get() {
                return old.clone();
            }
            let _ = self.failure.set(e.clone());
            self.ended.store(true, Release);
            std::mem::take(&mut *q)
        };
        drop(abandoned);
        self.clear_recent();
        (self.notify)();
        e
    }

    fn open_blocks(&self) -> usize {
        Arc::strong_count(&self.blocks) - 1
    }

    pub fn max_batch_rows(&self) -> usize {
        self.batch_rows
    }

    pub fn abort(&self, error: VortexError) {
        self.guarded(|| self.fail(error));
    }

    fn guard<T>(&self, f: impl FnOnce() -> VortexResult<T>) -> VortexResult<T> {
        catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|_| {
            let e = VortexError::external("panic in gather host call");
            let _ = catch_unwind(AssertUnwindSafe(|| self.fail(e.clone())));
            Err(e)
        })
    }

    pub(crate) fn guarded<T>(&self, f: impl FnOnce() -> T) -> Option<T> {
        self.guard(|| Ok(f())).ok()
    }

    pub fn turn(self: &Arc<Self>) -> VortexResult<bool> {
        self.guard(|| self.step())
    }

    fn step(self: &Arc<Self>) -> VortexResult<bool> {
        if let Some(e) = self.failure.get().cloned() {
            return Err(e);
        }
        let result = loop {
            match self.ready.pop() {
                None if self.active.load(Acquire) => break Ok(false),
                None => break self.admit(),
                Some(Ready::Batch(w)) => {
                    if let Some(batch) = w.upgrade() {
                        break batch.publish(self).map(|()| true);
                    }
                }
                Some(Ready::Block(w)) => {
                    if let Some(block) = w.upgrade() {
                        break block.run(self).map(|()| true);
                    }
                }
            }
        };
        let result = result.map_err(|e| self.fail(e))?;
        self.changed();
        Ok(result)
    }

    pub fn pop(&self) -> VortexResult<Poll<Option<Delivery>>> {
        self.guard(|| self.deliver())
    }

    fn deliver(&self) -> VortexResult<Poll<Option<Delivery>>> {
        if let Some(e) = self.failure.get().cloned() {
            return Err(e);
        }
        let mut q = self.order.lock();
        let Some(head) = q.front() else {
            if self.ended.load(Acquire) {
                drop(q);
                self.clear_recent();
                return Ok(Poll::Ready(None));
            }
            return Ok(Poll::Pending);
        };
        let Some(result) = head.output.lock().take() else {
            return Ok(Poll::Pending);
        };
        self.output_bytes.fetch_add(result.array.nbytes(), Relaxed);
        self.delivered
            .fetch_add(head.positions.len() as u64, Relaxed);
        let retired = q.pop_front().unwrap();
        let old = self.retire(&q, &retired);
        self.advance(&q);
        drop(q);
        drop(old);
        drop(retired);
        self.retry();
        self.changed();
        (self.notify)();
        Ok(Poll::Ready(Some(result)))
    }

    fn headroom(&self) -> usize {
        (self.expansion.load(Relaxed) as usize).saturating_mul(self.workers)
    }

    fn retry(&self) {
        self.epoch.fetch_add(1, AcqRel);
        self.io.blocked.store(false, Release);
        while let Some(job) = self.parked.pop() {
            self.ready.push(job)
        }
    }

    fn park(&self, job: Ready, epoch: u64) {
        self.parked.push(job);
        if self.epoch.load(Acquire) != epoch {
            self.retry();
            (self.notify)();
        }
    }

    fn retain(&self, value: Held, key: Option<Key>) {
        let mut credit = self.io.memory.empty();
        let weight = match &value {
            Held::Input(_) => 0, // Already charged at pull.
            Held::Visits(_) | Held::Column(..) => value.bytes() as usize,
        };
        if !credit.extend(weight.saturating_add(size_of::<Paid>())) {
            return;
        }
        let Some(key) = key else {
            self.cached.fetch_add(value.bytes(), Relaxed);
            self.inputs.push((value, credit));
            return;
        };
        let q = self.order.lock();
        let Some(last) = q.iter().rev().find(|b| value.wanted(b, key)) else {
            return;
        };
        let mut recent = self.recent.lock();
        // A split can finish after cancellation admitted another wave.
        // Add only this split's misses. Paid data always wins.
        if let Held::Visits(delta) = value
            && let Some(((held, _), _)) = recent.get_mut(&key)
        {
            if let Held::Visits(total) = held {
                *total = total.saturating_add(delta);
            }
            return;
        }
        self.cached.fetch_add(value.bytes(), Relaxed);
        let old = recent.insert(key, ((value, credit), Arc::downgrade(last)));
        drop(recent);
        drop(q);
        if let Some((paid, _)) = old {
            self.release(paid);
        }
    }

    fn retire(&self, q: &VecDeque<Arc<Batch>>, gone: &Arc<Batch>) -> Vec<Paid> {
        if self.cached.load(Relaxed) == 0 {
            return vec![];
        }
        self.recent
            .lock()
            .extract_if(|&key, ((value, _), last)| {
                if last.as_ptr() != Arc::as_ptr(gone) {
                    return false;
                }
                if let Some(batch) = q.iter().rev().find(|b| value.wanted(b, key)) {
                    *last = Arc::downgrade(batch);
                    return false;
                }
                true
            })
            .map(|(_, (paid, _))| {
                self.cached.fetch_sub(paid.0.bytes(), Relaxed);
                paid
            })
            .collect()
    }

    fn release(&self, paid: Paid) {
        self.cached.fetch_sub(paid.0.bytes(), Relaxed);
    }

    fn clear_recent(&self) {
        let old = std::mem::take(&mut *self.recent.lock());
        for (paid, _) in old.into_values() {
            self.release(paid);
        }
        while let Some(paid) = self.inputs.pop() {
            self.release(paid);
        }
    }

    fn make_room(&self, need: usize) {
        while self.cached.load(Relaxed) != 0 && self.io.memory.available() < need {
            if let Some(input) = self.inputs.pop() {
                self.release(input);
                continue;
            }
            let old = {
                let q = self.order.lock();
                let mut recent = self.recent.lock();
                let Some((&key, _)) = recent.iter().max_by_key(|&(&key, ((value, _), _))| {
                    q.iter()
                        .position(|b| b.left.load(Acquire) != 0 && value.wanted(b, key))
                        .unwrap_or(usize::MAX)
                }) else {
                    break;
                };
                recent.remove(&key).unwrap().0
            };
            self.release(old);
        }
    }

    // Only a job with a subscriber at the delivery head may borrow.
    // Others wait for promotion.
    fn storage(&self, bytes: usize, job: &Ready) -> Option<Charge> {
        let mut credit = self.io.memory.empty();
        if credit.extend(bytes) {
            return Some(credit);
        }
        self.make_room(bytes);
        if credit.extend(bytes) {
            return Some(credit);
        }
        let q = self.order.lock();
        let head = q.front()?;
        let needed = match job {
            Ready::Batch(b) => b.ptr_eq(&Arc::downgrade(head)),
            Ready::Block(w) => head
                .blocks
                .lock()
                .iter()
                .any(|b| Arc::as_ptr(b) == w.as_ptr()),
        };
        needed.then(|| self.io.memory.borrow(bytes))
    }

    /// Read traffic, link, bank and ready work use scan units. Counters
    /// specific to scan operators are empty. See decoded for array bytes.
    pub fn stats(&self) -> crate::scan::Stats {
        let link = self.io.link.estimate();
        crate::scan::Stats {
            link_bytes_per_s: link.bytes_per_s,
            link_latency_ns: link.latency_ns,
            queued_bytes: self.io.bytes.load(Acquire) as usize,
            ready: self.ready.len(),
            peak_bytes: self.io.memory.peak(),
            pages_decoded: self.pages.load(Relaxed),
            debt_bytes: self.io.memory.debt(),
            ..self.io.traffic.snapshot()
        }
    }

    pub fn decoded(&self) -> u64 {
        self.decoded.load(Relaxed)
    }
    pub fn next_read(self: &Arc<Self>, now: u64) -> Option<Read> {
        self.guarded(|| self.pull(now)).flatten()
    }

    fn pull(self: &Arc<Self>, now: u64) -> Option<Read> {
        // Pending gaps compete with ranges kept for later admissions.
        // Reserve one link window, never more gaps than pending keys.
        let pending = self.io.count.load(Relaxed);
        if pending != 0 {
            let price = self.io.link.scatter_gap(pending.min(self.depth)) as usize;
            let gaps = pending.min(self.depth).saturating_mul(price);
            self.make_room(
                (self.io.bytes.load(Relaxed) as usize)
                    .saturating_add(gaps)
                    .saturating_add(self.headroom())
                    .saturating_add(self.io.traffic.flying.load(Relaxed)),
            );
        }
        Driver::next_read(self, now, None).map(|f| Read::gather(f, Arc::downgrade(self)))
    }
    pub fn more_reads(&self) -> usize {
        self.guarded(|| self.io.ask.arm(|| self.more()))
            .unwrap_or(0)
    }
}

fn locate(ends: &[u64], row: u64) -> (usize, u64) {
    let i = ends.partition_point(|&end| end <= row);
    (i, row - i.checked_sub(1).map_or(0, |p| ends[p]))
}

impl Driver for Gather {
    type User = User;
    fn reads(&self) -> &Reads<User> {
        &self.io
    }
    fn remember(&self, span: Span, source: &crate::decode::scope::Source, bytes: &ByteBuffer) {
        if !self.ended.load(Acquire) && self.scope.bind(span).source == *source {
            self.retain(Held::Input(bytes.clone()), None)
        }
    }
    fn landed(user: User) {
        Block::landed(user)
    }
    fn scattered(&self) -> bool {
        true
    }
    fn pack_ranges(&self) -> Option<vortex_buffer::BufferAllocatorRef> {
        self.ended
            .load(Acquire)
            .then(|| self.ctx.allocator().clone())
    }
    fn decode_room(&self) -> usize {
        self.headroom()
    }
    fn demand(&self) -> usize {
        if self.failure.get().is_some() {
            return 0;
        }
        let flying = self.io.link.flying();
        let free = self
            .io
            .memory
            .available()
            .saturating_add(self.cached.load(Relaxed) as usize);
        // Drain ready inputs first under pressure. Leave the reads
        // already flying their own size to expand on landing.
        if free == 0 || (free <= self.decode_room() && !self.ready.is_empty()) {
            return usize::from(flying == 0 && self.ready.is_empty());
        }
        let queued = self.io.bytes.load(Relaxed) as usize;
        let mean = queued.div_ceil(self.io.count.load(Relaxed).max(1)).max(1);
        self.depth
            .saturating_sub(flying)
            .saturating_sub(self.ready.len().saturating_sub(self.workers))
            .min((free / mean).max(usize::from(flying == 0)))
    }
    fn gap_limit(&self) -> impl Fn(&crate::decode::scope::Address) -> u64 {
        // Blocks release their inputs independently. Price gaps against
        // concurrent pulls. The pull also limits the entire allocation.
        let limit = self.io.pull_gap();
        move |_| limit
    }
    fn priority(&self) -> impl Fn(&User) -> bool {
        // Identity only. Each weak subscriber pins its address.
        let head = self.head.load(Acquire).cast_const();
        move |u| u.2.iter().any(|&i| u.1[i as usize].as_ptr() == head)
    }
}

impl crate::scan::ReadSource for Arc<Gather> {
    fn more_reads(&self) -> usize {
        Gather::more_reads(self)
    }
    fn next_read(&self, now: u64) -> Option<Read> {
        Gather::next_read(self, now)
    }
}
