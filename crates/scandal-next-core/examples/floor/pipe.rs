//! What every variant shares: the frontier, rings of packets between the stages, a device thread,
//! the ordered output, and workers that sleep on an event count.

use std::collections::VecDeque;
use std::mem;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Condvar, Mutex, OnceLock};
use std::thread::{self, Thread};

use crate::shape::Value;

/// One way of doing the work of a scan. The pipe moves its work and its reads and knows neither.
pub trait Engine: Sync + Sized {
    /// Work that is ready to run.
    type Work: Send;
    type Read: Send;
    /// What keeps the scope of a position until its batch is delivered.
    type Live: Send;
    type Scratch: Default;
    /// The frontier: makes the work of a position and runs what can run at once.
    fn open(&self, pos: u64, cx: &mut Cx<Self>);
    fn run(&self, work: Self::Work, cx: &mut Cx<Self>);
    /// The I/O stage: what happens to a read before it is submitted.
    fn issue(&self, read: Self::Read, cx: &mut Cx<Self>);
    fn land(&self, read: Self::Read, cx: &mut Cx<Self>);
    /// The watermark has moved.
    fn retire(&self, _from: u64, _to: u64, _cx: &mut Cx<Self>) {}
}

#[derive(Default, Clone, Copy)]
pub struct Stats {
    pub slots: u64,
    pub asks: u64,
    pub locks: u64,
    pub wakes: u64,
    pub allocs: u64,
    pub parks: u64,
    pub reads: u64,
    pub bytes: u64,
    pub packets: u64,
}

/// What a worker has made and not yet handed on.
pub struct Cx<E: Engine> {
    pub cpu: Vec<E::Work>,
    pub io: Vec<E::Read>,
    pub fly: Vec<E::Read>,
    pub out: Vec<(u64, Value)>,
    pub born: Vec<(u64, E::Live)>,
    dead: Vec<E::Live>,
    pub scratch: E::Scratch,
    pub stats: Stats,
}

impl<E: Engine> Cx<E> {
    pub fn new() -> Self {
        Cx { cpu: Vec::new(), io: Vec::new(), fly: Vec::new(), out: Vec::new(), born: Vec::new(), dead: Vec::new(), scratch: E::Scratch::default(), stats: Stats::default() }
    }
}

struct Ring<T> {
    len: AtomicUsize,
    packets: Mutex<VecDeque<Vec<T>>>,
}

impl<T> Ring<T> {
    fn new() -> Self {
        Ring { len: AtomicUsize::new(0), packets: Mutex::new(VecDeque::new()) }
    }

    fn push(&self, packet: Vec<T>) {
        let mut packets = self.packets.lock().unwrap();
        packets.push_back(packet);
        self.len.fetch_add(1, SeqCst);
    }

    fn pop(&self) -> Option<Vec<T>> {
        if self.len.load(SeqCst) == 0 {
            return None;
        }
        let mut packets = self.packets.lock().unwrap();
        let packet = packets.pop_front()?;
        self.len.fetch_sub(1, SeqCst);
        Some(packet)
    }
}

/// Sleepers register before their last look, and whoever adds work looks for sleepers after.
struct Events {
    sleepers: AtomicUsize,
    epoch: Mutex<u64>,
    wake: Condvar,
}

impl Events {
    fn prepare(&self) -> u64 {
        self.sleepers.fetch_add(1, SeqCst);
        *self.epoch.lock().unwrap()
    }

    fn cancel(&self) {
        self.sleepers.fetch_sub(1, SeqCst);
    }

    fn wait(&self, seen: u64) {
        let mut epoch = self.epoch.lock().unwrap();
        while *epoch == seen {
            epoch = self.wake.wait(epoch).unwrap();
        }
        drop(epoch);
        self.sleepers.fetch_sub(1, SeqCst);
    }

    fn notify(&self, all: bool) {
        if self.sleepers.load(SeqCst) == 0 {
            return;
        }
        *self.epoch.lock().unwrap() += 1;
        if all { self.wake.notify_all() } else { self.wake.notify_one() }
    }
}

enum Place<L> {
    Empty,
    Live(L),
    Done(Value),
}

/// The positions from the watermark on: scopes that live, and batches that wait for their turn.
pub struct Output<L> {
    water: u64,
    places: VecDeque<Place<L>>,
    pub count: u64,
    pub sum: u64,
}

impl<L> Output<L> {
    fn place(&mut self, pos: u64) -> Option<&mut Place<L>> {
        let at = usize::try_from(pos.checked_sub(self.water)?).ok()?;
        if self.places.len() <= at {
            self.places.resize_with(at + 1, || Place::Empty);
        }
        self.places.get_mut(at)
    }

    fn file(&mut self, out: &mut Vec<(u64, Value)>, born: &mut Vec<(u64, L)>, dead: &mut Vec<L>) -> Range<u64> {
        let from = self.water;
        for (pos, live) in born.drain(..) {
            match self.place(pos) {
                Some(place @ Place::Empty) => *place = Place::Live(live),
                // Its batch is out already.
                _ => dead.push(live),
            }
        }
        for (pos, value) in out.drain(..) {
            let place = self.place(pos).expect("a batch behind the watermark");
            match mem::replace(place, Place::Done(value)) {
                Place::Empty => {}
                Place::Live(live) => dead.push(live),
                Place::Done(_) => panic!("batch {pos} came out twice"),
            }
        }
        while let Some(Place::Done(value)) = self.places.front() {
            self.sum = self.sum.wrapping_add(*value);
            self.count += 1;
            self.water += 1;
            self.places.pop_front();
        }
        from..self.water
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Role {
    /// Does every stage and runs what it makes itself, depth first.
    Keep,
    Frontier,
    Io,
    Cpu,
}

#[derive(Clone, Copy)]
enum Stage {
    Frontier,
    Io,
    Landed,
    Cpu,
}

impl Role {
    /// Where a worker looks for work: its own stage first, then downstream before upstream.
    fn order(self) -> [Stage; 4] {
        match self {
            Role::Keep | Role::Cpu => [Stage::Cpu, Stage::Landed, Stage::Io, Stage::Frontier],
            Role::Io => [Stage::Landed, Stage::Io, Stage::Cpu, Stage::Frontier],
            Role::Frontier => [Stage::Frontier, Stage::Cpu, Stage::Landed, Stage::Io],
        }
    }
}

pub struct Pipe<'a, E: Engine> {
    pub engine: &'a E,
    n: u64,
    /// How far the frontier may be ahead of the watermark.
    ahead: u64,
    /// Items in a packet.
    packet: usize,
    /// Reads are resident: whoever issues one lands it.
    local: bool,
    cursor: AtomicU64,
    water: AtomicU64,
    cpu: Ring<E::Work>,
    io: Ring<E::Read>,
    landed: Ring<E::Read>,
    flying: Mutex<VecDeque<E::Read>>,
    pub device: OnceLock<Thread>,
    pub done: AtomicBool,
    events: Events,
    pub output: Mutex<Output<E::Live>>,
}

impl<'a, E: Engine> Pipe<'a, E> {
    pub fn new(engine: &'a E, n: u64, ahead: u64, packet: usize, local: bool) -> Self {
        Pipe {
            engine,
            n,
            ahead,
            packet,
            local,
            cursor: AtomicU64::new(0),
            water: AtomicU64::new(0),
            cpu: Ring::new(),
            io: Ring::new(),
            landed: Ring::new(),
            flying: Mutex::new(VecDeque::new()),
            device: OnceLock::new(),
            done: AtomicBool::new(false),
            events: Events { sleepers: AtomicUsize::new(0), epoch: Mutex::new(0), wake: Condvar::new() },
            output: Mutex::new(Output { water: 0, places: VecDeque::new(), count: 0, sum: 0 }),
        }
    }

    pub fn worker(&self, role: Role) -> Stats {
        let mut cx = Cx::new();
        loop {
            if self.step(role, &mut cx) {
                continue;
            }
            let seen = self.events.prepare();
            if self.water.load(SeqCst) >= self.n {
                self.events.cancel();
                return cx.stats;
            }
            if self.step(role, &mut cx) {
                self.events.cancel();
                continue;
            }
            cx.stats.parks += 1;
            self.events.wait(seen);
        }
    }

    /// One packet of the first stage that has one.
    fn step(&self, role: Role, cx: &mut Cx<E>) -> bool {
        for stage in role.order() {
            let did = match stage {
                Stage::Cpu => self.cpu.pop().map(|packet| self.each(packet, role, cx, E::run)).is_some(),
                Stage::Landed => self.landed.pop().map(|packet| self.each(packet, role, cx, E::land)).is_some(),
                Stage::Io => self.io.pop().map(|packet| self.each(packet, role, cx, E::issue)).is_some(),
                Stage::Frontier => self.claim().map(|range| self.each(range.collect(), role, cx, E::open)).is_some(),
            };
            if did {
                cx.stats.packets += 1;
                self.settle(role, cx, true);
                return true;
            }
        }
        false
    }

    fn each<T>(&self, packet: Vec<T>, role: Role, cx: &mut Cx<E>, apply: fn(&E, T, &mut Cx<E>)) {
        for item in packet {
            apply(self.engine, item, cx);
            self.settle(role, cx, false);
        }
    }

    fn claim(&self) -> Option<Range<u64>> {
        loop {
            let at = self.cursor.load(SeqCst);
            let limit = self.n.min(self.water.load(SeqCst) + self.ahead);
            if at >= limit {
                return None;
            }
            let end = limit.min(at + self.packet as u64);
            if self.cursor.compare_exchange(at, end, SeqCst, SeqCst).is_ok() {
                return Some(at..end);
            }
        }
    }

    /// Hands on what the worker has made: all of it when `last`, else whole packets.
    fn settle(&self, role: Role, cx: &mut Cx<E>, last: bool) {
        loop {
            if self.local {
                while let Some(read) = cx.fly.pop() {
                    self.engine.land(read, cx);
                }
            } else if !cx.fly.is_empty() && (last || cx.fly.len() >= 16) {
                // One submission for the reads of a packet, as a host submits a batch to its device.
                self.flying.lock().unwrap().extend(cx.fly.drain(..));
                self.device.get().expect("a device thread").unpark();
            }
            if role != Role::Keep {
                break;
            }
            if let Some(read) = cx.io.pop() {
                self.engine.issue(read, cx);
            } else if let Some(work) = cx.cpu.pop() {
                self.engine.run(work, cx);
            } else {
                break;
            }
        }
        if !cx.io.is_empty() && (last || cx.io.len() >= self.packet) {
            self.io.push(mem::take(&mut cx.io));
            self.events.notify(false);
        }
        if !cx.cpu.is_empty() && (last || cx.cpu.len() >= self.packet) {
            self.cpu.push(mem::take(&mut cx.cpu));
            self.events.notify(false);
        }
        if (last || cx.out.len() >= self.packet) && (!cx.out.is_empty() || !cx.born.is_empty()) {
            let moved = {
                let mut output = self.output.lock().unwrap();
                let moved = output.file(&mut cx.out, &mut cx.born, &mut cx.dead);
                self.water.store(moved.end, SeqCst);
                moved
            };
            cx.dead.clear();
            if !moved.is_empty() {
                self.engine.retire(moved.start, moved.end, cx);
                self.events.notify(true);
            }
        }
    }

    /// The device: lands the reads that were submitted, up to sixteen in a packet.
    pub fn run_device(&self) {
        loop {
            let batch: Vec<E::Read> = {
                let mut flying = self.flying.lock().unwrap();
                let most = flying.len().min(16);
                flying.drain(..most).collect()
            };
            if batch.is_empty() {
                if self.done.load(SeqCst) {
                    return;
                }
                thread::park();
                continue;
            }
            self.landed.push(batch);
            self.events.notify(false);
        }
    }
}
