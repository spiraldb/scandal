//! Every piece of work and every read has a key and is found by it. A block is the storage of a
//! scope: its entries, one lock, one allocation. The same pieces can be laid out as one block for a
//! region, or as one block each.

use std::mem;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use crate::pipe::{Cx, Engine, Stats};
use crate::reads::Reads;
use crate::shape::{Kind, Piece, Plan, Shape, Span, Value, mix, read_value, seal, spin};

/// Unique in its scope. `under` names the piece that made the mask a decode is done under.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct Key {
    pub kind: Kind,
    pub ordinal: u64,
    pub rows: (u64, u64),
    pub under: usize,
}

#[derive(Clone, Copy)]
enum State {
    /// With what its made inputs have added so far.
    Unmade(u64),
    Running,
    Made(Value),
}

pub struct Entry {
    key: Key,
    state: State,
    /// Inputs that are not made.
    lacks: u16,
}

/// Work in another block that waits for an entry of this one. It does not keep that block.
struct Waiter {
    at: u16,
    block: Weak<Block>,
    their: u16,
    tag: u64,
}

/// The right to run what is ready in a block. There is one for each block.
pub struct Seat(());

pub struct Inner<T: ?Sized> {
    /// The seat, while nobody runs the block and it is in no queue.
    seat: Option<Seat>,
    /// Entries that are unmade and lack nothing.
    ready: u16,
    pos: u64,
    /// Whether these are the cells of a group, and which piece the first entry is.
    cells: bool,
    base: u16,
    waiters: Vec<Waiter>,
    /// Inputs in other blocks, kept for as long as this one may use them.
    held: Vec<Handle>,
    entries: T,
}

pub type Block = Mutex<Inner<[Entry]>>;

#[derive(Clone)]
pub struct Handle {
    pub block: Arc<Block>,
    pub at: u16,
}

pub struct Token {
    block: Arc<Block>,
    seat: Seat,
}

pub struct Issue {
    handle: Handle,
    span: Span,
    /// The last position whose batch may use the bytes.
    last: u64,
}

/// A scope: one block, or one block for each key, in the order of the keys.
#[derive(Clone)]
pub enum Region {
    One(Arc<Block>),
    Each(Arc<[(Key, Arc<Block>)]>),
}

#[derive(Default)]
pub struct Scratch {
    claimed: Vec<(u16, u64)>,
    done: Vec<(u16, Value)>,
    wakes: Vec<(Weak<Block>, u16, u64, Value)>,
}

pub struct Keyed {
    pub plan: Plan,
    /// One block for each key instead of one for each region.
    pub each: bool,
    /// Whether an input in the asker's own scope is searched for by its key. If not, its
    /// declaration says where it is, and the key found there is compared.
    pub search: bool,
    /// Where each piece is in the order of the keys.
    places: [Vec<u16>; 2],
    water: AtomicU64,
    files: Vec<Mutex<Reads>>,
    groups: Vec<Mutex<Vec<(u64, Region)>>>,
}

fn lock<'a>(block: &'a Block, stats: &mut Stats) -> MutexGuard<'a, Inner<[Entry]>> {
    stats.locks += 1;
    block.lock().unwrap()
}

/// The entry with a key, among entries whose keys are in `order`.
pub fn find(entries: &[Entry], order: &[u16], key: &Key) -> Option<u16> {
    let at = order.binary_search_by(|&index| entries[index as usize].key.cmp(key)).ok()?;
    Some(order[at])
}

/// An input was made: its value is added, and the entry may have become ready.
fn absorb(inner: &mut Inner<[Entry]>, at: u16, value: Value, tag: u64) {
    let entry = &mut inner.entries[at as usize];
    if let State::Unmade(sum) = entry.state {
        entry.state = State::Unmade(sum.wrapping_add(mix(value, tag)));
    }
    entry.lacks -= 1;
    if entry.lacks == 0 {
        inner.ready += 1;
    }
}

impl Keyed {
    pub fn new(plan: Plan, each: bool, search: bool, n: u64) -> Self {
        // A file that is one region keeps its reads in its block, which is then the table.
        // `FLOOR_NOTABLE` leaves the tables out, to show what they cost: then no read can be found
        // by its extent from another scope.
        let tables = if plan.shape.files() && !each || std::env::var_os("FLOOR_NOTABLE").is_some() { 0 } else { plan.shape.objects(n) };
        let files = (0..tables).map(|_| Mutex::new(Reads::default())).collect();
        let places = [&plan.order, &plan.cell_order].map(|order| {
            let mut places = vec![0; order.len()];
            order.iter().enumerate().for_each(|(place, &piece)| places[piece as usize] = place as u16);
            places
        });
        Keyed { plan, each, search, places, water: AtomicU64::new(0), files, groups: (0..64).map(|_| Mutex::new(Vec::new())).collect() }
    }

    fn pieces(&self, cells: bool) -> (&[Piece], &[u16]) {
        if cells { (&self.plan.cells, &self.plan.cell_order) } else { (&self.plan.pieces, &self.plan.order) }
    }

    pub fn key(&self, piece: &Piece, pos: u64) -> Key {
        match piece.bytes {
            Some(bytes) => {
                let span = self.plan.shape.span(pos, bytes);
                Key { kind: Kind::Read, ordinal: u64::from(span.object), rows: (span.start, span.end), under: 0 }
            }
            None => {
                let rows = self.plan.shape.rows();
                Key { kind: piece.kind, ordinal: piece.ordinal, rows: (pos * rows, (pos + 1) * rows), under: usize::from(piece.under) }
            }
        }
    }

    /// A block and, unless there is a block for each key, the right to run it. Until it is handed
    /// out nobody else has the block, so its inputs are asked for without a lock.
    fn block<const N: usize>(&self, pieces: &[Piece], base: usize, pos: u64, cells: bool, stats: &mut Stats) -> (Arc<Block>, Option<Token>) {
        let dictionaries = |piece: &Piece| if self.plan.shape == Shape::Dict && !cells && piece.kind == Kind::Batch { 4 } else { 0 };
        let entries: [Entry; N] = std::array::from_fn(|at| {
            let piece = &pieces[base + at];
            Entry { key: self.key(piece, pos), state: State::Unmade(0), lacks: piece.inputs.len() as u16 + dictionaries(piece) + u16::from(piece.within) }
        });
        let ready = entries.iter().filter(|entry| entry.lacks == 0).count() as u16;
        if !self.each {
            let order = self.pieces(cells).1;
            for (index, piece) in pieces.iter().enumerate() {
                for &input in &piece.inputs {
                    stats.asks += 1;
                    let wanted = self.key(&pieces[input as usize], pos);
                    let found = if self.search { find(&entries, order, &wanted) } else { Some(input) };
                    assert!(found == Some(input) && entries[input as usize].key == wanted, "piece {index} asks for {input}");
                }
            }
        }
        let seat = self.each.then(|| Seat(()));
        let block: Arc<Block> = Arc::new(Mutex::new(Inner { seat, ready, pos, cells, base: base as u16, waiters: Vec::new(), held: Vec::new(), entries }));
        let token = (!self.each).then(|| Token { block: Arc::clone(&block), seat: Seat(()) });
        (block, token)
    }

    /// A scope with an entry for every piece, and every input asked for by its key.
    pub fn region(&self, pos: u64, cells: bool, stats: &mut Stats) -> (Region, Option<Token>) {
        let (pieces, order) = self.pieces(cells);
        stats.slots += pieces.len() as u64;
        if !self.each {
            let (block, token) = match pieces.len() {
                3 => self.block::<3>(pieces, 0, pos, cells, stats),
                5 => self.block::<5>(pieces, 0, pos, cells, stats),
                6 => self.block::<6>(pieces, 0, pos, cells, stats),
                8 => self.block::<8>(pieces, 0, pos, cells, stats),
                9 => self.block::<9>(pieces, 0, pos, cells, stats),
                318 => self.block::<318>(pieces, 0, pos, cells, stats),
                other => panic!("no block of {other} entries"),
            };
            return (Region::One(block), token);
        }
        let index: Arc<[(Key, Arc<Block>)]> = order.iter().map(|&at| (self.key(&pieces[at as usize], pos), self.block::<1>(pieces, at as usize, pos, cells, stats).0)).collect();
        for (place, (_, block)) in index.iter().enumerate() {
            let piece = &pieces[order[place] as usize];
            let mut held = Vec::with_capacity(piece.inputs.len());
            for &input in &piece.inputs {
                stats.asks += 1;
                let wanted = self.key(&pieces[input as usize], pos);
                let place = if self.search { index.binary_search_by(|probe| probe.0.cmp(&wanted)).expect("a declared input") } else { usize::from(self.places[usize::from(cells)][input as usize]) };
                assert!(index[place].0 == wanted, "a declared input");
                let found = &index[place].1;
                lock(found, stats).waiters.push(Waiter { at: 0, block: Arc::downgrade(block), their: 0, tag: u64::from(input) });
                held.push(Handle { block: Arc::clone(found), at: 0 });
            }
            if !held.is_empty() {
                lock(block, stats).held = held;
            }
        }
        (Region::Each(index), None)
    }

    /// The batch of a region asks the group above it for its four dictionaries.
    fn dictionaries(&self, pos: u64, region: &Region, cx: &mut Cx<Self>) {
        let group = pos / 8;
        let (scope, fresh) = {
            cx.stats.locks += 1;
            let mut shard = self.groups[group as usize % self.groups.len()].lock().unwrap();
            match shard.iter().find(|(at, _)| *at == group) {
                Some((_, scope)) => (scope.clone(), None),
                None => {
                    let (scope, token) = self.region(group, true, &mut cx.stats);
                    shard.push((group, scope.clone()));
                    (scope, Some(token))
                }
            }
        };
        let rows = self.plan.shape.rows();
        let batch = self.locate(region, &self.key(self.plan.pieces.last().expect("a batch"), pos), false, &mut cx.stats);
        let waiter = |field: u64, at: u16| Waiter { at, block: Arc::downgrade(&batch.block), their: batch.at, tag: 1_000 + field };
        let key = |field: u64| Key { kind: Kind::Parse, ordinal: field, rows: (group * rows, (group + 1) * rows), under: 0 };
        let mut held = Vec::with_capacity(4);
        let mut hits = [None; 4];
        match &scope {
            Region::One(block) => {
                let mut inner = lock(block, &mut cx.stats);
                for field in 0..4 {
                    let at = find(&inner.entries, &self.plan.cell_order, &key(field)).expect("a dictionary");
                    match inner.entries[at as usize].state {
                        State::Made(value) => hits[field as usize] = Some(value),
                        _ => inner.waiters.push(waiter(field, at)),
                    }
                    held.push(Handle { block: Arc::clone(block), at });
                }
            }
            Region::Each(_) => {
                for field in 0..4 {
                    let handle = self.locate(&scope, &key(field), true, &mut cx.stats);
                    let mut inner = lock(&handle.block, &mut cx.stats);
                    match inner.entries[0].state {
                        State::Made(value) => hits[field as usize] = Some(value),
                        _ => inner.waiters.push(waiter(field, 0)),
                    }
                    drop(inner);
                    held.push(handle);
                }
            }
        }
        cx.stats.asks += 4;
        let mut inner = lock(&batch.block, &mut cx.stats);
        inner.held.extend(held);
        for (field, hit) in hits.iter().enumerate() {
            if let Some(value) = hit {
                absorb(&mut inner, batch.at, *value, 1_000 + field as u64);
            }
        }
        drop(inner);
        match fresh {
            Some(Some(token)) => self.run(token, cx),
            Some(None) => self.start(&scope, true, cx),
            None => {}
        }
    }

    pub fn locate(&self, scope: &Region, key: &Key, cells: bool, stats: &mut Stats) -> Handle {
        match scope {
            Region::One(block) => {
                let at = find(&lock(block, stats).entries, self.pieces(cells).1, key).expect("a declared key");
                Handle { block: Arc::clone(block), at }
            }
            Region::Each(index) => {
                let at = index.binary_search_by(|probe| probe.0.cmp(key)).expect("a declared key");
                Handle { block: Arc::clone(&index[at].1), at: 0 }
            }
        }
    }

    /// Runs what a new scope can run at once.
    fn start(&self, scope: &Region, cells: bool, cx: &mut Cx<Self>) {
        let begin = |block: &Arc<Block>, cx: &mut Cx<Self>| {
            let mut inner = lock(block, &mut cx.stats);
            if inner.ready > 0 {
                if let Some(seat) = inner.seat.take() {
                    drop(inner);
                    self.run(Token { block: Arc::clone(block), seat }, cx);
                }
            }
        };
        match scope {
            Region::One(block) => begin(block, cx),
            Region::Each(index) => {
                let (pieces, order) = self.pieces(cells);
                let roots = index.iter().zip(order).filter(|(_, at)| pieces[**at as usize].inputs.is_empty());
                roots.for_each(|((_, block), _)| begin(block, cx));
            }
        }
    }

    /// Makes an entry, in its block's section: what waits in this block has it at once.
    fn install(&self, inner: &mut Inner<[Entry]>, at: u16, value: Value, scratch: &mut Scratch) {
        inner.entries[at as usize].state = State::Made(value);
        let index = inner.base + at;
        if !self.each {
            for &user in &self.pieces(inner.cells).0[index as usize].users {
                absorb(inner, user, value, u64::from(index));
            }
        }
        let mut next = 0;
        while next < inner.waiters.len() {
            if inner.waiters[next].at == at {
                let waiter = inner.waiters.swap_remove(next);
                scratch.wakes.push((waiter.block, waiter.their, waiter.tag, value));
            } else {
                next += 1;
            }
        }
    }

    /// The first ask of a read: its extent goes into the table of its object.
    fn enter(&self, span: Span, last: u64, at: u16, cx: &mut Cx<Self>) {
        if self.files.is_empty() {
            return;
        }
        cx.stats.locks += 1;
        let mut reads = self.files[span.object as usize].lock().unwrap();
        let water = self.water.load(Relaxed);
        if let Some(extent) = reads.covering(span, water) {
            panic!("no shape of the floor asks for a read twice: {span:?} is at {}", extent.at);
        }
        reads.insert(span, last, at, water);
    }

    /// Tells the waiters in other blocks, with no lock held.
    fn wake(&self, cx: &mut Cx<Self>) {
        while let Some((block, their, tag, value)) = cx.scratch.wakes.pop() {
            let Some(block) = block.upgrade() else { continue };
            let mut inner = lock(&block, &mut cx.stats);
            absorb(&mut inner, their, value, tag);
            self.seat(inner, &block, cx);
        }
    }

    /// Queues a block that has something ready and is neither queued nor running.
    fn seat(&self, mut inner: MutexGuard<'_, Inner<[Entry]>>, block: &Arc<Block>, cx: &mut Cx<Self>) {
        if inner.ready > 0 {
            if let Some(seat) = inner.seat.take() {
                drop(inner);
                cx.stats.wakes += 1;
                cx.cpu.push(Token { block: Arc::clone(block), seat });
            }
        }
    }
}

impl Engine for Keyed {
    type Work = Token;
    type Read = Issue;
    type Live = Region;
    type Scratch = Scratch;

    fn open(&self, pos: u64, cx: &mut Cx<Self>) {
        let (region, token) = self.region(pos, false, &mut cx.stats);
        if self.plan.shape == Shape::Dict {
            self.dictionaries(pos, &region, cx);
        }
        match token {
            Some(token) => {
                cx.born.push((pos, region));
                self.run(token, cx);
            }
            None => {
                self.start(&region, false, cx);
                cx.born.push((pos, region));
            }
        }
    }

    /// A turn: claims what is ready in one section, runs it outside, and makes it in the next.
    fn run(&self, token: Token, cx: &mut Cx<Self>) {
        let Token { block, seat } = token;
        let mut seat = Some(seat);
        let (mut claimed, mut done) = (mem::take(&mut cx.scratch.claimed), mem::take(&mut cx.scratch.done));
        loop {
            let mut inner = lock(&block, &mut cx.stats);
            for (at, value) in done.drain(..) {
                self.install(&mut inner, at, value, &mut cx.scratch);
            }
            if inner.ready == 0 {
                // In the section that makes entries ready, so no wake is lost.
                inner.seat = seat.take();
                break;
            }
            for at in 0..inner.entries.len() {
                let entry = &mut inner.entries[at];
                if let (0, State::Unmade(sum)) = (entry.lacks, entry.state) {
                    entry.state = State::Running;
                    claimed.push((at as u16, sum));
                }
            }
            inner.ready = 0;
            let (pos, cells, base) = (inner.pos, inner.cells, inner.base);
            if !self.each {
                // The reads a work will ask for while it runs are claimed with it.
                for &(at, _) in &claimed {
                    for &(read, _) in &self.pieces(cells).0[usize::from(base + at)].inside {
                        inner.entries[read as usize].state = State::Running;
                    }
                }
            }
            drop(inner);
            let pieces = self.pieces(cells).0;
            for (at, sum) in claimed.drain(..) {
                let piece = &pieces[usize::from(base + at)];
                match piece.bytes {
                    Some(bytes) => {
                        let last = if cells { pos * 8 + 7 } else { pos };
                        cx.io.push(Issue { handle: Handle { block: Arc::clone(&block), at }, span: self.plan.shape.span(pos, bytes), last });
                    }
                    None => {
                        spin(piece.cost);
                        let mut sum = sum;
                        for (order, &(read, after)) in piece.inside.iter().enumerate() {
                            let span = self.plan.shape.span(pos, pieces[read as usize].bytes.expect("a read"));
                            cx.stats.asks += 1;
                            if self.each {
                                self.enter(span, pos, at, cx);
                            } else {
                                done.push((read, read_value(span)));
                            }
                            cx.stats.reads += 1;
                            cx.stats.bytes += span.end - span.start;
                            sum = sum.wrapping_add(mix(read_value(span), 2_000 + order as u64));
                            spin(after);
                        }
                        let value = seal(sum, u64::from(base + at));
                        if piece.kind == Kind::Batch {
                            cx.out.push((pos, value));
                        }
                        done.push((at, value));
                    }
                }
            }
        }
        (cx.scratch.claimed, cx.scratch.done) = (claimed, done);
        self.wake(cx);
    }

    /// A read is keyed by its extent in the table of its object.
    fn issue(&self, read: Issue, cx: &mut Cx<Self>) {
        cx.stats.asks += 1;
        if !self.files.is_empty() {
            self.enter(read.span, read.last, read.handle.at, cx);
        }
        cx.fly.push(read);
    }

    fn land(&self, read: Issue, cx: &mut Cx<Self>) {
        cx.stats.reads += 1;
        cx.stats.bytes += read.span.end - read.span.start;
        let Handle { block, at } = read.handle;
        let mut inner = lock(&block, &mut cx.stats);
        self.install(&mut inner, at, read_value(read.span), &mut cx.scratch);
        self.seat(inner, &block, cx);
        self.wake(cx);
    }

    fn retire(&self, from: u64, to: u64, cx: &mut Cx<Self>) {
        self.water.fetch_max(to, Relaxed);
        if self.plan.shape == Shape::Dict {
            for group in from / 8..to / 8 {
                cx.stats.locks += 1;
                let gone = {
                    let mut shard = self.groups[group as usize % self.groups.len()].lock().unwrap();
                    shard.iter().position(|(at, _)| *at == group).map(|at| shard.swap_remove(at))
                };
                drop(gone);
            }
        }
    }
}
