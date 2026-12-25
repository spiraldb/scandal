//! The shapes of rounds/onelock.md and one wide one, each as a description of a region of one
//! batch: its pieces of work, what each takes and what each waits for.

use std::hint::black_box;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::Instant;

pub type Value = u64;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Shape {
    /// 33 µs to explore a batch, four column reads, 100 µs to decode it.
    Large,
    /// 85 µs to explore.
    Small,
    /// Large with four dictionaries of 4 KiB, each shared by eight batches.
    Dict,
    /// Ten-row files: a footer, then four adjacent runs of 40 bytes. 1 + 2 + 2.5 µs.
    Files,
    /// Large with a filter on one column, late projection and an input found on the way.
    More,
    /// A ten-row file whose bytes are resident, as one piece of work: nothing in the chain of footer,
    /// parse, runs and decode can be done by anybody else, so the file is the unit, as a run of
    /// pages is. Its two reads keep their keys and are asked for while the work runs.
    Whole,
    /// 105 columns: a filter on one that keeps 1% with matches in every page, then 104 late
    /// columns. Each column is read, opened (8 µs) and decoded under the mask (2 µs).
    Wide,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum Kind {
    Explore,
    Read,
    Parse,
    Open,
    Decode,
    Filter,
    Batch,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Span {
    pub object: u32,
    pub start: u64,
    pub end: u64,
}

/// Which bytes a read names, for the batch or the group at a position.
#[derive(Clone, Copy, Debug)]
pub enum Bytes {
    Column(u32),
    Footer,
    Runs,
    Found,
    Cell(u32),
}

pub struct Piece {
    pub kind: Kind,
    pub ordinal: u64,
    /// Nanoseconds of private work. A read has none.
    pub cost: u64,
    pub bytes: Option<Bytes>,
    /// Pieces of the same description that must be made first. A read is issued after its inputs.
    pub inputs: Vec<u16>,
    /// Reads the work asks for while it runs, which resident bytes answer at once, and the
    /// nanoseconds of work after each.
    pub inside: Vec<(u16, u64)>,
    /// A read that is asked for from inside a run, so it is never issued on its own.
    pub within: bool,
    pub users: Vec<u16>,
    /// The piece that made the mask this one decodes under, plus one; or zero.
    pub under: u16,
}

/// What a job that has no keys does between two waits for reads.
#[derive(Default)]
pub struct Stage {
    pub costs: Vec<u64>,
    /// Reads answered while the stage runs.
    pub inside: Vec<Bytes>,
    pub reads: Vec<Bytes>,
}

pub struct Plan {
    pub shape: Shape,
    pub pieces: Vec<Piece>,
    /// The pieces in the order of their keys.
    pub order: Vec<u16>,
    /// The four dictionaries of a group of eight batches: a read and a parse each.
    pub cells: Vec<Piece>,
    pub cell_order: Vec<u16>,
    pub stages: Vec<Stage>,
}

/// Set by `FLOOR_DRY`: private work takes no time.
pub static DRY: AtomicBool = AtomicBool::new(false);

/// Steps of private work in a microsecond on a core that is not disturbed.
static STEPS: AtomicU64 = AtomicU64::new(1_000);

/// Never inlined, so that the control and every variant run the same instructions at the same place.
#[inline(never)]
fn steps(count: u64) {
    let mut state = count;
    for _ in 0..count {
        state = black_box(state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1));
    }
    black_box(state);
}

/// Sets the length of a step from the fastest of some trials, and returns steps in a microsecond.
pub fn calibrate() -> u64 {
    let trial = || {
        let start = Instant::now();
        steps(1_000_000);
        start.elapsed().as_nanos() as u64
    };
    let fastest = (0..50).map(|_| trial()).min().unwrap_or(1).max(1);
    STEPS.store(1_000_000_000 / fastest, Relaxed);
    1_000_000_000 / fastest
}

/// Private work: a fixed number of steps that reads no clock. A thread that loses its core does the
/// same work later, so the time threads are on cores measures a scan on a machine that is not idle.
pub fn spin(ns: u64) {
    if !DRY.load(Relaxed) {
        steps(ns * STEPS.load(Relaxed) / 1_000);
    }
}

/// What a value adds to the one made from it. Sums of these do not depend on the order.
pub fn mix(value: Value, tag: u64) -> u64 {
    (value ^ tag.wrapping_mul(0x9E37_79B9_7F4A_7C15)).wrapping_mul(0xD6E8_FEB8_6659_FD93) | 1
}

pub fn seal(sum: u64, index: u64) -> Value {
    sum.rotate_left(7) ^ index
}

pub fn read_value(span: Span) -> Value {
    span.start ^ u64::from(span.object) << 48 ^ span.end.rotate_left(24)
}

struct Build(Vec<Piece>);

impl Build {
    fn add(&mut self, kind: Kind, ordinal: u64, cost: u64, bytes: Option<Bytes>, inputs: &[u16], under: u16) -> u16 {
        let index = self.0.len() as u16;
        for &input in inputs {
            self.0[input as usize].users.push(index);
        }
        self.0.push(Piece { kind, ordinal, cost, bytes, inputs: inputs.to_vec(), inside: Vec::new(), within: false, users: Vec::new(), under });
        index
    }

    fn work(&mut self, kind: Kind, ordinal: u64, cost: u64, inputs: &[u16]) -> u16 {
        self.add(kind, ordinal, cost, None, inputs, 0)
    }

    fn read(&mut self, bytes: Bytes, after: &[u16]) -> u16 {
        self.add(Kind::Read, self.0.len() as u64, 0, Some(bytes), after, 0)
    }
}

impl Shape {
    pub fn rows(self) -> u64 {
        if self.files() { 10 } else { 16 << 10 }
    }

    /// Whether each position is a file of its own.
    pub fn files(self) -> bool {
        matches!(self, Shape::Files | Shape::Whole)
    }

    pub fn batches(self) -> u64 {
        match self {
            Shape::Files | Shape::Whole => 10_000,
            Shape::Wide => 128,
            _ => 1_024,
        }
    }

    pub fn objects(self, n: u64) -> usize {
        match self {
            Shape::Files | Shape::Whole => n as usize,
            Shape::Wide => 105,
            _ => 8,
        }
    }

    pub fn span(self, pos: u64, bytes: Bytes) -> Span {
        let column = self.rows() * 4;
        match bytes {
            Bytes::Column(field) => Span { object: field, start: pos * column, end: (pos + 1) * column },
            Bytes::Footer => Span { object: pos as u32, start: 1 << 20, end: (1 << 20) + 1_000 },
            Bytes::Runs => Span { object: pos as u32, start: 0, end: 4 * column },
            Bytes::Found => Span { object: 4, start: pos * 4_096, end: (pos + 1) * 4_096 },
            Bytes::Cell(field) => Span { object: 4 + field, start: pos * 4_096, end: (pos + 1) * 4_096 },
        }
    }

    pub fn plan(self) -> Plan {
        let mut b = Build(Vec::new());
        let columns = |b: &mut Build, fields: std::ops::Range<u32>, after: u16| -> Vec<u16> {
            fields.map(|field| b.read(Bytes::Column(field), &[after])).collect()
        };
        match self {
            Shape::Large | Shape::Small | Shape::Dict => {
                let explore = b.work(Kind::Explore, 0, if self == Shape::Small { 85_000 } else { 33_000 }, &[]);
                let reads = columns(&mut b, 0..4, explore);
                b.work(Kind::Batch, 0, 100_000, &reads);
            }
            Shape::Files => {
                let explore = b.work(Kind::Explore, 0, 1_000, &[]);
                let footer = b.read(Bytes::Footer, &[explore]);
                let parsed = b.work(Kind::Parse, 0, 2_000, &[footer]);
                // Four adjacent runs of 40 bytes are one extent.
                let runs = b.read(Bytes::Runs, &[parsed]);
                b.work(Kind::Batch, 0, 2_500, &[runs]);
            }
            Shape::Whole => {
                let (footer, runs) = (b.read(Bytes::Footer, &[]), b.read(Bytes::Runs, &[]));
                let whole = b.work(Kind::Batch, 0, 1_000, &[]);
                b.0[whole as usize].inside = vec![(footer, 2_000), (runs, 2_500)];
                (b.0[footer as usize].within, b.0[runs as usize].within) = (true, true);
            }
            Shape::More => {
                let explore = b.work(Kind::Explore, 0, 33_000, &[]);
                let first = b.read(Bytes::Column(0), &[explore]);
                let filter = b.work(Kind::Filter, 0, 25_000, &[first]);
                let mut reads = vec![first];
                reads.extend(columns(&mut b, 1..4, filter));
                let project = b.add(Kind::Decode, 0, 2_000, None, &reads, filter + 1);
                reads.push(b.read(Bytes::Found, &[project]));
                b.work(Kind::Batch, 0, 75_000, &reads);
            }
            Shape::Wide => {
                let explore = b.work(Kind::Explore, 0, 33_000, &[]);
                let first = b.read(Bytes::Column(0), &[explore]);
                let opened = b.work(Kind::Open, 0, 8_000, &[first]);
                let filter = b.work(Kind::Filter, 0, 15_000, &[opened]);
                let mut decoded = vec![b.add(Kind::Decode, 0, 2_000, None, &[opened, filter], filter + 1)];
                for field in 1..105 {
                    let read = b.read(Bytes::Column(field), &[filter]);
                    let opened = b.work(Kind::Open, u64::from(field), 8_000, &[read]);
                    decoded.push(b.add(Kind::Decode, u64::from(field), 2_000, None, &[opened, filter], filter + 1));
                }
                b.work(Kind::Batch, 0, 2_000, &decoded);
            }
        }
        let pieces = b.0;
        let mut b = Build(Vec::new());
        if self == Shape::Dict {
            for field in 0..4 {
                let read = b.read(Bytes::Cell(field), &[]);
                b.work(Kind::Parse, u64::from(field), 1_000, &[read]);
            }
        }
        let cells = b.0;
        let stages = stages(&pieces);
        let (order, cell_order) = (self.order(&pieces), self.order(&cells));
        Plan { shape: self, pieces, order, cells, cell_order, stages }
    }

    fn order(self, pieces: &[Piece]) -> Vec<u16> {
        let mut order: Vec<u16> = (0..pieces.len() as u16).collect();
        order.sort_by_key(|&index| self.sort_key(&pieces[index as usize]));
        order
    }

    /// What a key is ordered by, for any position: kind, ordinal, start of the bytes.
    fn sort_key(self, piece: &Piece) -> (Kind, u64, u64) {
        match piece.bytes {
            Some(bytes) => (piece.kind, u64::from(self.span(1, bytes).object), self.span(1, bytes).start),
            None => (piece.kind, piece.ordinal, 0),
        }
    }
}

fn stages(pieces: &[Piece]) -> Vec<Stage> {
    let mut made = vec![false; pieces.len()];
    let mut stages = Vec::new();
    loop {
        let mut stage = Stage::default();
        for (index, piece) in pieces.iter().enumerate() {
            // Inputs come before their users, so one pass runs all the work that can run.
            if piece.bytes.is_none() && !made[index] && piece.inputs.iter().all(|&input| made[input as usize]) {
                made[index] = true;
                stage.costs.push(piece.cost);
                for &(read, after) in &piece.inside {
                    made[read as usize] = true;
                    stage.costs.push(after);
                    stage.inside.extend(pieces[read as usize].bytes);
                }
            }
        }
        let reads: Vec<usize> = (0..pieces.len()).filter(|&at| !made[at] && !pieces[at].within && pieces[at].inputs.iter().all(|&input| made[input as usize])).collect();
        for &read in &reads {
            made[read] = true;
            stage.reads.extend(pieces[read].bytes);
        }
        let last = reads.is_empty();
        stages.push(stage);
        if last {
            return stages;
        }
    }
}

impl Plan {
    /// Private nanoseconds of one batch.
    pub fn work(&self) -> u64 {
        self.pieces.iter().map(|piece| piece.cost + piece.inside.iter().map(|inside| inside.1).sum::<u64>()).sum()
    }

    /// The share of a batch's work that is done before its first read.
    pub fn explore(&self) -> f64 {
        self.stages[0].costs.iter().sum::<u64>() as f64 / self.work() as f64
    }

    /// The control: the same private work with nothing shared.
    pub fn direct(&self, pos: u64) {
        for stage in &self.stages {
            for &cost in &stage.costs {
                spin(cost);
            }
        }
        for cell in self.cells.iter().filter(|_| pos % 8 == 0) {
            spin(cell.cost);
        }
    }

    pub fn cell_value(&self, group: u64, field: u32) -> Value {
        let read = read_value(self.shape.span(group, Bytes::Cell(field)));
        seal(mix(read, u64::from(2 * field)), u64::from(2 * field + 1))
    }

    /// The value of the batch at a position, worked out without any machinery.
    pub fn expect(&self, pos: u64) -> Value {
        let mut values: Vec<Value> = Vec::with_capacity(self.pieces.len());
        for (index, piece) in self.pieces.iter().enumerate() {
            let value = match piece.bytes {
                Some(bytes) => read_value(self.shape.span(pos, bytes)),
                None => {
                    let mut sum = piece.inputs.iter().fold(0u64, |sum, &input| sum.wrapping_add(mix(values[input as usize], u64::from(input))));
                    for (at, inside) in piece.inside.iter().enumerate() {
                        sum = sum.wrapping_add(mix(values[inside.0 as usize], 2_000 + at as u64));
                    }
                    if self.shape == Shape::Dict && piece.kind == Kind::Batch {
                        sum = (0..4).fold(sum, |sum, field| sum.wrapping_add(mix(self.cell_value(pos / 8, field), 1_000 + u64::from(field))));
                    }
                    seal(sum, index as u64)
                }
            };
            values.push(value);
        }
        values[self.pieces.len() - 1]
    }

    /// Reads and bytes of a scan of `n` batches.
    pub fn expected_reads(&self, n: u64) -> (u64, u64) {
        let of = |pieces: &[Piece]| {
            let spans = pieces.iter().filter_map(|piece| piece.bytes).map(|bytes| self.shape.span(1, bytes));
            spans.fold((0, 0), |(reads, bytes), span| (reads + 1, bytes + span.end - span.start))
        };
        let (reads, bytes) = of(&self.pieces);
        let (cell_reads, cell_bytes) = of(&self.cells);
        let groups = n.div_ceil(8);
        (n * reads + groups * cell_reads, n * bytes + groups * cell_bytes)
    }
}
