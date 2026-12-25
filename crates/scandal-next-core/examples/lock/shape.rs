//! The shapes of docs/next/rounds/onelock.md as jobs of the core: what each run of a job does in
//! private, what it then wants, and what it reports.

use std::cell::Cell;
use std::hint::{black_box, spin_loop};
use std::sync::Arc;
use std::time::Instant;

use scandal_next_core::{Filing, Key, Name, New, Report, Role, Span, Task, Want};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Shape {
    /// 1K pages in groups of 128K rows: 33 µs to explore a batch, 100 µs to decode it.
    Large,
    /// 1K pages in groups of 1K rows: 85 µs to explore.
    Small,
    /// Large with four dictionaries of 4 KiB, each shared by eight batches.
    Dict,
    /// Ten-row files: a footer, then four adjacent runs of 40 bytes. 1 + 2 + 2.5 µs.
    Files,
    /// Large with a filter on one column, late projection and an input found on the way.
    More,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Stage {
    Explore,
    Footer,
    Filter,
    Project,
    Resume,
    Decode,
    Cell,
}

/// The payload of a job. The core never looks at it.
#[derive(Debug)]
pub struct Item {
    pub pos: u64,
    pub stage: Stage,
    pub token: u64,
}

thread_local! {
    /// Bytes whose last holder this thread dropped, until it gives them back to the bank.
    pub static TILL: Cell<usize> = const { Cell::new(0) };
}

/// The charge of an allocation. It gives itself back when the last holder drops it.
#[derive(Debug)]
pub struct Charge(pub usize);

impl Drop for Charge {
    fn drop(&mut self) {
        TILL.with(|till| till.set(till.get() + self.0));
    }
}

#[derive(Clone, Debug)]
pub struct Val {
    pub token: u64,
    /// Held for its drop.
    pub _paid: Option<Arc<Charge>>,
}

pub type Fail = u32;

/// Set by `LOCK_DRY`: private work takes no time, so that a scan costs what the core and shell cost.
pub static DRY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn spin(ns: u64) {
    if ns == 0 || DRY.load(std::sync::atomic::Ordering::Relaxed) {
        return;
    }
    let start = Instant::now();
    while start.elapsed().as_nanos() < u128::from(ns) {
        spin_loop();
    }
}

impl Shape {
    pub fn rows(self) -> u64 {
        if self == Shape::Files { 10 } else { 16 << 10 }
    }

    pub fn batches(self) -> u64 {
        if self == Shape::Files { 10_000 } else { 1_024 }
    }

    /// Bytes that a scan of `n` batches reads.
    pub fn expected_bytes(self, n: u64) -> u64 {
        let extra = match self {
            Shape::Files => 1_000,
            Shape::More => 4_096,
            Shape::Dict => 4 * 4_096 / 8,
            _ => 0,
        };
        n * (self.rows() * 16 + extra)
    }

    /// The private work of one batch, stage by stage, in nanoseconds.
    pub fn stages(self) -> &'static [u64] {
        match self {
            Shape::Large | Shape::Dict => &[33_000, 100_000],
            Shape::Small => &[85_000, 100_000],
            Shape::Files => &[1_000, 2_000, 2_500],
            Shape::More => &[33_000, 25_000, 2_000, 75_000],
        }
    }

    /// The control: the same private work with nothing shared.
    pub fn direct(self, pos: u64) -> u64 {
        let mut token = pos;
        for &ns in self.stages() {
            spin(ns);
            token = black_box(token.rotate_left(1) ^ ns);
        }
        token
    }

    /// The first job of a position: an explorer over one batch.
    pub fn root(self, pos: u64) -> New<Item> {
        let job = Item { pos, stage: Stage::Explore, token: pos };
        New { role: Role::Explore, filing: filing(job, Vec::new(), self.stages()[0]) }
    }

    fn column(self, pos: u64, field: u64) -> Want {
        let bytes = self.rows() * 4;
        let span = if self == Shape::Files {
            Span::new(pos as u32, field * bytes, (field + 1) * bytes)
        } else {
            Span::new(field as u32, pos * bytes, (pos + 1) * bytes)
        };
        Want::must(Key::Bytes(span))
    }

    fn columns(self, pos: u64, fields: std::ops::Range<u64>) -> Vec<Want> {
        fields.map(|field| self.column(pos, field)).collect()
    }

    /// One run of a job: private work, then what it reports.
    pub fn run(self, task: Task<Item, Val, Fail>) -> Report<Item, Val, Fail> {
        let Task { job: mut item, have, .. } = task;
        for had in have.iter().flatten() {
            match had {
                Ok(value) => item.token ^= value.token,
                Err(code) => return Report::Failed(Vec::new(), *code),
            }
        }
        drop(have);
        let pos = item.pos;
        let batch = |item: Item, wants: Vec<Want>, cost: u64| New { role: Role::Batch, filing: filing(item, wants, cost) };
        match (self, item.stage) {
            (Shape::Files, Stage::Explore) => {
                spin(1_000);
                item.stage = Stage::Footer;
                let footer = Want::must(Key::Bytes(Span::new(pos as u32, 1 << 20, (1 << 20) + 1_000)));
                Report::Lacks(filing(item, vec![footer], 2_000), Vec::new())
            }
            (Shape::Files, Stage::Footer) => {
                spin(2_000);
                item.stage = Stage::Decode;
                Report::Explored(vec![batch(item, self.columns(pos, 0..4), 2_500)])
            }
            (Shape::More, Stage::Explore) => {
                spin(33_000);
                item.stage = Stage::Filter;
                Report::Explored(vec![batch(item, self.columns(pos, 0..1), 25_000)])
            }
            (Shape::More, Stage::Filter) => {
                spin(25_000);
                item.stage = Stage::Project;
                Report::Lacks(filing(item, self.columns(pos, 0..4), 2_000), Vec::new())
            }
            (Shape::More, Stage::Project) => {
                spin(2_000);
                item.stage = Stage::Resume;
                let mut wants = self.columns(pos, 0..4);
                wants.push(Want::must(Key::Bytes(Span::new(4, pos * 4_096, (pos + 1) * 4_096))));
                Report::Lacks(filing(item, wants, 75_000), Vec::new())
            }
            (_, Stage::Explore) => {
                spin(self.stages()[0]);
                item.stage = Stage::Decode;
                let mut wants = self.columns(pos, 0..4);
                let mut news = Vec::new();
                if self == Shape::Dict {
                    // A report brings a fresh maker with every value its wants name.
                    for field in 0..4 {
                        let (group, name) = (pos / 8, Name(field << 32 | pos / 8));
                        let cell = Span::new(4 + field as u32, group * 4_096, (group + 1) * 4_096);
                        let maker = Item { pos: group, stage: Stage::Cell, token: name.0 };
                        news.push(New { role: Role::Make(name), filing: filing(maker, vec![Want::must(Key::Bytes(cell))], 1_000) });
                        wants.push(Want::must(Key::Value(name)));
                    }
                }
                news.push(batch(item, wants, 100_000));
                Report::Explored(news)
            }
            (_, Stage::Cell) => Report::Made(Val { token: item.token, _paid: None }),
            (_, Stage::Resume | Stage::Decode) => {
                spin(*self.stages().last().unwrap_or(&0));
                // Page traversal belongs to this run only.
                let pages = if self == Shape::Files { 1 } else { 16 };
                for page in 0..pages {
                    item.token = black_box(item.token.rotate_left(1) ^ page);
                }
                Report::Rows(Some((Val { token: item.token, _paid: None }, self.rows())))
            }
            (_, stage) => unreachable!("{self:?} has no stage {stage:?}"),
        }
    }
}

fn filing(job: Item, wants: Vec<Want>, cost: u64) -> Filing<Item> {
    let rows = job.pos..job.pos + 1;
    Filing { job, rows, wants, room: 0, cost, rechecks: false }
}
