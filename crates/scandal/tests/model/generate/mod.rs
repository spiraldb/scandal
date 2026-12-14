//! Swarm generation: each case first draws the features it may use, then a
//! logical table, a plan tree over its rows, a query and a schedule.
use super::{
    Budget, Case, Column, Contract, Control, Direction, FloatOrder, Materialization, Node, Op,
    Predicate, Schedule, Type, VERSION,
};

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;

mod keyed;
mod table;
mod variants;

use table::{aggregate, column, literal, value};
#[allow(
    unused_imports,
    reason = "flat is used by scandal-datafusion generated_formats"
)]
pub use variants::flat;
pub use variants::variants;

/// Separate SplitMix streams for independent sets of choices, unless a
/// fuzzer supplies the bytes. See [`from_bytes`].
pub struct Choices(u64);

thread_local! {
    /// Set by a host that can drive probes and merges (the `merge` feature).
    pub static OPERATORS: Cell<bool> = const { Cell::new(false) };
    /// Fuzzer bytes every stream reads in draw order while generating.
    static BYTES: RefCell<Option<VecDeque<u8>>> = const { RefCell::new(None) };
}

impl Choices {
    pub fn schedule(seed: u64) -> Self {
        Self(seed ^ 0x6e6f_7469_6679)
    }

    pub fn pick(&mut self, count: usize) -> usize {
        // Hypothesis-style: just enough bytes for `count`, so mutations edit
        // single decisions. Once exhausted, this stream's SplitMix continues.
        let width = (usize::BITS - count.saturating_sub(1).leading_zeros()).div_ceil(8);
        let fuzzed = BYTES.with_borrow_mut(|b| {
            let b = b.as_mut().filter(|b| !b.is_empty())?;
            Some((0..width).fold(0, |n, _| n << 8 | usize::from(b.pop_front().unwrap_or(0))))
        });
        if let Some(n) = fuzzed {
            return n % count;
        }
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut n = self.0;
        n = (n ^ (n >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        n = (n ^ (n >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        usize::try_from((n ^ (n >> 31)) % count as u64).expect("bounded choice")
    }

    /// Whether the host fails this issued read.
    pub fn fails(seed: u64, read: usize, one_in: u32) -> bool {
        let mut c = Self(seed ^ 0x6661_756c_7473 ^ (read as u64).wrapping_mul(0x2545_f491));
        c.pick(one_in as usize) == 0
    }

    pub fn flip(&mut self) -> bool {
        self.pick(2) == 0
    }

    /// Sorted cuts in `0..=n`. Without `repeat`, distinct and inside `1..n`.
    pub(super) fn cuts(&mut self, n: usize, cap: usize, repeat: bool) -> Vec<usize> {
        let k = self.pick(cap + 1);
        let mut cuts: Vec<_> = (0..k)
            .map(|_| {
                if repeat {
                    self.pick(n + 1)
                } else {
                    self.pick(n.max(1))
                }
            })
            .filter(|&c| repeat || c > 0)
            .collect();
        cuts.sort_unstable();
        if !repeat {
            cuts.dedup();
        }
        cuts
    }

    /// Skewed densities: none, very few, half, nearly all, all.
    pub(super) fn subset(&mut self, n: usize) -> Vec<usize> {
        let density = [0, 1, 500, 999, 1000][self.pick(5)];
        (0..n).filter(|_| self.pick(1000) < density).collect()
    }
}

/// The features one case may use. Disabled features are never generated.
struct Swarm {
    kinds: Vec<&'static str>,
    empty_pages: bool,
    dictionary: bool,
    types: Vec<Type>,
    ops: Vec<Op>,
    connectives: Vec<&'static str>,
    is_null: bool,
    split: bool,
    aggregate: bool,
    faults: bool,
    reuse: bool,
    operator: bool,
}

impl Swarm {
    fn draw(c: &mut Choices) -> Self {
        let mut some = |all: &[&'static str]| -> Vec<&'static str> {
            all.iter().copied().filter(|_| c.flip()).collect()
        };
        let kinds = some(&[
            "partitions",
            "zoned",
            "selected",
            "deleted",
            "lazy",
            "empty",
        ]);
        let connectives = some(&["and", "or", "not"]);
        let mut types: Vec<_> = [Type::I32, Type::F64, Type::Utf8]
            .into_iter()
            .filter(|_| c.flip())
            .collect();
        let mut ops: Vec<_> = [Op::Lt, Op::Le, Op::Eq, Op::Ne, Op::Ge, Op::Gt]
            .into_iter()
            .filter(|_| c.flip())
            .collect();
        if types.is_empty() {
            types.push([Type::I32, Type::F64, Type::Utf8][c.pick(3)]);
        }
        if ops.is_empty() {
            ops.push(Op::Lt);
        }
        Self {
            kinds,
            empty_pages: c.flip(),
            dictionary: c.flip(),
            types,
            ops,
            connectives,
            is_null: c.flip(),
            split: c.flip(),
            aggregate: c.flip(),
            faults: c.flip(),
            reuse: c.pick(4) == 0,
            operator: c.pick(4) == 0,
        }
    }

    fn node(&self, c: &mut Choices, rows: usize, fields: usize, depth: usize) -> Node {
        let kinds: Vec<_> = self
            .kinds
            .iter()
            .filter(|&&k| (k != "zoned" || rows > 0) && (k != "empty" || rows == 0))
            .collect();
        if depth >= 4 || kinds.is_empty() || c.pick(3) == 0 {
            let cuts = (0..fields)
                .map(|_| {
                    if c.flip() {
                        c.cuts(rows, 6, self.empty_pages)
                    } else {
                        vec![]
                    }
                })
                .collect();
            let dict = (0..fields).map(|_| self.dictionary && c.flip()).collect();
            return Node::Columns { rows, cuts, dict };
        }
        let child = |c: &mut Choices| Box::new(self.node(c, rows, fields, depth + 1));
        match *kinds[c.pick(kinds.len())] {
            "partitions" => {
                let cuts = c.cuts(rows, 3, true);
                let ends = cuts.iter().copied().chain([rows]);
                let mut start = 0;
                let parts = ends.map(|end| {
                    let len = end - start;
                    start = end;
                    self.node(c, len, fields, depth + 1)
                });
                Node::Partitions(parts.collect())
            }
            "zoned" => Node::Zoned {
                zones: c.cuts(rows, 15, false),
                child: child(c),
            },
            "selected" => Node::Selected {
                include: c.flip(),
                rows: c.subset(rows),
                child: child(c),
            },
            "deleted" => Node::Deleted {
                rows: c.subset(rows),
                child: child(c),
            },
            "lazy" => Node::Lazy {
                opaque: c.flip(),
                estimate: c
                    .flip()
                    .then(|| [0, rows / 2, rows, 2 * rows + 1][c.pick(4)]),
                child: child(c),
            },
            _ => Node::Empty,
        }
    }

    fn predicate(&self, q: &mut Choices, columns: &[Column], depth: usize) -> Predicate {
        let connectives: &[_] = if depth < 3 { &self.connectives } else { &[] };
        let form = q.pick(connectives.len() + 2);
        let sub = |q: &mut Choices| Box::new(self.predicate(q, columns, depth + 1));
        match connectives.get(form).copied() {
            Some("and") => Predicate::And(sub(q), sub(q)),
            Some("or") => Predicate::Or(sub(q), sub(q)),
            Some("not") => Predicate::Not(sub(q)),
            _ => {
                let column = q.pick(columns.len());
                if self.is_null && q.pick(4) == 0 {
                    Predicate::IsNull(column)
                } else {
                    let op = self.ops[q.pick(self.ops.len())];
                    let literal = match columns[column].ty {
                        // Signed zeros and NaNs are where the float orders differ.
                        Type::F64 if q.pick(3) == 0 => {
                            value(Type::F64, [2, 3, 8, 9, 10, 11][q.pick(6)])
                        }
                        _ => literal(q, &columns[column]),
                    };
                    Predicate::Cmp(column, op, literal)
                }
            }
        }
    }
}

/// A case whose early generator decisions read `bytes`; later ones continue
/// SplitMix streams from the seed, an FNV-1a hash of `bytes`, which also
/// drives PCT priorities and injected faults on replay.
pub fn from_bytes(bytes: &[u8]) -> Case {
    let seed = bytes.iter().fold(0xcbf2_9ce4_8422_2325, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    });
    BYTES.set(Some(bytes.iter().copied().collect()));
    let case = case(seed);
    BYTES.set(None);
    case
}

pub fn case(seed: u64) -> Case {
    let swarm = Swarm::draw(&mut Choices(seed ^ 0x0073_7761_726d));
    let mut data = Choices(seed ^ 0x6461_7461);
    let mut layout = Choices(seed ^ 0x6375_7473);
    let mut query = Choices(seed ^ 0x0077_6865_7265);
    let mut schedule = Choices::schedule(seed);
    let n = [0, 1, 2, 63, 64, 65, data.pick(10), data.pick(301)][data.pick(8)];
    let k = 2 + data.pick(3);
    let columns: Vec<_> = (0..k)
        .map(|_| {
            let ty = swarm.types[data.pick(swarm.types.len())];
            column(&mut data, ty, n)
        })
        .collect();
    let mut plan = swarm.node(&mut layout, n, k + 1, 1);
    let float_order = [
        FloatOrder::TotalOrder,
        FloatOrder::ZerosEqual,
        FloatOrder::Canonical,
        FloatOrder::Ieee754,
    ][query.pick(4)];
    let predicate = swarm.predicate(&mut query, &columns, 1);
    let projection: Vec<_> = (0..k).filter(|_| query.flip()).collect();
    let ordinal = projection.is_empty() || query.pick(3) != 0;
    let mut limit = [None, None, None, Some(0), Some(1), Some(n / 2), Some(n + 1)][query.pick(7)];
    let mut ordinal = ordinal;
    let direction = [Direction::Forward, Direction::Reverse, Direction::Unordered][query.pick(3)];
    let split = (swarm.split && query.flip()).then(|| 1 + query.pick(8));
    let aggregate = (swarm.aggregate && query.flip()).then(|| aggregate(&mut query, &columns));
    // Most generated plans hide their rows behind restrictions or plain
    // leaves. Give most unfiltered aggregates a file whose footer and
    // zones can answer exactly.
    if aggregate.as_ref().is_some_and(|a| !a.filtered) && n > 0 && layout.pick(4) != 0 {
        plan = Node::Lazy {
            opaque: layout.flip(),
            estimate: None,
            child: Box::new(Node::Zoned {
                zones: layout.cuts(n, 15, false),
                child: Box::new(plan.unrestricted()),
            }),
        };
    }
    if split.is_some() || aggregate.is_some() {
        limit = None;
        ordinal |= aggregate.is_none();
    }
    let mut host = Choices(seed ^ 0x686f_7374);
    let faults = swarm.faults.then(|| [3, 8, 32][host.pick(3)]);
    // Unlimited 50%, generous 20%, tight 25%, minimal 5%.
    let budget = match host.pick(20) {
        0..10 => Budget::Unlimited,
        10..14 => Budget::Bytes(65536),
        14..19 => Budget::Bytes(64 << host.pick(4)),
        _ => Budget::Bytes(1),
    };
    let pct = schedule.pick(4) != 0;
    let mut change_points: Vec<_> = (0..schedule.pick(4)).map(|_| schedule.pick(256)).collect();
    change_points.sort_unstable();
    let mut case = Case {
        version: VERSION,
        seed,
        columns,
        plan,
        lookup: Default::default(),
        predicate,
        float_order,
        ordinal,
        projection,
        // The engine streams partial states only in unordered delivery.
        direction: match aggregate.as_ref().and_then(|a| a.partials) {
            Some(_) => Direction::Unordered,
            None => direction,
        },
        limit,
        merge: [0, 128, 65536][layout.pick(3)],
        materialization: [
            Materialization::Adaptive,
            Materialization::Eager,
            Materialization::Late,
        ][layout.pick(3)],
        workers: 1 + schedule.pick(4),
        reads: 1 + schedule.pick(5),
        schedule: Schedule {
            pct,
            change_points,
            newest_first: schedule.flip(),
            handoff: schedule.pick(3) == 0,
            late_registration: schedule.pick(4) == 0,
            offload: schedule.flip(),
            tighten: None,
        },
        contract: Contract::Success,
        control: Control::Clean,
        address: query.flip(),
        split,
        aggregate,
        faults,
        budget,
        reuse: swarm.reuse,
        operator: None,
    };
    if swarm.operator && OPERATORS.get() {
        let mut keys = Choices(seed ^ 0x6b65_7973);
        keyed::operator(&mut case, &mut keys, |c, rows| {
            swarm.node(c, rows, k + 1, 2)
        });
    }
    case.plan.settle_estimates(case.positional());
    case
}
