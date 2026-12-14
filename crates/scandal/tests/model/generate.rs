//! Swarm generation: each case first draws the features it may use, then a
//! logical table, a plan tree over its rows, a query and a schedule.
use super::{
    Case, Column, Contract, Control, Direction, Float, FloatOrder, Materialization, Node, Op,
    Predicate, Schedule, Type, VERSION, Value,
};

/// Separate SplitMix streams for independent sets of choices.
pub struct Choices(u64);

impl Choices {
    pub fn schedule(seed: u64) -> Self {
        Self(seed ^ 0x6e6f_7469_6679)
    }

    pub fn pick(&mut self, count: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut n = self.0;
        n = (n ^ (n >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        n = (n ^ (n >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        usize::try_from((n ^ (n >> 31)) % count as u64).expect("bounded choice")
    }

    pub fn flip(&mut self) -> bool {
        self.pick(2) == 0
    }

    /// Sorted cuts in `0..=n`. Without `repeat`, distinct and inside `1..n`.
    fn cuts(&mut self, n: usize, cap: usize, repeat: bool) -> Vec<usize> {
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
    fn subset(&mut self, n: usize) -> Vec<usize> {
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
                    Predicate::Cmp(column, op, literal(q, &columns[column]))
                }
            }
        }
    }
}

/// A monotone-ish map from small indices to values, including each type's
/// boundaries: signed zeros, infinities and NaNs of both signs and two
/// payloads for floats.
fn value(ty: Type, i: usize) -> Value {
    const F: [f64; 12] = [
        f64::NEG_INFINITY,
        -2.5,
        -0.0,
        0.0,
        0.5,
        1.0,
        3.0,
        f64::INFINITY,
        f64::NAN,
        -f64::NAN,
        f64::from_bits(0x7ff8_0000_0000_0001),
        f64::from_bits(0xfff8_0000_0000_0001),
    ];
    const S: [&str; 8] = ["", "a", "aa", "ab", "b", "é", "z", "\u{10FFFF}"];
    match ty {
        Type::I32 => Value::I32(i32::try_from(i).expect("small") - 3),
        Type::F64 => Value::F64(Float(F.get(i).copied().unwrap_or(i as f64))),
        Type::Utf8 => Value::Utf8(S.get(i).map_or_else(|| format!("k{i:02}"), |s| (*s).into())),
    }
}

fn column(d: &mut Choices, ty: Type, n: usize) -> Column {
    let nulls = [0, 8, 2, 1][d.pick(4)];
    let (shape, constant, modulus) = (d.pick(4), d.pick(12), 2 + d.pick(4));
    let values = (0..n)
        .map(|i| {
            if nulls != 0 && d.pick(nulls) == 0 {
                return None;
            }
            if ty == Type::I32 && d.pick(32) == 0 {
                return Some(Value::I32([i32::MIN, i32::MAX][d.pick(2)]));
            }
            let index = [constant, i % modulus, i, d.pick(12)][shape];
            Some(value(ty, index))
        })
        .collect();
    Column { ty, values }
}

/// Usually an existing value or its neighbour, otherwise a type boundary.
fn literal(q: &mut Choices, column: &Column) -> Value {
    let present: Vec<_> = column.values.iter().flatten().collect();
    if present.is_empty() || q.pick(3) == 0 {
        return value(column.ty, q.pick(12));
    }
    match (present[q.pick(present.len())].clone(), q.pick(3)) {
        (Value::I32(x), step) => Value::I32(x.saturating_add(i32::try_from(step).expect("1") - 1)),
        (Value::F64(Float(x)), 1) => Value::F64(Float(x + 0.25)),
        (Value::Utf8(s), 1) => Value::Utf8(format!("{s}a")),
        (Value::Utf8(s), 2) => Value::Utf8(s.chars().take(1).collect()),
        (v, _) => v,
    }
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
    let plan = swarm.node(&mut layout, n, k + 1, 1);
    let predicate = swarm.predicate(&mut query, &columns, 1);
    let projection: Vec<_> = (0..k).filter(|_| query.flip()).collect();
    let ordinal = projection.is_empty() || query.pick(3) != 0;
    let limit = [None, None, None, Some(0), Some(1), Some(n / 2), Some(n + 1)][query.pick(7)];
    let pct = schedule.pick(4) != 0;
    let mut change_points: Vec<_> = (0..schedule.pick(4)).map(|_| schedule.pick(256)).collect();
    change_points.sort_unstable();
    Case {
        version: VERSION,
        seed,
        columns,
        plan,
        predicate,
        float_order: [
            FloatOrder::TotalOrder,
            FloatOrder::ZerosEqual,
            FloatOrder::Canonical,
            FloatOrder::Ieee754,
        ][query.pick(4)],
        ordinal,
        projection,
        direction: [Direction::Forward, Direction::Reverse, Direction::Unordered][query.pick(3)],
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
        },
        contract: Contract::Success,
        control: Control::Clean,
    }
}

/// A single-leaf `score`, `payload` table that any file format can hold.
#[allow(dead_code, reason = "used by scandal-datafusion generated_formats")]
pub fn flat(seed: u64) -> Case {
    let mut d = Choices(seed ^ 0x666c_6174);
    let n = 96 + d.pick(161);
    let shuffled = d.flip();
    let mut scores: Vec<_> = (0..n).collect();
    for i in (1..n).rev() {
        scores.swap(i, d.pick(i + 1));
    }
    let mut int =
        |p: usize, v: usize| (d.pick(p) != 0).then(|| Value::I32(i32::try_from(v).expect("small")));
    let score = (0..n)
        .map(|i| int(6, if shuffled { scores[i] } else { i % 7 }))
        .collect();
    let payload = (0..n).map(|i| int(5, i % 11)).collect();
    let mut c = case(seed);
    c.columns = vec![
        Column {
            ty: Type::I32,
            values: score,
        },
        Column {
            ty: Type::I32,
            values: payload,
        },
    ];
    c.plan = Node::leaf(n);
    c.predicate = Predicate::Cmp(0, Op::Lt, Value::I32(4));
    c.projection = vec![1];
    c
}

pub fn variants(c: &Case) -> Vec<(&'static str, Case)> {
    let n = c.rows();
    let mut reference = c.clone();
    reference.plan = Node::leaf(n);
    reference.merge = 0;
    reference.materialization = Materialization::Adaptive;
    reference.schedule = Schedule::default();
    reference.workers = 1;
    reference.reads = 1;
    let mut neighbor = c.clone();
    let change = match c.seed % 7 {
        0 if n > 0 => {
            neighbor.plan = Node::Zoned {
                zones: vec![n.div_ceil(2)].into_iter().filter(|&z| z < n).collect(),
                child: Box::new(c.plan.clone()),
            };
            "evidence"
        }
        1 => {
            let fields = c.columns.len() + 1;
            neighbor.plan = c.plan.clone().map_leaves(&mut |dict| {
                dict.resize(fields, false);
                dict.iter_mut().for_each(|d| *d = !*d);
            });
            "dictionary"
        }
        2 => {
            neighbor.merge = if c.merge == 0 { 65536 } else { 0 };
            "coalescing"
        }
        3 => {
            neighbor.schedule.handoff = !c.schedule.handoff;
            "handoff"
        }
        5 => {
            neighbor.schedule.offload = !c.schedule.offload;
            "offload"
        }
        4 => {
            neighbor.plan = Node::Lazy {
                opaque: c.seed.is_multiple_of(2),
                child: Box::new(c.plan.clone()),
            };
            "lazy"
        }
        _ => {
            neighbor.materialization = match c.materialization {
                Materialization::Eager => Materialization::Late,
                _ => Materialization::Eager,
            };
            "materialization"
        }
    };
    let mut cases = vec![
        ("reference", reference),
        (change, neighbor),
        ("generated", c.clone()),
    ];
    // Force a physical input, even for an originally empty answer due to
    // pruning, LIMIT or deletes. Cancellation is a separate partial contract.
    if c.seed.is_multiple_of(8) && n > 0 {
        let mut cancel = c.clone();
        cancel.limit = None;
        cancel.plan = Node::leaf(n);
        cancel.contract = Contract::CancelAfterIssue;
        cases.push(("cancel", cancel));
    }
    cases
}

impl Node {
    /// Apply `f` to the dictionary flags of every leaf, one per field.
    fn map_leaves(self, f: &mut dyn FnMut(&mut Vec<bool>)) -> Self {
        let boxed =
            |child: Box<Self>, f: &mut dyn FnMut(&mut Vec<bool>)| Box::new(child.map_leaves(f));
        match self {
            Self::Columns {
                rows,
                cuts,
                mut dict,
            } => {
                f(&mut dict);
                Self::Columns { rows, cuts, dict }
            }
            Self::Partitions(children) => {
                Self::Partitions(children.into_iter().map(|c| c.map_leaves(f)).collect())
            }
            Self::Zoned { zones, child } => Self::Zoned {
                zones,
                child: boxed(child, f),
            },
            Self::Selected {
                include,
                rows,
                child,
            } => Self::Selected {
                include,
                rows,
                child: boxed(child, f),
            },
            Self::Deleted { rows, child } => Self::Deleted {
                rows,
                child: boxed(child, f),
            },
            Self::Lazy { opaque, child } => Self::Lazy {
                opaque,
                child: boxed(child, f),
            },
            Self::Empty => Self::Empty,
        }
    }
}
