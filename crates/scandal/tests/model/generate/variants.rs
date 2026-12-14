//! Fixed-shape cases and the variants derived from each generated case.

use super::super::{
    Budget, Case, Column, Contract, Materialization, Node, Op, Operator, Predicate, Probe,
    Schedule, Type, Value,
};
use super::{Choices, case};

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
    c.split = None;
    c.aggregate = None;
    c.operator = None;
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
    if let Some(op) = &mut neighbor.operator {
        // Sorted and random probes of the same keys, or a merge with zones.
        let change = match op {
            Operator::Probe {
                kind, keys, order, ..
            } => {
                keys.sort_by(|a, b| super::super::oracle::key_cmp(*order, Some(a), Some(b)));
                *kind = match *kind {
                    Probe::Sorted { ordered, .. } => Probe::Keys { primary: ordered },
                    Probe::Keys { primary } => Probe::Sorted {
                        exclude: false,
                        ordered: primary,
                    },
                    Probe::Rows => Probe::Rows,
                };
                "probe:kind"
            }
            Operator::Merge { .. } => {
                neighbor.plan = c.plan.clone().runs(|run| match run.rows() {
                    0 => run,
                    _ => Node::Zoned {
                        zones: vec![],
                        child: Box::new(run),
                    },
                });
                "merge:zoned"
            }
        };
        reference.plan = c.plan.clone().runs(|run| Node::leaf(run.rows()));
        return vec![
            ("reference", reference),
            (change, neighbor),
            ("generated", c.clone()),
        ];
    }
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
        6 if c.split.is_some() => {
            neighbor.split = c.split.map(|s| s % 8 + 1);
            "splits"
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
        cancel.split = None;
        // COUNT(*) and metadata answers may never need input.
        cancel.aggregate = None;
        // Cancellation needs an issued read, not a refused or failed one.
        (cancel.budget, cancel.faults) = (Budget::Unlimited, None);
        cases.push(("cancel", cancel));
    }
    cases
}

impl Node {
    /// Replace each merge run, or the whole plan of a probe.
    fn runs(self, mut f: impl FnMut(Self) -> Self) -> Self {
        match self {
            Self::Partitions(runs) => Self::Partitions(runs.into_iter().map(f).collect()),
            plan => f(plan),
        }
    }

    /// The same layout without query selections or stored deletes.
    pub(super) fn unrestricted(self) -> Self {
        match self {
            Self::Selected { child, .. } | Self::Deleted { child, .. } => child.unrestricted(),
            Self::Partitions(parts) => {
                Self::Partitions(parts.into_iter().map(Self::unrestricted).collect())
            }
            Self::Zoned { zones, child } => Self::Zoned {
                zones,
                child: Box::new(child.unrestricted()),
            },
            Self::Lazy { opaque, child } => Self::Lazy {
                opaque,
                child: Box::new(child.unrestricted()),
            },
            leaf => leaf,
        }
    }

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
