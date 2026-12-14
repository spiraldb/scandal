//! A resolved case is independent of the generator and of engine identities.
//! The table holds every physical row. The plan tree partitions those rows in
//! order. Selection, delete, cut and zone positions are relative to the node
//! they belong to. Output ordinals are absolute table positions.

use std::cmp::Ordering;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

pub const VERSION: u32 = 3;
pub const MAX_EVENTS: usize = 32_768;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub version: u32,
    pub seed: u64,
    pub columns: Vec<Column>,
    pub plan: Node,
    pub predicate: Predicate,
    /// How the host compares floats in the predicate (see `oracle::compare`).
    pub float_order: FloatOrder,
    pub ordinal: bool,
    /// Sorted, distinct column indices returned after the optional ordinal.
    pub projection: Vec<usize>,
    pub direction: Direction,
    pub limit: Option<usize>,
    pub merge: usize,
    pub materialization: Materialization,
    pub workers: usize,
    pub reads: usize,
    pub schedule: Schedule,
    pub contract: Contract,
    pub control: Control,
}

/// Mirrors vortex `FloatOrder`: the float comparison a host engine uses.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FloatOrder {
    TotalOrder,
    ZerosEqual,
    Canonical,
    Ieee754,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Type {
    I32,
    F64,
    Utf8,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Column {
    pub ty: Type,
    pub values: Vec<Option<Value>>,
}

/// Ordered and compared like the engine's default comparison (see `oracle`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Value {
    I32(i32),
    F64(Float),
    Utf8(String),
}

/// Bitwise equality and `total_cmp` order. JSON keeps infinities and -0, and
/// spells NaN as `nan:` plus its hex bit pattern to keep sign and payload.
#[derive(Clone, Copy, Debug)]
pub struct Float(pub f64);

impl PartialEq for Float {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}
impl Eq for Float {}
impl PartialOrd for Float {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Float {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}
impl Serialize for Float {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        if self.0.is_nan() {
            s.serialize_str(&format!("nan:{:016x}", self.0.to_bits()))
        } else {
            s.serialize_str(&self.0.to_string())
        }
    }
}
impl<'de> Deserialize<'de> for Float {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let text = String::deserialize(d)?;
        let parsed = match text.strip_prefix("nan:") {
            Some(bits) => u64::from_str_radix(bits, 16).ok().map(f64::from_bits),
            None => text.parse().ok(),
        };
        parsed
            .map(Self)
            .ok_or_else(|| serde::de::Error::custom(format!("invalid float {text}")))
    }
}

impl Value {
    pub fn ty(&self) -> Type {
        match self {
            Self::I32(_) => Type::I32,
            Self::F64(_) => Type::F64,
            Self::Utf8(_) => Type::Utf8,
        }
    }
}

/// A plan over consecutive table rows. `rows()` is its physical extent.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Node {
    /// Page cuts and dictionaries per field: field 0 is the ordinal and
    /// field i + 1 is column i. Missing entries mean one plain page.
    Columns {
        rows: usize,
        #[serde(default)]
        cuts: Vec<Vec<usize>>,
        #[serde(default)]
        dict: Vec<bool>,
    },
    Partitions(Vec<Node>),
    Empty,
    /// Exact resident statistics for every column over nonempty zones.
    Zoned {
        zones: Vec<usize>,
        child: Box<Node>,
    },
    /// A query restriction. `include` keeps exactly `rows`, otherwise drops them.
    Selected {
        include: bool,
        rows: Vec<usize>,
        child: Box<Node>,
    },
    /// Stored deletes over the child's physical rows.
    Deleted {
        rows: Vec<usize>,
        child: Box<Node>,
    },
    /// Expands to the child after reading a separate footer extent.
    Lazy {
        opaque: bool,
        child: Box<Node>,
    },
}

impl Node {
    pub fn leaf(rows: usize) -> Self {
        Self::Columns {
            rows,
            cuts: vec![],
            dict: vec![],
        }
    }

    pub fn rows(&self) -> usize {
        match self {
            Self::Columns { rows, .. } => *rows,
            Self::Partitions(children) => children.iter().map(Self::rows).sum(),
            Self::Empty => 0,
            Self::Zoned { child, .. }
            | Self::Selected { child, .. }
            | Self::Deleted { child, .. }
            | Self::Lazy { child, .. } => child.rows(),
        }
    }

    pub fn children(&self) -> Vec<&Self> {
        match self {
            Self::Partitions(children) => children.iter().collect(),
            Self::Zoned { child, .. }
            | Self::Selected { child, .. }
            | Self::Deleted { child, .. }
            | Self::Lazy { child, .. } => vec![child],
            Self::Columns { .. } | Self::Empty => vec![],
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Self::Columns { .. } => "columns",
            Self::Partitions(_) => "partitions",
            Self::Empty => "empty",
            Self::Zoned { .. } => "zoned",
            Self::Selected { .. } => "selected",
            Self::Deleted { .. } => "deleted",
            Self::Lazy { .. } => "lazy",
        }
    }

    fn validate(&self, fields: usize, depth: usize) -> Result<(), &'static str> {
        // Page cuts may repeat (empty pages). Zones and row lists may not.
        let sorted = |v: &[usize], end: usize, strict: bool| {
            v.windows(2)
                .all(|p| if strict { p[0] < p[1] } else { p[0] <= p[1] })
                && v.last().is_none_or(|&x| x < end || (!strict && x == end))
        };
        if depth > 6 {
            return Err("plan nesting exceeds 6");
        }
        let rows = self.rows();
        let ok = match self {
            Self::Columns { cuts, dict, .. } => {
                cuts.len() <= fields
                    && dict.len() <= fields
                    && cuts.iter().all(|c| c.len() <= 32 && sorted(c, rows, false))
            }
            Self::Partitions(children) => (1..=8).contains(&children.len()),
            Self::Empty | Self::Lazy { .. } => true,
            Self::Zoned { zones, .. } => {
                rows > 0
                    && zones.len() < 64
                    && zones.first() != Some(&0)
                    && sorted(zones, rows, true)
            }
            Self::Selected { rows: r, .. } | Self::Deleted { rows: r, .. } => sorted(r, rows, true),
        };
        if !ok {
            return Err("invalid cuts, zones, row list or partitions");
        }
        self.children()
            .into_iter()
            .try_for_each(|c| c.validate(fields, depth + 1))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Op {
    Lt,
    Le,
    Eq,
    Ne,
    Ge,
    Gt,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Predicate {
    Cmp(usize, Op, Value),
    IsNull(usize),
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
    Not(Box<Self>),
}

impl Predicate {
    pub fn children(&self) -> Vec<&Self> {
        match self {
            Self::And(a, b) | Self::Or(a, b) => vec![a, b],
            Self::Not(a) => vec![a],
            Self::Cmp(..) | Self::IsNull(_) => vec![],
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Direction {
    Forward,
    Reverse,
    Unordered,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub enum Materialization {
    #[default]
    Adaptive,
    Eager,
    Late,
}

/// `pct` replaces the fixed policy for the whole run with random priorities
/// per actor, read and task. The chosen entity is demoted at each change
/// point and whenever a worker yields.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    #[serde(default)]
    pub pct: bool,
    #[serde(default)]
    pub change_points: Vec<usize>,
    pub newest_first: bool,
    pub handoff: bool,
    pub late_registration: bool,
    #[serde(default)]
    pub offload: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Contract {
    Success,
    CancelAfterIssue,
}

/// Only test fixtures request a deliberately faulty host or comparator.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Control {
    Clean,
    WrongPayload,
    SuppressWake,
    ExtraByte,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Output {
    pub ordinal: Option<u32>,
    pub values: Vec<Option<Value>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    InvalidCase,
    Divergence,
    Engine,
    Answer,
    Conservation,
    Stalled,
    StepLimit,
    Harness,
    Panic,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Finding {
    pub kind: Kind,
    pub detail: String,
}

pub type Check<T> = Result<T, Finding>;

impl Finding {
    pub fn new(kind: Kind, detail: impl Into<String>) -> Self {
        Self {
            kind,
            detail: detail.into(),
        }
    }
}

impl Case {
    pub fn rows(&self) -> usize {
        self.columns.first().map_or(0, |c| c.values.len())
    }

    pub fn validate(&self) -> Check<()> {
        let invalid = |reason| Finding::new(Kind::InvalidCase, reason);
        if self.version != VERSION {
            return Err(invalid("unknown execution case version"));
        }
        let (n, k) = (self.rows(), self.columns.len());
        if n > 1024
            || !(1..=6).contains(&k)
            || !(1..=8).contains(&self.workers)
            || !(1..=16).contains(&self.reads)
            || self.merge > 65536
            || self.schedule.change_points.len() > 8
            || self.limit.is_some_and(|n| n > 2048)
        {
            return Err(invalid(
                "row, column, worker, read, merge or limit cap exceeded",
            ));
        }
        if self
            .columns
            .iter()
            .any(|c| c.values.len() != n || c.values.iter().flatten().any(|v| v.ty() != c.ty))
        {
            return Err(invalid("ragged or mistyped column"));
        }
        if self.plan.rows() != n {
            return Err(invalid("plan extent differs from the table"));
        }
        self.plan.validate(k + 1, 1).map_err(invalid)?;
        if self.projection.windows(2).any(|p| p[0] >= p[1])
            || self.projection.last().is_some_and(|&i| i >= k)
            || (self.projection.is_empty() && !self.ordinal)
        {
            return Err(invalid("invalid or empty projection"));
        }
        let mut stack = vec![(&self.predicate, 1)];
        while let Some((predicate, depth)) = stack.pop() {
            let typed = match predicate {
                Predicate::Cmp(c, _, v) => self.columns.get(*c).is_some_and(|c| c.ty == v.ty()),
                Predicate::IsNull(c) => *c < k,
                _ => true,
            };
            if depth > 5 || !typed {
                return Err(invalid("predicate too deep or mistyped"));
            }
            stack.extend(predicate.children().into_iter().map(|p| (p, depth + 1)));
        }
        Ok(())
    }
}
