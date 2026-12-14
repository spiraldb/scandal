//! A resolved case is independent of the generator and of engine identities.
//! The table holds every physical row. The plan tree partitions those rows in
//! order. Selection, delete, cut and zone positions are relative to the node
//! they belong to. Output ordinals are absolute table positions.

use std::cmp::Ordering;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

mod check;
mod plan;

pub use check::{Check, Finding, Kind, Output};
pub use plan::{Node, Op, Predicate};

pub const VERSION: u32 = 6;
pub const MAX_EVENTS: usize = 32_768;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub version: u32,
    pub seed: u64,
    pub columns: Vec<Column>,
    pub plan: Node,
    /// Secondary index provided independently by each physical leaf.
    #[serde(default)]
    pub lookup: Lookup,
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
    /// The ordinal is the engine's row address (`vortex.row_idx`) instead of
    /// the stored id. Both are the absolute table position.
    #[serde(default)]
    pub address: bool,
    /// Partition the plan with the engine's splitter into at most this many
    /// splits and run each as its own scan, in split order.
    #[serde(default)]
    pub split: Option<usize>,
    /// Replace row output with one answer per measure.
    #[serde(default)]
    pub aggregate: Option<Aggregate>,
    /// Fail about one in this many issued reads with an I/O error.
    #[serde(default)]
    pub faults: Option<u32>,
    #[serde(default)]
    pub budget: Budget,
    /// Run the whole case a second time on the same scheduler and plans.
    #[serde(default)]
    pub reuse: bool,
    /// Drive a probe or merge over the plan instead of a scan. Ignores the
    /// predicate; always returns ordinals with the projection.
    #[serde(default)]
    pub operator: Option<Operator>,
}

/// Answer available for the indexed conjunct.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Lookup {
    #[default]
    Absent,
    Decline,
    Candidates,
    Exact,
}

/// The engine's `SortOrder` over one key column. Data the operator needs
/// sorted is stored sorted by this order (see `operation::key_cmp`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyOrder {
    pub descending: bool,
    pub nulls_first: bool,
    pub nan_eq: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Probe {
    /// `SortedProbe`: semi-join, or anti-join complement; key-ordered or not.
    Sorted { exclude: bool, ordered: bool },
    /// `RandomProbe` scalar key waves, with the sort order as primary key.
    Keys { primary: bool },
    /// `RandomProbe` global row ids, the `I32` keys.
    Rows,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Operator {
    /// Push `keys` in waves of `wave`, sorted by `order` for a sorted probe.
    Probe {
        kind: Probe,
        column: usize,
        order: KeyOrder,
        keys: Vec<Value>,
        wave: usize,
    },
    /// Merge the root partitions, each sorted by `column`, oldest first.
    Merge {
        column: usize,
        order: KeyOrder,
        /// `LastWriteWins` instead of `KeepAll`.
        newest: bool,
        /// Exact key spans over this many equal zones of each run.
        zones: usize,
    },
}

/// Host memory: the scheduler's in-flight byte window and, when bounded, a
/// segment budget whose host accountant refuses to grow past the same size.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Budget {
    #[default]
    Unlimited,
    Bytes(usize),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Aggregate {
    pub measures: Vec<Measure>,
    /// vortex `NumericalAggregateOpts::skip_nans` for COUNT, MIN, MAX and SUM.
    pub skip_nans: bool,
    /// Float MIN and MAX through the host `TotalOrderFloatExtremum`
    /// (DataFusion, DuckDB) instead of vortex `Min` and `Max`.
    pub total_order: bool,
    pub int_sum: IntSum,
    /// The host accepts any merge order (`with_reorderable_aggregates`).
    pub reorderable: bool,
    /// Without a filter, exact zone statistics may answer whole subtrees.
    pub filtered: bool,
    /// Stream one-row partial states of at most this many input rows each.
    pub partials: Option<usize>,
}

/// Integer SUM arithmetic: vortex `SumV2` (checked i64) or the host
/// `IntegerSum` (DataFusion wraps modulo 2^64, DuckDB sums into i128).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum IntSum {
    Checked,
    Wrapping,
    Wide,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Measure {
    CountStar,
    Count(usize),
    Min(usize),
    Max(usize),
    Sum(usize),
}

impl Measure {
    pub fn column(self) -> Option<usize> {
        match self {
            Self::CountStar => None,
            Self::Count(c) | Self::Min(c) | Self::Max(c) | Self::Sum(c) => Some(c),
        }
    }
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
    /// Exclude stored ordinals below this bound during the first read.
    #[serde(default)]
    pub tighten: Option<u32>,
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
    StaleGeneration,
    HoldCredit,
}
