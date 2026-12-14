//! A resolved case is independent of the generator and of engine identities.
//! Source ordinals are the positions in rows. All cuts are file-relative.

use serde::{Deserialize, Serialize};

pub const VERSION: u32 = 1;
pub const MAX_EVENTS: usize = 32_768;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub version: u32,
    pub seed: u64,
    pub rows: Vec<Row>,
    pub deletes: Vec<usize>,
    pub predicate: Predicate,
    pub ordinal: bool,
    pub direction: Direction,
    pub limit: Option<usize>,
    pub layout: Layout,
    pub workers: usize,
    pub reads: usize,
    pub schedule: Schedule,
    pub contract: Contract,
    pub control: Control,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Row {
    pub score: Option<i32>,
    pub payload: Option<i32>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Predicate {
    Less(i32),
    PayloadLess(i32),
    AtLeast(i32),
    IsNull,
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Direction {
    Forward,
    Reverse,
    Unordered,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Layout {
    pub partitions: Vec<usize>,
    pub scores: Vec<usize>,
    pub payloads: Vec<usize>,
    pub zones: Vec<usize>,
    pub evidence: bool,
    #[serde(default)]
    pub lookup: Lookup,
    pub dictionary: bool,
    pub merge: usize,
    pub materialization: Materialization,
}

/// An independent index on score, local to each physical partition.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Lookup {
    #[default]
    Absent,
    Decline,
    Candidates,
    Exact,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub enum Materialization {
    #[default]
    Adaptive,
    Eager,
    Late,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    pub random_steps: usize,
    pub newest_first: bool,
    pub handoff: bool,
    pub late_registration: bool,
    #[serde(default)]
    pub offload: bool,
    /// Exclude ordinals below this bound while the first read is in flight.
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Output {
    pub ordinal: Option<u32>,
    pub payload: Option<i32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    InvalidCase,
    Divergence,
    Engine,
    Answer,
    StaleGeneration,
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
    pub fn validate(&self) -> Check<()> {
        let invalid = |reason| Finding::new(Kind::InvalidCase, reason);
        if self.version != VERSION {
            return Err(invalid("unknown execution case version"));
        }
        if self.schedule.tighten.is_some() && (!self.ordinal || self.contract != Contract::Success)
        {
            return Err(invalid("tightening requires a successful ordinal scan"));
        }
        if self.control == Control::StaleGeneration && self.schedule.tighten.is_none() {
            return Err(invalid("stale generation requires tightening"));
        }
        if self.rows.len() > 1024
            || !(1..=8).contains(&self.workers)
            || !(1..=16).contains(&self.reads)
            || self.layout.merge > 65536
            || self.schedule.random_steps > 256
            || self.limit.is_some_and(|n| n > 2048)
        {
            return Err(invalid(
                "row, worker, read, merge, prefix or limit cap exceeded",
            ));
        }
        let mut stack = vec![(&self.predicate, 1)];
        while let Some((predicate, depth)) = stack.pop() {
            if depth > 4 {
                return Err(invalid("predicate nesting exceeds 4"));
            }
            if let Predicate::And(a, b) | Predicate::Or(a, b) = predicate {
                stack.extend([(a.as_ref(), depth + 1), (b.as_ref(), depth + 1)]);
            }
        }
        let l = &self.layout;
        for (cuts, max, first) in [
            (&l.partitions, 7, 1),
            (&l.scores, 31, 1),
            (&l.payloads, 31, 1),
            (&l.zones, 63, 1),
            (&self.deletes, 1024, 0),
        ] {
            if cuts.len() > max
                || cuts.iter().any(|&c| c < first || c >= self.rows.len())
                || cuts.windows(2).any(|p| p[0] >= p[1])
            {
                return Err(invalid("invalid cuts or delete ordinals"));
            }
        }
        Ok(())
    }
}
