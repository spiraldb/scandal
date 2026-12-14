//! Outputs, findings and case validation.

use serde::{Deserialize, Serialize};

use super::{Budget, Case, Contract, Control, Measure, Predicate, Type, VERSION, Value};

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
    pub fn rows(&self) -> usize {
        self.columns.first().map_or(0, |c| c.values.len())
    }

    /// Does the query locate rows by physical position?
    pub fn positional(&self) -> bool {
        self.address
            || self.direction != super::Direction::Unordered
            || self.split.is_some()
            || self.operator.is_some()
    }

    pub fn validate(&self) -> Check<()> {
        let invalid = |reason| Finding::new(Kind::InvalidCase, reason);
        if self.version != VERSION {
            return Err(invalid("unknown execution case version"));
        }
        let (n, k) = (self.rows(), self.columns.len());
        // Tighten once before any read completes. There must be just one
        // pass and a row answer with ordinals to check at each publication.
        if self.schedule.tighten.is_some()
            && (!self.ordinal
                || self.contract != Contract::Success
                || self.aggregate.is_some()
                || self.operator.is_some()
                || self.split.is_some()
                || self.reuse
                || self.faults.is_some()
                || self.budget != Budget::Unlimited
                || n == 0
                || self.limit == Some(0))
        {
            return Err(invalid(
                "tightening requires a single successful ordinal scan",
            ));
        }
        if self.control == Control::StaleGeneration && self.schedule.tighten.is_none() {
            return Err(invalid("stale generation requires tightening"));
        }
        if n > 1024
            || !(1..=6).contains(&k)
            || !(1..=8).contains(&self.workers)
            || !(1..=16).contains(&self.reads)
            || self.merge > 65536
            || self.schedule.change_points.len() > 8
            || self.limit.is_some_and(|n| n > 2048)
            || self.faults.is_some_and(|n| n < 2)
            || self.budget == Budget::Bytes(0)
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
        if let Some(a) = &self.aggregate
            && (!(1..=6).contains(&a.measures.len())
                || a.partials == Some(0)
                || a.measures.iter().any(|m| match (m, m.column()) {
                    (_, Some(c)) if c >= k => true,
                    (Measure::Sum(c), _) => self.columns[*c].ty == Type::Utf8,
                    _ => false,
                }))
        {
            return Err(invalid("invalid aggregate measures"));
        }
        // Splits have no per-split LIMIT, and need ordinals to attribute rows.
        let rows_out = self.aggregate.is_none();
        if self.split.is_some_and(|s| !(1..=8).contains(&s))
            || (self.split.is_some() || !rows_out) && self.limit.is_some()
            || self.split.is_some() && rows_out && !self.ordinal
        {
            return Err(invalid("split count, LIMIT or ordinal unsupported"));
        }
        if self.plan.rows() != n {
            return Err(invalid("plan extent differs from the table"));
        }
        self.plan.validate(k + 1, 1).map_err(invalid)?;
        if self.plan.clone().settle_estimates(self.positional()) {
            return Err(invalid("estimated extent where rows need positions"));
        }
        if self.projection.windows(2).any(|p| p[0] >= p[1])
            || self.projection.last().is_some_and(|&i| i >= k)
            || (self.projection.is_empty() && !self.ordinal)
        {
            return Err(invalid("invalid or empty projection"));
        }
        use super::Operator::{Merge, Probe};
        let bad_op = match &self.operator {
            None => false,
            Some(Probe { column, .. } | Merge { column, .. }) if *column >= k => true,
            Some(Probe {
                kind,
                column,
                keys,
                wave,
                ..
            }) => {
                let ty =
                    [self.columns[*column].ty, Type::I32][usize::from(*kind == super::Probe::Rows)];
                !(1..=8).contains(wave) || keys.len() > 16 || keys.iter().any(|v| v.ty() != ty)
            }
            Some(Merge { zones, .. }) => {
                *zones > 8 || !matches!(self.plan, super::Node::Partitions(_))
            }
        };
        let fixed = !self.ordinal || self.address || self.split.is_some() || self.limit.is_some();
        if self.operator.is_some() && (bad_op || fixed || !rows_out) {
            return Err(invalid("invalid probe or merge"));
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
