//! The plan tree and the predicate grammar over a case's table.

use serde::{Deserialize, Serialize};

use super::Value;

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
    /// Expands to the child after reading a separate footer extent. Before
    /// opening it reports `estimate` rows if set, else the exact extent.
    Lazy {
        opaque: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        estimate: Option<usize>,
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

    pub fn children_mut(&mut self) -> Vec<&mut Self> {
        match self {
            Self::Partitions(children) => children.iter_mut().collect(),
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

    /// Drop each estimate that a position-dependent ancestor or query would
    /// need to locate rows: an estimate, even zero, cannot locate a child.
    /// Returns whether any estimate was dropped.
    pub fn settle_estimates(&mut self, positional: bool) -> bool {
        let (positional, own) = match self {
            Self::Selected { .. } | Self::Deleted { .. } | Self::Zoned { .. } => (true, false),
            Self::Lazy { estimate, .. } => (positional, positional && estimate.take().is_some()),
            _ => (positional, false),
        };
        let mut dropped = own;
        for child in self.children_mut() {
            dropped |= child.settle_estimates(positional);
        }
        dropped
    }

    pub(super) fn validate(&self, fields: usize, depth: usize) -> Result<(), &'static str> {
        // Page cuts may repeat (empty pages). Zones and row lists may not.
        let sorted = |v: &[usize], end: usize, strict: bool| {
            v.windows(2)
                .all(|p| if strict { p[0] < p[1] } else { p[0] <= p[1] })
                && v.last().is_none_or(|&x| x < end || (!strict && x == end))
        };
        if depth > 8 {
            return Err("plan nesting exceeds 8");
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
    /// The fixture indexes the first conjunct when it is a signed integer
    /// range. The remaining conjuncts are always residual predicates.
    pub fn index_term(&self) -> Option<(&Self, usize, i32)> {
        match self {
            Self::And(left, _) => left.index_term(),
            Self::Cmp(column, Op::Lt, Value::I32(end)) => Some((self, *column, *end)),
            _ => None,
        }
    }

    pub fn children(&self) -> Vec<&Self> {
        match self {
            Self::And(a, b) | Self::Or(a, b) => vec![a, b],
            Self::Not(a) => vec![a],
            Self::Cmp(..) | Self::IsNull(_) => vec![],
        }
    }
}
