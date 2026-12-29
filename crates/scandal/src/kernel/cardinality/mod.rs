//! Planning cardinality in live rows. These estimates never authorize pruning,
//! change a physical row domain or consume execution-time selectivity samples.

mod distinct;
mod facts;
mod group_by;
mod ranges;

pub use distinct::ScanEstimate;
pub use facts::ColumnFacts;
pub use group_by::AtomicGroupByCardinalityPolicy;
#[cfg(test)]
pub use group_by::{GroupByCardinalityConfig, GroupByCardinalityPolicy};
pub(crate) use ranges::Selection;

/// Live rows in the relation exposed to a query optimizer. Only an exact
/// count can also be used as an upper bound.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cardinality {
    /// The complete relation has this many rows.
    Exact(u64),
    /// A planning estimate. Even a very selective filter can produce rows.
    Estimate(u64),
}

impl From<u64> for Cardinality {
    /// A host-supplied row hint carries no proof of exactness.
    fn from(rows: u64) -> Self {
        Self::Estimate(rows)
    }
}

impl Cardinality {
    /// The count or planning hint, including zero for an unknown extent.
    #[must_use]
    pub const fn rows(self) -> u64 {
        match self {
            Self::Exact(n) | Self::Estimate(n) => n,
        }
    }

    /// Only a count of the live relation can justify an exact answer.
    #[must_use]
    pub const fn exact_rows(self) -> Option<u64> {
        match self {
            Self::Exact(n) => Some(n),
            Self::Estimate(_) => None,
        }
    }

    /// Combine disjoint inputs. Overflow cannot yield an exact answer.
    #[must_use]
    pub fn concat(self, other: Self) -> Self {
        if let (Self::Exact(a), Self::Exact(b)) = (self, other)
            && let Some(n) = a.checked_add(b)
        {
            return Self::Exact(n);
        }
        Self::Estimate(self.rows().saturating_add(other.rows()))
    }

    /// Extrapolate a representative input without discovering siblings.
    /// A zero count of siblings supplied by a pathless host means one root.
    #[must_use]
    pub fn extrapolate(self, inputs: u64) -> Self {
        if inputs <= 1 {
            self
        } else {
            Self::Estimate(self.rows().max(1).saturating_mul(inputs))
        }
    }
}

// Planning prior for a predicate without a usable domain or distribution.
pub(crate) fn unknown(rows: u64) -> u64 {
    rows.div_ceil(5)
}

#[cfg(test)]
mod tests;
