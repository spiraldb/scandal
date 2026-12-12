//! Conservative endpoints shared by ordered lookup and merge.

use std::cmp::Ordering;
use std::ops::Range;

use super::{NullsOrder, ProbeKey, SortOrder};

/// Inclusive `[min, max]` key bounds for a physical zone (or `NullOnly` when `null_count == rows`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ZoneKeySpan<K> {
    /// Every row in this zone is `NULL`.
    NullOnly,
    /// All non-null keys lie in `min..=max`. With `has_nulls`, any number of nulls is possible.
    Bounded { min: K, max: K, has_nulls: bool },
}

impl<K: ProbeKey> ZoneKeySpan<K> {
    /// Whether a zone with this span may hold one of `keys`, sorted under `order`. Nulls count
    /// only under `IS NOT DISTINCT FROM` (`order.null_eq`), and then conservatively.
    #[must_use]
    pub fn may_hold_any(&self, keys: &[K], order: SortOrder) -> bool {
        match self {
            Self::NullOnly => order.null_eq,
            Self::Bounded {
                min,
                max,
                has_nulls,
            } => {
                if *has_nulls && order.null_eq {
                    return true;
                }
                let first = keys.partition_point(|key| key.upper_before(min, order));
                keys.get(first)
                    .is_some_and(|key| !max.upper_before(key, order))
            }
        }
    }

    /// Merge replaces the natural row ranges, so its spans must partition the run.
    #[must_use]
    pub fn covers(spans: &[(Range<u64>, Self)], row_count: u64, order: SortOrder) -> bool {
        Self::valid_ranges(spans, row_count, order, false)
    }

    /// A physical probe can also use sparse metadata. Reject contradictory
    /// bounds, but allow conservative intervals to overlap or nest.
    pub(crate) fn valid_ranges(
        spans: &[(Range<u64>, Self)],
        row_count: u64,
        order: SortOrder,
        sparse: bool,
    ) -> bool {
        let mut next = 0;
        let mut floor = Endpoint::First;
        for (range, span) in spans {
            if range.start < next
                || (!sparse && range.start != next)
                || range.is_empty()
                || range.end > row_count
            {
                return false;
            }
            if let Self::Bounded { min, max, .. } = span
                && max.upper_before(min, order)
            {
                return false;
            }
            let lower = span.lower(order);
            if floor.compare(&lower, |a, b| a.cmp_lower(b, order)).is_lt() {
                floor = lower;
            }
            if span.upper(order).before(&floor, order) {
                return false;
            }
            next = range.end;
        }
        sparse || next == row_count
    }

    pub(crate) fn lower(&self, order: SortOrder) -> Endpoint<&K> {
        match self {
            Self::NullOnly => Endpoint::null(order),
            Self::Bounded {
                has_nulls: true, ..
            } if order.nulls == NullsOrder::First => Endpoint::First,
            Self::Bounded { min, .. } => Endpoint::Key(min),
        }
    }

    pub(crate) fn upper(&self, order: SortOrder) -> Endpoint<&K> {
        match self {
            Self::NullOnly => Endpoint::null(order),
            Self::Bounded {
                has_nulls: true, ..
            } if order.nulls == NullsOrder::Last => Endpoint::Last,
            Self::Bounded { max, .. } => Endpoint::Key(max),
        }
    }

    /// Least enclosing span in physical order, including any leading-key nulls.
    pub fn extend(&mut self, other: &Self, order: SortOrder) {
        match (&mut *self, other) {
            (Self::NullOnly, Self::NullOnly) => {}
            (Self::NullOnly, Self::Bounded { min, max, .. }) => {
                *self = Self::Bounded {
                    min: min.clone(),
                    max: max.clone(),
                    has_nulls: true,
                };
            }
            (Self::Bounded { has_nulls, .. }, Self::NullOnly) => *has_nulls = true,
            (
                Self::Bounded {
                    min,
                    max,
                    has_nulls,
                },
                Self::Bounded {
                    min: lo,
                    max: hi,
                    has_nulls: nullable,
                },
            ) => {
                if lo.cmp_lower(min, order).is_lt() {
                    min.clone_from(lo);
                }
                if hi.cmp_upper(max, order).is_gt() {
                    max.clone_from(hi);
                }
                *has_nulls |= nullable;
            }
        }
    }
}

/// A possible null occupies an extreme of the physical ordering.
/// Missing evidence spans both extremes. An exhausted run has no endpoint.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Endpoint<K> {
    First,
    Key(K),
    Last,
}

impl<K> Endpoint<K> {
    fn null(order: SortOrder) -> Self {
        match order.nulls {
            NullsOrder::First => Self::First,
            NullsOrder::Last => Self::Last,
        }
    }

    pub(crate) fn compare(&self, other: &Self, keys: impl FnOnce(&K, &K) -> Ordering) -> Ordering {
        match (self, other) {
            (Self::First, Self::First) | (Self::Last, Self::Last) => Ordering::Equal,
            (Self::First, _) | (_, Self::Last) => Ordering::Less,
            (Self::Last, _) | (_, Self::First) => Ordering::Greater,
            (Self::Key(a), Self::Key(b)) => keys(a, b),
        }
    }

    #[cfg(feature = "merge")]
    pub(crate) fn as_ref(&self) -> Endpoint<&K> {
        match self {
            Self::First => Endpoint::First,
            Self::Last => Endpoint::Last,
            Self::Key(key) => Endpoint::Key(key),
        }
    }
}

impl<K: ProbeKey> Endpoint<&K> {
    #[cfg(feature = "merge")]
    pub(crate) fn cloned(self) -> Endpoint<K> {
        match self {
            Self::First => Endpoint::First,
            Self::Last => Endpoint::Last,
            Self::Key(key) => Endpoint::Key(key.clone()),
        }
    }

    pub(crate) fn before(&self, lower: &Self, order: SortOrder) -> bool {
        match (self, lower) {
            (Self::Key(a), Self::Key(b)) => a.upper_before(b, order),
            (Self::First, Self::Key(_) | Self::Last) | (Self::Key(_), Self::Last) => true,
            _ => false,
        }
    }
}
