#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! D39. Selections use physical row numbers. Only lists() addresses a packed child.
//! No allocation depends on the value of a boundary.

use std::ops::Range;

pub use scandal_next_core::row_set::RowSet;
use vortex_mask::Mask;

mod facts;
mod resolved;
pub use facts::{Facts, Quantifier, Truth};

#[derive(Clone, Copy, Debug)]
pub enum Mapping<'a, T> {
    Offsets(&'a [T]),
    Views { offsets: &'a [T], sizes: &'a [T] },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Shape,
    ParentBounds,
    InvalidSpan(u64),
    CountOverflow,
}

/// For ordinary offsets each [a,b) needs [a,b]. Views need just the
/// parents themselves for both starts and sizes, as does validity.
pub fn boundaries(parents: &RowSet) -> Result<RowSet, Error> {
    let mut runs = parents.to_runs_vec();
    for run in &mut runs {
        run.end = run.end.checked_add(1).ok_or(Error::CountOverflow)?;
    }
    Ok(RowSet::from_ranges(runs))
}

/// The frontier supplies a maximum gap. Keep the exact selection for decode.
pub fn coalesce(rows: &RowSet, max_gap: u64) -> (RowSet, u64) {
    let mut runs: Vec<Range<u64>> = Vec::new();
    rows.visit_runs(|run| {
        if let Some(last) = runs.last_mut()
            && run.start - last.end <= max_gap
        {
            last.end = run.end;
        } else {
            runs.push(run);
        }
    });
    let merged = RowSet::from_ranges(runs);
    let extra = merged.len() - rows.len();
    (merged, extra)
}

/// Pass validity combined with all nullable ancestors.
pub fn is_null(valid: Option<&[bool]>, row: usize) -> Result<bool, Error> {
    match valid {
        Some(v) => v.get(row).map(|b| !b).ok_or(Error::ParentBounds),
        None => Ok(false),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Null,
    Empty,
    Elements,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct List {
    pub parent: u64,
    kind: Kind,
    elements: Range<u64>,
}

/// Null and empty-list row expansion mode for list expansion.
///
/// Matches both DuckDB `UNNEST` (`Drop`) and DataFusion 56's 3-way `NullHandling`
/// (`Drop`, `Preserve`, `PreserveAndExpandEmpty`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Policy {
    /// Drop both `NULL` lists (including `NULL` ancestor structs along `list_path`) and empty `[]`
    /// lists (`0` output rows).
    #[default]
    Drop,
    /// Emit `1` row with unnested element `= NULL` when the list (or an enclosing struct along
    /// `list_path`) is `NULL`, and `0` rows when the list is a valid empty `[]` list.
    PreserveNulls,
    /// Emit `1` row with unnested element `= NULL` for BOTH `NULL` lists and empty `[]` lists.
    PreserveNullsAndEmpty,
}

impl Policy {
    /// Returns `true` iff this mode is [`Self::Drop`].
    #[inline]
    #[must_use]
    pub const fn is_drop(self) -> bool {
        matches!(self, Self::Drop)
    }

    /// Returns `true` iff `NULL` lists emit a synthesized `NULL` element row.
    #[inline]
    #[must_use]
    pub const fn preserves_nulls(self) -> bool {
        !matches!(self, Self::Drop)
    }

    /// Returns `true` iff valid empty `[]` lists emit a synthesized `NULL` element row.
    #[inline]
    #[must_use]
    pub const fn expands_empty(self) -> bool {
        matches!(self, Self::PreserveNullsAndEmpty)
    }
}

impl List {
    /// Original kind, even after removing the last matching element.
    pub fn kind(&self) -> Kind {
        self.kind
    }

    pub fn elements(&self) -> Range<u64> {
        self.elements.clone()
    }

    pub fn length(&self) -> Option<u64> {
        (self.kind != Kind::Null).then(|| self.elements.end - self.elements.start)
    }

    /// Zero based. The host chooses how to handle an absent position.
    pub fn index(&self, position: u64) -> Option<u64> {
        (position < self.length()?).then(|| self.elements.start + position)
    }

    pub fn unnest_count(&self, policy: Policy, synthetic_passes: bool) -> u64 {
        match self.kind {
            Kind::Elements => self.elements.end - self.elements.start,
            Kind::Null => u64::from(synthetic_passes && policy.preserves_nulls()),
            Kind::Empty => u64::from(synthetic_passes && policy.expands_empty()),
        }
    }
}

pub struct Resolved<'a, T> {
    rows: RowSet,
    recipe: Recipe<'a, T>,
    filtered: bool,
}

enum Recipe<'a, T> {
    Dense {
        first: u64,
        offsets: &'a [T],
        valid: Option<&'a [bool]>,
    },
    Lists(Vec<List>),
}

impl<'a, T: Copy + TryInto<u64>> Mapping<'a, T> {
    fn len(self) -> Result<usize, Error> {
        match self {
            Self::Offsets(o) => o.len().checked_sub(1).ok_or(Error::Shape),
            Self::Views { offsets, sizes } if offsets.len() == sizes.len() => Ok(sizes.len()),
            Self::Views { .. } => Err(Error::Shape),
        }
    }

    /// Checked physical span for length and indexing without resolving a batch.
    pub fn list(self, i: usize, valid: Option<&[bool]>, child_len: u64) -> Result<List, Error> {
        if i >= self.len()? {
            return Err(Error::ParentBounds);
        }
        self.read(i, i as u64, is_null(valid, i)?, child_len, &mut 0)
    }

    fn read(
        self,
        i: usize,
        parent: u64,
        null: bool,
        limit: u64,
        previous: &mut u64,
    ) -> Result<List, Error> {
        let invalid = Error::InvalidSpan(parent);
        let index = |x: T| x.try_into().map_err(|_| invalid);
        let (start, end) = match self {
            Self::Offsets(o) => {
                let start = index(o[i])?;
                let end = index(o[i + 1])?;
                if start < *previous || end < start {
                    return Err(invalid);
                }
                *previous = end;
                (start, end)
            }
            Self::Views { offsets, sizes } => {
                // Neither an empty view nor a null one names an element.
                let size = if null { 0 } else { index(sizes[i])? };
                let start = if size == 0 { 0 } else { index(offsets[i])? };
                (start, start.checked_add(size).ok_or(invalid)?)
            }
        };
        if end > limit {
            return Err(invalid);
        }
        let kind = if null {
            Kind::Null
        } else if start == end {
            Kind::Empty
        } else {
            Kind::Elements
        };
        Ok(List {
            parent,
            kind,
            elements: start..if null { start } else { end },
        })
    }

    /// Full metadata buffers. Only selected boundaries are inspected.
    pub fn resolve(
        self,
        parents: &RowSet,
        valid: Option<&'a [bool]>,
        child_len: u64,
    ) -> Result<Resolved<'a, T>, Error> {
        let n = self.len()?;
        if valid.is_some_and(|v| v.len() != n) {
            return Err(Error::Shape);
        }
        if parents.bounds().is_some_and(|r| r.end > n as u64) {
            return Err(Error::ParentBounds);
        }
        self.build(parents, valid, child_len, false)
    }

    /// Buffers decoded only at boundaries(parents), or at parents for
    /// views and validity. Original row numbers survive the gather.
    pub fn resolve_packed(
        self,
        parents: &RowSet,
        valid: Option<&'a [bool]>,
        child_len: u64,
    ) -> Result<Resolved<'a, T>, Error> {
        let fits = match self {
            Self::Offsets(o) => boundaries(parents)?.len() == o.len() as u64,
            Self::Views { .. } => self.len()? as u64 == parents.len(),
        };
        if !fits || valid.is_some_and(|v| v.len() as u64 != parents.len()) {
            return Err(Error::Shape);
        }
        self.build(parents, valid, child_len, true)
    }

    fn build(
        self,
        parents: &RowSet,
        valid: Option<&'a [bool]>,
        child_len: u64,
        packed: bool,
    ) -> Result<Resolved<'a, T>, Error> {
        if let Self::Offsets(o) = self
            && let Some(bounds) = parents.bounds()
            && bounds.end - bounds.start == parents.len()
        {
            let start = if packed {
                0
            } else {
                usize::try_from(bounds.start).map_err(|_| Error::CountOverflow)?
            };
            let end = start + usize::try_from(parents.len()).map_err(|_| Error::CountOverflow)?;
            let offsets = &o[start..=end];
            let valid = valid.map(|v| &v[start..end]);
            let base = offsets[0]
                .try_into()
                .map_err(|_| Error::InvalidSpan(bounds.start))?;
            let mut last = base;
            let mut gap = false;
            for (i, &x) in offsets[1..].iter().enumerate() {
                let invalid = Error::InvalidSpan(bounds.start + i as u64);
                let next = x.try_into().map_err(|_| invalid)?;
                if next < last || next > child_len {
                    return Err(invalid);
                }
                gap |= next != last && valid.is_some_and(|v| !v[i]);
                last = next;
            }
            if !gap {
                let recipe = Recipe::Dense {
                    first: bounds.start,
                    offsets,
                    valid,
                };
                return Ok(Resolved {
                    rows: RowSet::from_range(base..last),
                    recipe,
                    filtered: false,
                });
            }
        }
        let mut lists =
            Vec::with_capacity(usize::try_from(parents.len()).map_err(|_| Error::CountOverflow)?);
        let mut previous = 0;
        for (run, rows) in parents.to_runs_vec().into_iter().enumerate() {
            for parent in rows {
                let row = if packed {
                    lists.len()
                } else {
                    usize::try_from(parent).map_err(|_| Error::CountOverflow)?
                };
                let i = if packed && matches!(self, Self::Offsets(_)) {
                    row + run
                } else {
                    row
                };
                lists.push(self.read(i, parent, is_null(valid, row)?, child_len, &mut previous)?);
            }
        }
        Ok(Resolved::from_lists(lists))
    }
}

#[cfg(test)]
mod tests;
