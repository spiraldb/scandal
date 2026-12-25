//! Batch-local D39 list mapping. Coordinates are relative to the supplied
//! parent slice and absolute in its child. No allocation is sized from a decoded boundary.

use std::ops::Range;

pub use scandal::kernel::RowSet;
use vortex_mask::Mask;

#[derive(Clone, Copy, Debug)]
pub enum Mapping<'a, T> {
    Offsets(&'a [T]),
    Views { offsets: &'a [T], sizes: &'a [T] },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Shape,
    ParentBounds,
    InvalidSpan(usize),
    CountOverflow,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Null,
    Empty,
    Elements,
}

/// One surviving parent. The range indexes the compact child, in read order.
/// Kind describes the list *before* element filtering.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct List {
    kind: Kind,
    elements: Range<u64>,
}

#[derive(Clone, Copy, Debug)]
pub enum Policy {
    Drop,
    PreserveNulls,
    PreserveNullsAndEmpty,
}

impl List {
    pub fn kind(&self) -> Kind {
        self.kind
    }

    pub fn elements(&self) -> Range<u64> {
        self.elements.clone()
    }

    /// Synthetic nulls are tested separately by the caller's predicate.
    pub fn unnest_count(&self, policy: Policy, synthetic_passes: bool) -> u64 {
        match self.kind {
            Kind::Elements => self.elements.end - self.elements.start,
            Kind::Null => u64::from(synthetic_passes && !matches!(policy, Policy::Drop)),
            Kind::Empty => u64::from(synthetic_passes && matches!(policy, Policy::PreserveNullsAndEmpty)),
        }
    }
}

pub struct Resolved<'a, T> {
    rows: RowSet,
    recipe: Recipe<'a, T>,
}

enum Recipe<'a, T> {
    // Validated once. Keep the original width and subtract the base on demand.
    Dense { offsets: &'a [T], base: u64, valid: Option<&'a [bool]> },
    Lists(Vec<List>),
}

impl<'a, T: Copy + Eq + TryInto<u64>> Mapping<'a, T> {
    /// Validity includes enclosing structs. Both buffers and validity describe
    /// the whole slice. Only selected spans are inspected, including nulls.
    pub fn resolve(
        self,
        parents: &RowSet,
        valid: Option<&'a [bool]>,
        child_len: u64,
    ) -> Result<Resolved<'a, T>, Error> {
        let n = match self {
            Self::Offsets(o) => o.len().checked_sub(1).ok_or(Error::Shape)?,
            Self::Views { offsets, sizes } if offsets.len() == sizes.len() => sizes.len(),
            Self::Views { .. } => return Err(Error::Shape),
        };
        if valid.is_some_and(|v| v.len() != n) {
            return Err(Error::Shape);
        }
        let Some(bounds) = parents.bounds() else {
            return Ok(Resolved { rows: RowSet::empty(), recipe: Recipe::Lists(Vec::new()) });
        };
        if bounds.end > n as u64 {
            return Err(Error::ParentBounds);
        }
        let selected = bounds.start as usize..bounds.end as usize;
        if let Self::Offsets(o) = self
            && selected.len() as u64 == parents.len()
            && valid.is_none_or(|v| selected.clone().all(|i| v[i] || o[i] == o[i + 1]))
        {
            let offsets = &o[selected.start..=selected.end];
            let first = offsets[0].try_into().map_err(|_| Error::InvalidSpan(selected.start))?;
            let mut end = first;
            for (i, &offset) in selected.clone().zip(&offsets[1..]) {
                let next = offset.try_into().map_err(|_| Error::InvalidSpan(i))?;
                if next < end || next > child_len {
                    return Err(Error::InvalidSpan(i));
                }
                end = next;
            }
            return Ok(Resolved {
                rows: RowSet::from_range(first..end),
                recipe: Recipe::Dense {
                    offsets,
                    base: first,
                    valid: valid.map(|v| &v[selected]),
                },
            });
        }

        let mut lists = Vec::new();
        let mut runs = Vec::new();
        let mut previous = 0;
        let mut packed = 0u64;
        for parent in parents.to_runs_vec().into_iter().flatten() {
            let i = parent as usize;
            let invalid = Error::InvalidSpan(i);
            let index = |x: T| x.try_into().map_err(|_| Error::InvalidSpan(i));
            let (start, end) = match self {
                Self::Offsets(o) => {
                    let start = index(o[i])?;
                    let end = index(o[i + 1])?;
                    if start < previous || end < start {
                        return Err(invalid);
                    }
                    previous = end;
                    (start, end)
                }
                Self::Views { offsets, sizes } => {
                    let start = index(offsets[i])?;
                    let end = start.checked_add(index(sizes[i])?).ok_or(Error::InvalidSpan(i))?;
                    (start, end)
                }
            };
            if end > child_len {
                return Err(invalid);
            }
            let kind = if valid.is_some_and(|v| !v[i]) {
                Kind::Null
            } else if start == end {
                Kind::Empty
            } else {
                runs.push(start..end);
                Kind::Elements
            };
            let elements = match self {
                Self::Offsets(_) => {
                    let base = packed;
                    if kind == Kind::Elements {
                        packed = packed.checked_add(end - start).ok_or(Error::CountOverflow)?;
                    }
                    base..packed
                }
                Self::Views { .. } if kind == Kind::Elements => start..end,
                Self::Views { .. } => 0..0,
            };
            lists.push(List { kind, elements });
        }
        let rows = RowSet::from_ranges(runs);
        if matches!(self, Self::Views { .. }) {
            rebase(&mut lists, &rows)?;
        }
        Ok(Resolved { rows, recipe: Recipe::Lists(lists) })
    }
}

// Every nonempty view lies in a single merged run. Both endpoints
// therefore shift by the same number of omitted rows.
fn rebase(lists: &mut [List], rows: &RowSet) -> Result<(), Error> {
    let mut packed = 0u64;
    let mut shifts = Vec::new();
    for run in rows.to_runs_vec() {
        shifts.push((run.end, run.start - packed));
        packed = packed.checked_add(run.end - run.start).ok_or(Error::CountOverflow)?;
    }
    for list in lists {
        if !list.elements.is_empty() {
            let i = shifts.partition_point(|&(end, _)| end <= list.elements.start);
            let shift = shifts[i].1;
            list.elements.start -= shift;
            list.elements.end -= shift;
        }
    }
    Ok(())
}

impl<'a, T: Copy + Eq + TryInto<u64>> Resolved<'a, T> {
    /// Read these distinct child rows in ascending order.
    pub fn rows(&self) -> &RowSet {
        &self.rows
    }

    /// Original boundaries for zero-copy assembly, with the first as base.
    /// Retain the corresponding parent validity, including zero-width nulls.
    pub fn offsets(&self) -> Option<&'a [T]> {
        match &self.recipe {
            Recipe::Dense { offsets, .. } => Some(offsets),
            Recipe::Lists(_) => None,
        }
    }

    /// In surviving parent order, with repetitions preserved.
    pub fn lists(&self) -> impl Iterator<Item = List> + '_ {
        let (offsets, base, valid, lists) = match &self.recipe {
            Recipe::Dense { offsets, base, valid } => (*offsets, *base, *valid, &[][..]),
            Recipe::Lists(v) => (&[][..], 0, None, v.as_slice()),
        };
        // Every boundary was checked when the borrowed recipe was built.
        offsets.windows(2).enumerate().map(move |(i, w)| {
            let start = w[0].try_into().unwrap_or(base) - base;
            let end = w[1].try_into().unwrap_or(base) - base;
            let kind = if valid.is_some_and(|v| !v[i]) {
                Kind::Null
            } else if start == end {
                Kind::Empty
            } else {
                Kind::Elements
            };
            List { kind, elements: start..end }
        }).chain(lists.iter().cloned())
    }

    pub fn unnest_count(&self, policy: Policy, synthetic_passes: bool) -> Result<u64, Error> {
        self.lists().try_fold(0u64, |total, list| {
            total.checked_add(list.unnest_count(policy, synthetic_passes)).ok_or(Error::CountOverflow)
        })
    }

    /// One bit per distinct selected element in ascending physical order.
    /// The returned ranges index the filtered child. Original kinds remain
    /// available for UNNEST, even when a nonempty list loses every element.
    pub fn filter(self, mask: &Mask) -> Result<Self, Error> {
        let rows = self.rows.try_intersect_by_rank(mask).map_err(|_| Error::Shape)?;
        if mask.all_true() {
            return Ok(self);
        }
        let mut lists = match self.recipe {
            Recipe::Lists(v) => v,
            Recipe::Dense { .. } => self.lists().collect(),
        };
        if mask.all_false() {
            for list in &mut lists {
                list.elements = 0..0;
            }
        } else {
            // Count each gap once, even for overlapping views. No expansion
            // of an alternating bitmap into a run per surviving element.
            let mut ends: Vec<_> = lists.iter_mut().flat_map(|l| {
                [&mut l.elements.start, &mut l.elements.end]
            }).collect();
            if !ends.is_sorted() {
                ends.sort_unstable();
            }
            // All boundaries are within the checked mask length.
            let indices: Vec<_> = ends.iter().map(|x| **x as usize).collect();
            for (end, rank) in ends.into_iter().zip(mask.valid_counts_for_indices(&indices)) {
                *end = rank as u64;
            }
        }
        Ok(Self { rows, recipe: Recipe::Lists(lists) })
    }
}

#[cfg(test)]
mod tests;
