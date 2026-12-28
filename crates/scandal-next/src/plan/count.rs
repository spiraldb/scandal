//! Records occupy a prefix of each file's address slot. Mask sizes
//! constrain the union even when the positions themselves are not here.
use scandal::kernel::RowSet;
use scandal::operator::scan::Cardinality;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_session::VortexSession;

use super::{Children, ColumnPlan, Evidence, Plan, Shape};
use crate::format::Format;

/// Physical records (or their ceiling) and inclusive limits on live rows.
#[derive(Clone, Copy, Debug, Default)]
pub struct Count {
    pub physical: u64,
    pub lower: u64,
    pub upper: u64,
}

impl Count {
    pub fn new(rows: u64) -> Self {
        Self {
            physical: rows,
            lower: rows,
            upper: rows,
        }
    }
    pub fn unknown(rows: u64) -> Self {
        Self {
            lower: 0,
            ..Self::new(rows)
        }
    }
    pub fn file(mut self, format: Format) -> Self {
        if !format.dense {
            self.lower = 0;
        }
        self
    }
    pub fn deleting(mut self, min: u64, max: u64) -> Self {
        self.lower = self.lower.saturating_sub(max);
        self.upper = self.upper.min(self.physical.saturating_sub(min));
        self
    }
    pub fn exact(self) -> Option<u64> {
        (self.lower == self.upper).then_some(self.upper)
    }
}

impl std::iter::Sum for Count {
    fn sum<I: Iterator<Item = Self>>(iter: I) -> Self {
        iter.fold(Self::default(), |a, b| Self {
            physical: a.physical + b.physical,
            lower: a.lower + b.lower,
            upper: a.upper + b.upper,
        })
    }
}

impl Plan {
    /// File facts in child order, without constructing the lazy children.
    pub fn with_counts(self, counts: Vec<Count>) -> VortexResult<Self> {
        vortex_ensure!(
            matches!(self.shape(), Shape::Concat {row_ends,..} if row_ends.len() == counts.len() &&
            counts.iter().zip(row_ends.iter()).zip(std::iter::once(&0).chain(row_ends.iter()))
                .all(|((c,end),start)| c.physical <= end-start)),
            "invalid file counts"
        );
        Ok(self.with_evidence(Evidence::Records(counts.into())))
    }

    pub(crate) fn records(&self) -> Option<&[Count]> {
        self.evidence.iter().find_map(|e| match e {
            Evidence::Records(counts) => Some(counts.as_ref()),
            _ => None,
        })
    }

    pub fn count(&self, session: &VortexSession) -> Count {
        self.count_in(session, &RowSet::empty())
    }

    // Pass resident positions down in child coordinates so intersections
    // across levels are counted once. Apply cold mask bounds on return.
    fn count_in(&self, session: &VortexSession, gone: &RowSet) -> Count {
        let base = match self.shape() {
            _ if self.is_dense() => Count::new(self.rows),
            Shape::Deletes { child, deleted } => {
                if let Ok(cell) = deleted.delete_set()
                    && let Some(set) = cell.resident()
                    && set.bounds().is_none_or(|r| r.end <= self.rows)
                {
                    return child.count_in(session, &gone.union(set));
                }
                let count = child.count_in(session, gone);
                return match deleted.mask_sum(&ExecutionCtx::new(session.clone())) {
                    Some(n) => count.deleting(n, n),
                    None => count.deleting(0, self.rows),
                };
            }
            Shape::Concat {
                children: Children::Resident(parts),
                row_ends,
            } => {
                return parts
                    .iter()
                    .zip(row_ends.iter())
                    .map(|(part, &end)| {
                        let start = end - part.rows;
                        let local = gone
                            .intersect(&RowSet::from_range(start..end))
                            .shifted_back(start);
                        part.count_in(session, &local)
                    })
                    .sum();
            }
            _ => self
                .records()
                .map_or(Count::unknown(self.rows), |c| c.iter().copied().sum()),
        };
        base.deleting(gone.len(), gone.len())
    }

    pub fn cardinality(&self, session: &VortexSession) -> Option<Cardinality> {
        let count = self.count(session);
        if let Some(n) = count.exact() {
            return Some(Cardinality::Exact(n));
        }
        if count.upper < self.rows || self.records().is_some() {
            return Some(Cardinality::Estimate(count.upper));
        }
        let Shape::Concat { row_ends, .. } = self.shape() else {
            return None;
        };
        Some(Cardinality::Estimate(self.dense_prefix()?).extrapolate(row_ends.len() as u64))
    }
}

impl ColumnPlan {
    pub(crate) fn mask_sum(&self, ctx: &ExecutionCtx) -> Option<u64> {
        self.resident_path(&[], ctx.session())?
            .mask_sum(&mut ctx.clone())
    }
}
