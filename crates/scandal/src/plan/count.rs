//! Records occupy a prefix of each file's address slot. Mask sizes
//! constrain the union even when the positions themselves are not here.
use std::sync::Arc;

use crate::kernel::RowSet;
use crate::operator::scan::Cardinality;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};
use vortex_session::VortexSession;

use super::{Children, ColumnPlan, Plan, Shape};
use crate::format::FileFormat;

/// Physical records (or their ceiling) and inclusive limits on live rows.
#[derive(Clone, Copy, Debug, Default)]
pub struct Count {
    pub physical: u64,
    pub lower: u64,
    pub upper: u64,
}

impl Count {
    /// A known number of physical records before any masks apply.
    pub fn new(rows: u64) -> Self {
        Self {
            physical: rows,
            lower: rows,
            upper: rows,
        }
    }
    /// Only the address capacity is known.
    pub fn unknown(rows: u64) -> Self {
        Self::new(rows).deleting(0, rows)
    }
    /// Account for any rows that an unopened file might hide.
    pub fn file(self, format: &dyn FileFormat) -> Self {
        self.deleting(0, if format.dense() { 0 } else { self.physical })
    }
    /// Add a mask with this inclusive size range. It can overlap every earlier mask.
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
    pub fn with_counts(mut self, counts: Vec<Count>) -> VortexResult<Self> {
        let Shape::Concat { row_ends, children } = self.shape() else {
            vortex_bail!("file counts require a directory")
        };
        vortex_ensure!(matches!(children, Children::Lazy(_)), "expected lazy files");
        vortex_ensure!(row_ends.len() == counts.len(), "missing file count");
        let mut start = 0;
        for (c, &end) in counts.iter().zip(row_ends.iter()) {
            vortex_ensure!(
                c.lower <= c.upper && c.upper <= c.physical,
                "invalid file count bounds"
            );
            vortex_ensure!(c.physical <= end - start, "file exceeds address slot");
            start = end;
        }
        self.file_metadata.get_or_insert_default().counts = Some(counts.into());
        Ok(self)
    }

    pub(crate) fn records(&self) -> Option<&[Count]> {
        self.file_metadata.as_ref()?.counts.as_deref()
    }

    /// Bound the live rows using only resident masks and metadata.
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
                    && let Some(set) = cell.local(session)
                    && set.bounds().is_none_or(|r| r.end <= self.rows)
                {
                    return child.count_in(session, &gone.union(&set));
                }
                let count = child.count_in(session, gone);
                let holes = self.rows - count.physical;
                return match deleted.mask_sum(session) {
                    Some(n) => count.deleting(n.saturating_sub(holes), n),
                    None => count.deleting(0, self.rows),
                };
            }
            Shape::Concat { children, row_ends } => {
                let starts = std::iter::once(0).chain(row_ends.iter().copied());
                let slice = |start, len| gone.intersect(&RowSet::from_range(start..start + len));
                match (children, self.records()) {
                    (Children::Resident(parts), _) => {
                        let child = |(start, p): (u64, &Arc<Plan>)| {
                            p.count_in(session, &slice(start, p.rows).shifted_back(start))
                        };
                        return starts.zip(parts.iter()).map(child).sum();
                    }
                    (_, Some(files)) if gone.is_empty() => return files.iter().copied().sum(),
                    (_, Some(files)) => {
                        let file = |(start, c): (u64, &Count)| {
                            let n = slice(start, c.physical).len();
                            c.deleting(n, n)
                        };
                        return starts.zip(files).map(file).sum();
                    }
                    _ => Count::unknown(self.rows),
                }
            }
            _ => Count::unknown(self.rows),
        };
        base.deleting(gone.len(), gone.len())
    }

    pub fn cardinality(&self, session: &VortexSession) -> Option<Cardinality> {
        let count = self.count(session);
        if let Some(n) = count.exact() {
            return Some(Cardinality::Exact(n));
        }
        if count.upper < self.rows || count.lower > 0 {
            return Some(Cardinality::Estimate(count.upper));
        }
        if self.records().is_some() {
            return None;
        }
        let (first, files) = self.directory_file(0)?;
        let (last, _) = self.directory_file(files - 1)?;
        Some(Cardinality::listing(
            first.rows(),
            last.rows(),
            files as u64,
        ))
    }
}

impl ColumnPlan {
    pub(crate) fn mask_sum(&self, session: &VortexSession) -> Option<u64> {
        if let Some(table) = self.resident_path(&[], session) {
            return table.mask_sum(&mut ExecutionCtx::new(session.clone()));
        }
        match self.shape() {
            Shape::Concat {
                children: Children::Resident(parts),
                ..
            } => parts.iter().map(|p| p.mask_sum(session)).sum(),
            _ => None,
        }
    }
}
