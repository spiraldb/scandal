//! Request restrictions live in the physical domain of their immediate child.

use crate::kernel::row_set::RowSetRepr;
use vortex_error::{VortexResult, vortex_bail};

use super::{Plan, RowSet, RowSpan};

mod window;
pub use window::{SelectionPolarity, WindowSelection};

/// Candidate positions, independent of stored visibility and predicate proofs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RowRestriction {
    Include(RowSet),
    Exclude(RowSet),
}

impl RowRestriction {
    pub(crate) fn validate(&self, data: &Plan) -> VortexResult<u64> {
        let count = data.require_exact_physical_rows("request row restriction")?;
        let (Self::Include(rows) | Self::Exclude(rows)) = self;
        if rows.bounds().is_some_and(|bounds| bounds.end > count) {
            vortex_bail!("request restriction outside physical extent of {count} rows");
        }
        Ok(count)
    }

    /// Filter existing candidates without opening gaps or changing coordinates.
    #[must_use]
    pub fn apply(&self, live: &RowSet) -> RowSet {
        match self {
            Self::Include(rows) => include(live, rows),
            Self::Exclude(rows) => exclude(live, rows),
        }
    }

    pub(crate) fn local(&self, span: RowSpan) -> Self {
        match self {
            Self::Include(rows) => Self::Include(span.selection_to_local(rows)),
            Self::Exclude(rows) => Self::Exclude(span.selection_to_local(rows)),
        }
    }
}

impl super::PreloadedDeletes<'_> {
    /// A missing result means that the caller must resolve the delete source.
    pub(crate) fn visible(self, live: &RowSet) -> Option<RowSet> {
        match self {
            Self::Included(rows) => Some(include(live, rows)),
            Self::Excluded(rows) => Some(exclude(live, rows)),
            Self::Lazy => None,
        }
    }
}

// Bound a file-wide mask to the current page before intersecting sparse rows.
fn include(live: &RowSet, rows: &RowSet) -> RowSet {
    let Some(bounds) = live.bounds() else {
        return RowSet::empty();
    };
    let candidates = rows.intersect_range(bounds);
    if matches!(live.repr(), RowSetRepr::Range(_)) {
        candidates
    } else {
        live.intersect(&candidates)
    }
}

fn exclude(live: &RowSet, rows: &RowSet) -> RowSet {
    let Some(bounds) = live.bounds() else {
        return RowSet::empty();
    };
    live.difference(&rows.intersect_range(bounds))
}
