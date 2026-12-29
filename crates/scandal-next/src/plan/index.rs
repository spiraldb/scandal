//! Condition-specific evidence in physical coordinates.
use super::{Cell, Object, Step};
use crate::condition::Condition;
use crate::kernel::RowSet;
use std::ops::Range;
use vortex_array::expr::BoundExpression;
use vortex_error::{VortexResult, vortex_ensure};

/// Both sets use physical positions relative to the indexed node, before
/// deletes. Within coverage every matching row must be a candidate.
/// Exact candidates must also satisfy the complete bound condition.
pub struct Candidates {
    pub coverage: RowSet,
    pub rows: RowSet,
    pub exact: bool,
}

impl Candidates {
    fn validate(&self, rows: u64) -> VortexResult<()> {
        vortex_ensure!(
            self.coverage.bounds().is_none_or(|r| r.end <= rows)
                && self.rows.difference(&self.coverage).is_empty(),
            "index answer outside its coverage or node"
        );
        Ok(())
    }

    pub(crate) fn apply(
        &self,
        range: &Range<u64>,
        accept: &mut RowSet,
        reject: &mut RowSet,
    ) -> VortexResult<()> {
        self.validate(range.end - range.start)?;
        let misses = self.coverage.difference(&self.rows);
        *reject = reject.union(&misses.shifted_forward(range.start)?);
        if self.exact {
            *accept = accept.union(&self.rows.shifted_forward(range.start)?);
        }
        Ok(())
    }
}

/// An optional proof for one immutable conjunct. Attach to the file or
/// group whose coordinates the answer uses. The object number resolves
/// in the file scope and must name the pinned nonempty revision.
///
/// Declare all inputs up front. A service can own a numbered object.
/// When the host receives its span, perform the call and complete the
/// read with the encoded answer. The cell itself does no I/O.
///
/// ```
/// use std::sync::Arc;
/// use scandal_next::kernel::RowSet;
/// use scandal_next::plan::{Candidates, Cell, Evidence, Index, Object, Plan, Span, Step};
/// use scandal_next::scan::{Config, Query, Scan};
/// use vortex_error::VortexResult;
///
/// // File zero and its sidecar are pinned in config.objects. The sidecar
/// // gives one bit for each physical row matching this particular filter.
/// fn indexed(file: Plan, pin: Object, query: Query, config: Config,
///            bitmap: Span, decode_ns: u64) -> VortexResult<Scan> {
///     let n = file.rows();
///     let answer = Cell::read(bitmap, move |bytes| {
///         vortex_error::vortex_ensure!(n.div_ceil(8) <= bytes.len() as u64, "short bitmap");
///         let hits = (0..n).filter(|&r| {
///             bytes[(r / 8) as usize] & (1 << (r % 8)) != 0
///         }).collect();
///         Ok(Step::Ready(Candidates {
///             coverage: RowSet::from_range(0..n),
///             rows: RowSet::from_indices(hits)?,
///             exact: true,
///         }, bytes.len()))
///     });
///     let predicate = query.filter.clone().expect("one bound equality");
///     let index = Index::new(0, pin, predicate, decode_ns, answer);
///     let plan = file.with_evidence(Evidence::Index(Arc::new(index)));
///     Scan::open(Arc::new(plan), query, config)
/// }
/// ```
pub struct Index {
    pub(crate) object: u32,
    pub(crate) snapshot: Object,
    condition: BoundExpression,
    pub(crate) cost_ns: u64,
    pub(crate) answer: Cell<Candidates>,
}

impl Index {
    /// Initial CPU cost in nanoseconds, excluding the declared reads.
    pub fn new(
        object: u32,
        snapshot: Object,
        condition: BoundExpression,
        cost_ns: u64,
        answer: Cell<Candidates>,
    ) -> Self {
        Self {
            object,
            snapshot,
            condition,
            cost_ns,
            answer,
        }
    }

    /// A directory proof is in directory coordinates. Intersect its
    /// coverage with this file before translating the hits to file rows.
    pub(crate) fn within(&self, rows: Range<u64>, total: u64) -> Cell<Candidates> {
        Cell::read(self.answer.clone(), move |answer| {
            answer.validate(total)?;
            let part = RowSet::from_range(rows.clone());
            let local = |set: &RowSet| set.intersect(&part).shifted_back(rows.start);
            Ok(Step::Ready(
                Candidates {
                    coverage: local(&answer.coverage),
                    rows: local(&answer.rows),
                    exact: answer.exact,
                },
                0,
            ))
        })
    }

    pub(crate) fn matches(&self, test: &Condition) -> bool {
        test.matches_index(&self.condition)
    }
}
