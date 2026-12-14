//! Pin an ordered prefix once, before submitting reads. The same physical
//! children must supply comparison keys and the eventual winning payloads.

use std::ops::Range;
use std::sync::Arc;

use smallvec::SmallVec;
use vortex_error::{VortexResult, vortex_bail};

use super::{Plan, PreloadedDeletes, RowSequence, RowSet, RowSpan};

#[cfg(test)]
mod tests;

#[derive(Debug)]
pub(crate) struct OrderedWindow {
    /// Full terminal partitions, in encounter order, with row wrappers resolved.
    pub plan: Arc<Plan>,
    /// Visible positions in the pinned plan, including any leading slice offset.
    pub rows: RowSet,
    /// Exclusive resume position in the original input, including skipped rows.
    pub through: u64,
}

impl OrderedWindow {
    /// Bound both format calls and terminal fanout. Always finish the first
    /// descent, even when its depth alone would exhaust the format budget.
    pub(crate) fn bind(
        plan: &Arc<Plan>,
        domain: Range<u64>,
        max_partitions: usize,
    ) -> VortexResult<Self> {
        let count = plan.require_row_count("ordered windows")?;
        if domain.start > domain.end || domain.end > count {
            vortex_bail!("invalid ordered window {domain:?} for {count} rows");
        }
        let mut prefix = Prefix {
            remaining_opens: max_partitions.max(1),
            terminals: 0,
            limit: max_partitions.max(1),
            parts: SmallVec::new(),
        };
        let stop = prefix.visit(plan, RowSet::from_range(domain.clone()))?;
        let through = stop.unwrap_or(domain.end).min(domain.end);
        if prefix.parts.len() == 1
            && let Some((plan, rows)) = prefix.parts.pop()
        {
            return Ok(Self {
                plan,
                rows,
                through,
            });
        }

        // Omit entire gaps, but preserve every position inside each pinned
        // child. In particular a sparse winner mask is never a rank mapping.
        let mut offset = 0;
        let mut runs = Vec::new();
        let mut children = Vec::with_capacity(prefix.parts.len());
        for (child, rows) in prefix.parts {
            let end = offset + child.row_count();
            let span = RowSpan::new(offset..end);
            runs.extend(rows.to_runs_vec().into_iter().map(|r| span.to_parent(r)));
            children.push(child);
            offset = end;
        }
        Ok(Self {
            plan: Plan::try_from_partitions(plan.dtype().clone(), children)?,
            rows: RowSet::from_ranges(runs),
            through,
        })
    }
}

struct Prefix {
    remaining_opens: usize,
    terminals: usize,
    limit: usize,
    parts: SmallVec<[(Arc<Plan>, RowSet); 1]>,
}

impl Prefix {
    /// Return the first unprocessed position in this node, or None when all
    /// selected rows have been accounted for (including pruned partitions).
    fn visit(&mut self, plan: &Arc<Plan>, rows: RowSet) -> VortexResult<Option<u64>> {
        if rows.is_empty() || plan.is_proven_empty() {
            self.terminals += 1;
            return Ok(None);
        }
        match plan.as_ref() {
            Plan::WithFileMetadata { data, .. } | Plan::Indexed { data, .. } => {
                self.visit(data, rows)
            }
            Plan::Deleted { data, deletes } => {
                let Some(bounds) = rows.bounds() else {
                    return Ok(None);
                };
                // Outer deletes can leave a sparse selection. Bound the work
                // on every inner file-wide mask to this page as well.
                let visible = match deletes.preloaded() {
                    PreloadedDeletes::Excluded(mask) => {
                        rows.difference(&mask.intersect_range(bounds))
                    }
                    PreloadedDeletes::Included(keep) => {
                        let keep = keep.intersect_range(bounds);
                        if matches!(rows, RowSet::Range(_)) {
                            keep
                        } else {
                            rows.intersect(&keep)
                        }
                    }
                    PreloadedDeletes::Lazy => {
                        vortex_bail!("ordered windows require preloaded deletes")
                    }
                };
                self.visit(data, visible)
            }
            Plan::Lazy(_) => vortex_bail!("ordered windows require resolved input"),
            Plan::RowSequence(seq) => {
                if self.remaining_opens == 0 && self.terminals != 0 {
                    return Ok(rows.first_at_or_after(0));
                }
                for part in seq.selected(&rows) {
                    let part = part?;
                    if matches!(seq, RowSequence::OnDemand(_)) {
                        self.remaining_opens = self.remaining_opens.saturating_sub(1);
                    }
                    let child = part.materialize(None)?;
                    if child.dtype() != seq.dtype() {
                        vortex_bail!("inconsistent ordered schema in partition {}", part.index);
                    }
                    if let Some(stop) = self.visit(&child, part.rows)? {
                        return Ok(Some(part.span.to_parent(0..stop).end));
                    }
                    if self.remaining_opens == 0 || self.terminals == self.limit {
                        return Ok(rows.first_at_or_after(part.span.rows().end));
                    }
                }
                Ok(None)
            }
            Plan::Leaf(_)
            | Plan::Struct { .. }
            | Plan::Dict { .. }
            | Plan::List { .. }
            | Plan::Nested(_)
            | Plan::Empty { .. } => {
                self.terminals += 1;
                self.parts.push((Arc::clone(plan), rows));
                Ok(None)
            }
        }
    }
}
