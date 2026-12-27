//! A file-local slice of an immutable key set. A layer covers one
//! table. Only use a cut for rows completely inside its interval.
use scandal::kernel::{RowSet, SortDirection, ZoneGallop};
use std::ops::Range;
use std::sync::Arc;
use vortex_array::ExecutionCtx;
use vortex_array::scalar_fn::builtin::not::Not;
use vortex_error::VortexResult;
use vortex_functions::list_contains::{InList, ListContains};

use super::super::domain::{Domain, NULL, VALUE};
use super::super::{Conclusion, Condition, Facts, Proofs, ZoneTable};
use super::{Keys, Values};
use crate::plan::SortKey;

#[derive(Clone)]
pub(crate) struct Search {
    pub(super) snapshot: Arc<Proofs>,
    pub(super) negated: bool,
    nullable: bool,
    pub(crate) orders: Vec<(Range<u64>, SortKey)>,
    layers: Vec<Layer>,
}

#[derive(Clone)]
struct Layer {
    rows: Range<u64>,
    ends: Arc<[(u64, Range<usize>)]>,
}

impl Condition {
    /// Only a direct test can replace the exact mask. Composite
    /// predicates still use each of their ordered sets for proofs.
    pub(crate) fn search(&self) -> Option<Search> {
        let [field] = &self.fields[..] else {
            return None;
        };
        if self.fallible
            || field.path.len() != 1
            || field.nullable_parents().next().is_some()
            || self.expands.is_some()
        {
            return None;
        }
        if self.updates.is_none()
            && !self.expr.is::<InList>()
            && !self.expr.is::<ListContains>()
            && !self.expr.is::<Not>()
        {
            return None;
        }
        let snapshot = self.proofs();
        let [keys] = &snapshot.sets[..] else {
            return None;
        };
        let negated = snapshot.expr.is::<Not>();
        let expr = if negated {
            snapshot.expr.child(0)
        } else {
            &snapshot.expr
        };
        if !snapshot.is_usable
            || !keys.matches(expr)
            || !field.matches(expr.child(usize::from(!expr.is::<InList>())))
            || !(matches!(keys.values, Values::Integers(_))
                || matches!(
                    field.dtype,
                    vortex_array::dtype::DType::Utf8(_) | vortex_array::dtype::DType::Binary(_)
                ))
        {
            return None;
        }
        Some(Search {
            snapshot,
            negated,
            nullable: field.dtype.is_nullable(),
            orders: vec![],
            layers: vec![],
        })
    }
}

impl Search {
    pub(crate) fn current(&self, c: &Condition) -> bool {
        self.snapshot.generation == c.generation()
    }

    pub(super) fn keys(&self) -> &Keys {
        &self.snapshot.sets[0]
    }

    pub(crate) fn declare(&mut self, c: &Condition, rows: Range<u64>, key: SortKey) {
        if c.fields[0].path[0] == key.field
            && !self.orders.iter().any(|(r, k)| *r == rows && *k == key)
        {
            self.orders.push((rows, key));
        }
    }

    pub(super) fn order(&self, rows: &Range<u64>) -> Option<SortKey> {
        self.orders
            .iter()
            .find(|(r, _)| r.start <= rows.start && r.end >= rows.end)
            .map(|(_, k)| *k)
    }

    pub(super) fn window(&self, rows: &Range<u64>) -> Range<usize> {
        let mut keys = 0..self.keys().len();
        for layer in &self.layers {
            if layer.rows.start > rows.start || layer.rows.end < rows.end {
                continue;
            }
            let first = layer.ends.partition_point(|(end, _)| *end <= rows.start);
            if let Some((end, slice)) = layer.ends.get(first)
                && *end >= rows.end
            {
                keys.start = keys.start.max(slice.start);
                keys.end = keys.end.min(slice.end);
            }
        }
        keys.start = keys.start.min(keys.end);
        keys
    }

    pub(crate) fn inherit(&mut self, parent: &Self, rows: &Range<u64>) -> bool {
        if !Arc::ptr_eq(&self.snapshot, &parent.snapshot) {
            return false;
        }
        self.restrict(rows.end - rows.start, parent.window(rows));
        true
    }

    fn restrict(&mut self, len: u64, slice: Range<usize>) {
        self.layers.push(Layer {
            rows: 0..len,
            ends: [(len, slice)].into(),
        });
    }

    pub(crate) fn catalog(
        &mut self,
        c: &Condition,
        facts: &Facts,
        rows: Range<u64>,
    ) -> Option<(bool, bool)> {
        if facts.indexes(&c.fields[0].path, &rows).next().is_some() {
            return None;
        }
        let mut end = rows.end;
        let [d] = &facts.inputs(c, rows.start, &mut end, false)[..] else {
            return None;
        };
        if end != rows.end {
            return None;
        }
        let len = rows.end - rows.start;
        let slice = self.keys().overlap(d, self.window(&(0..len)), false);
        let outcome = self.decision(d, !slice.is_empty());
        self.restrict(len, slice);
        Some((
            outcome == Some(false),
            !c.is_advice() && outcome == Some(true),
        ))
    }

    fn decision(&self, d: &Domain, hit: bool) -> Option<bool> {
        let t = self.keys().outcome(d, hit);
        if self.negated { t.not() } else { t }.decision()
    }

    pub(crate) fn zones(
        &mut self,
        c: &Condition,
        rows: Range<u64>,
        table: &ZoneTable,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Conclusion>> {
        if table.membership.is_some()
            || !table.covers(rows.end - rows.start)
            || !c.fields[0].dtype.eq_ignore_nullability(table.dtype())
        {
            return Ok(None);
        }
        let keys = self.keys();
        let ends = table.row_ends();
        let window = self.window(&rows);
        let mut lower = window.start;
        let (mut yes, mut no, mut slices) = (vec![], vec![], vec![]);
        // Visit decreasing runs from the other end. Missing or rounded
        // statistics need not be monotone. A jump needs a witness in
        // its last zone, or a synthetic bound on an empty zone could
        // exclude earlier rows.
        let order = self.order(&rows);
        let reverse = order.is_some_and(|k| k.direction == SortDirection::Descending);
        let zone = |i| if reverse { ends.len() - 1 - i } else { i };
        let begin = |i: usize| if i == 0 { 0 } else { ends[i - 1] };
        // For a nullable NOT IN, a gap only proves acceptance when nulls
        // are impossible. Otherwise each zone still needs its own count.
        let skip_gaps = order.is_some()
            && (!self.negated
                || !self.nullable
                || keys.null
                || table
                    .null_counts()
                    .is_some_and(|counts| counts.iter().all(|n| *n == Some(0))));
        let mut pending = None;
        let mut i = 0;
        while i < ends.len() {
            if skip_gaps && pending.is_none() {
                let mut failure = None;
                let next = ZoneGallop::partition_point_from(i, ends.len(), |j| {
                    if lower == window.end {
                        return true;
                    }
                    let z = zone(j);
                    let bound = match table.claim(z, ctx) {
                        Ok(bound) => bound,
                        Err(error) => {
                            failure = Some(error);
                            return false;
                        }
                    };
                    let present = table.zone_len(z) > 0
                        && (bound.max_exact
                            || bound.null_count.is_some_and(|n| n < table.zone_len(z))
                            || !self.nullable);
                    if present
                        && bound
                            .upper
                            .as_ref()
                            .is_some_and(|x| keys.compare(lower, &x.0).is_gt())
                    {
                        true
                    } else {
                        // The final false probe is the first zone to examine.
                        pending = Some(bound);
                        false
                    }
                });
                if let Some(error) = failure {
                    return Err(error);
                }
                if next > i {
                    let (a, b) = (zone(i), zone(next - 1));
                    let gap = begin(a.min(b))..ends[a.max(b)];
                    slices.push((rows.start + gap.end, lower..lower));
                    if !self.negated || keys.null {
                        no.push(gap)
                    } else if !c.is_advice() {
                        yes.push(gap)
                    }
                    i = next;
                    continue;
                }
            }
            let z = zone(i);
            i += 1;
            let probe = pending.take();
            let span = begin(z)..ends[z];
            if span.is_empty() {
                continue;
            }
            let bound = match probe {
                Some(bound) => bound,
                None => table.claim(z, ctx)?,
            };
            let mut d = Domain::any();
            d.lo = bound.min;
            d.hi = bound.upper.map(|x| x.0);
            d.kinds = if bound.null_count == Some(table.zone_len(z)) {
                NULL
            } else if !self.nullable || bound.null_count == Some(0) {
                VALUE
            } else {
                VALUE | NULL
            };
            let slice = keys.overlap(&d, lower..window.end, order.is_some());
            if order.is_some()
                && (bound.min_exact
                    || !self.nullable
                    || bound.null_count.is_some_and(|n| n < table.zone_len(z)))
            {
                lower = slice.start;
            }
            slices.push((rows.start + span.end, slice.clone()));
            match self.decision(&d, !slice.is_empty()) {
                Some(true) if !c.is_advice() => yes.push(span),
                Some(false) => no.push(span),
                _ => (),
            }
        }
        if reverse {
            slices.reverse();
            yes.reverse();
            no.reverse()
        }
        self.layers.push(Layer {
            rows,
            ends: slices.into(),
        });
        Ok(Some(Conclusion {
            accept: RowSet::from_ranges(yes),
            reject: RowSet::from_ranges(no),
            ..Default::default()
        }))
    }
}
