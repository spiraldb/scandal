//! Translate the host's proven key equalities into scan advice.
use arrow_array::{Array, ArrayRef, cast::AsArray, downcast_integer_array};
use arrow_schema::Schema;
use scandal::condition::Conditions;
use scandal::condition::join::{JoinFilter, JoinKeys};
use scandal::scan::Wanted;
use vortex_array::arrays::StructArray;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_arrow::ArrowSessionExt;
use vortex_functions::dynamic_expression::DynamicExpressionSource;
use vortex_session::VortexSession;

use crate::{Table, source::Bound};

pub type Links = Vec<(String, JoinFilter)>;

#[derive(Default)]
pub struct Joins {
    pub probes: Links,
    pub builds: Links,
}

impl Joins {
    pub(crate) fn bind(self, table: &Table, schema: &Schema, wanted: &mut Wanted) -> Publishers {
        let dtype = table.bound.dtype();
        let hints: Vec<_> = self
            .probes
            .iter()
            .filter_map(|(name, filter)| filter.advice(name, dtype).ok())
            .collect();
        if !hints.is_empty() {
            *wanted = Wanted::Candidates(hints);
        }
        if self.builds.is_empty() {
            return Publishers::default();
        }
        let rows = match &table.bound {
            Bound::Files(_, plan, _) => plan.cardinality(&table.host.session),
            Bound::Table(snapshot, _) => snapshot.count(),
        }
        .map_or(0, |n| n.rows());
        Publishers {
            pending: self.probes,
            builds: self
                .builds
                .into_iter()
                .filter_map(|(name, filter)| {
                    let i = schema.index_of(&name).ok()?;
                    schema
                        .field(i)
                        .data_type()
                        .is_integer()
                        .then(|| (i, filter.build(rows, table.host.bank.available())))
                })
                .collect(),
        }
    }
}

#[derive(Default)]
pub(crate) struct Publishers {
    pending: Links,
    builds: Vec<(usize, JoinKeys)>,
}

impl Publishers {
    pub fn collecting(&self) -> bool {
        !self.builds.is_empty()
    }

    /// Advice may arrive while this group is in flight. Use it on the
    /// outgoing keys before the group leaves us. Polars owns the join and
    /// still receives the original rows. Never retain a delivered group.
    pub fn observe(&mut self, chunks: &[ArrayRef], session: &VortexSession) {
        self.builds.retain(|(_, keys)| keys.needed());
        if self.builds.is_empty() {
            return;
        }
        let arrived = self
            .pending
            .extract_if(.., |(_, f)| f.generation() != 0)
            .collect::<Vec<_>>();
        for batch in chunks {
            // Rebind only the integer key. Missing or unconvertible inputs
            // leave a conservative superset, just like an unpublished set.
            let masks = arrived
                .iter()
                .filter_map(|(name, filter)| {
                    let column = batch.as_struct().column_by_name(name)?;
                    let key = session
                        .arrow()
                        .from_arrow_array(ArrayRef::clone(column), true)
                        .ok()?;
                    let rows = StructArray::from_fields(&[(name, key)]).ok()?.into_array();
                    let hint = filter.advice(name, rows.dtype()).ok()?;
                    let tests = Conditions::compile(rows.dtype(), None, &[hint]).ok()?;
                    let mut ctx = ExecutionCtx::new(session.clone());
                    tests.iter().next()?.filter(&rows, &mut ctx).ok()
                })
                .collect::<Vec<_>>();
            for (column, keys) in &mut self.builds {
                let array = batch.as_struct().column(*column);
                downcast_integer_array!(array => {
                    if !masks.is_empty() {
                        let selected = array.iter().enumerate().filter_map(|(i, v)| {
                            v.filter(|_| masks.iter().all(|m| m.value(i)))
                        });
                        keys.extend(selected);
                    } else if array.null_count() == 0 {
                        keys.extend(array.values().iter().copied());
                    } else {
                        keys.extend(array.iter().flatten());
                    }
                } _ => unreachable!("checked integer join column"));
            }
        }
    }

    pub fn finish(&mut self) {
        for (_, keys) in self.builds.drain(..) {
            keys.finish();
        }
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, reason = "A failed step fails the test.")]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StructArray};
    use scandal::condition::Conditions;
    use scandal::condition::join::JoinFilter;
    use scandal::session::new_scan_session;
    use vortex_array::ExecutionCtx;
    use vortex_arrow::ArrowSessionExt;

    use super::Publishers;

    #[test]
    fn late_keys_narrow_the_outgoing_set_without_losing_nulls_or_earlier_groups() {
        let session = new_scan_session();
        let a = JoinFilter::default();
        let b = JoinFilter::default();
        let mut middle = Publishers {
            pending: vec![("in".into(), a.clone())],
            builds: vec![(1, b.build(4, 1024))],
        };
        let batch = |input: Vec<Option<i64>>, output: Vec<i64>| -> ArrayRef {
            let rows = RecordBatch::try_from_iter([
                ("in", Arc::new(Int64Array::from(input)) as ArrayRef),
                ("out", Arc::new(Int64Array::from(output)) as ArrayRef),
            ])
            .unwrap();
            Arc::new(StructArray::from(rows))
        };
        middle.observe(&[batch(vec![Some(9)], vec![10])], &session);
        let mut first = a.build(1, 1024);
        first.extend([2].into_iter());
        first.finish();
        middle.observe(
            &[batch(vec![Some(1), Some(2), None], vec![11, 12, 13])],
            &session,
        );
        middle.finish();

        let rows = batch((10..=13).map(Some).collect(), vec![0; 4]);
        let rows = session.arrow().from_arrow_array(rows, false).unwrap();
        let advice = b.advice("in", rows.dtype()).unwrap();
        let tests = Conditions::compile(rows.dtype(), None, &[advice]).unwrap();
        let hits = tests
            .iter()
            .next()
            .unwrap()
            .filter(&rows, &mut ExecutionCtx::new(session))
            .unwrap();
        assert_eq!(
            [0, 1, 2, 3].map(|i| hits.value(i)),
            [true, false, true, true]
        );
    }
}
