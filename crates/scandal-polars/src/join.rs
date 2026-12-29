//! Translate the host's proven key equalities into scan advice.
use arrow_array::{Array, ArrayRef, cast::AsArray, downcast_integer_array};
use arrow_schema::Schema;
use scandal::condition::join::{JoinFilter, JoinKeys};
use scandal::scan::Wanted;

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
        Publishers(
            self.builds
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
        )
    }
}

#[derive(Default)]
pub(crate) struct Publishers(Vec<(usize, JoinKeys)>);

impl Publishers {
    pub fn observe(&mut self, batch: &ArrayRef) {
        self.0.retain(|(_, keys)| keys.needed());
        for (column, keys) in &mut self.0 {
            let array = batch.as_struct().column(*column);
            downcast_integer_array!(array => {
                if array.null_count() == 0 {
                    keys.extend(array.values().iter().copied());
                } else {
                    keys.extend(array.iter().flatten());
                }
            } _ => unreachable!("checked integer join column"));
        }
    }

    pub fn finish(&mut self) {
        for (_, keys) in self.0.drain(..) {
            keys.finish();
        }
    }
}
