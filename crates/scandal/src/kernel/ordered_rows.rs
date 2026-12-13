//! Stable K-way permutation for sorted batches. The keys are independent of
//! the payload schema, including when a key is absent from the projection.

use std::cmp::Ordering;

use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail};

use super::{
    CompositeKeySpec, DuplicateKeyPolicy, KeyMergeResult, LoserTree, NullsOrder, ProbeKey,
    SortOrder,
};

/// Positions in a concatenation of batches, ordered by their original keys.
pub(crate) fn merge_positions<K: ProbeKey>(
    batches: &[Vec<ArrayRef>],
    spec: Option<&CompositeKeySpec>,
    order: SortOrder,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<u64>> {
    if let Some(spec) = spec {
        let tables = batches
            .iter()
            .map(|cols| spec.encode_columns(cols, ctx))
            .collect::<VortexResult<Vec<_>>>()?;
        return Ok(merge_by(
            tables.iter().map(|t| t.len()),
            |(a, i), (b, j)| tables[a].bytes_at(i).cmp(tables[b].bytes_at(j)),
        ));
    }
    K::merge_indices(batches.iter().map(|cols| &cols[0]), order, ctx)
}

pub(super) fn merge_scalar<'a, T: ProbeKey>(
    columns: impl ExactSizeIterator<Item = &'a ArrayRef>,
    order: SortOrder,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<u64>> {
    let mut keys = Vec::with_capacity(columns.len());
    for column in columns {
        let values = T::from_column(column, ctx)?;
        if values.iter().any(Option::is_none) {
            let valid = column.validity()?.execute_mask(column.len(), ctx)?;
            if values
                .iter()
                .enumerate()
                .any(|(i, v)| v.is_none() && valid.value(i))
            {
                vortex_bail!("incompatible ordered merge key {}", column.dtype());
            }
        }
        keys.push(values);
    }
    Ok(merge_by(
        keys.iter().map(Vec::len),
        |(a, i), (b, j)| match (&keys[a][i], &keys[b][j]) {
            (Some(x), Some(y)) => x.cmp_order(y, order),
            (x, y) => match order.nulls {
                NullsOrder::First => x.is_some().cmp(&y.is_some()),
                NullsOrder::Last => x.is_none().cmp(&y.is_none()),
            },
        },
    ))
}

type Position = (usize, usize);

fn merge_by(
    counts: impl Iterator<Item = usize>,
    compare: impl Fn(Position, Position) -> Ordering,
) -> Vec<u64> {
    let mut total = 0;
    let mut streams = Vec::new();
    let mut heads = Vec::new();
    for (source, count) in counts.enumerate() {
        let mut stream = (0..count).map(move |i| (source, i));
        heads.push(stream.next());
        streams.push((total, stream));
        total += count;
    }
    let cmp = |a: &Position, b: &Position| compare(*a, *b);
    let mut tree = LoserTree::new(heads, DuplicateKeyPolicy::KeepAll, cmp);
    let mut indices = Vec::with_capacity(total);
    while let KeyMergeResult::Single {
        key: (source, row), ..
    } = tree.next_step(|s| streams[s].1.next(), cmp)
    {
        indices.push((streams[source].0 + row) as u64);
    }
    indices
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::scalar::Scalar;
    use vortex_array::{ExecutionCtx, IntoArray};
    use vortex_error::VortexResult;

    use super::merge_positions;
    use crate::kernel::{KeyEncode, ProbeKey, SortOrder};
    use crate::scan::worker::WORKER_SESSION;

    /// A custom order on a signed physical column.
    #[derive(Clone, Debug)]
    struct Magnitude(u64);

    impl KeyEncode for Magnitude {
        fn encode_le(&self, out: &mut Vec<u8>) {
            self.0.encode_le(out);
        }
    }

    impl ProbeKey for Magnitude {
        fn cmp_order(&self, other: &Self, order: SortOrder) -> Ordering {
            order.cmp_ord(&self.0, &other.0)
        }

        fn from_scalar(s: &Scalar) -> Option<Self> {
            i64::from_scalar(s).map(|v| Self(v.unsigned_abs()))
        }
    }

    #[test]
    fn custom_order_and_source_ties_survive_physical_merge() -> VortexResult<()> {
        let batches = [[1_i64, -3, 6], [-1, -2, 9], [0, 2, 3]]
            .map(|keys| vec![PrimitiveArray::from_iter(keys).into_array()]);
        let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
        let indices =
            merge_positions::<Magnitude>(&batches, None, SortOrder::ascending_sql(), &mut ctx)?;
        assert_eq!(indices, [6, 0, 3, 4, 7, 1, 8, 2, 5]);
        Ok(())
    }
}
