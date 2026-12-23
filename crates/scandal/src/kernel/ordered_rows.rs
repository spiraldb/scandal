//! Stable K-way permutation for sorted batches. The keys are independent of
//! the payload schema, including when a key is absent from the projection.

use std::cmp::Ordering;

use vortex_array::arrays::VarBinViewArray;
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail};
use vortex_mask::Mask;

use super::probe::vbv_bytes;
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

pub(super) fn merge_bytes<'a>(
    columns: impl ExactSizeIterator<Item = &'a ArrayRef>,
    allow_binary: bool,
    order: SortOrder,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<u64>> {
    struct ByteStream {
        views: Option<VarBinViewArray>,
        valid: Mask,
        all_valid: bool,
        len: usize,
    }

    let mut cols = Vec::with_capacity(columns.len());
    for column in columns {
        let len = column.len();
        if matches!(column.dtype(), DType::Null) {
            cols.push(ByteStream {
                views: None,
                valid: Mask::new_false(len),
                all_valid: false,
                len,
            });
            continue;
        }
        let ok_dtype = matches!(column.dtype(), DType::Utf8(_))
            || (allow_binary && matches!(column.dtype(), DType::Binary(_)));
        if !ok_dtype {
            vortex_bail!("incompatible ordered merge key {}", column.dtype());
        }
        let valid = column.validity()?.execute_mask(len, ctx)?;
        let all_valid = valid.all_true();
        let views = column.clone().execute::<VarBinViewArray>(ctx)?;
        cols.push(ByteStream {
            views: Some(views),
            valid,
            all_valid,
            len,
        });
    }

    let value_at = |source: usize, row: usize| -> Option<&[u8]> {
        let col = &cols[source];
        if !col.all_valid && !col.valid.value(row) {
            return None;
        }
        col.views.as_ref().map(|views| vbv_bytes(views, row))
    };

    Ok(merge_by(
        cols.iter().map(|c| c.len),
        |(a, i), (b, j)| match (value_at(a, i), value_at(b, j)) {
            (Some(x), Some(y)) => order.cmp_ord(&x, &y),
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

    #[test]
    fn zero_alloc_bytes_merge_matches_scalar_oracle_across_orders() -> VortexResult<()> {
        use crate::kernel::{NullsOrder, SortDirection};
        use vortex_array::arrays::VarBinViewArray;

        let mut ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        let orders = [
            SortOrder {
                direction: SortDirection::Ascending,
                nulls: NullsOrder::First,
                null_eq: true,
                nan_eq: false,
            },
            SortOrder {
                direction: SortDirection::Ascending,
                nulls: NullsOrder::Last,
                null_eq: true,
                nan_eq: false,
            },
            SortOrder {
                direction: SortDirection::Descending,
                nulls: NullsOrder::First,
                null_eq: true,
                nan_eq: false,
            },
            SortOrder {
                direction: SortDirection::Descending,
                nulls: NullsOrder::Last,
                null_eq: true,
                nan_eq: false,
            },
        ];

        for order in orders {
            let mut s0: Vec<Option<&str>> = vec![
                None,
                Some(""),
                Some("alpha"),
                Some("outline-string-longer-than-twelve-bytes-01"),
                Some("zeta"),
            ];
            let mut s1: Vec<Option<&str>> = vec![
                Some("alpha"),
                Some("beta"),
                Some("outline-string-longer-than-twelve-bytes-02"),
                None,
            ];
            let sort_opt = |a: &Option<&str>, b: &Option<&str>| match (a, b) {
                (Some(x), Some(y)) => order.cmp_ord(x, y),
                (x, y) => match order.nulls {
                    NullsOrder::First => x.is_some().cmp(&y.is_some()),
                    NullsOrder::Last => x.is_none().cmp(&y.is_none()),
                },
            };
            s0.sort_by(sort_opt);
            s1.sort_by(sort_opt);

            let batches = [
                vec![VarBinViewArray::from_iter_nullable_str(s0).into_array()],
                vec![VarBinViewArray::from_iter_nullable_str(s1).into_array()],
            ];
            let fast_str = merge_positions::<String>(&batches, None, order, &mut ctx)?;
            let oracle_str = super::merge_scalar::<String>(
                batches.iter().map(|cols| &cols[0]),
                order,
                &mut ctx,
            )?;
            assert_eq!(fast_str, oracle_str);

            let fast_bytes = merge_positions::<Vec<u8>>(&batches, None, order, &mut ctx)?;
            let oracle_bytes = super::merge_scalar::<Vec<u8>>(
                batches.iter().map(|cols| &cols[0]),
                order,
                &mut ctx,
            )?;
            assert_eq!(fast_bytes, oracle_bytes);
        }
        Ok(())
    }
}
