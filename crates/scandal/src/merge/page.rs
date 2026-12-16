//! Decoded keys retained across bounded merge waves.

use crate::kernel::row_set::RowSetRepr;
use std::cmp::Ordering;
use std::sync::Arc;

use vortex_array::arrays::{BoolArray, PrimitiveArray};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_ensure};

use super::key::{ExtractedKeys, MergeKey};
use crate::kernel::{NullsOrder, SortOrder};
use crate::plan::{Plan, RowSet};

#[derive(Debug)]
pub(super) struct PagePrefix<K> {
    pub(super) plan: Arc<Plan>,
    pub(super) rows: RowSet,
    pub(super) chunks: Vec<Vec<ArrayRef>>,
    pub(super) validity: Option<BoolArray>,
    pub(super) keys: ExtractedKeys<K>,
}

/// The head is a dense ordinal in decoded key space. Physical rows can have
/// gaps from deletes, and raw columns can have different chunk boundaries.
#[derive(Debug)]
pub(super) struct KeyPage<K> {
    plan: Arc<Plan>,
    rows: RowSet,
    columns: Vec<PageColumn>,
    validity: Option<BoolArray>,
    keys: ExtractedKeys<K>,
    head: usize,
    len: usize,
}

#[derive(Debug)]
struct PageColumn {
    chunks: Vec<ArrayRef>,
    index: usize,
    offset: usize,
}

impl PageColumn {
    fn take(&mut self, mut count: usize) -> VortexResult<Vec<ArrayRef>> {
        if self.index == 0
            && self.offset == 0
            && self.chunks.len() == 1
            && self.chunks[0].len() == count
        {
            return Ok(std::mem::take(&mut self.chunks));
        }
        let mut out = Vec::new();
        while count > 0 {
            let chunk = &self.chunks[self.index];
            let n = count.min(chunk.len() - self.offset);
            if n > 0 {
                out.push(chunk.slice(self.offset..self.offset + n)?);
                self.offset += n;
                count -= n;
            }
            if self.offset == chunk.len() {
                self.index += 1;
                self.offset = 0;
            }
        }
        Ok(out)
    }
}

impl<K: MergeKey> KeyPage<K> {
    pub(super) fn new(
        plan: Arc<Plan>,
        rows: RowSet,
        chunks: Vec<Vec<ArrayRef>>,
        validity: Option<BoolArray>,
        keys: ExtractedKeys<K>,
    ) -> VortexResult<Self> {
        let len = match &keys {
            ExtractedKeys::NonNullPrim(array) => {
                vortex_ensure!(
                    K::borrow_prim_slice(array).is_some(),
                    "incompatible primitive merge key"
                );
                array.len()
            }
            ExtractedKeys::Nullable(values) => values.len(),
            ExtractedKeys::RowEncoded(table) => table.len(),
        };
        vortex_ensure!(
            rows.len() == len as u64,
            "merge key count differs from selected rows"
        );
        vortex_ensure!(
            validity.as_ref().is_none_or(|v| v.len() == len)
                && chunks
                    .iter()
                    .all(|col| col.iter().map(ArrayRef::len).sum::<usize>() == len),
            "merge key chunks or parent validity differ from selected rows"
        );
        let columns = chunks
            .into_iter()
            .map(|chunks| PageColumn {
                chunks,
                index: 0,
                offset: 0,
            })
            .collect();
        Ok(Self {
            plan,
            rows,
            columns,
            validity,
            keys,
            head: 0,
            len,
        })
    }

    /// The original buffers stay resident until the last prefix is consumed.
    pub(super) fn row_count(&self) -> usize {
        self.len
    }

    pub(super) fn remaining(&self) -> usize {
        self.len - self.head
    }

    pub(super) fn is_encoded(&self) -> bool {
        matches!(self.keys, ExtractedKeys::RowEncoded(_))
    }

    fn scalar(&self, index: usize) -> Option<&K> {
        match &self.keys {
            ExtractedKeys::NonNullPrim(array) => K::borrow_prim_slice(array).map(|s| &s[index]),
            ExtractedKeys::Nullable(values) => values[index].as_ref(),
            ExtractedKeys::RowEncoded(_) => unreachable!("mixed merge key representations"),
        }
    }

    /// Both offsets are relative to the first unconsumed key in their page.
    pub(super) fn compare(&self, i: usize, other: &Self, j: usize, order: SortOrder) -> Ordering {
        let (a, b) = (self.head + i, other.head + j);
        if let (ExtractedKeys::RowEncoded(x), ExtractedKeys::RowEncoded(y)) =
            (&self.keys, &other.keys)
        {
            // Encoding already includes direction and null placement per field.
            return x.bytes_at(a).cmp(y.bytes_at(b));
        }
        match (self.scalar(a), other.scalar(b)) {
            (Some(x), Some(y)) => x.cmp_order(y, order),
            (x, y) => match order.nulls {
                NullsOrder::First => x.is_some().cmp(&y.is_some()),
                NullsOrder::Last => x.is_none().cmp(&y.is_none()),
            },
        }
    }

    fn prefix_rows(&mut self, end: usize) -> VortexResult<RowSet> {
        if self.head == 0 && end == self.len {
            return Ok(std::mem::take(&mut self.rows));
        }
        if let RowSetRepr::Range(range) = self.rows.repr() {
            return Ok(RowSet::from_range(
                range.start + self.head as u64..range.start + end as u64,
            ));
        }
        // Build the selection order only when a sparse page actually needs splitting.
        if !matches!(self.rows.repr(), RowSetRepr::Indices(_)) {
            let indices = self.rows.to_runs_vec().into_iter().flatten().collect();
            self.rows = RowSet::indexed(indices)?;
        }
        let RowSetRepr::Indices(indices) = self.rows.repr() else {
            unreachable!()
        };
        let selected = &indices[self.head..end];
        let first = selected[0];
        match first.checked_add(selected.len() as u64) {
            Some(stop) if selected[selected.len() - 1] == stop - 1 => {
                Ok(RowSet::from_range(first..stop))
            }
            _ => RowSet::indexed(Arc::from(selected)),
        }
    }

    pub(super) fn take(
        &mut self,
        count: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<PagePrefix<K>> {
        vortex_ensure!(
            count > 0 && count <= self.remaining(),
            "invalid merge prefix length {count}"
        );
        let end = self.head + count;
        let range = self.head..end;
        let validity = self
            .validity
            .as_ref()
            .map(|v| v.slice(range.clone())?.execute::<BoolArray>(ctx))
            .transpose()?;
        let chunks = self
            .columns
            .iter_mut()
            .map(|col| col.take(count))
            .collect::<VortexResult<_>>()?;
        let keys = match &mut self.keys {
            ExtractedKeys::NonNullPrim(array) => {
                ExtractedKeys::NonNullPrim(array.slice(range)?.execute::<PrimitiveArray>(ctx)?)
            }
            ExtractedKeys::RowEncoded(table) => ExtractedKeys::RowEncoded(table.slice(range)),
            ExtractedKeys::Nullable(values) if count == self.len => {
                ExtractedKeys::Nullable(std::mem::take(values))
            }
            ExtractedKeys::Nullable(values) => {
                ExtractedKeys::Nullable(values[range].iter_mut().map(Option::take).collect())
            }
        };
        let rows = self.prefix_rows(end)?;
        self.head = end;
        Ok(PagePrefix {
            plan: Arc::clone(&self.plan),
            rows,
            chunks,
            validity,
            keys,
        })
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::arrays::{BoolArray, PrimitiveArray};
    use vortex_array::scalar::Scalar;
    use vortex_array::{ExecutionCtx, IntoArray};
    use vortex_error::VortexResult;

    use super::{ExtractedKeys, KeyPage, RowSet, SortOrder};
    use crate::plan::combinators::ConstantLeaf;
    use crate::scan::worker::WORKER_SESSION;

    #[test]
    fn sparse_prefixes_keep_raw_chunks_and_null_parents_aligned() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
        let mut page = KeyPage::new(
            ConstantLeaf::new(Scalar::from(0_i64), 20).into_plan(),
            RowSet::from_ranges([2..4, 9..11, 15..16]),
            vec![vec![
                PrimitiveArray::from_iter([1_i64, 2]).into_array(),
                PrimitiveArray::from_iter([3_i64, 4, 5]).into_array(),
            ]],
            Some(BoolArray::from_iter([true, true, true, false, false])),
            ExtractedKeys::Nullable(vec![Some(1_i64), Some(2), Some(3), None, None]),
        )?;
        let first = page.take(1, &mut ctx)?;
        assert_eq!(first.rows, RowSet::from_range(2..3));
        assert!(
            page.compare(1, &page, 2, SortOrder::ascending_sql())
                .is_lt()
        );
        let middle = page.take(3, &mut ctx)?;
        assert_eq!(middle.rows, RowSet::from_ranges([3..4, 9..11]));
        let mut raw = Vec::new();
        for chunk in middle.chunks.into_iter().flatten() {
            raw.extend_from_slice(chunk.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>());
        }
        assert_eq!(raw, [2, 3, 4]);
        let bits = middle
            .validity
            .map(|v| v.into_bit_buffer().iter().collect::<Vec<_>>());
        assert_eq!(bits, Some(vec![true, true, false]));
        assert!(matches!(middle.keys, ExtractedKeys::Nullable(v) if v == [Some(2), Some(3), None]));
        assert_eq!(page.take(1, &mut ctx)?.rows, RowSet::from_range(15..16));
        assert_eq!(page.remaining(), 0);
        Ok(())
    }
}
