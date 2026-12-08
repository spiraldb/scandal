//! Typed ordered `MergeKey` extraction, zero-alloc `RowKeyTable` support, and null-aware
//! `SortOrder` comparator for Driver 3 (`Merge`).

use std::cmp::Ordering;

use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::{Chunked, ChunkedArray, PrimitiveArray, VarBinViewArray};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::BufferMut;
use vortex_error::VortexResult;
use vortex_row::{RowEncoder, RowSortField};

use crate::kernel::{NullsOrder, ProbeKey, RowKey, RowKeyTable, SortDirection, SortOrder};

/// Zero-copy non-null primitive slice, zero-per-row-alloc `vortex-row` table, or nullable fallback
/// for decoded `MergeKey` columns.
pub enum ExtractedKeys<K> {
    /// Zero-copy `PrimitiveArray` slice when `mask.all_true()` (zero heap allocation!).
    NonNullPrim(PrimitiveArray),
    /// Contiguous `vortex-row` `ListView<u8>` buffer table (`0` per-row `String`/`Vec<u8>` allocations!).
    RowEncoded(RowKeyTable),
    /// General nullable or owned key vector (`None` = SQL `NULL`).
    Nullable(Vec<Option<K>>),
}

/// Ordered sort-key contract for $K$-way `Merge` (`LoserTree` + `ZoneKeySpan` passthrough).
pub trait MergeKey: ProbeKey + Send + Sync + 'static {
    /// Extracts a vector of `Option<Self>` (`None` = SQL `NULL`) from a decoded key column array.
    fn extract_column(arr: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Option<Self>>>;

    /// Extracts zero-copy non-null primitive keys when possible, falling back to `extract_column`.
    fn extract_keys_fast(
        arr: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ExtractedKeys<Self>> {
        Ok(ExtractedKeys::Nullable(Self::extract_column(arr, ctx)?))
    }

    /// Extracts zero-copy non-null primitive keys directly from leaf chunks when possible.
    fn extract_keys_from_chunks(
        chunks: &[ArrayRef],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ExtractedKeys<Self>> {
        if chunks.is_empty() {
            return Ok(ExtractedKeys::Nullable(Vec::new()));
        }
        if chunks.len() == 1 {
            return Self::extract_keys_fast(&chunks[0], ctx);
        }
        let mut out = Vec::with_capacity(chunks.iter().map(ArrayRef::len).sum());
        for ch in chunks {
            out.extend(Self::extract_column(ch, ctx)?);
        }
        Ok(ExtractedKeys::Nullable(out))
    }

    /// Extracts keys with access to the column's [`SortOrder`], enabling `String`/`Vec<u8>`/`RowKey`
    /// to encode directly into a contiguous [`RowKeyTable`] via `vortex-row` with **zero per-row
    /// `String`/`Vec<u8>` heap allocations**!
    fn extract_keys_ordered_from_chunks(
        chunks: &[ArrayRef],
        _order: SortOrder,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ExtractedKeys<Self>> {
        Self::extract_keys_from_chunks(chunks, ctx)
    }

    /// Borrows the underlying slice of `PrimitiveArray` when `Self` is a native primitive key.
    fn borrow_prim_slice(_prim: &PrimitiveArray) -> Option<&[Self]> {
        None
    }
}

fn encode_single_col_chunks_to_row_table(
    chunks: &[ArrayRef],
    order: SortOrder,
    ctx: &mut ExecutionCtx,
) -> VortexResult<RowKeyTable> {
    if chunks.is_empty() {
        return Ok(RowKeyTable::empty());
    }
    let arr = if chunks.len() == 1 {
        chunks[0].clone()
    } else {
        let dt = chunks[0].dtype().clone();
        ChunkedArray::try_new(chunks.to_vec(), dt)?
            .into_array()
            .execute::<Canonical>(ctx)?
            .into_array()
    };
    if arr.is_empty() {
        return Ok(RowKeyTable::empty());
    }
    let field = RowSortField::new(
        matches!(order.direction, SortDirection::Descending),
        matches!(order.nulls, NullsOrder::First),
    );
    let lv = RowEncoder::new([field]).encode(&[arr], ctx)?;
    RowKeyTable::from_list_view(lv, ctx)
}

/// Null-aware wrapper around `K` ordered according to an explicit [`SortOrder`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NullableKey<K>(pub Option<K>);

impl<K: MergeKey> NullableKey<K> {
    #[inline]
    pub fn cmp_with_order(&self, other: &Self, order: SortOrder) -> Ordering {
        match (&self.0, &other.0) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => match order.nulls {
                NullsOrder::First => Ordering::Less,
                NullsOrder::Last => Ordering::Greater,
            },
            (Some(_), None) => match order.nulls {
                NullsOrder::First => Ordering::Greater,
                NullsOrder::Last => Ordering::Less,
            },
            (Some(a), Some(b)) => a.cmp_order(b, order),
        }
    }
}

macro_rules! impl_prim_merge_key {
    ($t:ty) => {
        impl MergeKey for $t {
            fn extract_column(
                arr: &ArrayRef,
                ctx: &mut ExecutionCtx,
            ) -> VortexResult<Vec<Option<Self>>> {
                let len = arr.len();
                let mask = arr.validity()?.execute_mask(len, ctx)?;
                let prim = arr.clone().execute::<PrimitiveArray>(ctx)?;
                let slice = prim.as_slice::<$t>();
                let mut out = Vec::with_capacity(len);
                if mask.all_true() {
                    out.extend(slice.iter().copied().map(Some));
                } else {
                    for (idx, &val) in slice.iter().enumerate() {
                        if mask.value(idx) {
                            out.push(Some(val));
                        } else {
                            out.push(None);
                        }
                    }
                }
                Ok(out)
            }

            fn extract_keys_fast(
                arr: &ArrayRef,
                ctx: &mut ExecutionCtx,
            ) -> VortexResult<ExtractedKeys<Self>> {
                let len = arr.len();
                let mask = arr.validity()?.execute_mask(len, ctx)?;
                let prim = if let Some(chunked) = arr.as_opt::<Chunked>()
                    && chunked.nchunks() > 1
                {
                    let mut buf = BufferMut::<$t>::with_capacity(len);
                    for ch in chunked.iter_chunks() {
                        let p = ch.clone().execute::<PrimitiveArray>(ctx)?;
                        buf.extend_from_slice(p.as_slice::<$t>());
                    }
                    let validity = if !arr.dtype().is_nullable() {
                        Validity::NonNullable
                    } else if mask.all_true() {
                        Validity::AllValid
                    } else {
                        Validity::from(mask.to_bit_buffer())
                    };
                    PrimitiveArray::new(buf.freeze(), validity)
                } else {
                    arr.clone().execute::<PrimitiveArray>(ctx)?
                };
                if mask.all_true() {
                    return Ok(ExtractedKeys::NonNullPrim(prim));
                }
                let slice = prim.as_slice::<$t>();
                let mut out = Vec::with_capacity(len);
                for (idx, &val) in slice.iter().enumerate() {
                    if mask.value(idx) {
                        out.push(Some(val));
                    } else {
                        out.push(None);
                    }
                }
                Ok(ExtractedKeys::Nullable(out))
            }

            fn extract_keys_from_chunks(
                chunks: &[ArrayRef],
                ctx: &mut ExecutionCtx,
            ) -> VortexResult<ExtractedKeys<Self>> {
                if chunks.is_empty() {
                    return Ok(ExtractedKeys::Nullable(Vec::new()));
                }
                if chunks.len() == 1 {
                    return Self::extract_keys_fast(&chunks[0], ctx);
                }
                let total_len: usize = chunks.iter().map(ArrayRef::len).sum();
                let mut buf = BufferMut::<$t>::with_capacity(total_len);
                let mut all_valid = true;
                let mut masks = Vec::with_capacity(chunks.len());
                for ch in chunks {
                    let m = ch.validity()?.execute_mask(ch.len(), ctx)?;
                    if !m.all_true() {
                        all_valid = false;
                    }
                    masks.push(m);
                    let p = ch.clone().execute::<PrimitiveArray>(ctx)?;
                    buf.extend_from_slice(p.as_slice::<$t>());
                }
                if all_valid {
                    let validity = if chunks[0].dtype().is_nullable() {
                        Validity::AllValid
                    } else {
                        Validity::NonNullable
                    };
                    return Ok(ExtractedKeys::NonNullPrim(PrimitiveArray::new(
                        buf.freeze(),
                        validity,
                    )));
                }
                let slice = buf.as_slice();
                let mut out = Vec::with_capacity(total_len);
                let mut pos = 0usize;
                for m in masks {
                    for i in 0..m.len() {
                        if m.value(i) {
                            out.push(Some(slice[pos + i]));
                        } else {
                            out.push(None);
                        }
                    }
                    pos += m.len();
                }
                Ok(ExtractedKeys::Nullable(out))
            }

            #[inline]
            fn borrow_prim_slice(prim: &PrimitiveArray) -> Option<&[Self]> {
                Some(prim.as_slice::<$t>())
            }
        }
    };
}

impl_prim_merge_key!(i32);
impl_prim_merge_key!(i64);
impl_prim_merge_key!(u32);
impl_prim_merge_key!(u64);
impl_prim_merge_key!(f64);

impl MergeKey for String {
    fn extract_column(arr: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Option<Self>>> {
        let len = arr.len();
        let mask = arr.validity()?.execute_mask(len, ctx)?;
        let vbv = arr.clone().execute::<VarBinViewArray>(ctx)?;
        let mut out = Vec::with_capacity(len);
        let all_valid = mask.all_true();
        for idx in 0..len {
            if all_valid || mask.value(idx) {
                let bytes = vbv.bytes_at(idx);
                let s = std::str::from_utf8(bytes.as_slice()).map_err(|e| {
                    vortex_error::vortex_err!("Invalid UTF-8 in Merge string key column: {e}")
                })?;
                out.push(Some(s.to_owned()));
            } else {
                out.push(None);
            }
        }
        Ok(out)
    }

    fn extract_keys_ordered_from_chunks(
        chunks: &[ArrayRef],
        order: SortOrder,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ExtractedKeys<Self>> {
        let table = encode_single_col_chunks_to_row_table(chunks, order, ctx)?;
        Ok(ExtractedKeys::RowEncoded(table))
    }
}

impl MergeKey for Vec<u8> {
    fn extract_column(arr: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Option<Self>>> {
        let len = arr.len();
        let mask = arr.validity()?.execute_mask(len, ctx)?;
        let vbv = arr.clone().execute::<VarBinViewArray>(ctx)?;
        let mut out = Vec::with_capacity(len);
        let all_valid = mask.all_true();
        for idx in 0..len {
            if all_valid || mask.value(idx) {
                out.push(Some(vbv.bytes_at(idx).as_slice().to_vec()));
            } else {
                out.push(None);
            }
        }
        Ok(out)
    }

    fn extract_keys_ordered_from_chunks(
        chunks: &[ArrayRef],
        order: SortOrder,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ExtractedKeys<Self>> {
        let table = encode_single_col_chunks_to_row_table(chunks, order, ctx)?;
        Ok(ExtractedKeys::RowEncoded(table))
    }
}

impl MergeKey for RowKey {
    fn extract_column(arr: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Option<Self>>> {
        let table = encode_single_col_chunks_to_row_table(
            std::slice::from_ref(arr),
            SortOrder::ascending_sql(),
            ctx,
        )?;
        Ok((0..table.len()).map(|i| Some(table.key_at(i))).collect())
    }

    fn extract_keys_fast(
        arr: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ExtractedKeys<Self>> {
        let table = encode_single_col_chunks_to_row_table(
            std::slice::from_ref(arr),
            SortOrder::ascending_sql(),
            ctx,
        )?;
        Ok(ExtractedKeys::RowEncoded(table))
    }

    fn extract_keys_ordered_from_chunks(
        chunks: &[ArrayRef],
        order: SortOrder,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ExtractedKeys<Self>> {
        let table = encode_single_col_chunks_to_row_table(chunks, order, ctx)?;
        Ok(ExtractedKeys::RowEncoded(table))
    }
}
