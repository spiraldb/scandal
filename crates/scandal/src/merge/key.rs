//! Typed ordered `MergeKey` extraction and null-aware `SortOrder` comparator for Driver 3 (`Merge`).

use std::cmp::Ordering;

use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;

use crate::kernel::{NullsOrder, SortOrder};
use crate::semi_join::key_stream::ProbeKey;

/// Ordered sort-key contract for $K$-way `Merge` (`LoserTree` + `ZoneKeySpan` passthrough).
pub trait MergeKey: ProbeKey + Send + Sync + 'static {
    /// Extracts a vector of `Option<Self>` (`None` = SQL `NULL`) from a decoded key column array.
    fn extract_column(arr: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Option<Self>>>;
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
        }
    };
}

impl_prim_merge_key!(i32);
impl_prim_merge_key!(i64);
impl_prim_merge_key!(u32);
impl_prim_merge_key!(u64);
impl_prim_merge_key!(f64);

impl MergeKey for String {
    fn extract_column(
        arr: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<Option<Self>>> {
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
}
