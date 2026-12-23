//! Ordered key contracts, little-endian encoding and variable-width key conversions.

use std::cmp::Ordering;
use std::fmt;

use vortex_array::arrays::VarBinViewArray;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_err};

use super::SortOrder;
#[cfg(feature = "probe")]
use crate::kernel::ordered_rows::merge_scalar;

/// Encodes sorted probe keys into `KeySlice` byte buffers for `LeafNode::probe_sorted`.
pub trait KeyEncode {
    fn encode_le(&self, out: &mut Vec<u8>);
}

macro_rules! impl_le_key_encode {
    ($($t:ty),+ $(,)?) => {
        $(
            impl KeyEncode for $t {
                fn encode_le(&self, out: &mut Vec<u8>) {
                    out.extend_from_slice(&self.to_le_bytes());
                }
            }
        )+
    };
}

impl_le_key_encode!(i8, i16, i32, i64, u8, u16, u32, u64, f32, f64);

impl KeyEncode for [u8] {
    fn encode_le(&self, out: &mut Vec<u8>) {
        let len = u32::try_from(self.len()).unwrap_or(u32::MAX);
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(self);
    }
}

impl KeyEncode for &[u8] {
    fn encode_le(&self, out: &mut Vec<u8>) {
        (*self).encode_le(out);
    }
}

impl KeyEncode for Vec<u8> {
    fn encode_le(&self, out: &mut Vec<u8>) {
        self.as_slice().encode_le(out);
    }
}

impl KeyEncode for str {
    fn encode_le(&self, out: &mut Vec<u8>) {
        self.as_bytes().encode_le(out);
    }
}

impl KeyEncode for &str {
    fn encode_le(&self, out: &mut Vec<u8>) {
        (*self).encode_le(out);
    }
}

impl KeyEncode for String {
    fn encode_le(&self, out: &mut Vec<u8>) {
        self.as_str().encode_le(out);
    }
}

/// Ordered key contract for `SortedProbe` and `Merge`, supporting integers, IEEE/ALP floats (`±0.0`), and strings.
pub trait ProbeKey: Clone + fmt::Debug + KeyEncode + Send + 'static {
    /// Encode one ordered batch for the key column the leaf will see.
    /// Values outside its representable domain cannot match. Return the
    /// number of keys actually encoded, excluding those values.
    fn encode_batch<'a>(
        keys: impl Iterator<Item = &'a Self>,
        _dtype: &DType,
        out: &mut Vec<u8>,
    ) -> VortexResult<usize>
    where
        Self: 'a,
    {
        Ok(keys.inspect(|k| k.encode_le(out)).count())
    }

    /// Compares `self` and `other` under `order` (`±0.0` equal in float order).
    fn cmp_order(&self, other: &Self, order: SortOrder) -> Ordering;

    /// Converts a zone-map boundary `Scalar` into `Self` (`None` if null or incompatible).
    fn from_scalar(s: &Scalar) -> Option<Self>;

    /// Converts every element of `column` into `Self` (`None` where null or incompatible).
    ///
    /// The default goes element by element through [`Self::from_scalar`]; keys with a native
    /// array layout read the canonical array directly.
    fn from_column(column: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Option<Self>>> {
        (0..column.len())
            .map(|idx| Ok(Self::from_scalar(&column.execute_scalar(idx, ctx)?)))
            .collect()
    }

    /// Stable row order in a concatenation of sorted physical columns.
    /// Anti-join survivors may exceed the lookup domain. Narrow numeric
    /// probes override this method to compare at full physical width.
    #[cfg(feature = "probe")]
    fn merge_indices<'a>(
        columns: impl ExactSizeIterator<Item = &'a ArrayRef>,
        order: SortOrder,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<u64>> {
        merge_scalar::<Self>(columns, order, ctx)
    }

    /// Lower endpoints in scan order. A prefix starts before all of its extensions.
    #[inline]
    fn cmp_lower(&self, other: &Self, order: SortOrder) -> Ordering {
        self.cmp_order(other, order)
    }

    /// Upper endpoints in scan order. A prefix ends after all of its extensions.
    #[inline]
    fn cmp_upper(&self, other: &Self, order: SortOrder) -> Ordering {
        self.cmp_order(other, order)
    }

    /// Whether every key covered by this upper bound strictly precedes `lower`.
    #[inline]
    fn upper_before(&self, lower: &Self, order: SortOrder) -> bool {
        self.cmp_order(lower, order).is_lt()
    }
}

impl ProbeKey for String {
    fn encode_batch<'a>(
        keys: impl Iterator<Item = &'a Self>,
        dtype: &DType,
        out: &mut Vec<u8>,
    ) -> VortexResult<usize>
    where
        Self: 'a,
    {
        if !matches!(dtype, DType::Utf8(_)) {
            return Err(vortex_err!("incompatible byte probe key for {dtype}"));
        }
        Ok(keys.inspect(|k| k.encode_le(out)).count())
    }

    #[inline]
    fn cmp_order(&self, other: &Self, order: SortOrder) -> Ordering {
        order.cmp_ord(&self.as_bytes(), &other.as_bytes())
    }

    fn from_scalar(s: &Scalar) -> Option<Self> {
        let utf8 = s.as_utf8_opt()?;
        utf8.value().map(|v| v.as_str().to_owned())
    }

    fn from_column(column: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Option<Self>>> {
        bytes_column(column, ctx, |bytes| {
            std::str::from_utf8(bytes)
                .map(str::to_owned)
                .map_err(|e| vortex_err!("invalid UTF-8 in key column: {e}"))
        })
    }

    #[cfg(feature = "probe")]
    fn merge_indices<'a>(
        columns: impl ExactSizeIterator<Item = &'a ArrayRef>,
        order: SortOrder,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<u64>> {
        crate::kernel::ordered_rows::merge_bytes(columns, false, order, ctx)
    }
}

impl ProbeKey for Vec<u8> {
    fn encode_batch<'a>(
        keys: impl Iterator<Item = &'a Self>,
        dtype: &DType,
        out: &mut Vec<u8>,
    ) -> VortexResult<usize>
    where
        Self: 'a,
    {
        if !matches!(dtype, DType::Utf8(_) | DType::Binary(_)) {
            return Err(vortex_err!("incompatible byte probe key for {dtype}"));
        }
        Ok(keys.inspect(|k| k.encode_le(out)).count())
    }

    #[inline]
    fn cmp_order(&self, other: &Self, order: SortOrder) -> Ordering {
        order.cmp_ord(&self.as_slice(), &other.as_slice())
    }

    fn from_scalar(s: &Scalar) -> Option<Self> {
        if let Some(bin) = s.as_binary_opt() {
            return bin.value().map(|b| b.as_slice().to_vec());
        }
        let utf8 = s.as_utf8_opt()?;
        utf8.value().map(|v| v.as_bytes().to_vec())
    }

    fn from_column(column: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Option<Self>>> {
        bytes_column(column, ctx, |bytes| Ok(bytes.to_vec()))
    }

    #[cfg(feature = "probe")]
    fn merge_indices<'a>(
        columns: impl ExactSizeIterator<Item = &'a ArrayRef>,
        order: SortOrder,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<u64>> {
        crate::kernel::ordered_rows::merge_bytes(columns, true, order, ctx)
    }
}

/// Zero-allocation borrow of row `idx`'s bytes from a `VarBinViewArray`.
#[inline]
pub(crate) fn vbv_bytes(vbv: &VarBinViewArray, idx: usize) -> &[u8] {
    let v = &vbv.views()[idx];
    if v.is_inlined() {
        v.as_inlined().value()
    } else {
        let view = v.as_view();
        let off = view.offset as usize;
        &vbv.buffer(view.buffer_index as usize).as_slice()[off..off + view.size as usize]
    }
}

/// `column`'s UTF-8 or binary values, each converted by `convert`.
fn bytes_column<K>(
    column: &ArrayRef,
    ctx: &mut ExecutionCtx,
    convert: impl Fn(&[u8]) -> VortexResult<K>,
) -> VortexResult<Vec<Option<K>>> {
    let mask = column.validity()?.execute_mask(column.len(), ctx)?;
    let views = column.clone().execute::<VarBinViewArray>(ctx)?;
    (0..column.len())
        .map(|idx| {
            mask.value(idx)
                .then(|| convert(vbv_bytes(&views, idx)))
                .transpose()
        })
        .collect()
}
