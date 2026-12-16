//! `CompressedProbe`: direct sorted probing over compressed encodings (`R10`, `S8`).
//!
//! Handles explicit `SortOrder { direction, nulls, null_eq, nan_eq }`, null-only zones,
//! `ALP` patch exclusion + `±0.0` patch probing (`ALP` stores `-0.0` in patches and leaves dummy
//! fill values at patched slots!), `FoR` key clamping before subtraction (preventing integer
//! underflow), `Dict` / `RunEnd` / `BitPacked` direct encoded probing, and `FSST` sparse scalar
//! decode vs dense L1 `VarBinView` decode (since `FSST` symbol codes are NOT order-preserving).

mod sparse;

use std::cmp::Ordering;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use alp::{ALPFloat, Exponents};
use fsst::{Decompressor, ESCAPE_CODE as FSST_ESCAPE_CODE, Symbol};
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::varbinview::build_views::{MAX_BUFFER_LEN, build_views};
use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, NativePType, Nullability, PType};
use vortex_array::match_each_integer_ptype;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::{ByteBuffer, ByteBufferMut};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use crate::kernel::gallop::ZoneGallop;
use crate::kernel::row_set::RowSet;
use crate::kernel::sorted_array::is_temporal;

/// Extra tail headroom keeping [`fsst::Decompressor::decompress_into`] on its wide 8-byte store loop.
const FSST_DECODE_SLACK: usize = 7;
/// Number of usable 1-byte symbol slots in an FSST symbol table (`0..255`; `0xFF` is [`FSST_ESCAPE_CODE`]).
const FSST_SYMBOL_TABLE_LEN: usize = 255;

/// ALP power-of-ten exponent pair `(e, f)` where `encoded = round(v * 10^e * 10^-f)`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct AlpExponents {
    pub e: u8,
    pub f: u8,
}

impl AlpExponents {
    /// Creates a new `AlpExponents { e, f }`.
    #[must_use]
    pub const fn new(e: u8, f: u8) -> Self {
        Self { e, f }
    }

    #[inline]
    const fn to_alp(self) -> Exponents {
        Exponents {
            e: self.e,
            f: self.f,
        }
    }

    /// Decodes a single `i64` back to `f64` using [`alp::decode_single`].
    #[must_use]
    #[inline]
    pub fn decode_f64(self, encoded: i64) -> f64 {
        if usize::from(self.e) >= f64::IF10.len() || usize::from(self.f) >= f64::F10.len() {
            return f64::NAN;
        }
        alp::decode_single::<f64>(encoded, self.to_alp())
    }

    /// Attempts to losslessly ALP-encode `value` via [`alp::encode_single`] (returning `None`
    /// when `value` is `-0.0`, `NaN`, out of `i64` range, or fails bit-exact roundtrip).
    #[must_use]
    #[inline]
    pub fn encode_f64_lossless(self, value: f64) -> Option<i64> {
        if !value.is_finite()
            || usize::from(self.e) >= f64::F10.len()
            || usize::from(self.f) >= f64::IF10.len()
        {
            return None;
        }
        let scaled = value * f64::F10[self.e as usize] * f64::IF10[self.f as usize];
        if !(i64::MIN as f64..(i64::MAX as f64)).contains(&scaled) {
            return None;
        }
        alp::encode_single::<f64>(value, self.to_alp())
    }

    /// Encodes a slice of `f64`s into `(encoded, patch_indices, patch_values)` using [`alp::encode`].
    #[must_use]
    pub fn encode_f64_slice(self, values: &[f64]) -> (Vec<i64>, Vec<u64>, Vec<f64>) {
        if usize::from(self.e) >= f64::F10.len() || usize::from(self.f) >= f64::IF10.len() {
            let patch_indices = (0..values.len() as u64).collect();
            return (vec![0; values.len()], patch_indices, values.to_vec());
        }
        let (_, encoded, patch_indices, patch_values, _) =
            alp::encode::<f64>(values, Some(self.to_alp()));
        (encoded, patch_indices, patch_values)
    }
}

/// 255-entry FSST symbol table backed by [`fsst::Decompressor`].
#[derive(Copy, Clone, Debug)]
pub struct FsstSymbolTable<'a> {
    /// Up to 255 8-byte little-endian symbols indexed by `code: u8`.
    pub symbols: &'a [u64],
    /// Byte length (`1..=8`) of each symbol in `symbols`.
    pub symbol_lengths: &'a [u8],
    padded_symbols: [Symbol; FSST_SYMBOL_TABLE_LEN],
    padded_lengths: [u8; FSST_SYMBOL_TABLE_LEN],
}

impl<'a> FsstSymbolTable<'a> {
    /// Escape byte (`0xFF`) indicating the next byte in `compressed` is a verbatim literal byte.
    pub const ESCAPE_CODE: u8 = FSST_ESCAPE_CODE;

    /// Creates a `FsstSymbolTable` padded once to `FSST_SYMBOL_TABLE_LEN` entries for
    /// zero-allocation [`fsst::Decompressor`] execution.
    #[must_use]
    pub fn new(symbols: &'a [u64], symbol_lengths: &'a [u8]) -> Self {
        let n = symbols
            .len()
            .min(symbol_lengths.len())
            .min(FSST_SYMBOL_TABLE_LEN);
        let mut padded_symbols = [Symbol::ZERO; FSST_SYMBOL_TABLE_LEN];
        let mut padded_lengths = [0u8; FSST_SYMBOL_TABLE_LEN];
        for i in 0..n {
            padded_symbols[i] = Symbol::from_slice(&symbols[i].to_le_bytes());
            padded_lengths[i] = symbol_lengths[i];
        }
        Self {
            symbols,
            symbol_lengths,
            padded_symbols,
            padded_lengths,
        }
    }

    /// Borrows the underlying [`fsst::Decompressor`] over the 255-entry padded symbol table.
    #[must_use]
    #[inline]
    pub fn decompressor(&self) -> Decompressor<'_> {
        Decompressor::new(&self.padded_symbols, &self.padded_lengths)
    }
}

/// Physical sort direction of a column.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum SortDirection {
    Ascending,
    Descending,
}

/// Physical placement of `NULL`s in a sorted column.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum NullsOrder {
    First,
    Last,
}

/// Explicit sort & equality contract for `SortedProbe`, `CompressedProbe`, and `LoserTree` (`R10`).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct SortOrder {
    pub direction: SortDirection,
    pub nulls: NullsOrder,
    /// `true` for `IS NOT DISTINCT FROM` (`NULL == NULL`), `false` for SQL `=` (`NULL != NULL`).
    pub null_eq: bool,
    /// `true` for total-order `NaN == NaN` (DuckDB/Postgres), `false` for IEEE-754 `NaN != NaN`.
    pub nan_eq: bool,
}

impl SortOrder {
    /// Standard SQL ascending `NULLS LAST` with strict `=` (`null_eq: false`, `nan_eq: false`).
    #[must_use]
    pub const fn ascending_sql() -> Self {
        Self {
            direction: SortDirection::Ascending,
            nulls: NullsOrder::Last,
            null_eq: false,
            nan_eq: false,
        }
    }

    /// Standard total-order ascending `NULLS FIRST` (`null_eq: true`, `nan_eq: true`).
    #[must_use]
    pub const fn ascending_total() -> Self {
        Self {
            direction: SortDirection::Ascending,
            nulls: NullsOrder::First,
            null_eq: true,
            nan_eq: true,
        }
    }

    /// Compares two non-null ordered values respecting `self.direction`.
    #[must_use]
    #[inline]
    pub fn cmp_ord<T: Ord + ?Sized>(&self, a: &T, b: &T) -> Ordering {
        match self.direction {
            SortDirection::Ascending => a.cmp(b),
            SortDirection::Descending => b.cmp(a),
        }
    }

    /// Compares two `f64` values in physical sort order (`±0.0` equal in value order, `NaN` high
    /// in ascending order).
    #[must_use]
    #[inline]
    pub fn cmp_f64_order(&self, a: f64, b: f64) -> Ordering {
        let asc = match (a.is_nan(), b.is_nan()) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Greater,
            (false, true) => Ordering::Less,
            (false, false) => {
                if a == 0.0 && b == 0.0 {
                    Ordering::Equal
                } else {
                    a.total_cmp(&b)
                }
            }
        };
        match self.direction {
            SortDirection::Ascending => asc,
            SortDirection::Descending => asc.reverse(),
        }
    }

    /// Tests float equality under `self.nan_eq` (with IEEE `-0.0 == +0.0` always true).
    #[must_use]
    #[inline]
    pub fn float_eq(self, a: f64, b: f64) -> bool {
        if a.is_nan() || b.is_nan() {
            self.nan_eq && a.is_nan() && b.is_nan()
        } else {
            a == b
        }
    }
}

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
        super::ordered_rows::merge_scalar::<Self>(columns, order, ctx)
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

macro_rules! impl_int_probe_key {
    ($t:ty, $wide:ty, $extract:expr) => {
        impl ProbeKey for $t {
            #[cfg(feature = "probe")]
            fn merge_indices<'a>(
                columns: impl ExactSizeIterator<Item = &'a ArrayRef>,
                order: SortOrder,
                ctx: &mut ExecutionCtx,
            ) -> VortexResult<Vec<u64>> {
                super::ordered_rows::merge_scalar::<$wide>(columns, order, ctx)
            }

            fn encode_batch<'a>(
                keys: impl Iterator<Item = &'a Self>,
                dtype: &DType,
                out: &mut Vec<u8>,
            ) -> VortexResult<usize>
            where
                Self: 'a,
            {
                let dtype = match dtype {
                    DType::Extension(ext) if is_temporal(dtype) => ext.storage_dtype(),
                    other => other,
                };
                let DType::Primitive(ptype, _) = dtype else {
                    return Err(vortex_err!(
                        "expected an integer probe column, found {dtype}"
                    ));
                };
                if !ptype.is_int() || ptype.is_signed_int() != Self::PTYPE.is_signed_int() {
                    return Err(vortex_err!("incompatible integer probe key for {dtype}"));
                }
                match_each_integer_ptype!(*ptype, |T| {
                    Ok(keys
                        .filter_map(|&key| T::try_from(key).ok())
                        .inspect(|key| key.encode_le(out))
                        .count())
                })
            }

            #[inline]
            fn cmp_order(&self, other: &Self, order: SortOrder) -> Ordering {
                order.cmp_ord(self, other)
            }

            fn from_scalar(s: &Scalar) -> Option<Self> {
                let storage;
                let value = if is_temporal(s.dtype()) {
                    storage = s.as_extension_opt()?.to_storage_scalar();
                    &storage
                } else {
                    s
                };
                let pv = value.as_primitive_opt()?.pvalue()?;
                let f: fn(PValue) -> Option<$t> = $extract;
                f(pv)
            }

            fn from_column(
                column: &ArrayRef,
                ctx: &mut ExecutionCtx,
            ) -> VortexResult<Vec<Option<Self>>> {
                match native_column::<$t>(column, ctx)? {
                    Some(values) => Ok(values),
                    None => (0..column.len())
                        .map(|idx| Ok(Self::from_scalar(&column.execute_scalar(idx, ctx)?)))
                        .collect(),
                }
            }
        }
    };
}

impl_int_probe_key!(i32, i64, |pv| match pv {
    PValue::I8(v) => Some(i32::from(v)),
    PValue::I16(v) => Some(i32::from(v)),
    PValue::I32(v) => Some(v),
    PValue::I64(v) => i32::try_from(v).ok(),
    _ => None,
});

impl_int_probe_key!(i64, i64, |pv| match pv {
    PValue::I8(v) => Some(i64::from(v)),
    PValue::I16(v) => Some(i64::from(v)),
    PValue::I32(v) => Some(i64::from(v)),
    PValue::I64(v) => Some(v),
    _ => None,
});

impl_int_probe_key!(u32, u64, |pv| match pv {
    PValue::U8(v) => Some(u32::from(v)),
    PValue::U16(v) => Some(u32::from(v)),
    PValue::U32(v) => Some(v),
    PValue::U64(v) => u32::try_from(v).ok(),
    _ => None,
});

impl_int_probe_key!(u64, u64, |pv| match pv {
    PValue::U8(v) => Some(u64::from(v)),
    PValue::U16(v) => Some(u64::from(v)),
    PValue::U32(v) => Some(u64::from(v)),
    PValue::U64(v) => Some(v),
    _ => None,
});

fn encode_floats(
    keys: impl Iterator<Item = f64>,
    dtype: &DType,
    out: &mut Vec<u8>,
) -> VortexResult<usize> {
    match dtype {
        DType::Primitive(PType::F64, _) => Ok(keys.inspect(|k| k.encode_le(out)).count()),
        DType::Primitive(PType::F32, _) => Ok(keys
            .filter_map(|key| {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "only exact conversions survive"
                )]
                let narrow = key as f32;
                (key.is_nan() || f64::from(narrow) == key).then_some(narrow)
            })
            .inspect(|k| k.encode_le(out))
            .count()),
        _ => Err(vortex_err!(
            "incompatible floating point probe key for {dtype}"
        )),
    }
}

impl ProbeKey for f32 {
    #[cfg(feature = "probe")]
    fn merge_indices<'a>(
        columns: impl ExactSizeIterator<Item = &'a ArrayRef>,
        order: SortOrder,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<u64>> {
        super::ordered_rows::merge_scalar::<f64>(columns, order, ctx)
    }

    fn encode_batch<'a>(
        keys: impl Iterator<Item = &'a Self>,
        dtype: &DType,
        out: &mut Vec<u8>,
    ) -> VortexResult<usize>
    where
        Self: 'a,
    {
        encode_floats(keys.map(|&key| f64::from(key)), dtype, out)
    }

    #[inline]
    fn cmp_order(&self, other: &Self, order: SortOrder) -> Ordering {
        order.cmp_f64_order(f64::from(*self), f64::from(*other))
    }

    fn from_scalar(s: &Scalar) -> Option<Self> {
        match s.as_primitive_opt()?.pvalue()? {
            PValue::F32(v) => Some(v),
            #[expect(clippy::cast_possible_truncation, reason = "explicit f64->f32 bound")]
            PValue::F64(v) => Some(v as f32),
            _ => None,
        }
    }

    fn from_column(column: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Option<Self>>> {
        match native_column::<Self>(column, ctx)? {
            Some(values) => Ok(values),
            None => (0..column.len())
                .map(|idx| Ok(Self::from_scalar(&column.execute_scalar(idx, ctx)?)))
                .collect(),
        }
    }
}

impl ProbeKey for f64 {
    fn encode_batch<'a>(
        keys: impl Iterator<Item = &'a Self>,
        dtype: &DType,
        out: &mut Vec<u8>,
    ) -> VortexResult<usize>
    where
        Self: 'a,
    {
        encode_floats(keys.copied(), dtype, out)
    }

    #[inline]
    fn cmp_order(&self, other: &Self, order: SortOrder) -> Ordering {
        order.cmp_f64_order(*self, *other)
    }

    fn from_scalar(s: &Scalar) -> Option<Self> {
        match s.as_primitive_opt()?.pvalue()? {
            PValue::F32(v) => Some(f64::from(v)),
            PValue::F64(v) => Some(v),
            _ => None,
        }
    }

    fn from_column(column: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Option<Self>>> {
        match native_column::<Self>(column, ctx)? {
            Some(values) => Ok(values),
            None => (0..column.len())
                .map(|idx| Ok(Self::from_scalar(&column.execute_scalar(idx, ctx)?)))
                .collect(),
        }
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
}

/// `column`'s values as `T`, or `None` when it is not a primitive array of exactly `T`.
fn native_column<T: NativePType>(
    column: &ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<Vec<Option<T>>>> {
    if !matches!(column.dtype(), DType::Primitive(ptype, _) if *ptype == T::PTYPE) {
        return Ok(None);
    }
    let mask = column.validity()?.execute_mask(column.len(), ctx)?;
    let values = column.clone().execute::<PrimitiveArray>(ctx)?;
    Ok(Some(
        values
            .as_slice::<T>()
            .iter()
            .enumerate()
            .map(|(idx, &v)| mask.value(idx).then_some(v))
            .collect(),
    ))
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
                .then(|| convert(views.bytes_at(idx).as_slice()))
                .transpose()
        })
        .collect()
}

/// Optional null-span descriptor within a sorted leaf chunk of length `row_count`.
///
/// Because the leaf is sorted according to `SortOrder`, all `null_count` nulls sit contiguously
/// at `[0 .. null_count)` when `NullsOrder::First` or `[row_count - null_count .. row_count)`
/// when `NullsOrder::Last`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct SortedNullSpan {
    pub row_count: usize,
    pub null_count: usize,
}

impl SortedNullSpan {
    /// Non-nullable / zero-null chunk of `row_count` rows.
    #[must_use]
    pub const fn non_null(row_count: usize) -> Self {
        Self {
            row_count,
            null_count: 0,
        }
    }

    /// Null-only chunk where `null_count == row_count`.
    #[must_use]
    pub const fn null_only(row_count: usize) -> Self {
        Self {
            row_count,
            null_count: row_count,
        }
    }

    /// Returns `(null_range, valid_range)` within `[0..row_count)` for `nulls_order`.
    #[must_use]
    #[inline]
    pub fn split_ranges(self, nulls: NullsOrder) -> (Range<usize>, Range<usize>) {
        let n = self.row_count;
        let k = self.null_count.min(n);
        match nulls {
            NullsOrder::First => (0..k, k..n),
            NullsOrder::Last => (n - k..n, 0..n - k),
        }
    }
}

/// Borrowed view of an ALP-encoded `f64` leaf chunk (`encoded: &[i64]` + exception patches).
#[derive(Copy, Clone, Debug)]
pub struct AlpF64Chunk<'a> {
    pub encoded: &'a [i64],
    pub exponents: AlpExponents,
    /// Sorted row indices (within `0..encoded.len()`) whose values were stored as patches.
    pub patch_indices: &'a [u64],
    /// Exact `f64` values corresponding 1-to-1 with `patch_indices` (e.g. `-0.0`, `NaN`, outliers).
    pub patch_values: &'a [f64],
    pub nulls: SortedNullSpan,
}

/// Borrowed view of a Frame-of-Reference (`FoR`) + unsigned delta / bit-packed integer chunk.
#[derive(Copy, Clone, Debug)]
pub struct ForI64Chunk<'a> {
    pub reference: i64,
    /// Bit width `0..=64` of each unsigned residual `u64` in `packed_words`.
    pub bit_width: u8,
    /// Packed little-endian residual words (`len` elements starting at bit 0).
    pub packed_words: &'a [u64],
    pub nulls: SortedNullSpan,
}

/// Borrowed view of an FSST-compressed sorted string leaf chunk.
#[derive(Copy, Clone, Debug)]
pub struct FsstChunk<'a> {
    pub table: FsstSymbolTable<'a>,
    pub compressed_bytes: &'a [u8],
    /// Byte offsets into `compressed_bytes` (`row_count + 1` entries).
    pub offsets: &'a [u32],
    /// Uncompressed byte lengths (`row_count` entries).
    pub uncompressed_lengths: &'a [u32],
    pub nulls: SortedNullSpan,
}

/// Pure synchronous compressed sorted probe kernels (`R10`).
#[derive(Copy, Clone, Debug, Default)]
pub struct CompressedProbe;

impl CompressedProbe {
    /// Sparse vs dense FSST threshold: when `keys.len() * 16 < valid_rows`, decode only probed
    /// pivot rows on-the-fly during galloping binary search; otherwise bulk-decode once into an
    /// L1-friendly `VarBinViewArray` and probe 16-byte German-string views.
    const FSST_SPARSE_FACTOR: usize = 16;

    /// Probes a plain sorted slice `values` with monotonic `keys` (sorted in `order`).
    #[must_use]
    pub fn probe_plain_ord<T: Ord>(
        values: &[T],
        nulls: SortedNullSpan,
        keys: &[T],
        has_null_key: bool,
        order: SortOrder,
    ) -> RowSet {
        let (null_range, valid_range) = nulls.split_ranges(order.nulls);
        let extra = usize::from(has_null_key && order.null_eq && !null_range.is_empty());
        let mut runs: Vec<Range<u64>> = Vec::with_capacity(keys.len() + extra);

        if has_null_key && order.null_eq && !null_range.is_empty() {
            runs.push(null_range.start as u64..null_range.end as u64);
        }
        if valid_range.is_empty() || keys.is_empty() {
            return RowSet::from_ranges(runs);
        }

        let mut cursor = valid_range.start;
        for key in keys {
            if cursor >= valid_range.end {
                break;
            }
            let lo = ZoneGallop::partition_point_from(cursor, valid_range.end, |idx| {
                order.cmp_ord(&values[idx], key) == Ordering::Less
            });
            cursor = lo;
            if lo < valid_range.end && values[lo] == *key {
                let hi = ZoneGallop::partition_point_from(lo, valid_range.end, |idx| {
                    values[idx] == *key
                });
                runs.push(lo as u64..hi as u64);
                cursor = hi;
            }
        }
        RowSet::from_ranges(runs)
    }

    /// Probes an `ALP`-encoded `f64` chunk (`R10`):
    /// 1. Handles null-only / leading-or-trailing null spans cleanly.
    /// 2. Maps each probe `key` into its exact ALP integer range `[int_lo..int_hi)` (or skips
    ///    the encoded array when `key` does not round-trip losslessly and cannot equal any
    ///    `decode_single(i, exp)`).
    /// 3. **Excludes `patch_indices`** from encoded-integer matches (ALP leaves dummy fill values
    ///    at patched positions!).
    /// 4. **Always probes `patch_values`**, including on `+0.0` / `-0.0` (`ALP` encodes `+0.0` as
    ///    integer `0`, but `is_eq(-0.0, +0.0)` is bitwise `false` so `-0.0` lives in `patches`,
    ///    whereas SQL/IEEE `±0.0` equality requires matching BOTH `+0.0` in `encoded` AND `-0.0`
    ///    in `patches`!).
    #[must_use]
    pub fn probe_alp_f64(
        chunk: &AlpF64Chunk<'_>,
        keys: &[f64],
        has_null_key: bool,
        order: SortOrder,
    ) -> RowSet {
        let (null_range, valid_range) = chunk.nulls.split_ranges(order.nulls);
        let mut base_runs: Vec<Range<u64>> = Vec::new();

        if has_null_key && order.null_eq && !null_range.is_empty() {
            base_runs.push(null_range.start as u64..null_range.end as u64);
        }
        if valid_range.is_empty() || keys.is_empty() {
            return RowSet::from_ranges(base_runs);
        }

        // Valid non-patched positions in `encoded` are monotonic! However, patched slots hold
        // arbitrary dummy fill integers (typically the first valid integer in the 1024-value block),
        // which could break naive binary search if a probe lands on a patched index!
        // `valid_cmp_at(idx)` resolves the true logical float at `idx` in O(log P) only if needed,
        // or even faster: `decode_single(encoded[idx])` except at `patch_indices`.
        let float_at = |idx: usize| -> f64 {
            if let Ok(p_pos) = chunk.patch_indices.binary_search(&(idx as u64)) {
                chunk.patch_values[p_pos]
            } else {
                chunk.exponents.decode_f64(chunk.encoded[idx])
            }
        };

        let mut encoded_matches: Vec<Range<u64>> = Vec::new();
        let mut cursor = valid_range.start;

        for &key in keys {
            if cursor >= valid_range.end {
                break;
            }
            if key.is_nan() && !order.nan_eq {
                continue;
            }

            // Gallop using exact logical order (resolving patch value if pivot happens to be patched,
            // and using integer/ALP decode otherwise).
            let lo = ZoneGallop::partition_point_from(cursor, valid_range.end, |idx| {
                order.cmp_f64_order(float_at(idx), key) == Ordering::Less
            });
            cursor = lo;
            if lo < valid_range.end && order.float_eq(float_at(lo), key) {
                let hi = ZoneGallop::partition_point_from(lo, valid_range.end, |idx| {
                    order.float_eq(float_at(idx), key)
                });
                encoded_matches.push(lo as u64..hi as u64);
                cursor = hi;
            }
        }

        // Also explicitly verify encoded integer range + patch exclusion & ±0.0 patch inclusion:
        // Note that `float_at` above already excluded false-positive dummy fills at `patch_indices`
        // AND matched `-0.0` patches when `key == +0.0` (because `float_at` reads `patch_values`
        // and `order.float_eq(-0.0, +0.0)` is `true`!).
        // What if a patch value (like `-0.0` mixed among `+0.0`s, or `NaN`s) sits adjacent or at
        // any valid patched index? Let's also check `patch_indices` directly in O(P log K) when
        // patches exist, ensuring 0 false negatives even if `+0.0` and `-0.0` interleave!
        let mut matched =
            RowSet::from_ranges(base_runs).union(&RowSet::from_ranges(encoded_matches));

        if !chunk.patch_indices.is_empty() {
            let mut patch_hits = Vec::new();
            let mut false_dummies = Vec::new();
            for (&p_idx_u64, &p_val) in chunk.patch_indices.iter().zip(chunk.patch_values.iter()) {
                let Ok(p_idx) = usize::try_from(p_idx_u64) else {
                    continue;
                };
                if !valid_range.contains(&p_idx) {
                    continue;
                }
                let hit = if p_val.is_nan() && !order.nan_eq {
                    false
                } else {
                    let pos =
                        keys.partition_point(|&k| order.cmp_f64_order(k, p_val) == Ordering::Less);
                    pos < keys.len() && order.float_eq(keys[pos], p_val)
                };
                if hit {
                    patch_hits.push(p_idx_u64);
                } else {
                    false_dummies.push(p_idx_u64);
                }
            }
            if !false_dummies.is_empty() {
                matched = matched.difference(
                    &RowSet::from_indices(false_dummies)
                        .unwrap_or_else(|_| unreachable!("rows are bounded by the input extent")),
                );
            }
            if !patch_hits.is_empty() {
                matched = matched.union(
                    &RowSet::from_indices(patch_hits)
                        .unwrap_or_else(|_| unreachable!("rows are bounded by the input extent")),
                );
            }
        }

        matched
    }

    /// Fast direct integer-domain ALP probe for unpatched regions + patch fixup (`R10`).
    /// Uses `encode_f64_lossless` when `patch_indices` is empty (converting `-0.0` probe keys to
    /// `+0.0` so integer `0` matches cleanly in 100% `i64` domain when no `-0.0` patches exist!),
    /// falling back to `probe_alp_f64` when patches exist or `NaN` keys are probed.
    #[must_use]
    pub fn probe_alp_f64_fast(
        chunk: &AlpF64Chunk<'_>,
        keys: &[f64],
        has_null_key: bool,
        order: SortOrder,
    ) -> RowSet {
        if chunk.patch_indices.is_empty() && keys.iter().all(|k| k.is_finite()) {
            let (null_range, valid_range) = chunk.nulls.split_ranges(order.nulls);
            let extra = usize::from(has_null_key && order.null_eq && !null_range.is_empty());
            let mut runs: Vec<Range<u64>> = Vec::with_capacity(keys.len() + extra);
            if has_null_key && order.null_eq && !null_range.is_empty() {
                runs.push(null_range.start as u64..null_range.end as u64);
            }
            if valid_range.is_empty() || keys.is_empty() {
                return RowSet::from_ranges(runs);
            }
            let mut cursor = valid_range.start;
            for &raw_key in keys {
                if cursor >= valid_range.end {
                    break;
                }
                // Normalize `-0.0 -> +0.0` since `patch_indices` is empty (no `-0.0` patches exist,
                // and `+0.0` encodes losslessly to integer `0` while matching `-0.0` under IEEE `==`).
                let key = if raw_key == 0.0 { 0.0 } else { raw_key };
                if let Some(target_int) = chunk.exponents.encode_f64_lossless(key) {
                    let lo = ZoneGallop::partition_point_from(cursor, valid_range.end, |idx| {
                        order.cmp_ord(&chunk.encoded[idx], &target_int) == Ordering::Less
                    });
                    cursor = lo;
                    if lo < valid_range.end && chunk.encoded[lo] == target_int {
                        let hi = ZoneGallop::partition_point_from(lo, valid_range.end, |idx| {
                            chunk.encoded[idx] == target_int
                        });
                        runs.push(lo as u64..hi as u64);
                        cursor = hi;
                    }
                } else {
                    // Key cannot equal any ALP-encoded value; advance cursor to insertion point.
                    cursor = ZoneGallop::partition_point_from(cursor, valid_range.end, |idx| {
                        let decoded = chunk.exponents.decode_f64(chunk.encoded[idx]);
                        order.cmp_f64_order(decoded, key) == Ordering::Less
                    });
                }
            }
            return RowSet::from_ranges(runs);
        }

        Self::probe_alp_f64(chunk, keys, has_null_key, order)
    }

    /// Probes a Frame-of-Reference (`FoR`) + bit-packed chunk (`R10`):
    /// Clamps / range-checks every probe key against `[reference ..= reference + max_delta]`
    /// **before** subtracting `reference` so `key < reference` (e.g. `i64::MIN` against positive
    /// `reference`) NEVER underflows or wraps!
    #[must_use]
    pub fn probe_for_bitpacked_i64(
        chunk: &ForI64Chunk<'_>,
        keys: &[i64],
        has_null_key: bool,
        order: SortOrder,
    ) -> RowSet {
        let (null_range, valid_range) = chunk.nulls.split_ranges(order.nulls);
        let extra = usize::from(has_null_key && order.null_eq && !null_range.is_empty());
        let mut runs: Vec<Range<u64>> = Vec::with_capacity(keys.len() + extra);

        if has_null_key && order.null_eq && !null_range.is_empty() {
            runs.push(null_range.start as u64..null_range.end as u64);
        }
        if valid_range.is_empty() || keys.is_empty() {
            return RowSet::from_ranges(runs);
        }

        let max_delta: u64 = match chunk.bit_width {
            0 => 0,
            64 => u64::MAX,
            bw if bw < 64 => (1u64 << bw) - 1,
            _ => u64::MAX,
        };

        let mut cursor = valid_range.start;
        for &key in keys {
            if cursor >= valid_range.end {
                break;
            }

            // Clamp / range-check BEFORE subtracting `chunk.reference` (`R10`)!
            if key < chunk.reference {
                match order.direction {
                    SortDirection::Ascending => {
                        // All valid values are >= reference > key; key cannot match and cursor stays!
                        continue;
                    }
                    SortDirection::Descending => {
                        // All remaining values in descending order were >= reference > key; done!
                        break;
                    }
                }
            }

            // Safe non-underflowing unsigned distance: `key >= chunk.reference`.
            let delta = key.abs_diff(chunk.reference);
            if delta > max_delta {
                match order.direction {
                    SortDirection::Ascending => {
                        // All valid values are <= reference + max_delta < key; exhausted!
                        break;
                    }
                    SortDirection::Descending => {
                        // Key is above the largest representable value; skip without advancing cursor!
                        continue;
                    }
                }
            }

            let lo = ZoneGallop::partition_point_from(cursor, valid_range.end, |idx| {
                let v = Self::unpack_u64_at(chunk.packed_words, chunk.bit_width, idx);
                order.cmp_ord(&v, &delta) == Ordering::Less
            });
            cursor = lo;
            if lo < valid_range.end
                && Self::unpack_u64_at(chunk.packed_words, chunk.bit_width, lo) == delta
            {
                let hi = ZoneGallop::partition_point_from(lo, valid_range.end, |idx| {
                    Self::unpack_u64_at(chunk.packed_words, chunk.bit_width, idx) == delta
                });
                runs.push(lo as u64..hi as u64);
                cursor = hi;
            }
        }

        RowSet::from_ranges(runs)
    }

    /// Probes a Run-End Encoded (`RunEnd`) sorted chunk directly in $O(K \log R)$ over `ends` &
    /// `values` without materializing the expanded array!
    ///
    /// `run_ends` holds strictly positive cumulative row ends (`run_ends.last() == row_count`).
    #[must_use]
    pub fn probe_run_end_ord<T: Ord>(
        run_ends: &[u64],
        run_values: &[T],
        valid_runs: Option<&Mask>,
        keys: &[T],
        has_null_key: bool,
        order: SortOrder,
    ) -> RowSet {
        debug_assert_eq!(run_ends.len(), run_values.len());
        let num_runs = run_ends.len();
        if num_runs == 0 {
            return RowSet::empty();
        }

        let run_span = |r_idx: usize| -> Range<u64> {
            let start = if r_idx == 0 { 0 } else { run_ends[r_idx - 1] };
            start..run_ends[r_idx]
        };
        let is_valid = |r_idx: usize| -> bool { valid_runs.is_none_or(|m| m.value(r_idx)) };

        // Partition runs into null runs vs valid runs according to `order.nulls`.
        let valid_run_range = if valid_runs.is_none() {
            0..num_runs
        } else {
            let null_runs = valid_runs.map_or(0, Mask::false_count);
            match order.nulls {
                NullsOrder::First => null_runs..num_runs,
                NullsOrder::Last => 0..(num_runs - null_runs),
            }
        };

        let mut out_runs: Vec<Range<u64>> = Vec::with_capacity(keys.len() + 1);
        if has_null_key && order.null_eq {
            for r_idx in 0..num_runs {
                if !is_valid(r_idx) {
                    out_runs.push(run_span(r_idx));
                }
            }
        }
        if valid_run_range.is_empty() || keys.is_empty() {
            return RowSet::from_ranges(out_runs);
        }

        let mut cursor = valid_run_range.start;
        for key in keys {
            if cursor >= valid_run_range.end {
                break;
            }
            let lo = ZoneGallop::partition_point_from(cursor, valid_run_range.end, |r_idx| {
                order.cmp_ord(&run_values[r_idx], key) == Ordering::Less
            });
            cursor = lo;
            if lo < valid_run_range.end && run_values[lo] == *key {
                let hi = ZoneGallop::partition_point_from(lo, valid_run_range.end, |r_idx| {
                    run_values[r_idx] == *key
                });
                let row_lo = if lo == 0 { 0 } else { run_ends[lo - 1] };
                let row_hi = run_ends[hi - 1];
                out_runs.push(row_lo..row_hi);
                cursor = hi;
            }
        }

        RowSet::from_ranges(out_runs)
    }

    /// Probes a sorted `Dict`-encoded column (`codes` sorted by logical value; `dict_values` may
    /// or may not be order-preserving!).
    ///
    /// First maps matching `keys` onto `dict_values` (via binary search when `dict_sorted` is true,
    /// or single scan of `D` values otherwise), then probes the sorted `codes` array in code/value
    /// order without materializing decoded rows!
    #[must_use]
    pub fn probe_dict_ord<T: Ord>(
        codes: &[u32],
        nulls: SortedNullSpan,
        dict_values: &[T],
        dict_sorted_asc: bool,
        keys: &[T],
        has_null_key: bool,
        order: SortOrder,
    ) -> RowSet {
        let (null_range, valid_range) = nulls.split_ranges(order.nulls);
        let extra = usize::from(has_null_key && order.null_eq && !null_range.is_empty());
        let mut runs: Vec<Range<u64>> = Vec::with_capacity(keys.len() + extra);

        if has_null_key && order.null_eq && !null_range.is_empty() {
            runs.push(null_range.start as u64..null_range.end as u64);
        }
        if valid_range.is_empty() || keys.is_empty() || dict_values.is_empty() {
            return RowSet::from_ranges(runs);
        }

        if dict_sorted_asc {
            // Order-preserving ascending dictionary (`dict_values` sorted ascending; handles both
            // unique and duplicate dictionary entries via `partition_point` code range `[c_lo..c_hi)`!).
            let mut cursor = valid_range.start;
            for key in keys {
                if cursor >= valid_range.end {
                    break;
                }
                let code_lo_usize = dict_values.partition_point(|v| v < key);
                if code_lo_usize < dict_values.len() && &dict_values[code_lo_usize] == key {
                    let code_hi_usize =
                        code_lo_usize + dict_values[code_lo_usize..].partition_point(|v| v == key);
                    let Ok(c_lo) = u32::try_from(code_lo_usize) else {
                        continue;
                    };
                    let c_hi = u32::try_from(code_hi_usize).unwrap_or(u32::MAX);
                    let lo =
                        ZoneGallop::partition_point_from(
                            cursor,
                            valid_range.end,
                            |idx| match order.direction {
                                SortDirection::Ascending => codes[idx] < c_lo,
                                SortDirection::Descending => codes[idx] >= c_hi,
                            },
                        );
                    cursor = lo;
                    if lo < valid_range.end && (c_lo..c_hi).contains(&codes[lo]) {
                        let hi = ZoneGallop::partition_point_from(lo, valid_range.end, |idx| {
                            (c_lo..c_hi).contains(&codes[idx])
                        });
                        runs.push(lo as u64..hi as u64);
                        cursor = hi;
                    }
                } else {
                    let ins_u32 = u32::try_from(code_lo_usize).unwrap_or(u32::MAX);
                    cursor =
                        ZoneGallop::partition_point_from(
                            cursor,
                            valid_range.end,
                            |idx| match order.direction {
                                SortDirection::Ascending => codes[idx] < ins_u32,
                                SortDirection::Descending => codes[idx] >= ins_u32,
                            },
                        );
                }
            }
            return RowSet::from_ranges(runs);
        }

        // Non-order-preserving dictionary over a value-sorted column: `dict_values[codes[idx]]`
        // IS sorted according to `order`!
        let mut cursor = valid_range.start;
        for key in keys {
            if cursor >= valid_range.end {
                break;
            }
            let lo = ZoneGallop::partition_point_from(cursor, valid_range.end, |idx| {
                let v = &dict_values[codes[idx] as usize];
                order.cmp_ord(v, key) == Ordering::Less
            });
            cursor = lo;
            if lo < valid_range.end && &dict_values[codes[lo] as usize] == key {
                let hi = ZoneGallop::partition_point_from(lo, valid_range.end, |idx| {
                    &dict_values[codes[idx] as usize] == key
                });
                runs.push(lo as u64..hi as u64);
                cursor = hi;
            }
        }
        RowSet::from_ranges(runs)
    }

    /// Probes a sorted `FSST`-compressed string chunk (`R10`):
    /// Because `FSST` 1-byte symbol codes are NOT lexicographically order-preserving:
    /// - **Sparse seam** (`keys.len() * 16 < valid_rows`): decodes only the $O(K \log N)$ pivot
    ///   strings touched during galloping search into a tiny reusable scratch `Vec<u8>`.
    /// - **Dense seam** (`keys.len() * 16 >= valid_rows`): bulk-decodes the chunk once into an
    ///   L1-friendly `VarBinViewArray` (`BinaryView` 4-byte `order_prefix` fast rejection!) and
    ///   gallops over the views. Also returns the decoded `Option<VarBinViewArray>` so callers can
    ///   cache it in `ColumnCache` without re-decoding for projection!
    pub fn probe_fsst_utf8(
        chunk: &FsstChunk<'_>,
        keys: &[&[u8]],
        has_null_key: bool,
        order: SortOrder,
    ) -> VortexResult<(RowSet, Option<VarBinViewArray>)> {
        let row_count = chunk.uncompressed_lengths.len();
        vortex_ensure!(
            chunk.offsets.len() == row_count + 1,
            "FSST offsets length {} must equal row_count + 1 ({})",
            chunk.offsets.len(),
            row_count + 1
        );
        vortex_ensure!(
            chunk.nulls.row_count == row_count,
            "SortedNullSpan row_count {} != FSST row_count {}",
            chunk.nulls.row_count,
            row_count
        );

        let (null_range, valid_range) = chunk.nulls.split_ranges(order.nulls);
        let extra = usize::from(has_null_key && order.null_eq && !null_range.is_empty());
        let mut runs: Vec<Range<u64>> = Vec::with_capacity(keys.len() + extra);
        if has_null_key && order.null_eq && !null_range.is_empty() {
            runs.push(null_range.start as u64..null_range.end as u64);
        }
        if valid_range.is_empty() || keys.is_empty() {
            return Ok((RowSet::from_ranges(runs), None));
        }

        let valid_len = valid_range.len();

        if keys.len().saturating_mul(Self::FSST_SPARSE_FACTOR) < valid_len {
            // Sparse scalar decode seam: zero full-chunk allocation!
            let mut scratch: Vec<u8> = Vec::with_capacity(128);
            let mut cursor = valid_range.start;
            let mut decode_err: Option<vortex_error::VortexError> = None;

            for &key in keys {
                if cursor >= valid_range.end {
                    break;
                }
                let lo = ZoneGallop::partition_point_from(cursor, valid_range.end, |idx| {
                    if decode_err.is_some() {
                        return false;
                    }
                    match Self::decode_fsst_single(chunk, idx, &mut scratch) {
                        Ok(s) => order.cmp_ord(&s, &key) == Ordering::Less,
                        Err(e) => {
                            decode_err = Some(e);
                            false
                        }
                    }
                });
                if let Some(e) = decode_err {
                    return Err(e);
                }
                cursor = lo;
                if lo < valid_range.end {
                    let eq_lo = Self::decode_fsst_single(chunk, lo, &mut scratch)? == key;
                    if eq_lo {
                        let hi = ZoneGallop::partition_point_from(lo, valid_range.end, |idx| {
                            if decode_err.is_some() {
                                return false;
                            }
                            match Self::decode_fsst_single(chunk, idx, &mut scratch) {
                                Ok(s) => s == key,
                                Err(e) => {
                                    decode_err = Some(e);
                                    false
                                }
                            }
                        });
                        if let Some(e) = decode_err {
                            return Err(e);
                        }
                        runs.push(lo as u64..hi as u64);
                        cursor = hi;
                    }
                }
            }
            return Ok((RowSet::from_ranges(runs), None));
        }

        // Dense L1 decode seam: bulk decode into `VarBinViewArray` via a single
        // `fsst::Decompressor::decompress_into` call (matching `vortex-fsst` `FsstDecodePlan`)
        // and compare 16B `BinaryView`s!
        let total_uncompressed = chunk
            .uncompressed_lengths
            .iter()
            .try_fold(0usize, |acc, &l| acc.checked_add(l as usize))
            .ok_or_else(|| vortex_error::vortex_err!("FSST uncompressed lengths overflow"))?;
        let mut out_buf = ByteBufferMut::with_capacity(total_uncompressed + FSST_DECODE_SLACK);
        let decompressor = chunk.table.decompressor();
        let mut write_pos = 0usize;
        let first_offset = chunk.offsets[0] as usize;
        let last_offset = chunk.offsets[row_count] as usize;
        let contiguous_valid = first_offset <= last_offset
            && last_offset <= chunk.compressed_bytes.len()
            && chunk.nulls.null_count == 0
            && (last_offset - first_offset).div_ceil(2) <= total_uncompressed
            && total_uncompressed <= (last_offset - first_offset).saturating_mul(8);

        if contiguous_valid {
            let codes_slice = &chunk.compressed_bytes[first_offset..last_offset];
            let written = decompressor.decompress_into(codes_slice, out_buf.spare_capacity_mut());
            vortex_ensure!(
                written == total_uncompressed,
                "FSST bulk decompressed {written} bytes, expected {total_uncompressed}"
            );
            write_pos = written;
        } else {
            for row in 0..row_count {
                let u_len = chunk.uncompressed_lengths[row] as usize;
                if u_len == 0 {
                    continue;
                }
                let c_start = chunk.offsets[row] as usize;
                let c_end = chunk.offsets[row + 1] as usize;
                vortex_ensure!(
                    c_start <= c_end && c_end <= chunk.compressed_bytes.len(),
                    "FSST row {row} offsets {c_start}..{c_end} out of bounds for {} bytes",
                    chunk.compressed_bytes.len()
                );
                let src = &chunk.compressed_bytes[c_start..c_end];
                vortex_ensure!(
                    src.len().div_ceil(2) <= u_len && u_len <= src.len().saturating_mul(8),
                    "FSST row {row} uncompressed length {u_len} impossible for {} code bytes",
                    src.len()
                );
                // SAFETY: `write_pos + u_len + FSST_DECODE_SLACK <= out_buf.capacity()`, and we slice
                // only into the uninitialized tail starting at `write_pos`.
                let dst_spare = &mut out_buf.spare_capacity_mut()
                    [write_pos..write_pos + u_len + FSST_DECODE_SLACK];
                let written = decompressor.decompress_into(src, dst_spare);
                vortex_ensure!(
                    written == u_len,
                    "FSST row {row} decompressed {written} bytes, expected {u_len}"
                );
                write_pos += written;
            }
        }
        // SAFETY: `decompress_into` initialized the first `write_pos` bytes.
        unsafe { out_buf.set_len(write_pos) };
        let frozen: ByteBuffer = out_buf.freeze();
        let (buffers, views) = build_views(0, MAX_BUFFER_LEN, frozen, chunk.uncompressed_lengths);

        let raw_buf_slices: Vec<&[u8]> = buffers.iter().map(ByteBuffer::as_slice).collect();
        let view_slice: &[BinaryView] = views.as_slice();

        let mut cursor = valid_range.start;
        for &key in keys {
            if cursor >= valid_range.end {
                break;
            }
            let key_prefix = BinaryView::order_prefix_of(key);
            let key_head = BinaryView::head_of(key);

            let lo = ZoneGallop::partition_point_from(cursor, valid_range.end, |idx| {
                let v = &view_slice[idx];
                let ord = match v.order_prefix().cmp(&key_prefix) {
                    Ordering::Equal => v.bytes(&raw_buf_slices).cmp(key),
                    non_eq => non_eq,
                };
                match order.direction {
                    SortDirection::Ascending => ord == Ordering::Less,
                    SortDirection::Descending => ord == Ordering::Greater,
                }
            });
            cursor = lo;
            if lo < valid_range.end {
                let v0 = &view_slice[lo];
                if v0.head() == key_head && v0.bytes(&raw_buf_slices) == key {
                    let hi = ZoneGallop::partition_point_from(lo, valid_range.end, |idx| {
                        let v = &view_slice[idx];
                        v.head() == key_head && v.bytes(&raw_buf_slices) == key
                    });
                    runs.push(lo as u64..hi as u64);
                    cursor = hi;
                }
            }
        }

        let validity = if chunk.nulls.null_count == 0 {
            Validity::NonNullable
        } else {
            let slices = vec![(valid_range.start, valid_range.end)];
            Validity::from_mask(Mask::from_slices(row_count, slices), Nullability::Nullable)
        };
        let nullability = if chunk.nulls.null_count == 0 {
            Nullability::NonNullable
        } else {
            Nullability::Nullable
        };
        // SAFETY: `build_views` constructs valid views over `buffers` for `Binary` dtype.
        let decoded_view = unsafe {
            VarBinViewArray::new_unchecked(
                views,
                Arc::from(buffers),
                DType::Binary(nullability),
                validity,
            )
        };

        Ok((RowSet::from_ranges(runs), Some(decoded_view)))
    }

    #[inline]
    fn unpack_u64_at(words: &[u64], bit_width: u8, idx: usize) -> u64 {
        match bit_width {
            0 => 0,
            64 => words[idx],
            bw => {
                let bw_usize = bw as usize;
                let bit_offset = idx * bw_usize;
                let word_idx = bit_offset / 64;
                let bit_in_word = bit_offset % 64;
                let mask = (1u64 << bw_usize) - 1;
                let lo = words[word_idx] >> bit_in_word;
                if bit_in_word + bw_usize <= 64 {
                    lo & mask
                } else {
                    let hi_bits = words[word_idx + 1] << (64 - bit_in_word);
                    (lo | hi_bits) & mask
                }
            }
        }
    }

    #[inline]
    fn decode_fsst_single<'b>(
        chunk: &FsstChunk<'_>,
        row: usize,
        scratch: &'b mut Vec<u8>,
    ) -> VortexResult<&'b [u8]> {
        let u_len = chunk.uncompressed_lengths[row] as usize;
        if u_len == 0 {
            scratch.clear();
            return Ok(scratch.as_slice());
        }
        let c_start = chunk.offsets[row] as usize;
        let c_end = chunk.offsets[row + 1] as usize;
        vortex_ensure!(
            c_start <= c_end && c_end <= chunk.compressed_bytes.len(),
            "FSST row {row} offsets {c_start}..{c_end} out of bounds for {} bytes",
            chunk.compressed_bytes.len()
        );
        let src = &chunk.compressed_bytes[c_start..c_end];
        vortex_ensure!(
            src.len().div_ceil(2) <= u_len && u_len <= src.len().saturating_mul(8),
            "FSST row {row} uncompressed length {u_len} impossible for {} code bytes",
            src.len()
        );
        scratch.clear();
        scratch.reserve(u_len + FSST_DECODE_SLACK);
        let written = chunk
            .table
            .decompressor()
            .decompress_into(src, scratch.spare_capacity_mut());
        vortex_ensure!(
            written == u_len,
            "FSST row {row} decompressed {written} bytes, expected {u_len}"
        );
        // SAFETY: `decompress_into` initialized the first `written` bytes of `scratch`.
        unsafe { scratch.set_len(written) };
        Ok(scratch.as_slice())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_end_hits_match_expanded_rows_in_both_orders() {
        for direction in [SortDirection::Ascending, SortDirection::Descending] {
            for nulls in [NullsOrder::First, NullsOrder::Last] {
                let mut runs = vec![(Some(-3), 2), (Some(0), 63), (Some(0), 3), (Some(7), 1)];
                if direction == SortDirection::Descending {
                    runs.reverse();
                }
                let at = if nulls == NullsOrder::First {
                    0
                } else {
                    runs.len()
                };
                runs.insert(at, (None, 5));
                let mut decoded = Vec::new();
                let mut ends = Vec::new();
                let mut values = Vec::new();
                for &(value, len) in &runs {
                    decoded.extend(std::iter::repeat_n(value, len));
                    ends.push(decoded.len() as u64);
                    values.push(value.unwrap_or_default());
                }
                let valid = Mask::from_iter(runs.iter().map(|r| r.0.is_some()));
                for mask in 0..32 {
                    let mut keys: Vec<_> = [-3, 0, 4, 7]
                        .into_iter()
                        .enumerate()
                        .filter_map(|(i, key)| (mask & (1 << i) != 0).then_some(key))
                        .collect();
                    if direction == SortDirection::Descending {
                        keys.reverse();
                    }
                    let has_null = mask & 16 != 0;
                    for null_eq in [false, true] {
                        let order = SortOrder {
                            direction,
                            nulls,
                            null_eq,
                            nan_eq: false,
                        };
                        let hits = CompressedProbe::probe_run_end_ord(
                            &ends,
                            &values,
                            Some(&valid),
                            &keys,
                            has_null,
                            order,
                        );
                        let actual: Vec<_> = hits.to_runs_vec().into_iter().flatten().collect();
                        let expected: Vec<_> = decoded
                            .iter()
                            .enumerate()
                            .filter_map(|(i, value)| {
                                let hit = match value {
                                    Some(key) => keys.contains(key),
                                    None => has_null && null_eq,
                                };
                                hit.then_some(i as u64)
                            })
                            .collect();
                        assert_eq!(actual, expected, "{order:?}, mask {mask}");
                    }
                }
            }
        }
    }

    fn encode_test_fsst(strings: &[String]) -> (Vec<u64>, Vec<u8>, Vec<u8>, Vec<u32>, Vec<u32>) {
        // Build a real multi-byte symbol dictionary with inverted code order so compressed bytes
        // are deliberately NON-order-preserving relative to uncompressed UTF-8!
        // Code 0 -> "payload_", Code 1 -> "https://", Code 2 -> "example.", Code 3 -> "org/item"
        let dict: [&[u8]; 4] = [b"payload_", b"https://", b"example.", b"org/item"];
        let mut symbols = Vec::with_capacity(dict.len());
        let mut symbol_lengths = Vec::with_capacity(dict.len());
        for s in dict {
            let mut word = [0u8; 8];
            word[..s.len()].copy_from_slice(s);
            symbols.push(u64::from_le_bytes(word));
            symbol_lengths.push(u8::try_from(s.len()).unwrap_or(0));
        }

        let mut compressed_bytes = Vec::new();
        let mut offsets = Vec::with_capacity(strings.len() + 1);
        let mut uncompressed_lengths = Vec::with_capacity(strings.len());
        offsets.push(0);

        for s in strings {
            let b = s.as_bytes();
            let mut pos = 0;
            while pos < b.len() {
                let mut matched = None;
                for (code, pat) in dict.iter().enumerate() {
                    if b[pos..].starts_with(pat) {
                        matched = Some((u8::try_from(code).unwrap_or(0), pat.len()));
                        break;
                    }
                }
                if let Some((code, len)) = matched {
                    compressed_bytes.push(code);
                    pos += len;
                } else {
                    compressed_bytes.push(FsstSymbolTable::ESCAPE_CODE);
                    compressed_bytes.push(b[pos]);
                    pos += 1;
                }
            }
            offsets.push(u32::try_from(compressed_bytes.len()).unwrap_or(0));
            uncompressed_lengths.push(u32::try_from(b.len()).unwrap_or(0));
        }

        (
            symbols,
            symbol_lengths,
            compressed_bytes,
            offsets,
            uncompressed_lengths,
        )
    }

    #[test]
    fn alp_minus_zero_patch_and_dummy_fill_exclusion() {
        // Sorted floats containing `-0.0` (which ALP stores as an exception patch!), `+0.0`,
        // an unencodable `std::f64::consts::PI` (stored in patches while its encoded slot gets a
        // dummy fill integer matching index 0!), and normal 2-decimal floats (`e=2, f=0`).
        let raw = vec![
            -2.5,
            -1.25,
            -0.0,
            0.0,
            1.5,
            std::f64::consts::PI,
            4.0,
            10.25,
        ];
        let exponents = AlpExponents::new(2, 0);
        let (encoded, patch_indices, patch_values) = exponents.encode_f64_slice(&raw);

        // Verify ALP genuinely placed `-0.0` and `PI` into `patch_indices`!
        assert!(patch_indices.contains(&2), "-0.0 must be an ALP patch");
        assert!(patch_indices.contains(&5), "PI must be an ALP patch");

        let chunk = AlpF64Chunk {
            encoded: &encoded,
            exponents,
            patch_indices: &patch_indices,
            patch_values: &patch_values,
            nulls: SortedNullSpan::non_null(raw.len()),
        };

        let order = SortOrder::ascending_sql();
        // Probing `+0.0` MUST match BOTH index 2 (`-0.0` in patches) AND index 3 (`+0.0` in encoded)!
        let zero_hits = CompressedProbe::probe_alp_f64_fast(&chunk, &[0.0], false, order);
        assert_eq!(zero_hits, RowSet::from_range(2..4));

        // Probing `-2.5` (whose integer was copied as the dummy fill into index 5 for `PI`!)
        // MUST match ONLY index 0 and MUST NOT false-positive on patched index 5!
        let dummy_test = CompressedProbe::probe_alp_f64_fast(&chunk, &[-2.5], false, order);
        assert_eq!(dummy_test, RowSet::from_range(0..1));

        // Probing `PI` MUST match index 5 via patch lookup!
        let pi_hits =
            CompressedProbe::probe_alp_f64_fast(&chunk, &[std::f64::consts::PI], false, order);
        assert_eq!(pi_hits, RowSet::from_range(5..6));
    }

    #[test]
    fn for_clamp_prevents_underflow_and_overflow_with_null_only_zones() {
        // Reference = 1_000, bit_width = 4 (max_delta = 15 -> values in 1_000..=1_015).
        // Pack 4 values: deltas [0, 3, 3, 12] -> logical [1000, 1003, 1003, 1012],
        // preceded by 2 leading NULLs (`NullsOrder::First`), total 6 rows.
        // Indices: 0=NULL, 1=NULL, 2=1000, 3=1003, 4=1003, 5=1012.
        // Pack 6 4-bit slots: [0, 0, 0, 3, 3, 12]
        let word: u64 = (3 << 12) | (3 << 16) | (12 << 20);
        let words = [word];
        let chunk = ForI64Chunk {
            reference: 1_000,
            bit_width: 4,
            packed_words: &words,
            nulls: SortedNullSpan {
                row_count: 6,
                null_count: 2,
            },
        };

        let order = SortOrder {
            direction: SortDirection::Ascending,
            nulls: NullsOrder::First,
            null_eq: true,
            nan_eq: false,
        };

        // `i64::MIN` and `999` (< reference) and `i64::MAX` (> reference + 15) must NOT underflow!
        let hits = CompressedProbe::probe_for_bitpacked_i64(
            &chunk,
            &[i64::MIN, -500, 999, 1_003, 1_016, i64::MAX],
            true,
            order,
        );
        assert_eq!(hits, RowSet::from_ranges([0..2, 3..5]));

        // Null-only zone check
        let null_only = ForI64Chunk {
            reference: 500,
            bit_width: 0,
            packed_words: &[],
            nulls: SortedNullSpan::null_only(128),
        };
        assert_eq!(
            CompressedProbe::probe_for_bitpacked_i64(&null_only, &[500], false, order),
            RowSet::empty()
        );
        assert_eq!(
            CompressedProbe::probe_for_bitpacked_i64(&null_only, &[500], true, order),
            RowSet::from_range(0..128)
        );
    }

    #[test]
    fn fsst_sparse_and_dense_seams_match_exact_oracle() -> VortexResult<()> {
        // Generate 256 sorted non-order-preserving strings (varied prefixes/repetitions).
        let strings: Vec<String> = (0..256)
            .map(|i| format!("https://example.org/item/{:05}/payload_{}", i / 2, i % 2))
            .collect();
        let (symbols, symbol_lengths, compressed_bytes, offsets, uncompressed_lengths) =
            encode_test_fsst(&strings);

        let chunk = FsstChunk {
            table: FsstSymbolTable::new(&symbols, &symbol_lengths),
            compressed_bytes: &compressed_bytes,
            offsets: &offsets,
            uncompressed_lengths: &uncompressed_lengths,
            nulls: SortedNullSpan::non_null(strings.len()),
        };

        let order = SortOrder::ascending_sql();

        // 1. Sparse seam: 2 keys (`2 * 16 = 32 < 256`) -> `decoded_view` is `None`.
        let k0 = strings[14].as_bytes();
        let k1 = strings[201].as_bytes();
        let (sparse_rs, sparse_view) = CompressedProbe::probe_fsst_utf8(
            &chunk,
            &[k0, b"https://example.org/item/00050/zzz", k1],
            false,
            order,
        )?;
        assert!(sparse_view.is_none());
        // Note: strings[14] == strings[15] (`i / 2 == 7` when `i % 2` differs -> 14 is `payload_0`, 15 is `payload_1`).
        assert_eq!(sparse_rs, RowSet::from_ranges([14..15, 201..202]));

        // 2. Dense seam: 20 keys (`20 * 16 = 320 >= 256`) -> bulk decodes to `VarBinViewArray`!
        let dense_keys: Vec<&[u8]> = (0..20).map(|i| strings[i * 12].as_bytes()).collect();
        let (dense_rs, dense_view) =
            CompressedProbe::probe_fsst_utf8(&chunk, &dense_keys, false, order)?;
        assert!(dense_view.is_some());
        let expected: Vec<u64> = (0..20).map(|i| (i * 12) as u64).collect();
        assert_eq!(dense_rs, RowSet::from_indices(expected).unwrap());
        Ok(())
    }
}
