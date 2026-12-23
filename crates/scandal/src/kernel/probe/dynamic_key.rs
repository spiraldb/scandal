//! Zero-allocation borrowed dynamic key matching (`DynamicValueRef<'a>` + `hashbrown::Equivalent`)
//! for `RandomProbe` composite key waves.

use std::cmp::Ordering;
use std::hash::{Hash, Hasher};

use hashbrown::{Equivalent, HashMap};
use rustc_hash::FxBuildHasher;
use smallvec::SmallVec;
use vortex_array::dtype::half::f16;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::{PValue, Scalar};
use vortex_buffer::ByteBuffer;

use super::SortOrder;

/// Owned normalized point-lookup key value stored once per wave.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DynamicValue {
    Null,
    I64(i64),
    U64(u64),
    F64Bits(u64),
    Bool(bool),
    Utf8(ByteBuffer),
    Bytes(ByteBuffer),
}

/// Zero-allocation borrowed counterpart to [`DynamicValue`] for per-row decoded lookups.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum DynamicValueRef<'a> {
    Null,
    I64(i64),
    U64(u64),
    F64Bits(u64),
    Bool(bool),
    Utf8(&'a [u8]),
    Bytes(&'a [u8]),
}

impl Hash for DynamicValue {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Null => 0_u8.hash(state),
            Self::I64(v) => {
                1_u8.hash(state);
                v.hash(state);
            }
            Self::U64(v) => {
                2_u8.hash(state);
                v.hash(state);
            }
            Self::F64Bits(v) => {
                3_u8.hash(state);
                v.hash(state);
            }
            Self::Bool(v) => {
                4_u8.hash(state);
                v.hash(state);
            }
            Self::Utf8(v) => {
                5_u8.hash(state);
                v.as_slice().hash(state);
            }
            Self::Bytes(v) => {
                6_u8.hash(state);
                v.as_slice().hash(state);
            }
        }
    }
}

impl Hash for DynamicValueRef<'_> {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Null => 0_u8.hash(state),
            Self::I64(v) => {
                1_u8.hash(state);
                v.hash(state);
            }
            Self::U64(v) => {
                2_u8.hash(state);
                v.hash(state);
            }
            Self::F64Bits(v) => {
                3_u8.hash(state);
                v.hash(state);
            }
            Self::Bool(v) => {
                4_u8.hash(state);
                v.hash(state);
            }
            Self::Utf8(v) => {
                5_u8.hash(state);
                v.hash(state);
            }
            Self::Bytes(v) => {
                6_u8.hash(state);
                v.hash(state);
            }
        }
    }
}

impl DynamicValue {
    #[inline]
    pub(crate) fn key(s: &Scalar, order: SortOrder) -> Option<Self> {
        if s.is_null() {
            return order.null_eq.then_some(Self::Null);
        }
        Self::from_scalar(s)?.normalize(order)
    }

    #[inline]
    fn normalize(self, order: SortOrder) -> Option<Self> {
        match self {
            Self::F64Bits(bits) if f64::from_bits(bits).is_nan() => {
                order.nan_eq.then_some(Self::F64Bits(f64::NAN.to_bits()))
            }
            value => Some(value),
        }
    }

    /// Normalizes a pre-parsed optional value (where `None` means SQL NULL) under `order`.
    #[inline]
    fn normalize_opt(opt: Option<&Self>, order: SortOrder) -> Option<Self> {
        match opt {
            None => order.null_eq.then_some(Self::Null),
            Some(v) => v.clone().normalize(order),
        }
    }

    pub(crate) fn from_scalar(s: &Scalar) -> Option<Self> {
        if s.is_null() {
            return None;
        }
        if let Some(p) = s.as_primitive_opt() {
            return Some(Self::primitive(p.pvalue()?));
        }
        if let Some(b) = s.as_bool_opt() {
            return b.value().map(Self::Bool);
        }
        if let Some(u) = s.as_utf8_opt() {
            return u.value().map(|bs| Self::Utf8(bs.inner().clone()));
        }
        if let Some(bin) = s.as_binary_opt() {
            return bin.value().map(|b| Self::Bytes(b.clone()));
        }
        None
    }

    #[inline]
    fn primitive(value: PValue) -> Self {
        match value {
            PValue::I8(v) => Self::I64(i64::from(v)),
            PValue::I16(v) => Self::I64(i64::from(v)),
            PValue::I32(v) => Self::I64(i64::from(v)),
            PValue::I64(v) => Self::I64(v),
            PValue::U8(v) => Self::U64(u64::from(v)),
            PValue::U16(v) => Self::U64(u64::from(v)),
            PValue::U32(v) => Self::U64(u64::from(v)),
            PValue::U64(v) => Self::U64(v),
            PValue::F16(v) => Self::F64Bits(normalize_f64_bits(f64::from(v.to_f32()))),
            PValue::F32(v) => Self::F64Bits(normalize_f64_bits(f64::from(v))),
            PValue::F64(v) => Self::F64Bits(normalize_f64_bits(v)),
        }
    }

    #[inline]
    pub(crate) fn partial_cmp_value(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::I64(a), Self::I64(b)) => Some(a.cmp(b)),
            (Self::U64(a), Self::U64(b)) => Some(a.cmp(b)),
            (Self::F64Bits(a), Self::F64Bits(b)) => {
                f64::from_bits(*a).partial_cmp(&f64::from_bits(*b))
            }
            (Self::Bool(a), Self::Bool(b)) => Some(a.cmp(b)),
            (Self::Utf8(a), Self::Utf8(b)) => Some(a.cmp(b)),
            (Self::Bytes(a), Self::Bytes(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }

    #[inline]
    pub(crate) fn as_ref(&self) -> DynamicValueRef<'_> {
        match self {
            Self::Null => DynamicValueRef::Null,
            Self::I64(v) => DynamicValueRef::I64(*v),
            Self::U64(v) => DynamicValueRef::U64(*v),
            Self::F64Bits(v) => DynamicValueRef::F64Bits(*v),
            Self::Bool(v) => DynamicValueRef::Bool(*v),
            Self::Utf8(v) => DynamicValueRef::Utf8(v.as_slice()),
            Self::Bytes(v) => DynamicValueRef::Bytes(v.as_slice()),
        }
    }

    #[inline]
    pub(crate) fn is_nan(&self) -> bool {
        matches!(self, Self::F64Bits(bits) if f64::from_bits(*bits).is_nan())
    }

    /// Encodes this value into little-endian `KeySlice` bytes for `leaf_dtype`, returning `false`
    /// when `leaf_dtype` cannot represent this key without loss.
    pub(crate) fn encode_le_for_dtype(&self, leaf_dtype: &DType, out: &mut Vec<u8>) -> bool {
        match (leaf_dtype, self) {
            (DType::Primitive(PType::I32, _), Self::I64(v)) => {
                if let Ok(v32) = i32::try_from(*v) {
                    out.extend_from_slice(&v32.to_le_bytes());
                    return true;
                }
                false
            }
            (DType::Primitive(PType::I64, _), Self::I64(v)) => {
                out.extend_from_slice(&v.to_le_bytes());
                true
            }
            (DType::Primitive(PType::U32, _), Self::U64(v)) => {
                if let Ok(v32) = u32::try_from(*v) {
                    out.extend_from_slice(&v32.to_le_bytes());
                    return true;
                }
                false
            }
            (DType::Primitive(PType::U64, _), Self::U64(v)) => {
                out.extend_from_slice(&v.to_le_bytes());
                true
            }
            (DType::Primitive(PType::F64, _), Self::F64Bits(bits)) => {
                out.extend_from_slice(&f64::from_bits(*bits).to_le_bytes());
                true
            }
            (DType::Primitive(PType::F32, _), Self::F64Bits(bits)) => {
                let f = f64::from_bits(*bits);
                let f32_val = f as f32;
                if f.is_nan() || f64::from(f32_val) == f {
                    out.extend_from_slice(&f32_val.to_le_bytes());
                    true
                } else {
                    false
                }
            }
            (DType::Utf8(_), Self::Utf8(bytes)) => {
                let slice = bytes.as_slice();
                let len = u32::try_from(slice.len()).unwrap_or(u32::MAX);
                out.extend_from_slice(&len.to_le_bytes());
                out.extend_from_slice(slice);
                true
            }
            (DType::Binary(_), Self::Bytes(bytes)) => {
                let slice = bytes.as_slice();
                let len = u32::try_from(slice.len()).unwrap_or(u32::MAX);
                out.extend_from_slice(&len.to_le_bytes());
                out.extend_from_slice(slice);
                true
            }
            _ => false,
        }
    }
}

impl<'a> DynamicValueRef<'a> {
    #[inline]
    pub(crate) fn from_f16(v: f16) -> Self {
        Self::F64Bits(normalize_f64_bits(f64::from(v.to_f32())))
    }

    #[inline]
    pub(crate) fn from_f32(v: f32) -> Self {
        Self::F64Bits(normalize_f64_bits(f64::from(v)))
    }

    #[inline]
    pub(crate) fn from_f64(v: f64) -> Self {
        Self::F64Bits(normalize_f64_bits(v))
    }

    #[inline]
    pub(crate) fn normalize(self, order: SortOrder) -> Option<Self> {
        match self {
            Self::F64Bits(bits) if f64::from_bits(bits).is_nan() => {
                order.nan_eq.then_some(Self::F64Bits(f64::NAN.to_bits()))
            }
            value => Some(value),
        }
    }

    #[inline]
    fn eq_owned(&self, other: &DynamicValue) -> bool {
        match (self, other) {
            (Self::Null, DynamicValue::Null) => true,
            (Self::I64(a), DynamicValue::I64(b)) => a == b,
            (Self::U64(a), DynamicValue::U64(b)) => a == b,
            (Self::F64Bits(a), DynamicValue::F64Bits(b)) => a == b,
            (Self::Bool(a), DynamicValue::Bool(b)) => a == b,
            (Self::Utf8(a), DynamicValue::Utf8(b)) => *a == b.as_slice(),
            (Self::Bytes(a), DynamicValue::Bytes(b)) => *a == b.as_slice(),
            _ => false,
        }
    }
}

#[inline]
fn normalize_f64_bits(v: f64) -> u64 {
    if v == 0.0 {
        0.0_f64.to_bits()
    } else {
        v.to_bits()
    }
}

/// Owned composite tuple key stored in [`WaveKeyMap`].
#[derive(Clone, Debug, PartialEq, Eq)]
struct DynamicTuple(SmallVec<[DynamicValue; 2]>);

impl Hash for DynamicTuple {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.len().hash(state);
        for v in &self.0 {
            v.hash(state);
        }
    }
}

/// Borrowed composite tuple slice looked up via [`hashbrown::Equivalent`] without allocations.
#[derive(Copy, Clone, Debug)]
struct DynamicTupleRef<'a>(&'a [DynamicValueRef<'a>]);

impl Hash for DynamicTupleRef<'_> {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.len().hash(state);
        for v in self.0 {
            v.hash(state);
        }
    }
}

impl Equivalent<DynamicTuple> for DynamicTupleRef<'_> {
    #[inline]
    fn equivalent(&self, key: &DynamicTuple) -> bool {
        self.0.len() == key.0.len() && self.0.iter().zip(key.0.iter()).all(|(a, b)| a.eq_owned(b))
    }
}

/// Prebuilt wave-wide hash index mapping normalized composite key tuples to request ordinals.
#[derive(Debug)]
pub(crate) struct WaveKeyMap {
    map: HashMap<DynamicTuple, SmallVec<[u32; 1]>, FxBuildHasher>,
}

impl WaveKeyMap {
    /// Builds the hash index once per wave from pre-normalized per-request option tuples.
    pub(crate) fn build(
        raw_tuples: &[SmallVec<[Option<DynamicValue>; 2]>],
        primary: SortOrder,
    ) -> Self {
        let mut map: HashMap<DynamicTuple, SmallVec<[u32; 1]>, FxBuildHasher> =
            HashMap::with_capacity_and_hasher(raw_tuples.len(), FxBuildHasher);
        let tail_order = SortOrder::ascending_sql();
        for (id, raw) in (0..=u32::MAX).zip(raw_tuples) {
            let tuple: Option<SmallVec<[DynamicValue; 2]>> = raw
                .iter()
                .enumerate()
                .map(|(pos, opt)| {
                    let order = if pos == 0 { primary } else { tail_order };
                    DynamicValue::normalize_opt(opt.as_ref(), order)
                })
                .collect();
            if let Some(tuple) = tuple {
                map.entry(DynamicTuple(tuple)).or_default().push(id);
            }
        }
        Self { map }
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Zero-allocation lookup of a borrowed decoded key tuple.
    #[inline]
    pub(crate) fn get(&self, tuple: &[DynamicValueRef<'_>]) -> Option<&[u32]> {
        self.map
            .get(&DynamicTupleRef(tuple))
            .map(SmallVec::as_slice)
    }
}

#[cfg(test)]
mod tests {
    use std::hash::BuildHasher;

    use super::*;

    struct XorShift64(u64);

    impl XorShift64 {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }

        fn gen_range(&mut self, upper: u64) -> u64 {
            if upper == 0 { 0 } else { self.next() % upper }
        }
    }

    #[test]
    fn owned_and_borrowed_hashes_match_for_all_variants() {
        let values = [
            DynamicValue::Null,
            DynamicValue::I64(-42),
            DynamicValue::U64(999_999),
            DynamicValue::F64Bits(0.0_f64.to_bits()),
            DynamicValue::F64Bits(f64::NAN.to_bits()),
            DynamicValue::Bool(true),
            DynamicValue::Bool(false),
            DynamicValue::Utf8(ByteBuffer::copy_from(b"short")),
            DynamicValue::Utf8(ByteBuffer::copy_from(
                b"a-longer-utf8-string-exceeding-twelve-bytes",
            )),
            DynamicValue::Bytes(ByteBuffer::copy_from(b"\x00\xff\x01\x02")),
        ];
        for v in &values {
            let owned_tuple = DynamicTuple(smallvec::smallvec![v.clone()]);
            let borrowed_ref = [v.as_ref()];
            let borrowed_tuple = DynamicTupleRef(&borrowed_ref);
            assert!(borrowed_tuple.equivalent(&owned_tuple));
            assert_eq!(
                FxBuildHasher.hash_one(&owned_tuple),
                FxBuildHasher.hash_one(borrowed_tuple),
                "hash mismatch for {v:?}"
            );
        }
    }

    #[test]
    fn differential_wave_key_map_vs_brute_force_oracle() {
        let mut rng = XorShift64(0x1234_5678_9abc_def0);
        let strings: [&[u8]; 6] = [
            b"",
            b"a",
            b"inline_12b!!",
            b"outline-string-longer-than-12-bytes-alpha",
            b"outline-string-longer-than-12-bytes-beta",
            b"z",
        ];

        for null_eq in [false, true] {
            for nan_eq in [false, true] {
                let primary = SortOrder {
                    null_eq,
                    nan_eq,
                    ..SortOrder::ascending_sql()
                };
                // Build a diverse wave with duplicates, nulls, ±0.0, NaN, and strings.
                let mut raw_tuples: Vec<SmallVec<[Option<DynamicValue>; 2]>> = Vec::new();
                for _ in 0..120 {
                    let k0 = match rng.gen_range(8) {
                        0 => None,
                        1 => Some(DynamicValue::F64Bits(normalize_f64_bits(-0.0))),
                        2 => Some(DynamicValue::F64Bits(normalize_f64_bits(0.0))),
                        3 => Some(DynamicValue::F64Bits(f64::NAN.to_bits())),
                        4 => Some(DynamicValue::F64Bits(
                            f64::from_bits(0x7ff8_0000_0000_0001).to_bits(),
                        )),
                        _ => Some(DynamicValue::F64Bits((rng.gen_range(10) as f64).to_bits())),
                    };
                    let k1 = match rng.gen_range(8) {
                        0 => None,
                        idx => Some(DynamicValue::Utf8(ByteBuffer::copy_from(
                            strings[(idx as usize - 1) % strings.len()],
                        ))),
                    };
                    let mut tuple = SmallVec::new();
                    tuple.push(k0);
                    tuple.push(k1);
                    raw_tuples.push(tuple);
                }

                let map = WaveKeyMap::build(&raw_tuples, primary);

                // Probe across hit/miss/null/NaN/±0.0 combinations against brute-force oracle.
                for _ in 0..400 {
                    let q0_raw: Option<DynamicValueRef<'_>> = match rng.gen_range(9) {
                        0 => primary.null_eq.then_some(DynamicValueRef::Null),
                        1 => DynamicValueRef::from_f64(-0.0).normalize(primary),
                        2 => DynamicValueRef::from_f64(0.0).normalize(primary),
                        3 => DynamicValueRef::from_f64(f64::NAN).normalize(primary),
                        4 => DynamicValueRef::from_f64(999.0).normalize(primary), // guaranteed miss
                        _ => DynamicValueRef::from_f64(rng.gen_range(10) as f64).normalize(primary),
                    };
                    let tail = SortOrder::ascending_sql();
                    let q1_raw: Option<DynamicValueRef<'_>> = match rng.gen_range(8) {
                        0 => tail.null_eq.then_some(DynamicValueRef::Null),
                        1 => Some(DynamicValueRef::Utf8(b"guaranteed-miss-string")),
                        idx => Some(DynamicValueRef::Utf8(
                            strings[(idx as usize - 2) % strings.len()],
                        )),
                    };

                    let (Some(q0), Some(q1)) = (q0_raw, q1_raw) else {
                        continue;
                    };
                    let probe = [q0, q1];
                    let got = map.get(&probe).unwrap_or(&[]);

                    // Brute-force oracle.
                    let expected: Vec<u32> = raw_tuples
                        .iter()
                        .enumerate()
                        .filter_map(|(id, raw)| {
                            let n0 = DynamicValue::normalize_opt(raw[0].as_ref(), primary)?;
                            let n1 = DynamicValue::normalize_opt(raw[1].as_ref(), tail)?;
                            (q0.eq_owned(&n0) && q1.eq_owned(&n1)).then_some(id as u32)
                        })
                        .collect();
                    assert_eq!(got, expected.as_slice());
                }
            }
        }
    }
}
