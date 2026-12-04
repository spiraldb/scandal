//! Sorted `KeyStream`, `KeyEncode`, and `ProbeKey` traits over `KeyRunEncoder` (`R9`, `R10`).

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::fmt;

use vortex_array::scalar::{PValue, Scalar};
use vortex_error::VortexResult;

use crate::kernel::{KeyRun, KeyRunEncoder, SortOrder};

/// Encodes sorted probe keys into `KeySlice` byte buffers for `LeafNode::probe_sorted`.
pub trait KeyEncode {
    fn encode_le(&self, out: &mut Vec<u8>);
}

impl KeyEncode for i8 {
    fn encode_le(&self, out: &mut Vec<u8>) {
        out.push(*self as u8);
    }
}

impl KeyEncode for i16 {
    fn encode_le(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }
}

impl KeyEncode for i32 {
    fn encode_le(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }
}

impl KeyEncode for i64 {
    fn encode_le(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }
}

impl KeyEncode for u8 {
    fn encode_le(&self, out: &mut Vec<u8>) {
        out.push(*self);
    }
}

impl KeyEncode for u16 {
    fn encode_le(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }
}

impl KeyEncode for u32 {
    fn encode_le(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }
}

impl KeyEncode for u64 {
    fn encode_le(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }
}

impl KeyEncode for f32 {
    fn encode_le(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }
}

impl KeyEncode for f64 {
    fn encode_le(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }
}

impl KeyEncode for str {
    fn encode_le(&self, out: &mut Vec<u8>) {
        let len = u32::try_from(self.len()).unwrap_or(u32::MAX);
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(self.as_bytes());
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

/// Ordered key contract for `SemiJoin`, supporting integers, IEEE/ALP floats (`±0.0`), and strings.
pub trait ProbeKey: Clone + fmt::Debug + KeyEncode {
    /// Compares `self` and `other` under `order` (`±0.0` equal in float order).
    fn cmp_order(&self, other: &Self, order: SortOrder) -> Ordering;

    /// Converts a zone-map boundary `Scalar` into `Self` (`None` if null or incompatible).
    fn from_scalar(s: &Scalar) -> Option<Self>;
}

macro_rules! impl_int_probe_key {
    ($t:ty, $extract:expr) => {
        impl ProbeKey for $t {
            #[inline]
            fn cmp_order(&self, other: &Self, order: SortOrder) -> Ordering {
                order.cmp_ord(self, other)
            }

            fn from_scalar(s: &Scalar) -> Option<Self> {
                let pv = s.as_primitive_opt()?.pvalue()?;
                let f: fn(PValue) -> Option<$t> = $extract;
                f(pv)
            }
        }
    };
}

impl_int_probe_key!(i32, |pv| match pv {
    PValue::I8(v) => Some(i32::from(v)),
    PValue::I16(v) => Some(i32::from(v)),
    PValue::I32(v) => Some(v),
    PValue::I64(v) => i32::try_from(v).ok(),
    _ => None,
});

impl_int_probe_key!(i64, |pv| match pv {
    PValue::I8(v) => Some(i64::from(v)),
    PValue::I16(v) => Some(i64::from(v)),
    PValue::I32(v) => Some(i64::from(v)),
    PValue::I64(v) => Some(v),
    _ => None,
});

impl_int_probe_key!(u32, |pv| match pv {
    PValue::U8(v) => Some(u32::from(v)),
    PValue::U16(v) => Some(u32::from(v)),
    PValue::U32(v) => Some(v),
    PValue::U64(v) => u32::try_from(v).ok(),
    _ => None,
});

impl_int_probe_key!(u64, |pv| match pv {
    PValue::U8(v) => Some(u64::from(v)),
    PValue::U16(v) => Some(u64::from(v)),
    PValue::U32(v) => Some(u64::from(v)),
    PValue::U64(v) => Some(v),
    _ => None,
});

impl ProbeKey for f32 {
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
}

impl ProbeKey for f64 {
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
}

impl ProbeKey for String {
    #[inline]
    fn cmp_order(&self, other: &Self, order: SortOrder) -> Ordering {
        order.cmp_ord(&self.as_bytes(), &other.as_bytes())
    }

    fn from_scalar(s: &Scalar) -> Option<Self> {
        let utf8 = s.as_utf8_opt()?;
        utf8.value().map(|v| v.as_str().to_owned())
    }
}

impl ProbeKey for Vec<u8> {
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
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum KeyStreamPhase {
    Active,
    Exhausted,
}

/// Sorted key stream for `SemiJoin` with cross-batch RLE deduplication (`KeyRunEncoder`).
#[derive(Debug)]
pub struct KeyStream<K> {
    encoder: KeyRunEncoder<K>,
    pending: VecDeque<KeyRun<K>>,
    order: SortOrder,
    phase: KeyStreamPhase,
    duplicates_collapsed: u64,
}

impl<K: ProbeKey> KeyStream<K> {
    /// Creates a new `KeyStream` with default ascending SQL sort order.
    #[must_use]
    pub fn new() -> Self {
        Self::with_order(SortOrder::ascending_sql())
    }

    /// Creates a new `KeyStream` ordered according to `order`.
    #[must_use]
    pub fn with_order(order: SortOrder) -> Self {
        Self {
            encoder: KeyRunEncoder::new(),
            pending: VecDeque::new(),
            order,
            phase: KeyStreamPhase::Active,
            duplicates_collapsed: 0,
        }
    }

    /// Pushes a sorted batch of probe keys, holding the trailing run across batch boundaries (`R9`).
    pub fn push_keys(&mut self, keys: &[K]) -> VortexResult<()> {
        let order = self.order;
        let mut flushed = Vec::new();
        self.encoder
            .push_batch(keys, |a, b| a.cmp_order(b, order), &mut flushed)?;
        for run in flushed {
            self.duplicates_collapsed = self
                .duplicates_collapsed
                .saturating_add(run.probe_count.saturating_sub(1));
            self.pending.push_back(run);
        }
        Ok(())
    }

    /// Flushes the held trailing key run and marks the key stream as exhausted.
    pub fn finish_keys(&mut self) {
        if let Some(last) = self.encoder.finish() {
            self.duplicates_collapsed = self
                .duplicates_collapsed
                .saturating_add(last.probe_count.saturating_sub(1));
            self.pending.push_back(last);
        }
        self.phase = KeyStreamPhase::Exhausted;
    }

    /// Drains all currently ready `KeyRun`s.
    pub fn drain_runs(&mut self) -> Vec<KeyRun<K>> {
        self.pending.drain(..).collect()
    }

    /// Drains up to `max_keys` ready `KeyRun`s for bounded-wave `KeyOrdered` probing (`R9`).
    pub fn drain_wave(&mut self, max_keys: usize) -> Vec<KeyRun<K>> {
        let n = max_keys.max(1).min(self.pending.len());
        self.pending.drain(..n).collect()
    }

    /// Returns `true` if one or more completed `KeyRun`s are ready to probe.
    #[must_use]
    pub fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Returns `true` if `finish_keys()` has been called and all `KeyRun`s have been drained.
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.phase == KeyStreamPhase::Exhausted && self.pending.is_empty()
    }

    /// Total duplicate probe keys collapsed into runs so far.
    #[must_use]
    pub const fn duplicates_collapsed(&self) -> u64 {
        self.duplicates_collapsed
    }

    /// Peeks at the currently held trailing run (awaiting next batch or `finish_keys()`).
    #[must_use]
    pub const fn held_trailing(&self) -> Option<&KeyRun<K>> {
        self.encoder.held_trailing()
    }
}

impl<K: ProbeKey> Default for KeyStream<K> {
    fn default() -> Self {
        Self::new()
    }
}
