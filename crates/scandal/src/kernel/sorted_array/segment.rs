//! Decide how to search sorted segments from physical evidence alone.
use super::ParsedProbeKeys;
use crate::kernel::SortOrder;

/// Exact integer extrema, or no usable evidence.
#[derive(Clone, Copy, Debug)]
pub enum ProbeBounds {
    Signed(i64, i64),
    Unsigned(u64, u64),
    Unknown,
}

/// How the codec exposes values within one segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProbeAccess {
    /// All non-null rows share one value.
    Constant,
    /// Individual rows can be decoded without expanding the segment.
    Direct,
    /// Decoding a point requires expanding a block or vector.
    Bulk,
}

/// Work required for a segment after considering its statistics and codec.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SegmentProbe {
    Skip,
    All,
    Points,
    Decode,
}

impl ParsedProbeKeys<'_> {
    /// Point reads require a direct decoder and a proof of non-nullability.
    /// A constant segment also needs exact bounds to bypass decoding.
    /// Only ask for the validity proof if it can enable a shortcut after pruning.
    #[must_use]
    pub fn segment_probe(
        &self,
        rows: u64,
        bounds: ProbeBounds,
        access: ProbeAccess,
        order: SortOrder,
        null_free: impl FnOnce() -> bool,
    ) -> SegmentProbe {
        let constant = access == ProbeAccess::Constant;
        let (count, hit) = match (self, bounds) {
            (Self::Signed(keys), ProbeBounds::Signed(a, b)) => {
                (keys.len(), bounds_match(keys, a, b, constant, order))
            }
            (Self::Unsigned(keys), ProbeBounds::Unsigned(a, b)) => {
                (keys.len(), bounds_match(keys, a, b, constant, order))
            }
            (Self::Signed(keys), _) => (keys.len(), None),
            (Self::Unsigned(keys), _) => (keys.len(), None),
            _ => return SegmentProbe::Decode,
        };
        let candidate = match hit {
            Some(false) => return SegmentProbe::Skip,
            Some(true) => SegmentProbe::All,
            None if access == ProbeAccess::Direct && count <= 8 && rows > 2048 => {
                SegmentProbe::Points
            }
            None => return SegmentProbe::Decode,
        };
        if null_free() {
            candidate
        } else {
            SegmentProbe::Decode
        }
    }
}

fn bounds_match<T: Ord>(keys: &[T], a: T, b: T, constant: bool, order: SortOrder) -> Option<bool> {
    let (Some(first), Some(last)) = (keys.first(), keys.last()) else {
        return Some(false);
    };
    if first.max(last) < (&a).min(&b) || first.min(last) > (&a).max(&b) {
        return Some(false);
    }
    (constant && a == b).then(|| keys.binary_search_by(|k| order.cmp_ord(k, &a)).is_ok())
}
