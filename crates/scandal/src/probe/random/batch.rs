//! Request wave descriptors, progress enum, and scatter-gather batch types for `RandomProbe`.

use vortex_array::ArrayRef;
use vortex_array::scalar::Scalar;
use vortex_mask::Mask;

use crate::operator::ComputeWork;
use crate::sync::Waiter;

/// Encoded physical row address for a random probe.
///
/// The pair `(file_idx, local_row)` determines ordering and hashing. A file
/// index of `u32::MAX` encodes a table-wide ordinal, including in struct literals.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RowAddress {
    /// Target file / run index inside a multi-file table (`0` for single-file plans).
    pub file_idx: u32,
    /// Zero-based row ordinal within `file_idx` (or global ordinal when constructed via [`Self::global`]).
    pub local_row: u64,
}

impl RowAddress {
    /// Creates a file-relative address, or a global address if `file_idx == u32::MAX`.
    #[must_use]
    pub const fn new(file_idx: u32, local_row: u64) -> Self {
        Self {
            file_idx,
            local_row,
        }
    }

    /// Creates a global row address (`file_idx = u32::MAX` sentinel resolved against file row spans).
    #[must_use]
    pub const fn global(global_row_id: u64) -> Self {
        Self {
            file_idx: u32::MAX,
            local_row: global_row_id,
        }
    }

    /// Returns `true` when this address uses global table-wide `_row_id` coordinates.
    #[must_use]
    pub const fn is_global(&self) -> bool {
        self.file_idx == u32::MAX
    }
}

/// Coordinates used for routing after decoding the public request pair.
#[derive(Debug)]
pub(super) enum RowCoordinates {
    File { file_index: u32, row_in_file: u64 },
    Global { row_in_table: u64 },
}

impl From<RowAddress> for RowCoordinates {
    fn from(address: RowAddress) -> Self {
        if address.is_global() {
            Self::Global {
                row_in_table: address.local_row,
            }
        } else {
            Self::File {
                file_index: address.file_idx,
                row_in_file: address.local_row,
            }
        }
    }
}

/// Logical scalar or composite point-lookup key (`(k0)` or `(k0, k1, ...)`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompositeKey {
    fields: Vec<Scalar>,
}

impl CompositeKey {
    /// Creates a single-column point-lookup key.
    #[must_use]
    pub fn single(key: impl Into<Scalar>) -> Self {
        Self {
            fields: vec![key.into()],
        }
    }

    /// Creates a multi-column composite point-lookup key.
    #[must_use]
    pub fn new(fields: Vec<Scalar>) -> Self {
        Self { fields }
    }

    /// Returns the ordered scalar components of this key.
    #[must_use]
    pub fn fields(&self) -> &[Scalar] {
        &self.fields
    }

    /// Deterministic 64-bit hash across all key components for cluster routing.
    #[must_use]
    pub fn routing_hash(&self) -> u64 {
        let mut h = 0xcbf2_9ce4_8422_2325_u64;
        for f in &self.fields {
            h ^= scalar_hash_u64(f);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        // Final SplitMix64 avalanche
        h = (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        h = (h ^ (h >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        h ^ (h >> 31)
    }
}

fn scalar_hash_u64(s: &Scalar) -> u64 {
    if s.is_null() {
        return 0xDEAD_0000_0000_0001;
    }
    if let Some(ps) = s.as_primitive_opt()
        && let Some(pv) = ps.pvalue()
    {
        use vortex_array::scalar::PValue;
        return match pv {
            PValue::U8(v) => u64::from(v),
            PValue::U16(v) => u64::from(v),
            PValue::U32(v) => u64::from(v),
            PValue::U64(v) => v,
            PValue::I8(v) => v as i64 as u64,
            PValue::I16(v) => v as i64 as u64,
            PValue::I32(v) => v as i64 as u64,
            PValue::I64(v) => v as u64,
            PValue::F32(v) => {
                let norm = if v == 0.0 { 0.0_f32 } else { v };
                u64::from(norm.to_bits())
            }
            PValue::F64(v) => {
                let norm = if v == 0.0 { 0.0_f64 } else { v };
                norm.to_bits()
            }
            _ => 0x517c_c1b7_2722_0a95,
        };
    }
    if let Some(u) = s.as_utf8_opt()
        && let Some(val) = u.value()
    {
        return fnv1a_bytes(val.as_bytes());
    }
    if let Some(b) = s.as_binary_opt()
        && let Some(val) = b.value()
    {
        return fnv1a_bytes(val.as_slice());
    }
    if let Some(bl) = s.as_bool_opt()
        && let Some(v) = bl.value()
    {
        return u64::from(v);
    }
    0x9e37_79b9_7f4a_7c15
}

fn fnv1a_bytes(bytes: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325_u64;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

/// An unsorted micro-batch ("wave") of point-lookup requests submitted to [`super::RandomProbe`].
#[derive(Clone, Debug)]
pub enum RandomProbeWave {
    /// Physical row-address wave (`_row_id` / `(file_idx, local_row)` / ANN vector hits).
    RowIds(Vec<RowAddress>),
    /// Logical scalar or composite key wave.
    Keys(Vec<CompositeKey>),
}

impl RandomProbeWave {
    /// Constructs a `RandomProbeWave` from physical `(file_idx, local_row)` addresses.
    #[must_use]
    pub fn from_row_ids(addrs: Vec<RowAddress>) -> Self {
        Self::RowIds(addrs)
    }

    /// Constructs a `RandomProbeWave` from global `0..total_rows` `_row_id` ordinals.
    #[must_use]
    pub fn from_global_row_ids(ids: impl IntoIterator<Item = u64>) -> Self {
        Self::RowIds(ids.into_iter().map(RowAddress::global).collect())
    }

    /// Constructs a `RandomProbeWave` from single-column scalar keys.
    #[must_use]
    pub fn from_scalar_keys<T: Into<Scalar>>(keys: impl IntoIterator<Item = T>) -> Self {
        Self::Keys(keys.into_iter().map(CompositeKey::single).collect())
    }

    /// Constructs a `RandomProbeWave` from multi-column [`CompositeKey`]s.
    #[must_use]
    pub fn from_composite_keys(keys: Vec<CompositeKey>) -> Self {
        Self::Keys(keys)
    }

    /// Number of point-lookup requests in this wave.
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::RowIds(v) => v.len(),
            Self::Keys(v) => v.len(),
        }
    }

    /// Returns `true` if the wave contains zero lookup requests.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Emitted result of one [`RandomProbeWave`], scattered back into exact caller `request_idx` order!
#[derive(Clone, Debug)]
pub struct RandomProbeBatch {
    /// Matched rows ordered monotonically by caller `request_idx` (`request_indices.len() == batch.len()`).
    /// When duplicate rows match a single key request, `request_indices` repeats that `request_idx`.
    pub batch: ArrayRef,
    /// Caller request ordinal (`0..wave_len`) for each row in `batch` (`monotonically non-decreasing`).
    pub request_indices: Vec<u32>,
    /// Length-`wave_len` bitmask (`found.value(req_idx) == true` iff request `req_idx` matched >= 1 row;
    /// `false` for missing / deleted keys!).
    pub found: Mask,
    /// Total number of requests in the originating [`RandomProbeWave`].
    pub wave_len: usize,
}

/// Explicit state machine for `RandomProbe`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum RandomProbeState {
    /// Waiting for the caller to push a [`RandomProbeWave`] via `push_input` (or call `finish_input`).
    NeedInput,
    /// Resolving zone pruning, issuing coalesced `point_probe()` reads, or decoding matched rows.
    ExecutingWave,
    /// Input waves finished and all result batches have been drained.
    Done,
}

/// sans-IO progress enum returned by [`super::RandomProbe::step`].
#[derive(Debug)]
pub enum RandomProbeProgress {
    /// Execute this CPU task and return its result to the issuing probe.
    Compute(ComputeWork),
    /// Completed [`RandomProbeBatch`] scattered back in caller `request_idx` order.
    Batch(RandomProbeBatch),
    /// Service queued I/O and resume on another turn. No external wake is promised.
    Yield,
    /// Driver is idle and ready for `push_input(...)` or `finish_input()`.
    NeedInput,
    /// Waiting on `IoScheduler` physical reads (register waker on `Waiter` and drive I/O).
    Blocked(Waiter),
    /// `finish_input()` was called and all queued waves have been emitted.
    Done,
}

/// Telemetry counters for `RandomProbe`.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct RandomProbeStats {
    pub waves_completed: u64,
    pub requests_probed: u64,
    pub requests_found: u64,
    pub requests_missing: u64,
    pub rows_emitted: u64,
    pub zones_pruned: u64,
    pub zones_touched: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub io_targets_fetched: u64,
}
