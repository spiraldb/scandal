//! Sans-IO request, priority, coalescing, and completion types (`R4`, `R12`, `R19`).

use std::error::Error;
use std::hash::{Hash, Hasher};
use std::ops::Range;

use vortex_array::buffer::BufferHandle;
use vortex_buffer::Alignment;
use vortex_error::{SharedVortexResult, VortexError};

use super::object::{ObjectId, ObjectIdentity};

/// Hardware accelerator / GPU device identifier (`DeviceId(0)` = GPU 0, etc.).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DeviceId(pub u32);

/// Target memory space for a physical or logical I/O read (`Host` CPU RAM vs `Device` GPU VRAM).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MemoryPlacement {
    /// Standard CPU host RAM (`BufferHandle::new_host`).
    #[default]
    Host,
    /// Direct device / GPU VRAM (`BufferHandle::new_device`, e.g. GPUDirect Storage / cuFile).
    Device(DeviceId),
}

impl MemoryPlacement {
    /// Returns `true` if this placement targets host CPU RAM.
    #[inline]
    #[must_use]
    pub const fn is_host(self) -> bool {
        matches!(self, Self::Host)
    }

    /// Returns `true` if this placement targets an external device / GPU.
    #[inline]
    #[must_use]
    pub const fn is_device(self) -> bool {
        matches!(self, Self::Device(_))
    }

    /// Returns `Some(DeviceId)` when placed on a device.
    #[inline]
    #[must_use]
    pub const fn device_id(self) -> Option<DeviceId> {
        match self {
            Self::Host => None,
            Self::Device(id) => Some(id),
        }
    }
}

/// Requested by a subscriber before the scope applies its fetch policy.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FetchPriority {
    /// Request priority for work on the frontier of the scan.
    Pioneer = 0,
    /// Ordinary demand, including lookahead that requires a response.
    Normal = 1,
}

/// Effective priority of a physical read's seed after applying scope policy.
/// The seed queue sorts in this order, then by insertion sequence.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DispatchPriority {
    Pioneer = 0,
    Demand = 1,
    /// A prefetch hint or a fetch published in a speculative scope.
    Speculative = 2,
}

impl DispatchPriority {
    pub(super) const fn is_required(&self) -> bool {
        matches!(self, Self::Pioneer | Self::Demand)
    }
}

/// Per-query QoS priority for scheduling across shared [`IoScheduler`](super::scheduler::IoScheduler)s.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum QueryPriority {
    /// Latency-sensitive point lookups, probes, and interactive queries.
    Interactive = 0,
    /// Standard analytical scans (default).
    #[default]
    Normal = 1,
    /// Bulk background scans and compaction-like workloads.
    Background = 2,
}

pub use crate::kernel::CoalesceConfig;

/// Global scheduler bandwidth-delay-product (`in_flight_bytes`) and `PhysicalRead` concurrency caps (`R19`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct IoLimits {
    /// Maximum bytes simultaneously in flight across all objects (`0` means unlimited / sync).
    pub in_flight_bytes: usize,
    /// Maximum concurrent `PhysicalRead`s across the entire scheduler.
    pub concurrency: usize,
    /// Optional minimum concurrency floor for sans-IO AIMD adaptive concurrency.
    /// `None` (default) disables adaptive concurrency.
    pub adaptive_min_concurrency: Option<usize>,
}

impl IoLimits {
    /// Creates explicit `IoLimits`.
    #[must_use]
    pub const fn new(in_flight_bytes: usize, concurrency: usize) -> Self {
        Self {
            in_flight_bytes,
            concurrency,
            adaptive_min_concurrency: None,
        }
    }

    /// Enables sans-IO AIMD adaptive concurrency bounded within `[min_concurrency, self.concurrency]`.
    #[must_use]
    pub const fn with_adaptive_concurrency(mut self, min_concurrency: usize) -> Self {
        self.adaptive_min_concurrency = Some(min_concurrency);
        self
    }

    /// Unbounded limits for in-memory / deterministic test drivers.
    #[must_use]
    pub const fn unlimited() -> Self {
        Self {
            in_flight_bytes: 0,
            concurrency: usize::MAX,
            adaptive_min_concurrency: None,
        }
    }

    /// Preset for local NVMe SSD (unbounded concurrency and in-flight bytes so multi-core
    /// `pread`s are not artificially throttled).
    #[must_use]
    pub const fn nvme() -> Self {
        Self::unlimited()
    }

    /// Preset for cloud object storage (`64 MiB` BDP, `128` concurrent reads).
    #[must_use]
    pub const fn object_storage() -> Self {
        Self::new(64 * 1024 * 1024, 128)
    }
}

impl Default for IoLimits {
    fn default() -> Self {
        Self::object_storage()
    }
}

/// Logical byte range or suffix on an object (`PR #12594`).
///
/// `PartialEq` and `Hash` intentionally ignore `alignment` so identical `(byte_offset, len_bytes)` ranges
/// deduplicate into a single `StripeDemand` entry while upgrading required alignment to the maximum.
#[derive(Copy, Clone, Debug)]
pub enum ByteRead {
    /// Positional read `[byte_offset .. byte_offset + len_bytes)` requiring `alignment`.
    Range {
        byte_offset: u64,
        len_bytes: u32,
        alignment: Alignment,
    },
    /// Tail read of the last `len_bytes` bytes of an object whose total size may not yet be known.
    Suffix { len_bytes: u32 },
}

impl ByteRead {
    /// Constructs an unaligned (`Alignment::of::<u8>()`) positional range read.
    #[must_use]
    pub fn range(byte_offset: u64, len_bytes: u32) -> Self {
        Self::Range {
            byte_offset,
            len_bytes,
            alignment: Alignment::of::<u8>(),
        }
    }

    /// Constructs an aligned positional range read.
    #[must_use]
    pub const fn range_aligned(byte_offset: u64, len_bytes: u32, alignment: Alignment) -> Self {
        Self::Range {
            byte_offset,
            len_bytes,
            alignment,
        }
    }

    /// Constructs a suffix read of `len_bytes` bytes from EOF.
    #[must_use]
    pub const fn suffix(len_bytes: u32) -> Self {
        Self::Suffix { len_bytes }
    }

    /// File coordinates of a complete response, clipped to the known
    /// extent. An unresolved suffix has no absolute cache address.
    #[must_use]
    pub fn response_range(self, extent: Option<u64>) -> Option<Range<u64>> {
        match self {
            Self::Range {
                byte_offset,
                len_bytes,
                ..
            } => {
                let end = byte_offset
                    .saturating_add(u64::from(len_bytes))
                    .min(extent.unwrap_or(u64::MAX));
                Some(byte_offset.min(end)..end)
            }
            Self::Suffix { len_bytes } => {
                extent.map(|end| end.saturating_sub(u64::from(len_bytes))..end)
            }
        }
    }

    /// Positional reads may supply a prefix covering only some of the
    /// coalesced members. A suffix must end exactly at the reported EOF.
    pub(crate) fn accepts(self, len_bytes: usize, extent: Option<u64>) -> bool {
        if len_bytes > self.len() || extent == Some(u64::MAX) {
            return false;
        }
        self.response_range(extent).is_none_or(|range| {
            let expected = range.end - range.start;
            match self {
                Self::Range { .. } => len_bytes as u64 <= expected,
                Self::Suffix { .. } => len_bytes as u64 == expected,
            }
        })
    }

    /// Resolve a suffix against one snapshot of the physical extent. Callers
    /// must use that same snapshot to choose a stripe and its demand key.
    pub(crate) fn resolve_suffix(self, object_len_bytes: Option<u64>) -> Self {
        match (self, object_len_bytes) {
            (Self::Suffix { len_bytes }, Some(total)) => {
                let actual = u64::from(len_bytes).min(total);
                Self::range_aligned(
                    total - actual,
                    u32::try_from(actual).unwrap_or(len_bytes),
                    self.alignment(),
                )
            }
            _ => self,
        }
    }

    /// Returns a copy of this `ByteRead` with an updated `alignment` (for `ByteRead::Range`).
    #[inline]
    #[must_use]
    pub const fn with_alignment(self, alignment: Alignment) -> Self {
        match self {
            Self::Range {
                byte_offset,
                len_bytes,
                ..
            } => Self::Range {
                byte_offset,
                len_bytes,
                alignment,
            },
            Self::Suffix { len_bytes } => Self::Suffix { len_bytes },
        }
    }

    /// A successful short prefix can still supply an entire member.
    pub(super) fn covers(self, member: Self, bytes: usize) -> bool {
        match (self, member) {
            (
                Self::Range {
                    byte_offset: start, ..
                },
                Self::Range {
                    byte_offset,
                    len_bytes,
                    ..
                },
            ) => byte_offset
                .checked_sub(start)
                .is_some_and(|at| at.saturating_add(u64::from(len_bytes)) <= bytes as u64),
            _ => self == member,
        }
    }

    /// Can the delivered buffer supply this member as a zero-copy slice?
    /// A device may have no fallback for a misaligned interior address.
    pub(super) fn preserves_alignment(self, member: Self) -> bool {
        if self.alignment() < member.alignment() {
            return false;
        }
        match (self, member) {
            (
                Self::Range {
                    byte_offset: start, ..
                },
                Self::Range {
                    byte_offset,
                    alignment,
                    ..
                },
            ) => byte_offset
                .checked_sub(start)
                .is_some_and(|relative| relative.is_multiple_of(usize::from(alignment) as u64)),
            _ => self == member,
        }
    }

    /// Byte length of this logical read.
    #[inline]
    #[must_use]
    pub const fn len(&self) -> usize {
        match self {
            Self::Range { len_bytes, .. } | Self::Suffix { len_bytes } => *len_bytes as usize,
        }
    }

    /// Returns `true` if `len_bytes == 0`.
    #[inline]
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Required alignment for the delivered buffer.
    #[inline]
    #[must_use]
    pub fn alignment(&self) -> Alignment {
        match self {
            Self::Range { alignment, .. } => *alignment,
            Self::Suffix { .. } => Alignment::new(8),
        }
    }
}

impl PartialEq for ByteRead {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Range {
                    byte_offset: o1,
                    len_bytes: l1,
                    ..
                },
                Self::Range {
                    byte_offset: o2,
                    len_bytes: l2,
                    ..
                },
            ) => o1 == o2 && l1 == l2,
            (Self::Suffix { len_bytes: l1 }, Self::Suffix { len_bytes: l2 }) => l1 == l2,
            _ => false,
        }
    }
}

impl Eq for ByteRead {}

impl Hash for ByteRead {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Range {
                byte_offset,
                len_bytes,
                ..
            } => {
                0u8.hash(state);
                byte_offset.hash(state);
                len_bytes.hash(state);
            }
            Self::Suffix { len_bytes } => {
                1u8.hash(state);
                len_bytes.hash(state);
            }
        }
    }
}

/// A retention request without a response slot.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum ReadHint {
    /// May start a speculative read within the lower byte ceiling.
    Prefetch,
    /// May piggyback on another read but cannot initiate one.
    Announce,
}

/// Only a fetch subscribes to a response. Its scope can lower its dispatch
/// priority or require it to join an existing read.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum IoIntent {
    Fetch(FetchPriority),
    Hint(ReadHint),
}

impl IoIntent {
    /// Returns `true` if the submitter expects an explicit [`IoResponse`] delivered back to its `IoSession`.
    #[inline]
    #[must_use]
    pub const fn delivers_completion(self) -> bool {
        matches!(self, Self::Fetch(_))
    }
}

/// Session-local opaque request correlation identifier.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct IoRequestId(pub u64);

/// Target `(object, read)` pair in `IoScheduler`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct ReadTarget {
    pub object: ObjectId,
    pub read: ByteRead,
}

impl ReadTarget {
    /// Creates a `ReadTarget`.
    #[must_use]
    pub const fn new(object: ObjectId, read: ByteRead) -> Self {
        Self { object, read }
    }

    /// Returns a copy of this `ReadTarget` with an updated `Alignment`.
    #[inline]
    #[must_use]
    pub const fn with_alignment(mut self, alignment: Alignment) -> Self {
        self.read = self.read.with_alignment(alignment);
        self
    }
}

/// Full scheduler I/O request submitted through `IoSession` or `ReadBatch`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct IoRequest {
    pub target: ReadTarget,
    pub intent: IoIntent,
    placement: MemoryPlacement,
    scope_retain: bool,
}

impl IoRequest {
    /// Constructs an `IoRequest` (defaulting `placement` to [`MemoryPlacement::Host`]).
    #[must_use]
    pub const fn new(target: ReadTarget, intent: IoIntent) -> Self {
        Self {
            placement: MemoryPlacement::Host,
            scope_retain: false,
            target,
            intent,
        }
    }

    /// Placement belongs to the logical read, independently of how it
    /// will be delivered. Every device identifier is preserved in full.
    #[inline]
    #[must_use]
    pub const fn placement(self) -> MemoryPlacement {
        self.placement
    }

    /// Attaches a target [`MemoryPlacement`] (`Host` or `Device(DeviceId)`) to this `IoRequest`.
    #[inline]
    #[must_use]
    pub const fn with_placement(mut self, placement: MemoryPlacement) -> Self {
        self.placement = placement;
        self
    }

    /// Updates the required buffer [`Alignment`] on this request's [`ReadTarget`].
    #[inline]
    #[must_use]
    pub const fn with_alignment(mut self, alignment: Alignment) -> Self {
        self.target = self.target.with_alignment(alignment);
        self
    }

    /// Marks this request's target slice for multi-consumer retention in `DemandEntryState::Held`
    /// across sibling workers sharing the same [`super::IoScope`] (until evicted under
    /// [`crate::budget::SegmentBudget`] pressure or dropped with the scope).
    #[inline]
    #[must_use]
    pub const fn with_scope_retain(mut self, retain: bool) -> Self {
        self.scope_retain = retain;
        self
    }

    /// Returns `true` if this request opts into multi-consumer scope retention in `DemandEntryState::Held`.
    #[inline]
    #[must_use]
    pub const fn scope_retain(self) -> bool {
        self.scope_retain
    }

    /// Required [`Alignment`] of this request's target read.
    #[inline]
    #[must_use]
    pub fn alignment(&self) -> Alignment {
        self.target.read.alignment()
    }
}

/// Packed identifier `(object_id << 32) | shard_read_seq` uniquely naming an in-flight `PhysicalRead`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct PhysicalReadId(pub u64);

impl PhysicalReadId {
    /// Packs `(object, read_seq)` into a single `u64`.
    #[inline]
    #[must_use]
    pub const fn pack(object: ObjectId, read_seq: u32) -> Self {
        Self(((object.0 as u64) << 32) | (read_seq as u64))
    }

    /// Extracts the `ObjectId` half.
    #[inline]
    #[must_use]
    pub const fn object(self) -> ObjectId {
        ObjectId((self.0 >> 32) as u32)
    }

    /// Extracts the per-shard read sequence number.
    #[inline]
    #[must_use]
    #[allow(clippy::cast_possible_truncation)]
    pub const fn read_seq(self) -> u32 {
        self.0 as u32
    }
}

/// Concrete coalesced physical read pulled by the external I/O driver via `IoScheduler::take_reads`.
#[derive(Clone, Debug)]
pub struct PhysicalRead {
    pub id: PhysicalReadId,
    pub object: ObjectId,
    pub identity: ObjectIdentity,
    pub read: ByteRead,
    pub priority: DispatchPriority,
    pub placement: MemoryPlacement,
}

impl PhysicalRead {
    /// Target [`MemoryPlacement`] (`Host` or `Device(DeviceId)`) for this physical read.
    #[inline]
    #[must_use]
    pub const fn placement(&self) -> MemoryPlacement {
        self.placement
    }
}

/// Physical read payload returned to `IoScheduler::complete`.
#[derive(Clone, Debug)]
pub struct PhysicalReadResult {
    pub bytes: BufferHandle,
    pub object_len_bytes: Option<u64>,
}

/// A conflicting extent describes a different object. Narrowing the
/// request cannot make it a valid response for this registration.
#[derive(Debug)]
struct ObjectConflict(String);

impl std::fmt::Display for ObjectConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl Error for ObjectConflict {}

impl PhysicalReadResult {
    /// Check the actual pointer before accepting an extent or seeding a cache.
    #[must_use]
    pub fn aligned_host(&self, read: ByteRead) -> bool {
        self.bytes
            .as_host_opt()
            .is_some_and(|buf| buf.is_empty() || read.alignment().is_ptr_aligned(buf.as_ptr()))
    }

    /// Compare the response with an established object extent before
    /// publishing a view or interpreting a failed expansion as a miss.
    pub fn check_extent(&self, known: Option<u64>) -> SharedVortexResult<()> {
        if let (Some(expected), Some(actual)) = (known, self.object_len_bytes)
            && expected != actual
        {
            return Err(std::sync::Arc::new(Self::object_conflict(
                "conflicting length for registered object",
            )));
        }
        Ok(())
    }

    /// Mark a revision or extent mismatch as terminal, even for a
    /// speculative coalesced read. Narrowing cannot restore the snapshot.
    #[must_use]
    pub fn object_conflict(message: impl Into<String>) -> VortexError {
        VortexError::external(ObjectConflict(message.into()))
    }

    /// Only failures specific to a wider physical read can be retried
    /// by reducing it to the original required range.
    #[must_use]
    pub fn conflicts(error: &VortexError) -> bool {
        error
            .source()
            .is_some_and(|source| source.is::<ObjectConflict>())
    }

    /// Wraps a completed `BufferHandle` with optional discovered `object_len_bytes`.
    #[must_use]
    pub const fn new(bytes: BufferHandle, object_len_bytes: Option<u64>) -> Self {
        Self {
            bytes,
            object_len_bytes,
        }
    }
}

/// IoResponse delivered into an `IoSession` when a `Fetch` request resolves.
#[derive(Clone, Debug)]
pub struct IoResponse {
    pub request_id: IoRequestId,
    pub result: SharedVortexResult<BufferHandle>,
}
