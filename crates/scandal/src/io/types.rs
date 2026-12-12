//! Sans-IO request, priority, coalescing, and completion types (`R4`, `R12`, `R19`).

use std::hash::{Hash, Hasher};

use vortex_array::buffer::BufferHandle;
use vortex_buffer::Alignment;
use vortex_error::SharedVortexResult;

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

/// Scheduling priority class for `Demand::seeds` in `IoScheduler` (`DESIGN.md` §4.1, `R19`).
///
/// Ordered strictly (`Pioneer < Demand < Prefetch`) so `BTreeMap<(Priority, u64), ByteRead>`
/// always pops `Pioneer` seeds first, then normal `Demand`, and never lets speculative `Prefetch`
/// starve `Pioneer` or `Demand`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Priority {
    /// Global Pioneer (`lowest (row_start, depth)`) — highest scheduling priority.
    Pioneer = 0,
    /// Standard active demand read.
    Demand = 1,
    /// Speculative prefetch — lowest priority, dropped under `SegmentBudget` > 75%.
    Prefetch = 2,
}

pub use crate::kernel::CoalesceConfig;

/// Global scheduler bandwidth-delay-product (`in_flight_bytes`) and `PhysicalRead` concurrency caps (`R19`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct IoLimits {
    /// Maximum bytes simultaneously in flight across all objects (`0` means unlimited / sync).
    pub in_flight_bytes: usize,
    /// Maximum concurrent `PhysicalRead`s across the entire scheduler.
    pub concurrency: usize,
}

impl IoLimits {
    /// Creates explicit `IoLimits`.
    #[must_use]
    pub const fn new(in_flight_bytes: usize, concurrency: usize) -> Self {
        Self {
            in_flight_bytes,
            concurrency,
        }
    }

    /// Unbounded limits for in-memory / deterministic test drivers.
    #[must_use]
    pub const fn unlimited() -> Self {
        Self {
            in_flight_bytes: 0,
            concurrency: usize::MAX,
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
/// `PartialEq` and `Hash` intentionally ignore `alignment` so identical `(offset, len)` ranges
/// deduplicate into a single `Demand` entry while upgrading required alignment to the maximum.
#[derive(Copy, Clone, Debug)]
pub enum ByteRead {
    /// Positional read `[offset .. offset + len)` requiring `alignment`.
    Range {
        offset: u64,
        len: u32,
        alignment: Alignment,
    },
    /// Tail read of the last `len` bytes of an object whose total size may not yet be known.
    Suffix { len: u32 },
}

impl ByteRead {
    /// Constructs an unaligned (`Alignment::of::<u8>()`) positional range read.
    #[must_use]
    pub fn range(offset: u64, len: u32) -> Self {
        Self::Range {
            offset,
            len,
            alignment: Alignment::of::<u8>(),
        }
    }

    /// Constructs an aligned positional range read.
    #[must_use]
    pub const fn range_aligned(offset: u64, len: u32, alignment: Alignment) -> Self {
        Self::Range {
            offset,
            len,
            alignment,
        }
    }

    /// Constructs a suffix read of `len` bytes from EOF.
    #[must_use]
    pub const fn suffix(len: u32) -> Self {
        Self::Suffix { len }
    }

    /// Resolve a suffix against one snapshot of the physical extent. Callers
    /// must use that same snapshot to choose a stripe and its demand key.
    pub(super) fn resolve_suffix(self, object_len: Option<u64>) -> Self {
        match (self, object_len) {
            (Self::Suffix { len }, Some(total)) => {
                let actual = u64::from(len).min(total);
                Self::range_aligned(
                    total - actual,
                    u32::try_from(actual).unwrap_or(len),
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
            Self::Range { offset, len, .. } => Self::Range {
                offset,
                len,
                alignment,
            },
            Self::Suffix { len } => Self::Suffix { len },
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
                Self::Range { offset: start, .. },
                Self::Range {
                    offset, alignment, ..
                },
            ) => offset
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
            Self::Range { len, .. } | Self::Suffix { len } => *len as usize,
        }
    }

    /// Returns `true` if `len == 0`.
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
                    offset: o1,
                    len: l1,
                    ..
                },
                Self::Range {
                    offset: o2,
                    len: l2,
                    ..
                },
            ) => o1 == o2 && l1 == l2,
            (Self::Suffix { len: l1 }, Self::Suffix { len: l2 }) => l1 == l2,
            _ => false,
        }
    }
}

impl Eq for ByteRead {}

impl Hash for ByteRead {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Range { offset, len, .. } => {
                0u8.hash(state);
                offset.hash(state);
                len.hash(state);
            }
            Self::Suffix { len } => {
                1u8.hash(state);
                len.hash(state);
            }
        }
    }
}

/// Declarative intent of an I/O interest (`DESIGN.md` §4.1, `PR #12594`).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum IoIntent {
    /// Active demand read (`Pioneer` or `Demand` priority) — seeds a physical read immediately.
    Fetch(Priority),
    /// Speculative read — seeds a physical read at `Priority::Prefetch` when within budget.
    Prefetch,
    /// Coalescing-only hint for sibling projected columns — **never** seeds its own physical read,
    /// but opportunistically piggybacks onto nearby `Fetch`/`Prefetch` reads into `EntryState::Held`!
    Announce,
}

impl IoIntent {
    /// Maps this intent to a seed `Priority` if it is allowed to initiate a physical read.
    #[inline]
    #[must_use]
    pub const fn seed_priority(self) -> Option<Priority> {
        match self {
            Self::Fetch(Priority::Pioneer) => Some(Priority::Pioneer),
            Self::Fetch(_) => Some(Priority::Demand),
            Self::Prefetch => Some(Priority::Prefetch),
            Self::Announce => None,
        }
    }

    /// Returns `true` if the submitter expects an explicit [`Completion`] delivered back to its `IoSession`.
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
    pub request_id: IoRequestId,
    pub target: ReadTarget,
    pub intent: IoIntent,
}

impl IoRequest {
    /// Constructs an `IoRequest` (defaulting `placement` to [`MemoryPlacement::Host`]).
    #[must_use]
    pub const fn new(request_id: IoRequestId, target: ReadTarget, intent: IoIntent) -> Self {
        Self {
            request_id,
            target,
            intent,
        }
    }

    /// Decodes the [`MemoryPlacement`] carried on this request (defaulting to [`MemoryPlacement::Host`]).
    ///
    /// To preserve 100% struct-literal compatibility for existing `IoRequest { request_id, target, intent }`
    /// callers across format & engine crates, `Device(DeviceId)` placement is encoded losslessly in
    /// the top bits (`bit 63 = 1` sentinel + `23`-bit `DeviceId` in `bits 62..40`, leaving `40` sequence
    /// bits in `bits 39..0`) when constructed via [`Self::with_placement`].
    #[inline]
    #[must_use]
    pub const fn placement(self) -> MemoryPlacement {
        decode_request_id_placement(self.request_id)
    }

    /// Attaches a target [`MemoryPlacement`] (`Host` or `Device(DeviceId)`) to this `IoRequest`.
    #[inline]
    #[must_use]
    pub const fn with_placement(mut self, placement: MemoryPlacement) -> Self {
        self.request_id = encode_request_id_placement(self.request_id, placement);
        self
    }

    /// Updates the required buffer [`Alignment`] on this request's [`ReadTarget`].
    #[inline]
    #[must_use]
    pub const fn with_alignment(mut self, alignment: Alignment) -> Self {
        self.target = self.target.with_alignment(alignment);
        self
    }

    /// Marks this request's target slice for multi-consumer retention in `EntryState::Held`
    /// across sibling workers sharing the same [`super::IoScope`] (until evicted under
    /// [`crate::budget::SegmentBudget`] pressure or dropped with the scope).
    #[inline]
    #[must_use]
    pub const fn with_scope_retain(mut self, retain: bool) -> Self {
        if retain {
            self.request_id = IoRequestId(self.request_id.0 | SCOPE_RETAIN_TAG);
        } else {
            self.request_id = IoRequestId(self.request_id.0 & !SCOPE_RETAIN_TAG);
        }
        self
    }

    /// Returns `true` if this request opts into multi-consumer scope retention in `EntryState::Held`.
    #[inline]
    #[must_use]
    pub const fn scope_retain(self) -> bool {
        (self.request_id.0 & SCOPE_RETAIN_TAG) != 0
    }

    /// Required [`Alignment`] of this request's target read.
    #[inline]
    #[must_use]
    pub fn alignment(&self) -> Alignment {
        self.target.read.alignment()
    }
}

const DEVICE_PLACEMENT_TAG: u64 = 1_u64 << 63;
const SCOPE_RETAIN_TAG: u64 = 1_u64 << 62;
const DEVICE_ID_SHIFT: u32 = 40;
const DEVICE_ID_MASK: u64 = 0x003F_FFFF; // 22 bits of DeviceId (up to 4,194,304 devices), leaving bit 62 for SCOPE_RETAIN_TAG and low 40 bits intact!
const LOW_40_MASK: u64 = (1_u64 << 40) - 1;

#[inline]
pub(crate) const fn encode_request_id_placement(
    id: IoRequestId,
    placement: MemoryPlacement,
) -> IoRequestId {
    let preserved = id.0 & (LOW_40_MASK | SCOPE_RETAIN_TAG);
    match placement {
        MemoryPlacement::Host => IoRequestId(
            (id.0 & !(DEVICE_PLACEMENT_TAG | (DEVICE_ID_MASK << DEVICE_ID_SHIFT))) | preserved,
        ),
        MemoryPlacement::Device(dev) => {
            let dev_bits = (dev.0 as u64) & DEVICE_ID_MASK;
            IoRequestId(DEVICE_PLACEMENT_TAG | (dev_bits << DEVICE_ID_SHIFT) | preserved)
        }
    }
}

#[inline]
#[allow(clippy::cast_possible_truncation)]
pub(crate) const fn decode_request_id_placement(id: IoRequestId) -> MemoryPlacement {
    if (id.0 & DEVICE_PLACEMENT_TAG) != 0 {
        let dev = ((id.0 >> DEVICE_ID_SHIFT) & DEVICE_ID_MASK) as u32;
        MemoryPlacement::Device(DeviceId(dev))
    } else {
        MemoryPlacement::Host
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
    pub priority: Priority,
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
pub struct ReadResult {
    pub bytes: BufferHandle,
    pub object_len: Option<u64>,
}

impl ReadResult {
    /// Wraps a completed `BufferHandle` with optional discovered `object_len`.
    #[must_use]
    pub const fn new(bytes: BufferHandle, object_len: Option<u64>) -> Self {
        Self { bytes, object_len }
    }
}

/// Completion delivered into an `IoSession` when a `Fetch` request resolves.
#[derive(Clone, Debug)]
pub struct Completion {
    pub request_id: IoRequestId,
    pub result: SharedVortexResult<BufferHandle>,
}
