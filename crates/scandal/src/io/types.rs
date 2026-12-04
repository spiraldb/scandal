//! Sans-IO request, priority, coalescing, and completion types (`R4`, `R12`, `R19`).

use std::hash::{Hash, Hasher};

use vortex_array::buffer::BufferHandle;
use vortex_buffer::Alignment;
use vortex_error::SharedVortexResult;

use super::object::{ObjectId, ObjectIdentity};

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

    /// Preset for local NVMe SSD (`64 MiB` BDP, `128` concurrent reads).
    #[must_use]
    pub const fn nvme() -> Self {
        Self::new(64 * 1024 * 1024, 128)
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
}

/// Full scheduler I/O request submitted through `IoSession` or `ReadBatch`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct IoRequest {
    pub request_id: IoRequestId,
    pub target: ReadTarget,
    pub intent: IoIntent,
}

impl IoRequest {
    /// Constructs an `IoRequest`.
    #[must_use]
    pub const fn new(request_id: IoRequestId, target: ReadTarget, intent: IoIntent) -> Self {
        Self {
            request_id,
            target,
            intent,
        }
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
