//! Owned hardened sans-IO I/O scheduler, swap-buffer session, RAII scope, and $O(1)$ `ReadBatch`.

mod batcher;
pub(crate) mod context;
mod dependencies;
pub(crate) mod read_buffers;
pub(crate) use dependencies::ReadDependencies;
pub mod metadata_cache;
pub mod object;
pub mod read_batch;
pub mod scheduler;
pub mod scope;
pub mod session;
pub mod types;

pub use batcher::ReadBatcher;
pub use context::DecodePlan;
pub use metadata_cache::MetadataCache;
pub use object::{ObjectId, ObjectIdentity, ObjectRevision, ObjectSpec, ObjectValidators};
pub use read_batch::{BatchSlotId, FormatBatch, ReadBatch, ReadBatchBuilder, ReadBatchStep};
pub use scheduler::{DispatchRegistration, ExtraReadBytesPermit, IoResourceSnapshot, IoScheduler};
pub use scope::{IoScope, ObjectBinding, ScopeId};
pub use session::{IoSession, SessionId};
pub use types::{
    ByteRead, CoalesceConfig, DeviceId, DispatchPriority, FetchPriority, IoIntent, IoLimits,
    IoRequest, IoRequestId, IoResponse, MemoryPlacement, PhysicalRead, PhysicalReadId,
    PhysicalReadResult, ReadHint, ReadTarget,
};
