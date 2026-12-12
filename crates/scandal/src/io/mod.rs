//! Owned hardened sans-IO I/O scheduler, swap-buffer session, RAII scope, and $O(1)$ `ReadBatch`.

pub mod metadata_cache;
mod node_task;
pub mod object;
pub mod read_batch;
pub mod scheduler;
pub mod scope;
pub mod session;
pub mod types;

pub use metadata_cache::MetadataCache;
pub(crate) use node_task::NodeTask;
pub use object::{ObjectId, ObjectIdentity, ObjectSpec};
pub use read_batch::{BatchSlotId, ReadBatch, ReadBatchBuilder, ReadBatchStep};
pub use scheduler::{IoAdmission, IoScheduler};
pub use scope::{IoScope, ObjectBinding, ScopeId};
pub use session::{IoSession, SessionId};
pub use types::{
    ByteRead, CoalesceConfig, Completion, DeviceId, IoIntent, IoLimits, IoRequest, IoRequestId,
    MemoryPlacement, PhysicalRead, PhysicalReadId, Priority, ReadResult, ReadTarget,
};
