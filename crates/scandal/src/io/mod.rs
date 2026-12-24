//! Owned hardened sans-IO I/O scheduler, swap-buffer session, RAII scope, and $O(1)$ `ReadBatch`.

use futures::{StreamExt, TryStreamExt, stream};

use self::context::IoContext;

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

impl IoContext<'_> {
    /// Admit independent work up to the supplied concurrency limit (at least
    /// one), including host operations before an execution scope exists.
    /// Results arrive in completion order. Keep the input identity with each
    /// result when assembling an ordered snapshot or binding physical rows.
    /// The first error drops outstanding siblings and the partial collection.
    pub async fn try_collect_children<T, F, V, E, C>(
        items: impl IntoIterator<Item = T>,
        width: usize,
        operation: impl FnMut(T) -> F,
    ) -> Result<C, E>
    where
        F: Future<Output = Result<V, E>>,
        C: Default + Extend<V>,
    {
        stream::iter(items)
            .map(operation)
            .buffer_unordered(width.max(1))
            .try_collect()
            .await
    }
}
