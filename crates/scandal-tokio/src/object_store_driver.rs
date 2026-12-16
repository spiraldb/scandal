//! `object_store::ObjectStore`-backed [`HostIoDriver`] for Tokio runtimes.

use std::fmt;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use futures::TryStreamExt;
use futures::future::BoxFuture;
use object_store::path::Path as ObjectPath;
use object_store::{GetOptions, GetRange, GetResult, GetResultPayload, ObjectMeta, ObjectStore};
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use scandal::host::HostIoDriver;
#[cfg(not(target_arch = "wasm32"))]
use scandal::host::LocalFileDriver;
use scandal::io::{
    ByteRead, IoScheduler, ObjectId, ObjectRevision, PhysicalRead, PhysicalReadResult,
};
use tokio::runtime::Handle as TokioHandle;
use tokio::time::Instant;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{ByteBuffer, ByteBufferMut};
use vortex_error::{SharedVortexResult, vortex_err};

/// Capture the conditions reported by a listing, HEAD or ranged GET.
/// Size is an extent check, never a freshness validator.
#[must_use]
pub fn object_revision(meta: &ObjectMeta) -> ObjectRevision {
    ObjectRevision::validated(meta.e_tag.as_deref(), meta.version.as_deref()).unwrap_or_default()
}

/// A read-only receipt for metadata captured by the pump on one isolated route.
#[derive(Debug)]
pub struct DiscoveryReceipt(OnceLock<ObjectMeta>);

impl DiscoveryReceipt {
    /// Consult only after the corresponding read batch succeeds.
    #[must_use]
    pub fn get(&self) -> Option<&ObjectMeta> {
        self.0.get()
    }
}

#[derive(Clone)]
struct StorePath {
    path: ObjectPath,
    size: Option<u64>,
    discovery: Option<Arc<DiscoveryReceipt>>,
}

/// Opt-in hedged tail-latency retry policy for `Pioneer` remote reads.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct HedgePolicy {
    /// Minimum delay in milliseconds before issuing a hedged duplicate GET.
    pub min_delay_ms: u64,
    /// Multiplier applied to the object's EWMA RTT (`max(min_delay_ms, ewma_rtt_ms * rtt_multiplier)`).
    pub rtt_multiplier: u64,
    /// Maximum number of concurrent hedged duplicate GETs allowed across this driver.
    pub max_hedges_in_flight: usize,
}

impl Default for HedgePolicy {
    fn default() -> Self {
        Self {
            min_delay_ms: 50,
            rtt_multiplier: 2,
            max_hedges_in_flight: 8,
        }
    }
}

/// `object_store::ObjectStore`-backed [`HostIoDriver`] for S3, GCS, Azure, HTTP, and local FS.
///
/// File payloads stay in the acknowledging poll. Pump tasks can lend the
/// worker to another task during positional reads. Direct callers still
/// block until that read completes, including callers inside a LocalSet.
pub struct ObjectStoreDriver {
    store: Arc<dyn ObjectStore>,
    require_registration: bool,
    paths: RwLock<FxHashMap<ObjectId, StorePath>>,
    runtime: Option<TokioHandle>,
    total_gets: AtomicUsize,
    total_bytes: AtomicU64,
    hedge_policy: Option<HedgePolicy>,
    hedges_in_flight: AtomicUsize,
}

impl fmt::Debug for ObjectStoreDriver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectStoreDriver")
            .field("total_gets", &self.total_gets.load(Ordering::Relaxed))
            .field("total_bytes", &self.total_bytes.load(Ordering::Relaxed))
            .field("hedge_policy", &self.hedge_policy)
            .finish_non_exhaustive()
    }
}

impl ObjectStoreDriver {
    /// Creates an object store driver. Async reads need no stored runtime.
    /// To drive a synchronous scanner, supply a live multi-threaded runtime
    /// and poll the scanner from a thread outside a Tokio runtime.
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, runtime: Option<TokioHandle>) -> Self {
        Self {
            store,
            require_registration: false,
            paths: RwLock::new(FxHashMap::default()),
            runtime,
            total_gets: AtomicUsize::new(0),
            total_bytes: AtomicU64::new(0),
            hedge_policy: None,
            hedges_in_flight: AtomicUsize::new(0),
        }
    }

    /// Enables opt-in hedged tail-latency retries for `Pioneer` remote reads.
    #[must_use]
    pub const fn with_hedge_policy(mut self, policy: HedgePolicy) -> Self {
        self.hedge_policy = Some(policy);
        self
    }

    /// A router may retire an object between dispatch and the first poll.
    /// Never turn a lost mapping into an unconditional read.
    pub(crate) fn routed(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            require_registration: true,
            ..Self::new(store, None)
        }
    }

    /// Maps an [`ObjectId`] registered in `IoScheduler` to its [`ObjectPath`] in `ObjectStore`.
    pub fn register_path(&self, id: ObjectId, path: impl Into<ObjectPath>) {
        self.register_path_with_size(id, path.into(), None);
    }

    /// Map the scheduler ID to the backend path and its expected extent.
    /// The read itself always supplies the revision, even without a route.
    pub fn register_path_with_size(&self, id: ObjectId, path: ObjectPath, size: Option<u64>) {
        self.paths.write().insert(
            id,
            StorePath {
                path,
                size,
                discovery: None,
            },
        );
    }

    /// Capture the first validated GET on an isolated discovery route.
    /// The caller must wait for successful batch delivery before using the metadata.
    pub fn register_discovery_path(&self, id: ObjectId, path: ObjectPath) -> Arc<DiscoveryReceipt> {
        let discovery = Arc::new(DiscoveryReceipt(OnceLock::new()));
        self.paths.write().insert(
            id,
            StorePath {
                path,
                size: None,
                discovery: Some(Arc::clone(&discovery)),
            },
        );
        discovery
    }

    /// Unregisters the [`ObjectPath`] mapping for `id`.
    pub fn unregister(&self, id: ObjectId) -> bool {
        let removed = self.paths.write().remove(&id);
        let was_present = removed.is_some();
        drop(removed);
        was_present
    }

    /// Number of [`ObjectId`] path mappings currently registered on this store driver.
    #[must_use]
    pub fn registered_count(&self) -> usize {
        self.paths.read().len()
    }

    /// Returns total GETs executed against the underlying `ObjectStore`.
    #[must_use]
    pub fn total_gets(&self) -> usize {
        self.total_gets.load(Ordering::Acquire)
    }

    /// Returns total bytes fetched from the underlying `ObjectStore`.
    #[must_use]
    pub fn total_bytes(&self) -> u64 {
        self.total_bytes.load(Ordering::Acquire)
    }

    fn get_options(pr: &PhysicalRead) -> GetOptions {
        let range = match pr.read {
            ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                ..
            } => GetRange::Bounded(offset..offset.saturating_add(u64::from(len))),
            ByteRead::Suffix { len_bytes: len } => GetRange::Suffix(u64::from(len)),
        };
        let validators = pr.identity.revision.validators();
        GetOptions {
            range: Some(range),
            if_match: validators.and_then(|v| v.etag()).map(str::to_owned),
            version: validators.and_then(|v| v.version()).map(str::to_owned),
            ..GetOptions::default()
        }
    }

    async fn fetch_result(
        &self,
        pr: PhysicalRead,
        scheduler: Option<&IoScheduler>,
    ) -> SharedVortexResult<PhysicalReadResult> {
        self.execute_read_with_metadata(pr, scheduler)
            .await
            .map(|(read, _)| read)
    }

    /// Execute an issued read and return the metadata from that same GET.
    ///
    /// For discovery, issue a suffix on an isolated, unversioned registration.
    /// Deliver the result through its normal acknowledgement. After the batch
    /// succeeds, use [`object_revision`] and the reported size to bind a fresh
    /// scoped object for follow-up reads. Keep existing pins and never rekey
    /// live registrations or cached bytes. A missing validator leaves the
    /// object unversioned.
    pub async fn execute_read_with_metadata(
        &self,
        pr: PhysicalRead,
        scheduler: Option<&IoScheduler>,
    ) -> SharedVortexResult<(PhysicalReadResult, ObjectMeta)> {
        let path_opt = self.paths.read().get(&pr.object).cloned();
        // A retired scoped route must never fall back to an unconditional GET.
        // Standalone drivers can still use unscoped locations without registration.
        if path_opt.is_none() && (self.require_registration || !pr.identity.scope.is_empty()) {
            return Err(Arc::new(vortex_err!(
                "object store route is no longer registered"
            )));
        }
        let StorePath {
            path,
            size,
            discovery,
        } = path_opt.unwrap_or_else(|| StorePath {
            path: ObjectPath::from(pr.identity.location.as_ref()),
            size: None,
            discovery: None,
        });
        self.total_gets.fetch_add(1, Ordering::Relaxed);
        let opts = Self::get_options(&pr);
        let validators = pr.identity.revision.validators();
        let dispatch = Instant::now();
        let result = self.store.get_opts(&path, opts).await.map_err(|e| {
            Arc::new(match e {
                object_store::Error::Precondition { .. } => {
                    PhysicalReadResult::object_conflict(e.to_string())
                }
                _ => vortex_err!("{e}"),
            })
        })?;
        // Some stores ignore selectors. Verify before even receiving the
        // payload, including reads widened by the block cache.
        let meta = &result.meta;
        if validators.is_some_and(|v| !v.matches(meta.e_tag.as_deref(), meta.version.as_deref())) {
            return Err(Arc::new(PhysicalReadResult::object_conflict(format!(
                "object revision changed for {path}"
            ))));
        }
        if size.is_some_and(|expected| expected != meta.size) {
            return Err(Arc::new(PhysicalReadResult::object_conflict(format!(
                "conflicting length for registered object {path}"
            ))));
        }
        let (result, meta) = self.receive(&pr, scheduler, dispatch, result).await?;
        if let Some(discovery) = discovery {
            let _ = discovery.0.set(meta.clone());
        }
        Ok((result, meta))
    }

    async fn receive(
        &self,
        pr: &PhysicalRead,
        scheduler: Option<&IoScheduler>,
        dispatch: Instant,
        result: GetResult,
    ) -> SharedVortexResult<(PhysicalReadResult, ObjectMeta)> {
        let obj_len = result.meta.size;
        let align = pr.read.alignment();
        let expected = pr
            .read
            .response_range(Some(obj_len))
            .ok_or_else(|| Arc::new(vortex_err!("missing object extent")))?;
        let range = result.range;
        if range.start != expected.start
            || range.end < range.start
            || range.end > expected.end
            || (matches!(pr.read, ByteRead::Suffix { .. }) && range != expected)
        {
            return Err(Arc::new(vortex_err!(
                "unexpected object store range {range:?} for {expected:?}"
            )));
        }
        let len =
            usize::try_from(range.end - range.start).map_err(|e| Arc::new(vortex_err!("{e}")))?;
        let bytes = match result.payload {
            #[cfg(not(target_arch = "wasm32"))]
            GetResultPayload::File(file, _) => {
                // GetResult::bytes detaches a blocking operation from its
                // future. Keep the file and the transfer in the same poll
                // as the caller's acknowledgement and expansion window.
                let read = || LocalFileDriver::read_at(&file, range.start, len, align);
                if crate::shared_pump::PUMP_READ.try_with(|()| ()).is_ok() {
                    tokio::task::block_in_place(read)?
                } else {
                    read()?
                }
            }
            GetResultPayload::Stream(mut stream) => {
                let mut first = None;
                let mut last_ns = 0;
                let mut full = None;
                let mut parts = None;
                let mut remaining = len;
                while let Some(chunk) = stream
                    .try_next()
                    .await
                    .map_err(|e| Arc::new(vortex_err!("{e}")))?
                {
                    if chunk.is_empty() {
                        continue;
                    }
                    remaining = remaining.checked_sub(chunk.len()).ok_or_else(|| {
                        Arc::new(vortex_err!("object payload exceeds response range"))
                    })?;
                    // The validated length identifies the last byte without
                    // sampling intermediate chunks or timing a trailing EOF.
                    if scheduler.is_some() && (first.is_none() || remaining == 0) {
                        last_ns = u64::try_from(dispatch.elapsed().as_nanos()).unwrap_or(u64::MAX);
                        first.get_or_insert((last_ns, chunk.len()));
                    }
                    if chunk.len() == len {
                        full = Some(ByteBuffer::from(chunk).aligned(align));
                    } else {
                        parts
                            .get_or_insert_with(|| ByteBufferMut::with_capacity_aligned(len, align))
                            .extend_from_slice(&chunk);
                    }
                }
                if remaining != 0 {
                    return Err(Arc::new(vortex_err!(
                        "object payload shorter than response range"
                    )));
                }
                if let (Some(scheduler), Some((first_ns, first_len))) = (scheduler, first)
                    && range == expected
                {
                    scheduler.observe_transfer_sample_ns(
                        pr.object,
                        0,
                        first_ns,
                        last_ns,
                        (len - first_len) as u64,
                    );
                }
                full.unwrap_or_else(|| {
                    parts
                        .unwrap_or_else(|| ByteBufferMut::empty_aligned(align))
                        .freeze()
                })
            }
        };
        self.total_bytes
            .fetch_add(u64::try_from(bytes.len()).unwrap_or(0), Ordering::Relaxed);
        Ok((
            PhysicalReadResult::new(BufferHandle::new_host(bytes), Some(obj_len)),
            result.meta,
        ))
    }

    async fn fetch_result_hedged(
        &self,
        pr: PhysicalRead,
        scheduler: Option<&IoScheduler>,
    ) -> SharedVortexResult<PhysicalReadResult> {
        let Some(policy) = self.hedge_policy else {
            return self.fetch_result(pr, scheduler).await;
        };
        if pr.priority != scandal::io::DispatchPriority::Pioneer {
            return self.fetch_result(pr, scheduler).await;
        }
        let delay_ms = scheduler.and_then(|s| s.observed_rtt_ns(pr.object)).map_or(
            policy.min_delay_ms,
            |rtt_ns| {
                policy
                    .min_delay_ms
                    .max((rtt_ns / 1_000_000).saturating_mul(policy.rtt_multiplier))
            },
        );
        let primary = self.fetch_result(pr.clone(), scheduler);
        tokio::pin!(primary);
        let timer = tokio::time::sleep(std::time::Duration::from_millis(delay_ms));
        tokio::pin!(timer);

        tokio::select! {
            res = &mut primary => return res,
            () = &mut timer => {}
        }

        if self
            .hedges_in_flight
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < policy.max_hedges_in_flight).then_some(n + 1)
            })
            .is_err()
        {
            return primary.await;
        }

        struct HedgeGuard<'a>(&'a AtomicUsize);
        impl Drop for HedgeGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }
        let _guard = HedgeGuard(&self.hedges_in_flight);
        let hedge = self.fetch_result(pr, scheduler);
        tokio::pin!(hedge);

        tokio::select! {
            res = &mut primary => match res {
                Ok(ok) => Ok(ok),
                Err(_) => hedge.await,
            },
            res = &mut hedge => match res {
                Ok(ok) => Ok(ok),
                Err(_) => primary.await,
            },
        }
    }
}

impl HostIoDriver for ObjectStoreDriver {
    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
        self.execute_read_with_scheduler(pr, None)
    }

    fn execute_read_with_scheduler<'a>(
        &'a self,
        pr: PhysicalRead,
        scheduler: Option<&'a IoScheduler>,
    ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
        Box::pin(self.fetch_result_hedged(pr, scheduler))
    }

    fn supports_blocking(&self) -> bool {
        self.runtime.as_ref().is_some_and(|handle| {
            handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
                && TokioHandle::try_current().is_err()
        })
    }

    fn drive_sync(
        &self,
        scheduler: &IoScheduler,
        max_batch: usize,
    ) -> vortex_error::VortexResult<usize> {
        let Some(handle) = &self.runtime else {
            return Ok(0);
        };
        Ok(handle.block_on(
            scheduler.drive_reads(max_batch, |read| self.fetch_result(read, Some(scheduler))),
        ))
    }

    fn unregister_object(&self, id: ObjectId) {
        let _ = self.unregister(id);
    }
}

#[cfg(test)]
#[cfg(not(target_arch = "wasm32"))]
mod tests;
