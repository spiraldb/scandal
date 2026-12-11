// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! [`ObjectStoreKvCache`]: a self-expiring [`KvCache`] tier on any [`ObjectStore`], meant for a
//! low-latency zonal bucket such as S3 Express One Zone or a GCS zonal bucket, shared by every
//! process that uses the same prefix.
//!
//! Entries expire three ways, so none outlives its TTL by more than the lifecycle delay:
//!
//! 1. **On read.** Each object is the self-describing record from [`super::entry`], carrying
//!    an absolute expiry. Readers refuse expired records whatever the store does.
//! 2. **Bucket lifecycle.** Every write's TTL is capped at the tier's `max_ttl_secs`, so a
//!    lifecycle rule that deletes objects under the prefix after
//!    [`ObjectStoreKvCache::lifecycle_expiration_days`] days removes every entry. S3 Express
//!    One Zone and GCS both support age-based expiration by prefix.
//! 3. **Sweeping.** For stores without lifecycle rules, [`ObjectStoreKvCache::sweep_expired`]
//!    lists the prefix and deletes objects older than `max_ttl_secs`.
//!
//! The prefix is the sharing boundary: every process writing under it can read every entry.
//! Give each tenant its own prefix, and ideally a credential scoped to it.

#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::StreamExt;
use futures::future::BoxFuture;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::entry::{self, NowSecs, Rejected};
use crate::cache::{CacheKey, KvCache};

/// Path segment under the prefix holding this format's objects.
const LAYOUT_SEGMENT: &str = "scandal-kv-v1";
const SECS_PER_DAY: u64 = 86_400;

/// Point-in-time counters for an [`ObjectStoreKvCache`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct ObjectStoreTierStats {
    pub expired: u64,
    pub corrupt: u64,
    pub swept: u64,
}

/// What one [`ObjectStoreKvCache::sweep_expired`] call did.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct SweepReport {
    /// Objects listed under the prefix.
    pub listed: u64,
    /// Objects deleted because they were older than the tier's maximum TTL.
    pub deleted: u64,
    /// Whether the sweep stopped at its delete limit before listing everything.
    pub is_truncated: bool,
}

/// A self-expiring [`KvCache`] tier on an [`ObjectStore`]. See the module docs.
pub struct ObjectStoreKvCache {
    store: Arc<dyn ObjectStore>,
    root: Path,
    max_ttl_secs: u64,
    now_secs: NowSecs,
    expired: AtomicU64,
    corrupt: AtomicU64,
    swept: AtomicU64,
}

impl std::fmt::Debug for ObjectStoreKvCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectStoreKvCache")
            .field("store", &self.store.to_string())
            .field("root", &self.root)
            .field("max_ttl_secs", &self.max_ttl_secs)
            .finish()
    }
}

impl ObjectStoreKvCache {
    /// A tier storing entries under `prefix` in `store`, each living at most `max_ttl_secs`.
    ///
    /// # Errors
    /// Fails if `max_ttl_secs` is zero: an object-store tier must expire its entries.
    pub fn new(
        store: Arc<dyn ObjectStore>,
        prefix: impl Into<Path>,
        max_ttl_secs: u64,
    ) -> VortexResult<Self> {
        Self::with_clock(store, prefix, max_ttl_secs, entry::system_clock())
    }

    /// Like [`Self::new`], reading time from `now_secs`.
    ///
    /// # Errors
    /// As [`Self::new`].
    pub fn with_clock(
        store: Arc<dyn ObjectStore>,
        prefix: impl Into<Path>,
        max_ttl_secs: u64,
        now_secs: NowSecs,
    ) -> VortexResult<Self> {
        if max_ttl_secs == 0 {
            vortex_bail!("an object-store KV cache tier needs a positive maximum TTL");
        }
        Ok(Self {
            store,
            root: prefix.into().join(LAYOUT_SEGMENT),
            max_ttl_secs,
            now_secs,
            expired: AtomicU64::new(0),
            corrupt: AtomicU64::new(0),
            swept: AtomicU64::new(0),
        })
    }

    /// The longest any entry lives in this tier.
    #[must_use]
    pub fn max_ttl_secs(&self) -> u64 {
        self.max_ttl_secs
    }

    /// The path every entry is stored under; scope lifecycle rules and credentials to it.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Days after creation at which a bucket lifecycle rule on [`Self::root`] may delete
    /// objects: the maximum TTL rounded up to whole days, since lifecycle rules count in days.
    #[must_use]
    pub fn lifecycle_expiration_days(&self) -> u64 {
        self.max_ttl_secs.div_ceil(SECS_PER_DAY).max(1)
    }

    /// Current counters.
    #[must_use]
    pub fn stats(&self) -> ObjectStoreTierStats {
        ObjectStoreTierStats {
            expired: self.expired.load(Ordering::Relaxed),
            corrupt: self.corrupt.load(Ordering::Relaxed),
            swept: self.swept.load(Ordering::Relaxed),
        }
    }

    fn path_for(&self, key: CacheKey) -> Path {
        self.root
            .clone()
            .join(key.namespace.as_str())
            .join(key.to_hex_string())
    }

    /// Deletes objects under [`Self::root`] last written more than `max_ttl_secs` ago, at most
    /// `max_deletes` of them. Every entry's TTL is capped at `max_ttl_secs`, so each object
    /// deleted is past its expiry. Run it periodically on stores without lifecycle rules.
    ///
    /// # Errors
    /// Fails if listing fails; failed deletes are skipped and retried by the next sweep.
    pub async fn sweep_expired(&self, max_deletes: u64) -> VortexResult<SweepReport> {
        let now = (self.now_secs)();
        let cutoff = now.saturating_sub(self.max_ttl_secs);
        let mut report = SweepReport::default();
        let mut listing = self.store.list(Some(&self.root));
        while let Some(meta) = listing.next().await {
            let meta = meta.map_err(|e| vortex_err!("listing KV cache objects: {e}"))?;
            report.listed += 1;
            let written_at = u64::try_from(meta.last_modified.timestamp()).unwrap_or(0);
            if written_at > cutoff {
                continue;
            }
            if report.deleted == max_deletes {
                report.is_truncated = true;
                break;
            }
            if self.store.delete(&meta.location).await.is_ok() {
                report.deleted += 1;
            }
        }
        self.swept.fetch_add(report.deleted, Ordering::Relaxed);
        Ok(report)
    }

    async fn read(&self, key: CacheKey) -> VortexResult<Option<ByteBuffer>> {
        let path = self.path_for(key);
        let record = match self.store.get(&path).await {
            Ok(result) => result
                .bytes()
                .await
                .map_err(|e| vortex_err!("reading KV cache object: {e}"))?,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(vortex_err!("reading KV cache object: {e}")),
        };
        match entry::decode(key, &record, (self.now_secs)()) {
            Ok(value) => Ok(Some(value)),
            Err(rejected) => {
                let counter = match rejected {
                    Rejected::Expired => &self.expired,
                    Rejected::Corrupt => &self.corrupt,
                };
                counter.fetch_add(1, Ordering::Relaxed);
                // Best effort: lifecycle rules or the sweeper remove it otherwise.
                let _ = self.store.delete(&path).await;
                Ok(None)
            }
        }
    }

    async fn write(
        &self,
        key: CacheKey,
        value: ByteBuffer,
        ttl_secs: Option<u64>,
    ) -> VortexResult<()> {
        let ttl = ttl_secs.map_or(self.max_ttl_secs, |ttl| ttl.min(self.max_ttl_secs));
        let record = entry::encode(
            key,
            value.as_slice(),
            entry::expiry_for((self.now_secs)(), Some(ttl)),
        );
        self.store
            .put(&self.path_for(key), PutPayload::from(record))
            .await
            .map_err(|e| vortex_err!("writing KV cache object: {e}"))?;
        Ok(())
    }
}

impl KvCache for ObjectStoreKvCache {
    fn get(&self, key: CacheKey) -> BoxFuture<'_, VortexResult<Option<ByteBuffer>>> {
        Box::pin(self.read(key))
    }

    fn put(
        &self,
        key: CacheKey,
        value: ByteBuffer,
        ttl_secs: Option<u64>,
        _priority: u8,
    ) -> BoxFuture<'_, VortexResult<()>> {
        Box::pin(self.write(key, value, ttl_secs))
    }

    fn name(&self) -> &'static str {
        "object_store"
    }
}
