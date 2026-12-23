//! Translate Lance's opaque keys and eviction weights to Scandal's decoder cache.

use std::pin::Pin;
use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use lance_core::Result;
use lance_core::cache::{CacheBackend, CacheCodec, CacheEntry, InternalCacheKey, LanceCache};
use scandal::io::IoScheduler;
use scandal::io::scheduler::DecoderCache;

// Keep this adapter's root distinct from any other LanceCache on the scheduler.
pub(super) struct Root(pub(super) LanceCache);

#[derive(Debug)]
pub(super) struct Pages {
    entries: DecoderCache<InternalCacheKey, CacheEntry>,
}

impl Pages {
    pub(super) fn root(scheduler: &IoScheduler) -> Option<Arc<Root>> {
        scheduler
            .decoder_cache(|entries| Root(LanceCache::with_backend(Arc::new(Self { entries }))))
    }

    pub(super) fn column(scheduler: &IoScheduler, prefix: &str) -> Arc<LanceCache> {
        static NO_CACHE: LazyLock<Arc<LanceCache>> =
            LazyLock::new(|| Arc::new(LanceCache::no_cache()));
        Self::root(scheduler).map_or_else(
            || Arc::clone(&NO_CACHE),
            |root| Arc::new(root.0.with_key_prefix(prefix)),
        )
    }
}

#[async_trait]
impl CacheBackend for Pages {
    async fn get_resident(&self, key: &InternalCacheKey) -> Option<CacheEntry> {
        self.entries.get(key)
    }

    async fn peek_resident(&self, key: &InternalCacheKey) -> bool {
        self.entries.contains(key)
    }

    fn plane_admission_gated(&self) -> bool {
        false
    }

    async fn get(&self, key: &InternalCacheKey, _: Option<CacheCodec>) -> Option<CacheEntry> {
        self.entries.get(key)
    }

    async fn insert(
        &self,
        key: &InternalCacheKey,
        entry: CacheEntry,
        size_bytes: usize,
        _: Option<CacheCodec>,
    ) {
        self.entries.insert(*key, entry, size_bytes);
    }

    async fn get_or_insert<'a>(
        &self,
        key: &InternalCacheKey,
        loader: Pin<Box<dyn Future<Output = Result<(CacheEntry, usize)>> + Send + 'a>>,
        _: Option<CacheCodec>,
    ) -> Result<(CacheEntry, bool)> {
        self.entries.get_or_insert(*key, loader).await
    }

    async fn clear(&self) {
        self.entries.clear();
    }

    async fn num_entries(&self) -> usize {
        self.entries.resident_count()
    }

    async fn size_bytes(&self) -> usize {
        self.entries.resident_bytes()
    }

    fn approx_num_entries(&self) -> usize {
        self.entries.resident_count()
    }

    fn approx_size_bytes(&self) -> usize {
        self.entries.resident_bytes()
    }

    fn capacity_bytes(&self) -> Option<usize> {
        Some(self.entries.capacity_bytes())
    }
}
