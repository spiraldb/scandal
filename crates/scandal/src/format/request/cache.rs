//! Caches shared by every file in a scan. A scheduler owns the object ID
//! namespace, so even a standalone request used with two schedulers must
//! never give them the same cache.

use std::any::Any;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;

use super::ExpansionRequest;
use crate::io::IoScheduler;
use crate::plan::IoContext;

#[derive(Debug)]
struct Cache {
    scheduler: Weak<IoScheduler>,
    value: Arc<dyn Any + Send + Sync>,
}

#[derive(Clone, Debug, Default)]
pub(super) struct ScanCaches(Arc<Mutex<Vec<Cache>>>);

impl ExpansionRequest {
    /// Share one bounded cache of this type across files in this execution.
    /// The factory receives a byte ceiling, or zero when the host accounts
    /// for buffers and the cache cannot charge retained bytes to it.
    /// Racing initializers may run concurrently. Only one result is retained.
    pub fn shared_cache<T: Send + Sync + 'static>(
        &self,
        io: &IoContext<'_>,
        init: impl FnOnce(usize) -> T,
    ) -> Arc<T> {
        let scheduler = Arc::downgrade(io.scheduler());
        let lookup = |entries: &[Cache]| {
            entries
                .iter()
                .find(|entry| entry.scheduler.ptr_eq(&scheduler) && entry.value.is::<T>())
                .and_then(|entry| Arc::clone(&entry.value).downcast().ok())
        };
        if let Some(hit) = lookup(&self.caches.0.lock()) {
            return hit;
        }
        let value = Arc::new(init(io.decoded_cache_bytes()));
        let mut entries = self.caches.0.lock();
        if let Some(hit) = lookup(&entries) {
            return hit;
        }
        let retired: Vec<_> = entries
            .extract_if(.., |entry| entry.scheduler.strong_count() == 0)
            .collect();
        entries.push(Cache {
            scheduler,
            value: value.clone(),
        });
        drop(entries);
        drop(retired);
        value
    }
}

impl IoContext<'_> {
    /// Per-decoder cache ceiling shared across all files in an execution.
    /// Disable unaccounted retention when the host tracks memory.
    #[must_use]
    pub fn decoded_cache_bytes(&self) -> usize {
        const LIMIT: usize = 128 * 1024 * 1024;
        self.scheduler().budget().map_or(LIMIT, |budget| {
            if budget.allows_file_retention() {
                LIMIT.min(budget.capacity_bytes())
            } else {
                0
            }
        })
    }
}
