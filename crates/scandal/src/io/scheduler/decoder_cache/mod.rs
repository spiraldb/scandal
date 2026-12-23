//! Optional decoder state shared across files on one scheduler.

use std::any::{Any, TypeId};
use std::hash::Hash;
use std::sync::{Arc, OnceLock};

use hashbrown::HashMap;
use parking_lot::Mutex;
use rustc_hash::FxBuildHasher;

use super::IoScheduler;
use crate::budget::{CacheTier, ResidentBytesPermit, S3FifoCache, SegmentBudget};
use crate::sync::flight::{FlightAcquire, FlightPoll, FlightTable};

type Backend = Arc<OnceLock<Arc<dyn Any + Send + Sync>>>;

pub(super) struct DecoderCaches {
    bytes: usize,
    backends: Mutex<HashMap<TypeId, Backend, FxBuildHasher>>,
}

impl DecoderCaches {
    pub(super) fn new(bytes: usize) -> Self {
        Self {
            bytes,
            backends: Mutex::default(),
        }
    }
}

impl IoScheduler {
    /// Set the decoder cache capacity per backend across all files (default
    /// 128 MiB). At most a quarter of a finite budget can be used per backend.
    /// Zero or an attached host accountant disables this optional retention.
    #[must_use]
    pub fn with_decoder_cache_bytes(mut self, bytes: usize) -> Self {
        self.decoder_cache = DecoderCaches::new(bytes);
        self
    }

    /// Lazily initialize one shared cache per key, value and backend type combination.
    /// Formats isolate keys across files, schema mappings and columns
    /// and must skip retention on `None`.
    pub fn decoder_cache<K, V, T>(
        &self,
        init: impl FnOnce(DecoderCache<K, V>) -> T,
    ) -> Option<Arc<T>>
    where
        K: Clone + Eq + Hash + Send + Sync + 'static,
        V: Clone + Send + Sync + 'static,
        T: Any + Send + Sync,
    {
        let cache = &self.decoder_cache;
        let mut capacity = cache.bytes;
        if let Some(budget) = self.budget() {
            if !budget.allows_file_retention() {
                return None;
            }
            capacity = capacity.min(budget.capacity_bytes() / 4);
        }
        if capacity == 0 {
            return None;
        }
        // Drop the lock before invoking format code.
        let slot = Arc::clone(
            cache
                .backends
                .lock()
                .entry(TypeId::of::<(K, V, T)>())
                .or_default(),
        );
        let backend =
            slot.get_or_init(|| Arc::new(init(DecoderCache::new(capacity, self.budget()))));
        Arc::clone(backend).downcast().ok()
    }
}

struct Resident<V> {
    value: V,
    _charge: Option<ResidentBytesPermit>,
}

/// Reclaimable storage for optional decoder state. The grant accounts for
/// cache residency only. Active decoder work owns its own working set,
/// including any values it still uses after eviction.
#[derive(Debug)]
pub struct DecoderCache<K, V> {
    capacity: usize,
    budgeted: bool,
    flights: OnceLock<FlightTable<K, V>>,
    entries: Arc<S3FifoCache<K, Arc<Resident<V>>>>,
}

impl<K, V> DecoderCache<K, V>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    fn new(capacity: usize, budget: Option<&SegmentBudget>) -> Self {
        // Variable-size decoder entries may use the entire capacity of one shard.
        let entries = match budget {
            Some(pool) => S3FifoCache::for_pool(capacity, 0, capacity, pool),
            None => Arc::new(S3FifoCache::new_for_block_size(capacity, 0, capacity)),
        };
        Self {
            capacity,
            budgeted: budget.is_some(),
            flights: OnceLock::new(),
            entries,
        }
    }

    /// Retain a decoder value if both the cache and the pool can admit it.
    pub fn insert(&self, key: K, value: V, size_bytes: usize) {
        let weight = size_bytes
            .saturating_add(size_of::<K>())
            .saturating_add(size_of::<Resident<V>>());
        if weight > self.capacity {
            return;
        }
        let charge = self.entries.reserve_item(weight);
        if self.budgeted && charge.is_none() {
            return;
        }
        let entry = Arc::new(Resident {
            value,
            _charge: charge,
        });
        self.entries.insert(key, entry, weight, CacheTier::Data);
    }

    /// Look up a resident value for use by an active decode.
    pub fn get(&self, key: &K) -> Option<V> {
        self.entries.get(key).map(|entry| entry.value.clone())
    }

    /// Share a concurrent load even when the result is too large to retain.
    /// The returned flag is true if this caller did not run its loader.
    /// On cancellation or error, a follower takes over with its own loader.
    pub async fn get_or_insert<E>(
        &self,
        key: K,
        loader: impl Future<Output = Result<(V, usize), E>>,
    ) -> Result<(V, bool), E> {
        if let Some(value) = self.get(&key) {
            return Ok((value, true));
        }
        let flights = self.flights.get_or_init(FlightTable::new);
        let leader = match flights.acquire(key.clone()) {
            FlightAcquire::Hit(value) => return Ok((value, true)),
            FlightAcquire::Leader(leader) => leader,
            FlightAcquire::Joined(mut follower) => loop {
                match follower.poll() {
                    FlightPoll::Ready(Ok(value)) => return Ok((value, true)),
                    FlightPoll::Ready(Err(_)) => {
                        unreachable!("only successful loads are published")
                    }
                    FlightPoll::Promoted(leader) => break leader,
                    FlightPoll::Pending(waiter) => waiter.wait().await,
                }
            },
        };

        // A previous leader may have admitted the value between lookup and election.
        let (value, cached) = if let Some(value) = self.get(&key) {
            (value, true)
        } else {
            let (value, size) = loader.await?;
            self.insert(key, value.clone(), size);
            (value, false)
        };
        leader.complete_transient(Ok(value.clone()));
        Ok((value, cached))
    }

    /// Check residency without updating eviction state.
    pub fn contains(&self, key: &K) -> bool {
        self.entries.contains(key)
    }

    /// Drop all retained entries.
    pub fn clear(&self) {
        self.entries.clear();
    }

    /// Number of retained entries.
    pub fn resident_count(&self) -> usize {
        self.entries.resident_count()
    }

    /// Current retained weight.
    pub fn resident_bytes(&self) -> usize {
        self.entries.resident_bytes()
    }

    /// Maximum total retained weight.
    pub fn capacity_bytes(&self) -> usize {
        self.capacity
    }
}

#[cfg(all(test, not(all(loom, feature = "loom"))))]
mod tests;
