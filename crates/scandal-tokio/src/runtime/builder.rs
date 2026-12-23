//! [`ScanRuntimeBuilder`] for configuring a process-wide [`ScanRuntime`].

use std::fmt;
use std::sync::Arc;

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use tokio::runtime::Handle as TokioHandle;

use crate::SharedIoPump;
use crate::shared_pump::pump_runtime;
use scandal::budget::{HostMemoryAccountant, SegmentBudget};
use scandal::cache::ScanKvCache;
use scandal::host::HostIoDriver;
use scandal::io::{IoLimits, IoScheduler};

use super::{DEFAULT_RUNTIME_BLOCK_CACHE_BLOCK_BYTES, DEFAULT_RUNTIME_BUDGET_BYTES, ScanRuntime};
use super::{RuntimeBlockCache, RuntimeIoRouter};

#[derive(Clone, Debug)]
struct BlockCacheConfig {
    data_cap_bytes: usize,
    pinned_cap_bytes: usize,
    block_size_bytes: usize,
}

#[derive(Debug)]
enum Budget {
    Bytes(usize),
    Shared(SegmentBudget),
}

/// Builder for a process-wide [`ScanRuntime`].
pub struct ScanRuntimeBuilder {
    budget: Budget,
    accountant: Option<Arc<dyn HostMemoryAccountant>>,
    io_limits: IoLimits,
    decoder_cache_bytes: Option<usize>,
    block_cache_cfg: Option<BlockCacheConfig>,
    kv_cache: Option<Arc<ScanKvCache>>,
    tokio_handle: Option<TokioHandle>,
}

impl Default for ScanRuntimeBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for ScanRuntimeBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScanRuntimeBuilder")
            .field("budget", &self.budget)
            .field("has_accountant", &self.accountant.is_some())
            .field("io_limits", &self.io_limits)
            .field("decoder_cache_bytes", &self.decoder_cache_bytes)
            .field("block_cache_cfg", &self.block_cache_cfg)
            .field("has_kv_cache", &self.kv_cache.is_some())
            .finish()
    }
}

impl ScanRuntimeBuilder {
    /// Creates a new builder with default `256 MiB` segment budget, `IoLimits::default()`,
    /// and no block cache. Use [`Self::with_block_cache`] to opt in.
    #[must_use]
    pub fn new() -> Self {
        Self {
            budget: Budget::Bytes(DEFAULT_RUNTIME_BUDGET_BYTES),
            accountant: None,
            io_limits: IoLimits::default(),
            decoder_cache_bytes: None,
            block_cache_cfg: None,
            kv_cache: None,
            tokio_handle: None,
        }
    }

    /// Sets the Host RAM byte ceiling for the shared [`SegmentBudget`].
    #[must_use]
    pub fn with_memory_budget_bytes(mut self, bytes: usize) -> Self {
        self.budget = Budget::Bytes(bytes);
        self
    }

    /// Share the supplied budget and device grants. This replaces a previous
    /// byte limit. An explicit accountant binds its own host domain.
    #[must_use]
    pub fn with_segment_budget(mut self, budget: SegmentBudget) -> Self {
        self.budget = Budget::Shared(budget);
        self
    }

    /// Attaches an external [`HostMemoryAccountant`] (e.g. `DataFusionMemoryAccountant`).
    #[must_use]
    pub fn with_accountant(mut self, accountant: Arc<dyn HostMemoryAccountant>) -> Self {
        self.accountant = Some(accountant);
        self
    }

    /// Configures global `IoScheduler` concurrency and in-flight byte limits.
    #[must_use]
    pub const fn with_io_limits(mut self, limits: IoLimits) -> Self {
        self.io_limits = limits;
        self
    }

    /// Overrides the scheduler's default decoder cache capacity per backend,
    /// shared across all files. Zero disables retention. A finite segment
    /// budget may further limit capacity, including disabling retention.
    /// A host memory accountant always disables decoder cache retention.
    #[must_use]
    pub const fn with_decoder_cache_bytes(mut self, bytes: usize) -> Self {
        self.decoder_cache_bytes = Some(bytes);
        self
    }

    /// Enables native block-aligned [`RuntimeBlockCache`] inside [`RuntimeIoRouter`] for `ObjectStore`
    /// and custom async drivers (`capacity_bytes` data tier, `block_size_bytes` alignment, e.g. `256 KiB`),
    /// accounted directly under the runtime's [`HostMemoryAccountant`].
    #[must_use]
    pub const fn with_block_cache(
        mut self,
        capacity_bytes: usize,
        block_size_bytes: usize,
    ) -> Self {
        if capacity_bytes == 0 {
            self.block_cache_cfg = None;
        } else {
            let pinned = match &self.block_cache_cfg {
                Some(existing) => existing.pinned_cap_bytes,
                None => 0,
            };
            self.block_cache_cfg = Some(BlockCacheConfig {
                data_cap_bytes: capacity_bytes,
                pinned_cap_bytes: pinned,
                block_size_bytes: if block_size_bytes == 0 {
                    DEFAULT_RUNTIME_BLOCK_CACHE_BLOCK_BYTES
                } else {
                    block_size_bytes
                },
            });
        }
        self
    }

    /// Sets an optional dedicated `CacheTier::Pinned` reserve (`pinned_capacity_bytes`) for footer
    /// and small-dimension blocks in [`RuntimeIoRouter`]'s native block cache.
    #[must_use]
    pub const fn with_block_cache_pinned_bytes(mut self, pinned_capacity_bytes: usize) -> Self {
        if let Some(ref mut cfg) = self.block_cache_cfg {
            cfg.pinned_cap_bytes = pinned_capacity_bytes;
        } else if pinned_capacity_bytes > 0 {
            self.block_cache_cfg = Some(BlockCacheConfig {
                data_cap_bytes: 0,
                pinned_cap_bytes: pinned_capacity_bytes,
                block_size_bytes: DEFAULT_RUNTIME_BLOCK_CACHE_BLOCK_BYTES,
            });
        }
        self
    }

    /// Configures both data and pinned capacities alongside `block_size_bytes` for [`RuntimeIoRouter`]'s
    /// native block-aligned [`RuntimeBlockCache`].
    #[must_use]
    pub const fn with_block_cache_tiered(
        mut self,
        data_capacity_bytes: usize,
        pinned_capacity_bytes: usize,
        block_size_bytes: usize,
    ) -> Self {
        if data_capacity_bytes == 0 && pinned_capacity_bytes == 0 {
            self.block_cache_cfg = None;
        } else {
            self.block_cache_cfg = Some(BlockCacheConfig {
                data_cap_bytes: data_capacity_bytes,
                pinned_cap_bytes: pinned_capacity_bytes,
                block_size_bytes: if block_size_bytes == 0 {
                    DEFAULT_RUNTIME_BLOCK_CACHE_BLOCK_BYTES
                } else {
                    block_size_bytes
                },
            });
        }
        self
    }

    /// Disables the native block-aligned [`RuntimeBlockCache`] on [`RuntimeIoRouter`].
    #[must_use]
    pub const fn without_block_cache(mut self) -> Self {
        self.block_cache_cfg = None;
        self
    }

    /// Attaches a pluggable [`ScanKvCache`] for Tier-0 (`Block` in [`RuntimeIoRouter`]), Tier-1
    /// (`PredicateBitmap`), and Tier-2 (`ScanResult` / `AggregatePartial`) caching, automatically
    /// spawning a scoped background [`scandal::cache::CacheWriteDriver`] on the I/O executor
    /// (stopped cleanly on [`ScanRuntime`] drop without closing the shared `ScanKvCache`).
    #[must_use]
    pub fn with_kv_cache(mut self, kv_cache: Arc<ScanKvCache>) -> Self {
        self.kv_cache = Some(kv_cache);
        self
    }

    /// Use a long-lived multithreaded host executor for shared I/O and cache
    /// writes. Keep it running until every user of this runtime has finished.
    /// With no handle or a current-thread handle, use the shared two-worker I/O pool.
    #[must_use]
    pub fn with_tokio_handle(mut self, handle: TokioHandle) -> Self {
        self.tokio_handle = Some(handle);
        self
    }

    /// Builds the shareable `Arc<ScanRuntime>`.
    #[must_use]
    pub fn build(self) -> Arc<ScanRuntime> {
        let mut budget = match self.budget {
            Budget::Bytes(bytes) => SegmentBudget::new(bytes),
            Budget::Shared(budget) => budget,
        }
        .with_host_io_reservation(true);
        if let Some(acc) = self.accountant {
            budget = budget.with_accountant(acc);
        }
        let block_cache_pair = self.block_cache_cfg.map(|cfg| {
            let cache = RuntimeBlockCache::with_budget(
                cfg.data_cap_bytes,
                cfg.pinned_cap_bytes,
                cfg.block_size_bytes,
                budget.clone(),
            );
            (Arc::new(cache), cfg.block_size_bytes)
        });

        let budget_arc = Arc::new(budget.clone());
        let mut scheduler = IoScheduler::new(self.io_limits, Some(budget));
        if let Some(bytes) = self.decoder_cache_bytes {
            scheduler = scheduler.with_decoder_cache_bytes(bytes);
        }
        let scheduler = Arc::new(scheduler);
        let kv_block_size = block_cache_pair
            .as_ref()
            .map_or(DEFAULT_RUNTIME_BLOCK_CACHE_BLOCK_BYTES, |(_, b)| *b);
        let writer_guard = self.kv_cache.as_ref().and_then(|kv| {
            let executor = pump_runtime(self.tokio_handle.as_ref()).ok()?;
            Some(kv.spawn_scoped_background_writer(executor))
        });
        let kv_router_pair = self
            .kv_cache
            .as_ref()
            .map(|kv| (Arc::clone(kv), kv_block_size));
        let io_router = Arc::new(RuntimeIoRouter::with_caches(
            block_cache_pair.clone(),
            kv_router_pair,
            Some(&scheduler),
        ));
        let pump = SharedIoPump::with_executor(
            Arc::clone(&scheduler),
            Arc::clone(&io_router) as Arc<dyn HostIoDriver>,
            self.tokio_handle,
        )
        .unwrap_or_else(|_| unreachable!("router created for this scheduler"));

        let (block_cache, block_size_bytes) = match block_cache_pair {
            Some((c, b)) => (Some(c), Some(b)),
            None => (None, None),
        };

        Arc::new(ScanRuntime {
            budget: budget_arc,
            scheduler,
            block_cache,
            block_size_bytes,
            kv_cache: self.kv_cache,
            kv_writer_guard: writer_guard,
            io_router,
            pump,
            registrations: Arc::new(Mutex::new(FxHashMap::default())),
            io_limits: self.io_limits,
        })
    }
}
