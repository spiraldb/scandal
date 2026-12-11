//! [`ScanRuntimeBuilder`] for configuring a process-wide [`ScanRuntime`].

use std::fmt;
use std::sync::Arc;

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use tokio::runtime::Handle as TokioHandle;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use crate::budget::{HostMemoryAccountant, S3FifoCache, SegmentBudget};
use crate::cache::{CacheWriterGuard, ScanKvCache};
use crate::compile::Blueprint;
use crate::host::kv_cache::{BuiltKvCache, KvCacheConfig};
use crate::host::{HostIoDriver, SharedIoPump};
use crate::io::{IoLimits, IoScheduler, ReadTarget};
use crate::plan::Plan;
use crate::scan::{OrderMode, Scan};

use super::router::RuntimeIoRouter;
use super::{
    DEFAULT_RUNTIME_BLOCK_CACHE_BLOCK_BYTES, DEFAULT_RUNTIME_BUDGET_BYTES,
    DEFAULT_RUNTIME_PAGE_CACHE_DATA_BYTES, DEFAULT_RUNTIME_PAGE_CACHE_PINNED_BYTES, ScanRuntime,
};

#[derive(Clone, Debug)]
struct BlockCacheConfig {
    data_cap_bytes: usize,
    pinned_cap_bytes: usize,
    block_size_bytes: usize,
}

/// Builder for a process-wide [`ScanRuntime`].
pub struct ScanRuntimeBuilder {
    memory_budget_bytes: usize,
    custom_budget: Option<SegmentBudget>,
    accountant: Option<Arc<dyn HostMemoryAccountant>>,
    io_limits: IoLimits,
    page_cache: Option<Arc<S3FifoCache<ReadTarget, BufferHandle>>>,
    block_cache_cfg: Option<BlockCacheConfig>,
    kv_cache: Option<Arc<ScanKvCache>>,
    kv_built: Option<BuiltKvCache>,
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
            .field("memory_budget_bytes", &self.memory_budget_bytes)
            .field("has_custom_budget", &self.custom_budget.is_some())
            .field("has_accountant", &self.accountant.is_some())
            .field("io_limits", &self.io_limits)
            .field("has_page_cache", &self.page_cache.is_some())
            .field("block_cache_cfg", &self.block_cache_cfg)
            .field("has_kv_cache", &self.kv_cache.is_some())
            .finish()
    }
}

impl ScanRuntimeBuilder {
    /// Creates a new builder with default `256 MiB` segment budget, `IoLimits::default()`,
    /// and a `16 MiB + 4 MiB` `S3FifoCache`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            memory_budget_bytes: DEFAULT_RUNTIME_BUDGET_BYTES,
            custom_budget: None,
            accountant: None,
            io_limits: IoLimits::default(),
            page_cache: Some(Arc::new(S3FifoCache::new(
                DEFAULT_RUNTIME_PAGE_CACHE_DATA_BYTES,
                DEFAULT_RUNTIME_PAGE_CACHE_PINNED_BYTES,
            ))),
            block_cache_cfg: None,
            kv_cache: None,
            kv_built: None,
            tokio_handle: None,
        }
    }

    /// Sets the Host RAM byte ceiling for the shared [`SegmentBudget`].
    #[must_use]
    pub const fn with_memory_budget_bytes(mut self, bytes: usize) -> Self {
        self.memory_budget_bytes = bytes;
        self
    }

    /// Supplies a pre-configured [`SegmentBudget`] (e.g. with per-GPU `DeviceId` limits).
    #[must_use]
    pub fn with_segment_budget(mut self, budget: SegmentBudget) -> Self {
        self.memory_budget_bytes = budget.capacity_bytes();
        self.custom_budget = Some(budget);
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

    /// Configures the shared [`S3FifoCache`] capacities (`data_cap_bytes` + `pinned_cap_bytes`).
    #[must_use]
    pub fn with_page_cache_bytes(mut self, data_cap_bytes: usize, pinned_cap_bytes: usize) -> Self {
        self.page_cache = Some(Arc::new(S3FifoCache::new(data_cap_bytes, pinned_cap_bytes)));
        self
    }

    /// Supplies a custom shared [`S3FifoCache`] instance.
    #[must_use]
    pub fn with_page_cache(mut self, cache: Arc<S3FifoCache<ReadTarget, BufferHandle>>) -> Self {
        self.page_cache = Some(cache);
        self
    }

    /// Disables the shared [`S3FifoCache`] on this runtime.
    #[must_use]
    pub fn without_page_cache(mut self) -> Self {
        self.page_cache = None;
        self
    }

    /// Enables native block-aligned [`S3FifoCache`] inside [`RuntimeIoRouter`] for `ObjectStore`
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
    /// native block-aligned [`S3FifoCache`].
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

    /// Disables the native block-aligned [`S3FifoCache`] on [`RuntimeIoRouter`].
    #[must_use]
    pub const fn without_block_cache(mut self) -> Self {
        self.block_cache_cfg = None;
        self
    }

    /// Attaches a pluggable [`ScanKvCache`] for Tier-0 (`Block` in [`RuntimeIoRouter`]), Tier-1
    /// (`PredicateBitmap`), and Tier-2 (`ScanResult` / `AggregatePartial`) caching, automatically
    /// spawning a scoped background [`crate::cache::CacheWriteDriver`] when a Tokio runtime is
    /// available (stopped cleanly on [`ScanRuntime`] drop without closing the shared `ScanKvCache`).
    #[must_use]
    pub fn with_kv_cache(mut self, kv_cache: Arc<ScanKvCache>) -> Self {
        self.kv_cache = Some(kv_cache);
        self
    }

    /// Builds the KV cache from `config` and attaches it as [`Self::with_kv_cache`] does. The
    /// runtime also sweeps the config's object-store tiers of expired entries while it lives.
    /// A config that caches nothing leaves the runtime without a KV cache.
    ///
    /// # Errors
    /// Fails if `config` is invalid, as [`KvCacheConfig::build`].
    pub fn with_kv_cache_config(mut self, config: &KvCacheConfig) -> VortexResult<Self> {
        let built = config.build()?;
        self.kv_cache = built.as_ref().map(|b| Arc::clone(b.scan_cache()));
        self.kv_built = built;
        Ok(self)
    }

    /// Supplies an explicit Tokio [`tokio::runtime::Handle`] for spawning [`ScanKvCache`]'s
    /// scoped background writer when [`Self::build`] runs outside an active Tokio context.
    #[must_use]
    pub fn with_tokio_handle(mut self, handle: TokioHandle) -> Self {
        self.tokio_handle = Some(handle);
        self
    }

    /// Builds the shareable `Arc<ScanRuntime>`.
    #[must_use]
    pub fn build(self) -> Arc<ScanRuntime> {
        let mut budget = self
            .custom_budget
            .unwrap_or_else(|| SegmentBudget::new(self.memory_budget_bytes))
            .with_host_io_reservation(true);
        if let Some(acc) = self.accountant {
            budget = budget.with_accountant(acc);
        }
        let attached_accountant = budget.accountant().cloned();

        let page_cache = self.page_cache.map(|pc| match &attached_accountant {
            Some(acc) => match Arc::try_unwrap(pc) {
                Ok(owned) => Arc::new(owned.with_accountant(Arc::clone(acc))),
                Err(shared) => shared,
            },
            None => pc,
        });

        let block_cache_pair = self.block_cache_cfg.map(|cfg| {
            let mut cache = S3FifoCache::new_for_block_size(
                cfg.data_cap_bytes,
                cfg.pinned_cap_bytes,
                cfg.block_size_bytes,
            );
            if let Some(acc) = &attached_accountant {
                cache = cache.with_accountant(Arc::clone(acc));
            }
            (Arc::new(cache), cfg.block_size_bytes)
        });

        if attached_accountant.is_some() {
            let bc_weak = block_cache_pair.as_ref().map(|(c, _)| Arc::downgrade(c));
            let pc_weak = page_cache.as_ref().map(Arc::downgrade);
            if bc_weak.is_some() || pc_weak.is_some() {
                budget.set_aux_evictor(Arc::new(move |target_bytes| {
                    let mut freed = 0usize;
                    if let Some(w) = &bc_weak
                        && let Some(bc) = w.upgrade()
                    {
                        freed = freed.saturating_add(bc.evict_bytes(target_bytes));
                    }
                    if freed < target_bytes
                        && let Some(w) = &pc_weak
                        && let Some(pc) = w.upgrade()
                    {
                        freed = freed.saturating_add(pc.evict_bytes(target_bytes - freed));
                    }
                    freed
                }));
            }
        }

        let budget_arc = Arc::new(budget.clone());
        let scheduler = Arc::new(IoScheduler::new(self.io_limits, Some(budget)));
        let kv_block_size = block_cache_pair
            .as_ref()
            .map_or(DEFAULT_RUNTIME_BLOCK_CACHE_BLOCK_BYTES, |(_, b)| *b);
        let writer_guard: Arc<Mutex<Option<CacheWriterGuard>>> = Arc::new(Mutex::new(None));
        let rt_handle = self
            .tokio_handle
            .or_else(|| TokioHandle::try_current().ok());
        if let Some(kv) = &self.kv_cache
            && let Some(rt_handle) = &rt_handle
        {
            *writer_guard.lock() = Some(kv.spawn_scoped_background_writer(rt_handle));
        }
        let kv_sweeper = self
            .kv_built
            .as_ref()
            .zip(rt_handle.as_ref())
            .and_then(|(built, rt_handle)| built.spawn_sweeper(rt_handle));
        let kv_router_pair = self
            .kv_cache
            .as_ref()
            .map(|kv| (Arc::clone(kv), kv_block_size));
        let io_router = Arc::new(RuntimeIoRouter::with_caches(
            block_cache_pair.clone(),
            kv_router_pair,
            Arc::downgrade(&scheduler),
            Some(Arc::clone(&writer_guard)),
        ));
        let pump = SharedIoPump::new(
            Arc::clone(&scheduler),
            Arc::clone(&io_router) as Arc<dyn HostIoDriver>,
        );

        let empty_plan = Arc::new(Plan::Concat {
            row_count: 0,
            dtype: DType::Null,
            children: Vec::new(),
        });
        let empty_bp = Arc::new(Blueprint::project_all(&DType::Null, None));
        let sentinel_scan = Arc::new(Scan::open_with_scheduler(
            empty_plan,
            empty_bp,
            Arc::clone(&scheduler),
            OrderMode::Unordered,
        ));

        let (block_cache, block_size_bytes) = match block_cache_pair {
            Some((c, b)) => (Some(c), Some(b)),
            None => (None, None),
        };

        Arc::new(ScanRuntime {
            budget: budget_arc,
            scheduler,
            page_cache,
            block_cache,
            block_size_bytes,
            kv_cache: self.kv_cache,
            kv_writer_guard: writer_guard,
            kv_backend: self.kv_built.map(|built| Arc::clone(built.backend())),
            _kv_sweeper: kv_sweeper,
            io_router,
            pump,
            sentinel_scan,
            lease_counts: Arc::new(Mutex::new(FxHashMap::default())),
            io_limits: self.io_limits,
        })
    }
}
