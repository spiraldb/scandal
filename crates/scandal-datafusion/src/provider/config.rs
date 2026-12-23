//! Execution resources and policies for a DataFusion scan.

use std::sync::{Arc, LazyLock, OnceLock};

use arrow_schema::SchemaRef;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::MemoryLimit;
use scandal::ScanKvCache;
use scandal::budget::SegmentBudget;
use scandal::io::{CoalesceConfig, IoLimits};
use scandal::plan::SortOrder;
use scandal::session::ScanSessionExt;
use scandal_tokio::ScanRuntime;
use vortex::VortexSessionDefault;
use vortex_session::VortexSession;

use super::ScandalStorage;
use crate::runtime::DataFusionMemoryAccountant;

/// Builds a fresh default `VortexSession` with Scandal's standard registries.
/// Callers that register additional encodings or custom expression converters
/// should start from this instead of mutating [`default_scandal_session()`].
#[must_use]
pub fn new_scandal_session() -> VortexSession {
    let session = VortexSession::default().with_scan_plugins();
    vortex_parquet_variant::initialize(&session);
    vortex_uuid::initialize(&session);
    crate::expr::register_hash_lookup(&session);
    session
}

/// Default array, expression, extension and statistics registries.
/// Clones a process-wide cached session; applications that supply custom
/// encodings or converters should use [`new_scandal_session()`].
#[must_use]
pub fn default_scandal_session() -> VortexSession {
    static DEFAULT_SESSION: LazyLock<VortexSession> = LazyLock::new(new_scandal_session);
    DEFAULT_SESSION.clone()
}

/// Execution, memory-budget, and I/O coalescing configuration for [`super::ScandalTableProvider`].
#[derive(Clone, Debug)]
pub struct ScandalTableConfig {
    /// Optional per-scan `SegmentBudget` byte cap (`None` runs unbounded).
    pub segment_budget_bytes: Option<usize>,
    /// Optional explicit coalescing window (`None` selects `CoalesceConfig::nvme()` on local NVMe
    /// `pread` and `256 KiB / 16 MiB / 64 KiB` BDP-calibrated coalescing on `ObjectStore`).
    pub coalesce: Option<CoalesceConfig>,
    /// Optional explicit `IoScheduler` bandwidth-delay-product and concurrency limits (`None`
    /// auto-selects based on local vs remote storage).
    pub io_limits: Option<IoLimits>,
    /// Evaluate supported computed projections inside the scan (default true).
    pub projection_pushdown: bool,
    /// Optional intra-file morsel row target (`None` uses format/storage-appropriate defaults).
    pub target_morsel_rows: Option<u64>,
    /// Optional explicit Arrow table schema override (e.g. preserving `Utf8` vs `Utf8View`).
    pub arrow_schema: Option<SchemaRef>,
    /// Optional custom `VortexSession` (defaults to [`default_scandal_session()`]).
    pub vortex_session: Option<VortexSession>,
    /// Lazily initialized isolated session created when callers mutate [`Self::session()`].
    default_session: OnceLock<VortexSession>,
    /// Whether to reuse parsed file footers & zone indexes cached at table registration (`true`
    /// by default).
    pub cache_metadata: bool,
    /// Declared physical sort order `(column_name, SortOrder)` for sorted tables (enables
    /// `SortedProbeJoinRule` semi/anti-join pushdown).
    pub sort_order: Vec<(String, SortOrder)>,
    /// Maximum concurrent file opens at registration and lazy footer expansions (`32` default).
    pub lazy_footer_concurrency: usize,
    /// Require the declared Vortex type for every lazy file. See [`Self::with_exact_lazy_schema`].
    pub exact_lazy_schema: bool,
    /// Optional shared process-wide [`ScanRuntime`] coordinating `SegmentBudget`, `IoScheduler`,
    /// `S3FifoCache`, and `SharedIoPump` across concurrent scans and DataFusion `MemoryPool`s.
    pub runtime: Option<Arc<ScanRuntime>>,
    /// Whether any inspected table/partition carries committed row-level delete vectors.
    pub has_deletes: bool,
    /// Optional membership index for the table snapshot (`RuntimeBloomFilterPushdown`).
    pub membership_index: Option<Arc<dyn crate::rules::MembershipIndex>>,
    /// Optional pluggable scan result KV cache forwarded directly to core `scandal`.
    pub kv_cache: Option<Arc<ScanKvCache>>,
    /// Target table name inside `.duckdb` database files (`try_from_duckdb_*`).
    #[cfg(feature = "duckdb")]
    pub duckdb_table: Option<String>,
}

impl Default for ScandalTableConfig {
    fn default() -> Self {
        Self {
            segment_budget_bytes: None,
            coalesce: None,
            io_limits: None,
            projection_pushdown: true,
            target_morsel_rows: None,
            arrow_schema: None,
            vortex_session: None,
            default_session: OnceLock::new(),
            cache_metadata: true,
            sort_order: Vec::new(),
            lazy_footer_concurrency: 32,
            exact_lazy_schema: false,
            runtime: None,

            has_deletes: false,
            membership_index: None,
            kv_cache: None,
            #[cfg(feature = "duckdb")]
            duckdb_table: None,
        }
    }
}

impl ScandalTableConfig {
    /// Creates a default [`ScandalTableConfig`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets a per-scan `SegmentBudget` byte cap.
    #[must_use]
    pub const fn with_segment_budget_bytes(mut self, bytes: usize) -> Self {
        self.segment_budget_bytes = Some(bytes);
        self
    }

    /// Overrides the physical range coalescing configuration.
    #[must_use]
    pub const fn with_coalesce(mut self, coalesce: CoalesceConfig) -> Self {
        self.coalesce = Some(coalesce);
        self
    }

    /// Overrides `IoScheduler` in-flight byte and concurrency limits.
    #[must_use]
    pub const fn with_io_limits(mut self, limits: IoLimits) -> Self {
        self.io_limits = Some(limits);
        self
    }

    /// Disable for debugging to evaluate computed projections in DataFusion
    /// while retaining scan column pruning. Enabled by default.
    #[must_use]
    pub fn with_projection_pushdown(mut self, enabled: bool) -> Self {
        self.projection_pushdown = enabled;
        self
    }

    /// Overrides the intra-file morsel target row count.
    #[must_use]
    pub const fn with_target_morsel_rows(mut self, rows: u64) -> Self {
        self.target_morsel_rows = Some(rows);
        self
    }

    /// Overrides the exposed Arrow [`SchemaRef`].
    #[must_use]
    pub fn with_arrow_schema(mut self, schema: SchemaRef) -> Self {
        self.arrow_schema = Some(schema);
        self
    }

    /// Overrides the `VortexSession` used for arrays, expressions and extensions.
    #[must_use]
    pub fn with_vortex_session(mut self, session: VortexSession) -> Self {
        self.vortex_session = Some(session);
        self
    }

    /// Controls whether parsed file footers & zone indexes are reused across queries (`true` default).
    #[must_use]
    pub const fn with_cache_metadata(mut self, cache_metadata: bool) -> Self {
        self.cache_metadata = cache_metadata;
        self
    }

    /// Declares a physical sort column `(col_name, order)` on the backing files (enables
    /// `SortedProbeJoinRule` rewrite of `HashJoinExec(LeftSemi | LeftAnti)` onto `SortedProbe`).
    #[must_use]
    pub fn with_sort_order(mut self, col_name: impl Into<String>, order: SortOrder) -> Self {
        self.sort_order.push((col_name.into(), order));
        self
    }

    /// Require each lazy file to match the declared Vortex type exactly.
    /// By default a worker can resolve compatible schema differences when it
    /// opens a file. Strictness does not change when files are discovered.
    #[must_use]
    pub const fn with_exact_lazy_schema(mut self, exact: bool) -> Self {
        self.exact_lazy_schema = exact;
        self
    }

    /// Bounds concurrent registration opens and lazy footer expansions (`32` by default).
    #[must_use]
    pub const fn with_lazy_footer_concurrency(mut self, concurrency: usize) -> Self {
        self.lazy_footer_concurrency = if concurrency == 0 { 1 } else { concurrency };
        self
    }

    /// Attaches a shared [`ScanRuntime`] (inheriting its `IoLimits`, `SegmentBudget`,
    /// `IoScheduler`, and `S3FifoCache`).
    #[must_use]
    pub fn with_runtime(mut self, runtime: Arc<ScanRuntime>) -> Self {
        self.io_limits = Some(runtime.io_limits());
        self.runtime = Some(runtime);
        self
    }

    /// Returns the attached shared [`ScanRuntime`], if configured.
    #[must_use]
    pub const fn runtime(&self) -> Option<&Arc<ScanRuntime>> {
        self.runtime.as_ref()
    }

    /// Attaches a membership index for the table snapshot
    /// (`RuntimeBloomFilterPushdown` / `SecondaryIndex::eval_index`).
    /// Supply batches from the same immutable table snapshot in physical row order,
    /// including deleted rows. Schema checks cannot establish snapshot identity.
    #[must_use]
    pub fn with_membership_index(mut self, index: Arc<dyn crate::rules::MembershipIndex>) -> Self {
        self.membership_index = Some(index);
        self
    }

    /// Attaches a [`crate::ZoneBloomIndex`] for runtime Bloom zone pruning.
    #[cfg(feature = "parquet")]
    #[must_use]
    pub fn with_zone_bloom_index(self, index: Arc<crate::ZoneBloomIndex>) -> Self {
        self.with_membership_index(index)
    }

    /// Backwards-compatible alias for [`Self::with_zone_bloom_index`].
    #[cfg(feature = "parquet")]
    #[must_use]
    pub fn with_vortex_bloom_index(self, index: Arc<crate::ZoneBloomIndex>) -> Self {
        self.with_zone_bloom_index(index)
    }

    /// Attaches a pluggable [`ScanKvCache`] forwarded directly to core `scandal` scan execution.
    #[must_use]
    pub fn with_kv_cache(mut self, kv_cache: Arc<ScanKvCache>) -> Self {
        self.kv_cache = Some(kv_cache);
        self
    }

    /// Returns the attached [`ScanKvCache`], if configured.
    #[must_use]
    pub const fn kv_cache(&self) -> Option<&Arc<ScanKvCache>> {
        self.kv_cache.as_ref()
    }

    /// Fast internal read-only session lookup for provider construction.
    /// Honors an explicit [`Self::with_vortex_session`] override or a previously
    /// customized [`Self::session`], otherwise clones [`default_scandal_session()`].
    pub(crate) fn resolve_session(&self) -> VortexSession {
        if let Some(session) = &self.vortex_session {
            return session.clone();
        }
        if let Some(session) = self.default_session.get() {
            return session.clone();
        }
        default_scandal_session()
    }

    /// Resolve the session for file readers, schema conversion and execution.
    /// Cloning a config preserves an initialized session. Before first use,
    /// each clone initializes its own isolated default so caller policy tweaks
    /// (such as `allow_unknown()`) never leak across independent providers.
    #[must_use]
    pub fn session(&self) -> VortexSession {
        if let Some(session) = &self.vortex_session {
            return session.clone();
        }
        self.default_session
            .get_or_init(new_scandal_session)
            .clone()
    }

    /// Effective object-store policy, including any per-table override.
    #[must_use]
    pub const fn remote_coalesce(&self) -> CoalesceConfig {
        match self.coalesce {
            Some(policy) => policy,
            None => CoalesceConfig::new(256 * 1024, 16 * 1024 * 1024)
                .with_unconditional_gap_bytes(64 * 1024),
        }
    }

    /// Effective `CoalesceConfig` for `storage`.
    #[must_use]
    pub const fn effective_coalesce(&self, storage: &ScandalStorage) -> Option<CoalesceConfig> {
        if storage.is_local() {
            Some(match self.coalesce {
                Some(policy) => policy,
                None => CoalesceConfig::nvme(),
            })
        } else {
            Some(self.remote_coalesce())
        }
    }

    /// Constructs a per-scan `SegmentBudget` if `segment_budget_bytes` is configured (or clones the
    /// shared [`ScanRuntime`]'s `SegmentBudget`).
    #[must_use]
    pub fn build_budget(&self) -> Option<SegmentBudget> {
        self.budget_for_task(None)
    }

    /// Registration has no task. A runtime owns its accounting domain,
    /// even when several tasks with different memory pools share it.
    pub(super) fn budget_for_task(&self, task: Option<&TaskContext>) -> Option<SegmentBudget> {
        if let Some(ref rt) = self.runtime {
            return Some((**rt.budget()).clone());
        }
        // Installing an accountant also enables reservation before dispatch.
        // An unlimited pool must not change standalone I/O admission.
        let Some(task) =
            task.filter(|task| !matches!(task.memory_pool().memory_limit(), MemoryLimit::Infinite))
        else {
            return self.segment_budget_bytes.map(SegmentBudget::new);
        };
        let capacity = match task.memory_pool().memory_limit() {
            MemoryLimit::Finite(limit) => self
                .segment_budget_bytes
                .map(|b| b.min(limit))
                .unwrap_or(limit),
            MemoryLimit::Unknown => self.segment_budget_bytes.unwrap_or(usize::MAX),
            MemoryLimit::Infinite => unreachable!("filtered above"),
        };
        let budget = SegmentBudget::new(capacity);
        Some(budget.with_accountant(DataFusionMemoryAccountant::new(
            task.memory_pool(),
            "ScandalScan",
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::execution::TaskContext;
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;

    use super::*;

    #[test]
    fn finite_memory_pool_caps_segment_budget_capacity() {
        let pool = Arc::new(GreedyMemoryPool::new(16 * 1024 * 1024));
        let runtime = Arc::new(
            RuntimeEnvBuilder::new()
                .with_memory_pool(pool)
                .build()
                .unwrap_or_else(|e| unreachable!("{e}")),
        );
        let task = TaskContext::default().with_runtime(runtime);

        let cfg = ScandalTableConfig::default();
        let budget = cfg
            .budget_for_task(Some(&task))
            .unwrap_or_else(|| unreachable!("finite pool should produce budget"));
        assert_eq!(budget.capacity_bytes(), 16 * 1024 * 1024);

        let capped_cfg = ScandalTableConfig::default().with_segment_budget_bytes(8 * 1024 * 1024);
        let capped_budget = capped_cfg
            .budget_for_task(Some(&task))
            .unwrap_or_else(|| unreachable!("finite pool should produce budget"));
        assert_eq!(capped_budget.capacity_bytes(), 8 * 1024 * 1024);
    }
}
