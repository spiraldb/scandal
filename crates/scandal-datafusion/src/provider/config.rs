//! Distribution-specific reader options layered on the execution config.
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, LazyLock, OnceLock};

use arrow_schema::SchemaRef;
use scandal::ScanKvCache;
use scandal::io::{CoalesceConfig, IoLimits};
use scandal::plan::SortOrder;
use scandal_datafusion_adapter::ScandalTableConfig as ExecutionConfig;
use scandal_tokio::ScanRuntime;
use vortex_session::VortexSession;

use crate::ZoneBloomIndex;
use crate::expressions::VortexExpressions;

/// Builds a fresh bundled `VortexSession` with `VortexExpressions` installed.
#[must_use]
pub fn new_scandal_session() -> VortexSession {
    let session = scandal_datafusion_adapter::new_scandal_session();
    scandal_datafusion_adapter::convert::install(&session, VortexExpressions);
    session
}

#[must_use]
pub fn default_scandal_session() -> VortexSession {
    static DEFAULT_SESSION: LazyLock<VortexSession> = LazyLock::new(new_scandal_session);
    DEFAULT_SESSION.clone()
}

/// Execution settings plus options for the bundled readers.
#[derive(Clone, Debug, Default)]
pub struct ScandalTableConfig {
    default_session: OnceLock<VortexSession>,
    execution: ExecutionConfig,
    #[cfg(feature = "duckdb")]
    pub duckdb_table: Option<String>,
}

impl Deref for ScandalTableConfig {
    type Target = ExecutionConfig;
    fn deref(&self) -> &ExecutionConfig {
        &self.execution
    }
}

impl DerefMut for ScandalTableConfig {
    fn deref_mut(&mut self) -> &mut ExecutionConfig {
        &mut self.execution
    }
}

impl From<ScandalTableConfig> for ExecutionConfig {
    fn from(config: ScandalTableConfig) -> Self {
        let session = config.resolve_session();
        config.execution.with_vortex_session(session)
    }
}

impl From<ExecutionConfig> for ScandalTableConfig {
    fn from(execution: ExecutionConfig) -> Self {
        Self {
            default_session: OnceLock::new(),
            execution,
            #[cfg(feature = "duckdb")]
            duckdb_table: None,
        }
    }
}

impl ScandalTableConfig {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Fast internal read-only session lookup for provider construction.
    /// Honors an explicit `with_vortex_session(...)` override or a previously
    /// customized `config.session()`, otherwise clones the cached default.
    pub(crate) fn resolve_session(&self) -> VortexSession {
        if let Some(session) = &self.execution.vortex_session {
            scandal_datafusion_adapter::convert::install(session, VortexExpressions);
            return session.clone();
        }
        if let Some(session) = self.default_session.get() {
            return session.clone();
        }
        default_scandal_session()
    }

    /// Resolve the same registry for file readers, schema conversion and execution.
    /// Cloning a config preserves an initialized session. Before first use,
    /// each clone initializes its own isolated default so caller policy tweaks
    /// (such as `allow_unknown()`) never leak across independent providers.
    #[must_use]
    pub fn session(&self) -> VortexSession {
        if let Some(session) = &self.execution.vortex_session {
            scandal_datafusion_adapter::convert::install(session, VortexExpressions);
            return session.clone();
        }
        self.default_session
            .get_or_init(new_scandal_session)
            .clone()
    }

    #[must_use]
    pub fn with_zone_bloom_index(mut self, index: Arc<ZoneBloomIndex>) -> Self {
        self.execution = self.execution.with_membership_index(index);
        self
    }

    #[must_use]
    pub fn with_vortex_bloom_index(self, index: Arc<ZoneBloomIndex>) -> Self {
        self.with_zone_bloom_index(index)
    }

    #[must_use]
    pub fn with_segment_budget_bytes(mut self, bytes: usize) -> Self {
        self.execution = self.execution.with_segment_budget_bytes(bytes);
        self
    }

    #[must_use]
    pub fn with_coalesce(mut self, coalesce: CoalesceConfig) -> Self {
        self.execution = self.execution.with_coalesce(coalesce);
        self
    }

    #[must_use]
    pub fn with_io_limits(mut self, limits: IoLimits) -> Self {
        self.execution = self.execution.with_io_limits(limits);
        self
    }

    /// Disable for debugging to evaluate computed projections in DataFusion
    /// while retaining scan column pruning. Enabled by default.
    #[must_use]
    pub fn with_projection_pushdown(mut self, enabled: bool) -> Self {
        self.execution = self.execution.with_projection_pushdown(enabled);
        self
    }

    #[must_use]
    pub fn with_target_morsel_rows(mut self, rows: u64) -> Self {
        self.execution = self.execution.with_target_morsel_rows(rows);
        self
    }

    #[must_use]
    pub fn with_arrow_schema(mut self, schema: SchemaRef) -> Self {
        self.execution = self.execution.with_arrow_schema(schema);
        self
    }

    #[must_use]
    pub fn with_vortex_session(mut self, session: VortexSession) -> Self {
        self.execution = self.execution.with_vortex_session(session);
        self
    }

    #[must_use]
    pub fn with_cache_metadata(mut self, cache_metadata: bool) -> Self {
        self.execution = self.execution.with_cache_metadata(cache_metadata);
        self
    }

    #[must_use]
    pub fn with_sort_order(mut self, col_name: impl Into<String>, order: SortOrder) -> Self {
        self.execution = self.execution.with_sort_order(col_name, order);
        self
    }

    #[must_use]
    pub fn with_exact_lazy_schema(mut self, exact: bool) -> Self {
        self.execution = self.execution.with_exact_lazy_schema(exact);
        self
    }

    #[must_use]
    pub fn with_lazy_footer_concurrency(mut self, concurrency: usize) -> Self {
        self.execution = self.execution.with_lazy_footer_concurrency(concurrency);
        self
    }

    #[must_use]
    pub fn with_runtime(mut self, runtime: Arc<ScanRuntime>) -> Self {
        self.execution = self.execution.with_runtime(runtime);
        self
    }

    #[must_use]
    pub fn with_kv_cache(mut self, kv_cache: Arc<ScanKvCache>) -> Self {
        self.execution = self.execution.with_kv_cache(kv_cache);
        self
    }
}
