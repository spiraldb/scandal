//! Cached decoded `ZonedLayout` statistics tables.

use std::sync::{Arc, OnceLock};

use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_array::ExecutionCtx;
use vortex_array::arrays::StructArray;
use vortex_error::VortexResult;

use scandal::compile::ZoneStats;
use scandal::io::ObjectId;

use crate::format::VortexZoneTable;

/// Immutable decoded statistics. Both opening and runtime consumers use
/// the same columns. Only consumers of scalar facts pay for extraction.
#[derive(Debug)]
pub(crate) struct DecodedTable {
    pub(crate) raw: StructArray,
    pub(crate) columns: VortexZoneTable,
    pub(crate) stats: OnceLock<Arc<[Option<ZoneStats>]>>,
}

impl DecodedTable {
    pub(crate) fn stats(&self, ctx: &mut ExecutionCtx) -> VortexResult<Arc<[Option<ZoneStats>]>> {
        if let Some(stats) = self.stats.get() {
            return Ok(Arc::clone(stats));
        }
        let stats = self.columns.stats(ctx)?;
        Ok(Arc::clone(self.stats.get_or_init(|| stats)))
    }
}

/// Maximum decoded zone-stats tables retained in one cache to prevent
/// unbounded growth on wide files.
const MAX_CACHED_TABLES: usize = 1024;

type DecodedTables = FxHashMap<(ObjectId, u32), Arc<DecodedTable>>;

/// Multi-object caches use the scheduler's object id. A private cache
/// owned by an immutable open file survives scheduler re-registration.
#[derive(Clone, Debug, Default)]
pub struct DecodedZoneStatsCache {
    file_local: bool,
    entries: Arc<RwLock<DecodedTables>>,
}

impl DecodedZoneStatsCache {
    /// Create a cache for one object namespace.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn for_file() -> Self {
        Self {
            file_local: true,
            ..Self::default()
        }
    }

    fn key(&self, object: ObjectId, id: u32) -> (ObjectId, u32) {
        (if self.file_local { ObjectId(0) } else { object }, id)
    }

    /// Whether the physical table is resident.
    pub fn contains_for_object(&self, object: ObjectId, id: u32) -> bool {
        self.entries.read().contains_key(&self.key(object, id))
    }

    pub(crate) fn table(&self, object: ObjectId, id: u32) -> Option<Arc<DecodedTable>> {
        self.entries.read().get(&self.key(object, id)).cloned()
    }

    pub(crate) fn try_table(&self, object: ObjectId, id: u32) -> Option<Arc<DecodedTable>> {
        self.entries.try_read()?.get(&self.key(object, id)).cloned()
    }

    pub(crate) fn insert(
        &self,
        object: ObjectId,
        id: u32,
        table: impl Into<Arc<DecodedTable>>,
    ) -> Arc<DecodedTable> {
        let table = table.into();
        let mut guard = self.entries.write();
        let key = self.key(object, id);
        if let Some(existing) = guard.get(&key) {
            return Arc::clone(existing);
        }
        if guard.len() >= MAX_CACHED_TABLES {
            return table;
        }
        guard.insert(key, Arc::clone(&table));
        table
    }

    /// Number of distinct cached physical tables.
    pub fn len(&self) -> usize {
        self.entries.read().len()
    }

    /// Whether any tables have been decoded.
    pub fn is_empty(&self) -> bool {
        self.entries.read().is_empty()
    }
}
