//! The group owns footer statistics and membership. A field owns its
//! decoded page mapping. Both scope their facts to the same physical window.

mod column;

use std::ops::Range;
use std::sync::Arc;

use arrow_schema::Field;
use futures::future::BoxFuture;
use parquet::file::metadata::ParquetMetaData;
use vortex_array::ExecutionCtx;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use scandal::compile::evidence::ZoneFacts;
use scandal::compile::{CompiledConjunct, ZoneStats};
use scandal::plan::{
    ColMask, EvidenceCost, FieldId, FieldMaskOps, IndexEvidence, IoCx, MetadataRequest, RowSet,
    SecondaryIndex, ZoneBounds, ZoneSource,
};

use super::ParquetStatsExtractor;
use crate::{ParquetBloomStore, ParquetSchemaMap};
pub use column::ParquetColumnZoneSource;
use column::RowGroupZoneCache;

/// Statistics from the actual row-group footer, plus optional Bloom probes.
pub struct ParquetZoneSource {
    row_group_idx: usize,
    rg_rows: u64,
    metadata: Arc<ParquetMetaData>,
    schema_map: ParquetSchemaMap,
    session: VortexSession,
    bloom_store: Arc<ParquetBloomStore>,
    prior_offers: Option<Arc<[BoundExpression]>>,
    windows: Option<Arc<[Range<u64>]>>,
    shared_cache: RowGroupZoneCache,
}

impl std::fmt::Debug for ParquetZoneSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetZoneSource")
            .field("row_group_idx", &self.row_group_idx)
            .field("rg_rows", &self.rg_rows)
            .finish_non_exhaustive()
    }
}

impl ParquetZoneSource {
    pub(crate) fn attach(
        self: Arc<Self>,
        data: Arc<scandal::Plan>,
        membership: bool,
    ) -> Arc<scandal::Plan> {
        let data = Arc::new(scandal::Plan::zoned(data, Arc::<Self>::clone(&self)));
        if membership {
            Arc::new(scandal::Plan::Indexed { data, index: self })
        } else {
            data
        }
    }

    #[must_use]
    pub(crate) fn new(
        row_group_idx: usize,
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
        session: VortexSession,
        bloom_store: Arc<ParquetBloomStore>,
    ) -> Self {
        Self::new_with_cache(
            row_group_idx,
            metadata,
            schema_map,
            session,
            bloom_store,
            RowGroupZoneCache::default(),
        )
    }

    pub(crate) fn new_with_cache(
        row_group_idx: usize,
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
        session: VortexSession,
        bloom_store: Arc<ParquetBloomStore>,
        shared_cache: RowGroupZoneCache,
    ) -> Self {
        let rg_rows = u64::try_from(metadata.row_group(row_group_idx).num_rows()).unwrap_or(0);
        Self {
            row_group_idx,
            rg_rows,
            metadata,
            schema_map,
            session,
            bloom_store,
            prior_offers: None,
            windows: None,
            shared_cache,
        }
    }

    /// Constructs a `ParquetZoneSource` over statically-pruned `windows` (`0..rg_rows` RowGroup
    /// coordinates), exposing **compacted** `0..rg_live_rows` `ZoneBounds` matching `data_plan`
    /// while retaining original RowGroup subranges so `ColumnIndex` page stats resolve accurately.
    #[must_use]
    #[cfg(test)]
    pub(crate) fn new_for_windows(
        row_group_idx: usize,
        windows: &[Range<u64>],
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
        session: VortexSession,
        bloom_store: Arc<ParquetBloomStore>,
    ) -> Self {
        Self::new_for_windows_with_cache(
            row_group_idx,
            windows,
            metadata,
            schema_map,
            session,
            bloom_store,
            RowGroupZoneCache::default(),
        )
    }

    pub(crate) fn new_for_windows_with_cache(
        row_group_idx: usize,
        windows: &[Range<u64>],
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
        session: VortexSession,
        bloom_store: Arc<ParquetBloomStore>,
        shared_cache: RowGroupZoneCache,
    ) -> Self {
        let rg_rows = u64::try_from(metadata.row_group(row_group_idx).num_rows()).unwrap_or(0);
        let mut source = Self::new_with_cache(
            row_group_idx,
            metadata,
            schema_map,
            session,
            bloom_store,
            shared_cache,
        );
        if windows.len() != 1 || windows[0] != (0..rg_rows) {
            source.windows = Some(Arc::from(windows));
        }
        source
    }

    /// Computes the sorted, deduplicated physical Parquet leaf columns referenced by `conjuncts`
    /// plus `extra_cols` (e.g. `dynamic_zone_cols` or `sorted_key_col`).
    #[must_use]
    pub fn collect_relevant_leaves(
        schema_map: &ParquetSchemaMap,
        metadata: &ParquetMetaData,
        conjuncts: &[CompiledConjunct],
        extra_cols: &[FieldId],
    ) -> Arc<[usize]> {
        let parquet_schema = metadata.file_metadata().schema_descr();
        let num_cols = parquet_schema.num_columns();
        let mut leaves = Vec::new();
        for c in conjuncts {
            if c.filter_cols.is_all() {
                return Arc::from((0..num_cols).collect::<Vec<_>>());
            }
            leaves.extend(schema_map.expand_leaf_columns(&c.filter_cols, parquet_schema));
        }
        if !extra_cols.is_empty() {
            let extra_mask = ColMask::from_indices(extra_cols.to_vec());
            leaves.extend(schema_map.expand_leaf_columns(&extra_mask, parquet_schema));
        }
        leaves.sort_unstable();
        leaves.dedup();
        Arc::from(leaves)
    }

    pub(crate) fn shared_cache(&self) -> RowGroupZoneCache {
        self.shared_cache.clone()
    }

    fn resolve_stat_leaf(
        &self,
        input: &BoundExpression,
    ) -> VortexResult<Option<(usize, Arc<Field>)>> {
        let Some(path) = FieldMaskOps::pure_field_path(input) else {
            return Ok(None);
        };
        // Resolve by physical name. A projected table schema can renumber
        // fields of the same type, and a struct root has no scalar statistics.
        let Some((leaf, field)) = self
            .schema_map
            .resolve_leaf_for_path(&path, self.metadata.file_metadata().schema_descr())
        else {
            return Ok(None);
        };
        let physical = crate::metadata::arrow_field_to_vortex_dtype(&field, &self.session)?;
        if (physical.is_nullable() && !input.dtype().is_nullable())
            || !physical.eq_ignore_nullability(input.dtype())
        {
            return Ok(None);
        }
        Ok(Some((leaf, field)))
    }

    fn rows(&self) -> u64 {
        self.windows.as_ref().map_or(self.rg_rows, |wins| {
            wins.iter().map(|w| w.end - w.start).sum()
        })
    }

    /// Bloom proves absence over the group, but telemetry counts the
    /// rejected leaf's native zones in this window. Never fetch an offset
    /// index for accounting or use another column's page boundaries.
    fn rejected_zones(&self, leaf: usize) -> usize {
        let Some(index) = self
            .metadata
            .page_index()
            .and_then(|pages| pages.offset_index(self.row_group_idx, leaf))
        else {
            return 1;
        };
        let Some(windows) = &self.windows else {
            return index.page_locations().len().max(1);
        };
        let Some(ranges) = ParquetStatsExtractor::compute_page_row_ranges(index, self.rg_rows)
        else {
            return 1;
        };
        let bounds = ZoneBounds::Ragged(ranges);
        windows
            .iter()
            .map(|window| bounds.overlapping(window.clone()).len())
            .sum()
    }

    /// Subtract only proven failures. All remaining rows keep the predicate.
    pub fn prune_pages_sync(&self, conjuncts: &[CompiledConjunct]) -> VortexResult<RowSet> {
        let rows = self.rows();
        let mut live = RowSet::from_range(0..rows);
        let mut ctx = ExecutionCtx::new(self.session.clone());
        for conjunct in conjuncts {
            let Some(proof) = &conjunct.falsify_proof else {
                continue;
            };
            if let Some(result) = proof.evaluate_resident(
                rows,
                |input| match self.page_facts(input)? {
                    Some(facts) => Ok(Some(facts)),
                    None => self.resident_zone_facts(Some(input)),
                },
                &mut ctx,
            )? {
                live = live.difference(&result.rows());
                if live.is_empty() {
                    break;
                }
            }
        }
        Ok(live)
    }

    /// The page inherits the group decision for an unchanged predicate.
    /// A live predicate can supply new keys while indexes are being read.
    #[must_use]
    pub(crate) fn after_group(mut self, offers: Arc<[BoundExpression]>) -> Self {
        self.prior_offers = Some(offers);
        self
    }

    /// Returns per-zone `ZoneStats` for top-level `col` at `zone_idx`.
    #[must_use]
    pub fn zone_stats(
        &self,
        zone_idx: usize,
        col: FieldId,
    ) -> Option<std::borrow::Cow<'_, ZoneStats>> {
        if zone_idx != 0 {
            return None;
        }
        let (leaf, field) = ParquetStatsExtractor::single_leaf(&self.schema_map, col)?;
        self.footer(leaf, field).ok()?.map(std::borrow::Cow::Owned)
    }

    /// Returns per-zone `ZoneStats` for nested `path` at `zone_idx`.
    #[must_use]
    pub fn zone_stats_for_path(
        &self,
        zone_idx: usize,
        path: &scandal::plan::FieldPath,
        _root_dtype: Option<&DType>,
    ) -> Option<std::borrow::Cow<'_, ZoneStats>> {
        if zone_idx != 0 {
            return None;
        }
        let (leaf, field) = self
            .schema_map
            .resolve_leaf_for_path(path, self.metadata.file_metadata().schema_descr())?;
        self.footer(leaf, &field).ok()?.map(std::borrow::Cow::Owned)
    }
}

impl SecondaryIndex for ParquetZoneSource {
    fn has_membership_index(&self, column: FieldId) -> bool {
        ParquetBloomStore::leaf(&self.schema_map, column)
            .and_then(|leaf| {
                self.metadata
                    .row_group(self.row_group_idx)
                    .columns()
                    .get(leaf)
            })
            .and_then(ParquetBloomStore::filter_bytes)
            .is_some()
    }

    fn supports_projected_index(&self) -> bool {
        // Both paths use ParquetBloomStore::probes to resolve typed names.
        true
    }

    fn index_cost(&self, predicate: &BoundExpression) -> Option<EvidenceCost> {
        if self
            .prior_offers
            .as_ref()
            .is_some_and(|offers| offers.contains(predicate))
        {
            return None;
        }
        self.bloom_store
            .index_cost(self.row_group_idx, &self.schema_map, predicate)
    }

    fn eval_index<'a>(
        &'a self,
        conjunct: &'a BoundExpression,
        _row_range: Range<u64>,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        Box::pin(async move {
            if !self
                .prior_offers
                .as_ref()
                .is_some_and(|offers| offers.contains(conjunct))
                && let Some(leaf) = self
                    .bloom_store
                    .refuting_leaf(self.row_group_idx, &self.schema_map, conjunct, io)
                    .await?
            {
                self.bloom_store.record_pruned(|| self.rejected_zones(leaf));
                return Ok(IndexEvidence::Candidates(RowSet::empty()));
            }
            Ok(IndexEvidence::Unknown)
        })
    }
}

impl ZoneSource for ParquetZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        let rows = self.rows();
        ZoneBounds::Fixed {
            rows_per_zone: rows,
            row_count: rows,
        }
    }

    fn resident_zone_facts(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let Some(input) = input else {
            return Ok(Some(Arc::new(ZoneFacts::rows(self.zone_bounds()))));
        };
        let Some((leaf, field)) = self.resolve_stat_leaf(input)? else {
            return Ok(None);
        };
        let Some(stat) = self.footer(leaf, &field)? else {
            return Ok(None);
        };
        let facts = Arc::new(ZoneFacts::column(
            self.zone_bounds(),
            input.clone(),
            vec![Some(stat)],
        )?);
        Ok(Some(facts))
    }

    fn zone_ranking_hints(
        &self,
        request: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        let (leaf, _) = self.resolve_stat_leaf(request.input()?).ok()??;
        let stat = self.cached_footer(leaf)?;
        request.zone_ranking_hints(&self.zone_bounds(), zones, |z| (z == 0).then_some(&stat))
    }
}
