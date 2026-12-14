//! One page partition per physical leaf, shared across row-group windows.
use std::iter;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use arrow_schema::Field;
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use scandal::compile::ZoneStats;
use scandal::compile::evidence::ZoneFacts;
use scandal::format::{ZoneAnswers, ZoneGrain};
use scandal::plan::{FieldId, MetadataRequest, ZoneBounds, ZoneSource};

use super::{ParquetStatsExtractor, ParquetZoneSource};

/// Shared only by windows on the same immutable row group. The two
/// granularities are acquired independently, keyed by physical leaf.
#[derive(Clone, Debug, Default)]
pub(crate) struct RowGroupZoneCache(Arc<RwLock<FxHashMap<usize, LeafStats>>>);

#[derive(Debug, Default)]
struct LeafStats {
    footer: Option<Option<ZoneStats>>,
    pages: Option<Option<Arc<Pages>>>,
}

#[derive(Debug)]
struct Pages {
    bounds: ZoneBounds,
    stats: Arc<[Option<ZoneStats>]>,
}

impl Pages {
    fn project(
        &self,
        windows: Option<&[Range<u64>]>,
        input: &BoundExpression,
    ) -> VortexResult<Arc<ZoneFacts>> {
        let Some(windows) = windows else {
            return ZoneFacts::shared_column(
                self.bounds.clone(),
                input.clone(),
                Arc::clone(&self.stats),
            )
            .map(Arc::new);
        };
        let mut cursor = 0;
        let mut spans = Vec::new();
        let mut stats = Vec::new();
        for window in windows {
            for z in self.bounds.overlapping(window.clone()) {
                let Some(page) = self.bounds.zone_row_range(z) else {
                    continue;
                };
                let len = page.end.min(window.end) - page.start.max(window.start);
                spans.push(cursor..cursor + len);
                stats.push(
                    self.stats[z]
                        .as_ref()
                        .map(|s| s.project_to_subrange(len, page.end - page.start)),
                );
                cursor += len;
            }
        }
        ZoneFacts::column(ZoneBounds::Ragged(spans.into()), input.clone(), stats).map(Arc::new)
    }
}

impl ParquetZoneSource {
    fn pages(&self, leaf: usize, field: &Field) -> VortexResult<Option<Arc<Pages>>> {
        if let Some(hit) = self
            .shared_cache
            .0
            .read()
            .get(&leaf)
            .and_then(|e| e.pages.clone())
        {
            return Ok(hit);
        }
        let pages = ParquetStatsExtractor::extract_page_stats_for_leaf(
            &self.metadata,
            self.row_group_idx,
            leaf,
            field,
            &self.session,
        )?
        .map(|(ranges, stats)| {
            Arc::new(Pages {
                bounds: ZoneBounds::Ragged(ranges),
                stats: stats.into_iter().map(Some).collect(),
            })
        });
        let mut cache = self.shared_cache.0.write();
        Ok(cache
            .entry(leaf)
            .or_default()
            .pages
            .get_or_insert(pages)
            .clone())
    }

    pub(crate) fn page_facts(
        &self,
        input: &BoundExpression,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let Some((leaf, field)) = self.resolve_stat_leaf(input)? else {
            return Ok(None);
        };
        let Some(pages) = self.pages(leaf, &field)? else {
            return Ok(None);
        };
        pages.project(self.windows.as_deref(), input).map(Some)
    }

    fn cached_pages(&self, leaf: usize) -> Option<Arc<Pages>> {
        self.shared_cache.0.try_read()?.get(&leaf)?.pages.clone()?
    }

    pub(crate) fn cached_page_facts(&self, input: &BoundExpression) -> Option<Arc<ZoneFacts>> {
        let (leaf, _) = self.resolve_stat_leaf(input).ok()??;
        self.cached_pages(leaf)?
            .project(self.windows.as_deref(), input)
            .ok()
    }

    pub(super) fn cached_footer(&self, leaf: usize) -> Option<ZoneStats> {
        let stat = self
            .shared_cache
            .0
            .try_read()?
            .get(&leaf)?
            .footer
            .clone()??;
        Some(stat.project_to_subrange(self.rows(), self.rg_rows))
    }

    pub(super) fn footer(&self, leaf: usize, field: &Field) -> VortexResult<Option<ZoneStats>> {
        let cached = self
            .shared_cache
            .0
            .read()
            .get(&leaf)
            .and_then(|e| e.footer.clone());
        let stat = if let Some(hit) = cached {
            hit
        } else {
            let stat = self.extract_single_rg_stat_for_leaf(leaf, field)?;
            let mut cache = self.shared_cache.0.write();
            cache
                .entry(leaf)
                .or_default()
                .footer
                .get_or_insert(stat)
                .clone()
        };
        Ok(stat.map(|s| s.project_to_subrange(self.rows(), self.rg_rows)))
    }

    fn extract_single_rg_stat_for_leaf(
        &self,
        leaf_idx: usize,
        arrow_field: &Field,
    ) -> VortexResult<Option<ZoneStats>> {
        let Some(mut stats) = ParquetStatsExtractor::extract_leaf_row_group_stats(
            &self.metadata,
            leaf_idx,
            arrow_field,
            &self.session,
            iter::once(self.metadata.row_group(self.row_group_idx)),
        )?
        else {
            return Ok(None);
        };
        stats.next().transpose()
    }
}

/// Bound around the decoded field, including dictionary decoding. A page
/// describes neither the dictionary's value table nor its integer codes.
#[derive(Debug)]
pub struct ParquetColumnZoneSource {
    parent: Arc<ParquetZoneSource>,
    col: FieldId,
    facts: OnceLock<Arc<ZoneFacts>>,
}

impl ParquetColumnZoneSource {
    pub(crate) fn available(parent: &ParquetZoneSource, col: FieldId) -> bool {
        let Some((leaf, _)) = ParquetStatsExtractor::single_leaf(&parent.schema_map, col) else {
            return false;
        };
        parent.metadata.page_index().is_some_and(|index| {
            index.column_index(parent.row_group_idx, leaf).is_some()
                && index.offset_index(parent.row_group_idx, leaf).is_some()
        })
    }

    #[must_use]
    pub const fn new(parent: Arc<ParquetZoneSource>, col: FieldId) -> Self {
        Self {
            parent,
            col,
            facts: OnceLock::new(),
        }
    }

    fn facts(&self, cached_only: bool) -> VortexResult<Option<&Arc<ZoneFacts>>> {
        if let Some(facts) = self.facts.get() {
            return Ok(Some(facts));
        }
        let schema = &self.parent.schema_map;
        let Some((leaf, field)) = ParquetStatsExtractor::single_leaf(schema, self.col) else {
            return Ok(None);
        };
        let Some(dtype) = schema
            .vortex_dtype()
            .as_struct_fields_opt()
            .and_then(|fields| fields.field_by_index(self.col.0))
        else {
            return Ok(None);
        };
        let pages = if cached_only {
            self.parent.cached_pages(leaf)
        } else {
            self.parent.pages(leaf, field)?
        };
        let Some(pages) = pages else {
            return Ok(None);
        };
        let facts = pages.project(
            self.parent.windows.as_deref(),
            &BoundExpression::new_root(dtype),
        )?;
        Ok(Some(self.facts.get_or_init(|| facts)))
    }
}

impl ZoneSource for ParquetColumnZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        self.facts(false).ok().flatten().map_or_else(
            || ZoneBounds::Ragged(Arc::from([])),
            |facts| facts.bounds().clone(),
        )
    }

    fn resident_zone_facts(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let Some(input) = input else {
            return Ok(Some(Arc::new(ZoneFacts::rows(self.zone_bounds()))));
        };
        if !input.is_root()
            || self
                .parent
                .schema_map
                .vortex_dtype()
                .as_struct_fields_opt()
                .and_then(|fields| fields.field_by_index(self.col.0))
                .as_ref()
                != Some(input.dtype())
        {
            return Ok(None);
        }
        Ok(self.facts(false)?.cloned())
    }

    fn zone_aggregates(
        &self,
        requests: &[MetadataRequest],
        grain: ZoneGrain,
    ) -> Option<ZoneAnswers> {
        if grain != ZoneGrain::Finest {
            return None;
        }
        let facts = self.facts(false).ok()??;
        facts.zone_aggregates(requests, facts.bounds(), facts.bounds().len() > 1)
    }

    fn zone_ranking_hints(
        &self,
        request: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        let facts = self.facts(true).ok()??;
        facts.zone_ranking_hints(request, facts.bounds(), zones)
    }
}
