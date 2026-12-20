//! One page partition per physical leaf, shared across row-group windows.
use std::iter;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use arrow_schema::Field;
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use scandal::compile::ZoneStats;
use scandal::compile::evidence::ZoneFacts;
use scandal::plan::{FieldOrdinal, MetadataRequest, ZoneBounds, ZoneSource};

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
        window: &Range<u64>,
        input: &BoundExpression,
    ) -> VortexResult<Arc<ZoneFacts>> {
        let facts =
            ZoneFacts::shared_column(self.bounds.clone(), input.clone(), Arc::clone(&self.stats))?;
        let whole = self
            .bounds
            .zone_row_range(self.bounds.len().saturating_sub(1))
            .is_some_and(|last| window.start == 0 && window.end == last.end);
        Ok(Arc::new(if whole { facts } else { facts.window(window) }))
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
        let pages = ParquetStatsExtractor::extract_page_stats_for_leaf_with_index(
            &self.metadata,
            self.page_index(),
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
        pages.project(&self.window, input).map(Some)
    }

    fn cached_pages(&self, leaf: usize) -> Option<Arc<Pages>> {
        self.shared_cache.0.try_read()?.get(&leaf)?.pages.clone()?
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
#[derive(Clone, Debug)]
pub struct ParquetColumnZoneSource {
    parent: Arc<ParquetZoneSource>,
    leaf: usize,
    field: Arc<Field>,
    dtype: DType,
    facts: Arc<OnceLock<Arc<ZoneFacts>>>,
}

impl ParquetColumnZoneSource {
    pub fn new(parent: Arc<ParquetZoneSource>, col: FieldOrdinal) -> Option<Self> {
        let schema = &parent.schema_map;
        let (leaf, field) = ParquetStatsExtractor::single_leaf(schema, col)?;
        let dtype = schema
            .vortex_dtype()
            .as_struct_fields_opt()?
            .field_by_index(col.0)?;
        let index = parent.page_index()?;
        index.column_index(parent.row_group_idx, leaf)?;
        index.offset_index(parent.row_group_idx, leaf)?;
        Some(Self::bind(
            Arc::clone(&parent),
            leaf,
            Arc::clone(field),
            dtype,
        ))
    }

    pub(crate) fn for_input(
        parent: &Arc<ParquetZoneSource>,
        input: &BoundExpression,
        rows: u64,
    ) -> Option<Self> {
        if rows != parent.rows() {
            return None;
        }
        let (leaf, field) = parent.resolve_stat_leaf(input).ok()??;
        Some(Self::bind(
            Arc::clone(parent),
            leaf,
            field,
            input.dtype().clone(),
        ))
    }

    fn bind(parent: Arc<ParquetZoneSource>, leaf: usize, field: Arc<Field>, dtype: DType) -> Self {
        Self {
            parent,
            leaf,
            field,
            dtype,
            facts: Arc::default(),
        }
    }

    fn facts(&self, cached_only: bool) -> VortexResult<Option<&Arc<ZoneFacts>>> {
        if let Some(facts) = self.facts.get() {
            return Ok(Some(facts));
        }
        let pages = if cached_only {
            self.parent.cached_pages(self.leaf)
        } else {
            self.parent.pages(self.leaf, &self.field)?
        };
        let input = BoundExpression::new_root(self.dtype.clone());
        let facts = if let Some(pages) = pages {
            pages.project(&self.parent.window, &input)?
        } else {
            // A peer may have finer cuts. Its proof can still use this
            // column's row-group bounds over the same physical window.
            if cached_only {
                return Ok(None);
            }
            let Some(stat) = self.parent.footer(self.leaf, &self.field)? else {
                return Ok(None);
            };
            Arc::new(ZoneFacts::column(
                self.parent.zone_bounds(),
                input,
                vec![Some(stat)],
            )?)
        };
        Ok(Some(self.facts.get_or_init(|| facts)))
    }
}

impl ZoneSource for ParquetColumnZoneSource {
    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        Some(self.facts.get()?.bounds().clone())
    }

    fn resident_snapshot(&self) -> Option<Arc<dyn ZoneSource>> {
        Some(Arc::new(self.clone()))
    }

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
        if !input.is_root() || input.dtype() != &self.dtype {
            return Ok(None);
        }
        Ok(self.facts(false)?.cloned())
    }

    fn requires_fine_zones(&self) -> bool {
        self.zone_bounds().len() > 1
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
