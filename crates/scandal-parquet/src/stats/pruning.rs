//! Footer pruning and sorted probe spans in group order.
use parquet::file::metadata::ParquetMetaData;
use rustc_hash::FxHashMap;
#[cfg(feature = "probe")]
use std::ops::Range;
use std::sync::Arc;
use vortex_array::VortexSessionExecute;
use vortex_array::expr::BoundExpression;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use scandal::compile::evidence::{ProofColumn, ZoneFacts};
use scandal::compile::{CompiledConjunct, ZoneStats};
use scandal::format::{ExpansionRequest, ResidentSelection};
#[cfg(feature = "probe")]
use scandal::kernel::{ProbeKey, SortOrder, ZoneKeySpan};
#[cfg(feature = "probe")]
use scandal::operator::ordered::KeySpanRequest;
#[cfg(feature = "probe")]
use scandal::plan::FieldOrdinal;
use scandal::plan::{BoundFieldExt, ZoneBounds, ZoneSource};

use super::{ParquetSchemaMap, ParquetStatsExtractor};

pub(crate) type OpenRgStats = FxHashMap<usize, Arc<[Option<ZoneStats>]>>;

pub(crate) struct FooterSelection {
    pub kept: Vec<usize>,
    pub selection: ResidentSelection,
    pub proofs: Vec<(usize, Arc<dyn ZoneSource>)>,
    pub open_rg_stats: Arc<OpenRgStats>,
}

impl ParquetStatsExtractor {
    /// Prunes RowGroups in Phase 1 before any PageIndex or Bloom filter I/O is issued!
    pub fn prune_row_groups(
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        conjuncts: &[CompiledConjunct],
        session: &VortexSession,
    ) -> VortexResult<Vec<usize>> {
        Ok(Self::select_groups(metadata, schema_map, conjuncts, None, session)?.kept)
    }

    /// Each footer fact spans whole nonempty groups. Keep original ordinals
    /// for decoding and file-relative deletes after the proof is applied.
    pub(crate) fn select_groups(
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        conjuncts: &[CompiledConjunct],
        request: Option<&ExpansionRequest>,
        session: &VortexSession,
    ) -> VortexResult<FooterSelection> {
        let mut groups = Vec::with_capacity(metadata.num_row_groups());
        let mut ranges = Vec::with_capacity(metadata.num_row_groups());
        let mut rows = 0_u64;
        for (id, group) in metadata.row_groups().iter().enumerate() {
            let len = u64::try_from(group.num_rows()).unwrap_or(0);
            if len > 0 {
                groups.push(id);
                ranges.push(rows..rows + len);
                rows += len;
            }
        }
        let ranges: Arc<[_]> = ranges.into();
        let bounds = ZoneBounds::Ragged(Arc::clone(&ranges));
        let schema = metadata.file_metadata().schema_descr();
        let num_rgs = metadata.num_row_groups();
        type LeafRgStats = (usize, Arc<[Option<ZoneStats>]>);
        let mut columns: FxHashMap<scandal::plan::FieldPath, LeafRgStats> = FxHashMap::default();
        let mut resolve = |input: &BoundExpression| {
            let Some(path) = input.pure_field_path() else {
                return Ok(None);
            };
            let (_, column) = match columns.entry(path) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    let Some((idx, field)) = schema_map.resolve_leaf_for_path(entry.key(), schema)
                    else {
                        return Ok(None);
                    };
                    let physical = groups.iter().map(|&id| metadata.row_group(id));
                    let Some(stats) = Self::extract_leaf_row_group_stats(
                        metadata,
                        schema_map.signed_decimal_bytes,
                        idx,
                        &field,
                        session,
                        physical,
                    )?
                    else {
                        return Ok(None);
                    };
                    let extracted = stats
                        .map(|s| s.map(Some))
                        .collect::<VortexResult<Arc<[_]>>>()?;
                    entry.insert((idx, extracted))
                }
            };
            Ok(Some(ProofColumn::Facts(Arc::new(
                ZoneFacts::shared_column(bounds.clone(), input.clone(), Arc::clone(column))?,
            ))))
        };
        let mut ctx = session.create_execution_ctx();
        let selection = match request {
            Some(request) => ResidentSelection::for_request(rows, request, &mut resolve, &mut ctx),
            None => ResidentSelection::evaluate(rows, conjuncts, &mut resolve, &mut ctx),
        }?;
        let partitions = groups
            .iter()
            .copied()
            .zip(ranges.iter().cloned())
            .filter(|(_, range)| selection.candidates.contains(range.start));
        // Reuse the footer column resolver in both directions. A disjunction
        // may have a sufficient condition but no usable rejection proof.
        let proofs = if let Some(request) = request
            && !request.needs_runtime_zones()
            && request
                .static_conjuncts()
                .any(|c| c.satisfy_proof.is_some())
        {
            ResidentSelection::partition_proofs(
                rows,
                partitions.clone(),
                request,
                resolve,
                &mut ctx,
            )?
        } else {
            Vec::new()
        };
        let kept = partitions.map(|(id, _)| id).collect();
        let mut open_rg_stats: OpenRgStats = FxHashMap::default();
        if !columns.is_empty() {
            open_rg_stats.reserve(columns.len());
            for (_, (leaf_idx, col_stats)) in columns {
                let mut by_rg = vec![None; num_rgs];
                for (&rg_id, stat) in groups.iter().zip(col_stats.iter()) {
                    by_rg[rg_id] = stat.clone();
                }
                open_rg_stats.insert(leaf_idx, by_rg.into());
            }
        }
        Ok(FooterSelection {
            kept,
            selection,
            proofs,
            open_rg_stats: Arc::new(open_rg_stats),
        })
    }

    /// Extracts sorted `(plan_row_range, ZoneKeySpan<K>)` intervals for `SortedProbe` across all
    /// RowGroups in `metadata`, preferring page-level `ColumnIndex` + `OffsetIndex` bounds and
    /// falling back to RowGroup `Statistics` when `PageIndex` is absent.
    ///
    /// Preserves all `R6` invariants (`ColumnOrder` soundness, `!is_min_max_deprecated()`,
    /// `NaN` rejection, float `±0.0` widening, `NullOnly` detection, and `Direction::Descending`
    /// bound ordering). Returns an empty `Vec` if any non-empty RowGroup lacks sound bounds so
    /// `SortedProbe` conservatively probes without skipping.
    #[cfg(feature = "probe")]
    pub fn extract_sorted_probe_spans<K: ProbeKey>(
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        key_col: FieldOrdinal,
        order: SortOrder,
        session: &VortexSession,
    ) -> VortexResult<Vec<(Range<u64>, ZoneKeySpan<K>)>> {
        Self::extract_sorted_probe_spans_for_row_groups(
            metadata, schema_map, key_col, None, order, session,
        )
    }

    /// Extracts sorted `(plan_row_range, ZoneKeySpan<K>)` intervals across `surviving_row_groups`
    /// (or `0..num_row_groups()` when `None`), mapping row offsets into dense `0..plan_rows` space.
    #[cfg(feature = "probe")]
    pub fn extract_sorted_probe_spans_for_row_groups<K: ProbeKey>(
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        key_col: FieldOrdinal,
        surviving_row_groups: Option<&[usize]>,
        order: SortOrder,
        session: &VortexSession,
    ) -> VortexResult<Vec<(Range<u64>, ZoneKeySpan<K>)>> {
        let num_rgs = metadata.num_row_groups();
        if num_rgs == 0 {
            return Ok(Vec::new());
        }
        let Some(rg_stats) = Self::extract_row_group_stats(metadata, schema_map, key_col, session)?
        else {
            return Ok(Vec::new());
        };

        let root = schema_map.vortex_dtype();
        let Some(dtype) = root
            .as_struct_fields_opt()
            .and_then(|sf| sf.field_by_index(key_col.0))
        else {
            return Ok(Vec::new());
        };
        if KeySpanRequest::new(root, key_col).is_none() {
            return Ok(Vec::new());
        }
        let default_rgs: Vec<usize>;
        let rg_indices = match surviving_row_groups {
            Some(indices) => indices,
            None => {
                default_rgs = (0..num_rgs).collect();
                &default_rgs
            }
        };

        // Preserve the plan's dense row coordinates. A page without usable bounds
        // may inherit its row group's bounds, but not whole-group counts.
        let mut zones: Vec<(u64, ZoneStats)> = Vec::new();
        let mut plan_rows = 0_u64;
        for &rg in rg_indices {
            let Some(stats) = rg_stats.get(rg) else {
                return Ok(Vec::new());
            };
            let Ok(rows) = u64::try_from(metadata.row_group(rg).num_rows()) else {
                return Ok(Vec::new());
            };
            if rows == 0 {
                continue;
            }
            let Some(total) = plan_rows.checked_add(rows) else {
                return Ok(Vec::new());
            };
            plan_rows = total;
            if let Some((ranges, pages)) =
                Self::extract_page_stats(metadata, schema_map, rg, key_col, session)?
            {
                for (range, page) in ranges.iter().zip(pages) {
                    let len = range.end - range.start;
                    if len == 0 {
                        return Ok(Vec::new());
                    }
                    let stats = if page.null_count == Some(len)
                        || (page.min.is_some() && page.upper_bound().is_some())
                    {
                        page
                    } else {
                        stats.project_to_subrange(len, rows)
                    };
                    zones.push((len, stats));
                }
            } else {
                zones.push((rows, stats.clone()));
            }
        }
        let mut ctx = session.create_execution_ctx();
        Ok(ZoneKeySpan::from_zone_stats(&zones, &dtype, order, &mut ctx)?.unwrap_or_default())
    }
}
