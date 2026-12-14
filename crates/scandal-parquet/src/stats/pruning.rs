//! Footer pruning and sorted probe spans in group order.
use parquet::file::metadata::ParquetMetaData;
use rustc_hash::FxHashMap;
#[cfg(feature = "probe")]
use std::ops::Range;
use std::sync::Arc;
#[cfg(feature = "probe")]
use vortex_array::VortexSessionExecute;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use scandal::compile::{CompiledConjunct, EvidenceEvaluator, ZoneStats};
#[cfg(feature = "probe")]
use scandal::format::{FileZone, FileZones};
#[cfg(feature = "probe")]
use scandal::kernel::{ProbeKey, SortOrder, ZoneKeySpan};
#[cfg(feature = "probe")]
use scandal::operator::probe::KeySpanRequest;
#[cfg(feature = "probe")]
use scandal::plan::FieldId;
use scandal::plan::{FieldMaskOps, ZoneBounds};

use super::{ParquetSchemaMap, ParquetStatsExtractor};

impl ParquetStatsExtractor {
    /// Prunes RowGroups in Phase 1 before any PageIndex or Bloom filter I/O is issued!
    pub fn prune_row_groups(
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        conjuncts: &[CompiledConjunct],
        session: &VortexSession,
    ) -> VortexResult<Vec<usize>> {
        let num_rgs = metadata.num_row_groups();
        if num_rgs == 0 {
            return Ok(Vec::new());
        }
        let mut non_empty_rgs = Vec::with_capacity(num_rgs);
        let mut rg_ranges = Vec::with_capacity(num_rgs);
        let mut cursor = 0_u64;
        for rg_idx in 0..num_rgs {
            let n = metadata.row_group(rg_idx).num_rows();
            if n > 0 {
                let len = u64::try_from(n).unwrap_or(0);
                non_empty_rgs.push(rg_idx);
                rg_ranges.push(cursor..(cursor + len));
                cursor = cursor.saturating_add(len);
            }
        }
        if non_empty_rgs.is_empty() {
            return Ok(Vec::new());
        }
        if conjuncts.is_empty() || !conjuncts.iter().any(|c| c.falsify_proof.is_some()) {
            return Ok(non_empty_rgs);
        }

        let parquet_schema = metadata.file_metadata().schema_descr();
        let mut path_stats: FxHashMap<scandal::plan::FieldPath, Vec<Option<ZoneStats>>> =
            FxHashMap::default();
        // Only inputs referenced by the compiled proof can use statistics.
        // In particular, a full struct root is never a synonym for field zero.
        for proof in conjuncts.iter().filter_map(|c| c.falsify_proof.as_ref()) {
            for slot in &*proof.stat_slots {
                let Some(path) = FieldMaskOps::pure_field_path(&slot.input) else {
                    continue;
                };
                if path_stats.contains_key(&path) {
                    continue;
                }
                let Some((idx, field)) = schema_map.resolve_leaf_for_path(&path, parquet_schema)
                else {
                    continue;
                };
                let groups = non_empty_rgs.iter().map(|&rg| metadata.row_group(rg));
                if let Some(stats) =
                    Self::extract_leaf_row_group_stats(metadata, idx, &field, session, groups)?
                {
                    let filtered = stats.map(|s| s.map(Some)).collect::<VortexResult<_>>()?;
                    path_stats.insert(path, filtered);
                }
            }
        }

        let bounds = ZoneBounds::Ragged(Arc::from(rg_ranges));

        let mut exec_ctx = EvidenceEvaluator::pruning_execution_ctx();

        let nzones = non_empty_rgs.len();
        let mut falsified = vec![false; nzones];
        for c in conjuncts {
            if let Some(ref proof) = c.falsify_proof
                && let Ok(mask) = EvidenceEvaluator::eval_compiled_proof_in_memory(
                    proof,
                    &bounds,
                    |input, agg, stat_dtype| {
                        let Some(path) = FieldMaskOps::pure_field_path(input) else {
                            return Ok(None);
                        };
                        let Some(zones) = path_stats.get(&path) else {
                            return Ok(None);
                        };
                        ZoneStats::bind_stat_array(zones, &bounds, input.dtype(), agg, stat_dtype)
                    },
                    &mut exec_ctx,
                )
            {
                for (z, slot) in falsified
                    .iter_mut()
                    .enumerate()
                    .take(nzones.min(mask.len()))
                {
                    if mask.value(z) {
                        *slot = true;
                    }
                }
            }
        }

        let surviving = non_empty_rgs
            .into_iter()
            .enumerate()
            .filter_map(|(z, rg_idx)| (!falsified[z]).then_some(rg_idx))
            .collect();
        Ok(surviving)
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
        key_col: FieldId,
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
        key_col: FieldId,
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
        let Some(request) = KeySpanRequest::new(root, key_col) else {
            return Ok(Vec::new());
        };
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
        let mut zones = FileZones::default();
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
                    zones.zones.push(FileZone {
                        row_count: len,
                        stats,
                        sorted_descending: None,
                    });
                }
            } else {
                zones.zones.push(FileZone {
                    row_count: rows,
                    stats: stats.clone(),
                    sorted_descending: None,
                });
            }
        }
        let answers = zones.answer(request.questions(), &dtype)?;
        let mut ctx = session.create_execution_ctx();
        Ok(request
            .resolve(&answers, plan_rows, order, &mut ctx)?
            .unwrap_or_default())
    }
}
