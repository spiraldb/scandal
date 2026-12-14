//! File-level statistics and native per-column zone maps for Vortex scans.

use std::iter;
use std::ops::Range;
use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_error::VortexResult;
use vortex_file::Footer;
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::struct_::Struct;
use vortex_layout::layouts::zoned::Zoned;
use vortex_session::VortexSession;

use scandal::compile::evidence::{CompiledProof, ZoneFacts};
use scandal::compile::{CompiledConjunct, EvidenceEvaluator, ZoneStats};
use scandal::io::ObjectId;
use scandal::plan::{FieldId, FieldMaskOps, IoCx, RowSet, ZoneBounds, ZoneSource};

use crate::registry::DecodedZoneStatsCache;

use super::extract::{build_prebuilt_stat_columns, extract_zone_stats_from_struct};
use super::source::VortexFileZoneSource;
use super::{decode_flat_stats_handle, resolve_preloaded_or_fetch_segment};

/// Sans-IO file-level and per-zone `ZonedLayout` statistics pruner for Vortex scans.
pub struct VortexZonePruner;

/// Surviving file-relative windows and their cardinality, computed together.
#[derive(Default)]
pub(crate) struct PrunedWindows {
    pub(crate) windows: Vec<Range<u64>>,
    pub(crate) rows: u64,
}

impl PrunedWindows {
    pub(crate) fn all(rows: u64) -> Self {
        Self {
            windows: iter::once(0..rows).collect(),
            rows,
        }
    }
}

impl VortexZonePruner {
    /// Evaluates `conjuncts` against `Footer::statistics()` (Tier 1, 0 I/O) and per-column
    /// `ZonedLayout` zone maps (Tier 2, fetched on demand unless already resident),
    /// returning contiguous surviving row windows in `0..full_rows`.
    pub async fn prune_windows(
        footer: &Footer,
        conjuncts: &[CompiledConjunct],
        preloaded: &FxHashMap<u32, BufferHandle>,
        object_id: ObjectId,
        session: &VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Vec<Range<u64>>> {
        Self::prune_windows_cached(footer, conjuncts, preloaded, None, object_id, session, io).await
    }

    /// Reject windows from cached or newly acquired facts. Skip satisfaction
    /// proofs when the caller only consumes candidate rows.
    pub async fn prune_windows_cached(
        footer: &Footer,
        conjuncts: &[CompiledConjunct],
        preloaded: &FxHashMap<u32, BufferHandle>,
        zone_cache: Option<&DecodedZoneStatsCache>,
        object_id: ObjectId,
        session: &VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Vec<Range<u64>>> {
        Self::prune_for_scan(
            footer, conjuncts, preloaded, zone_cache, object_id, session, io,
        )
        .await
        .map(|pruned| pruned.windows)
    }

    /// Preserve the count with the windows so the driver never has to
    /// traverse the runs to attribute open-time pruning.
    pub(crate) async fn prune_for_scan(
        footer: &Footer,
        conjuncts: &[CompiledConjunct],
        preloaded: &FxHashMap<u32, BufferHandle>,
        zone_cache: Option<&DecodedZoneStatsCache>,
        object_id: ObjectId,
        session: &VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<PrunedWindows> {
        Self::evaluate::<false>(
            footer, conjuncts, preloaded, zone_cache, object_id, session, io,
        )
        .await
        .map(|(pruned, _)| pruned)
    }

    /// Evaluates `conjuncts` using an optional [`DecodedZoneStatsCache`] (populating it on miss),
    /// returning `(surviving_windows, satisfiable_cols)`.
    pub async fn prune_windows_with_satisfiable_cols(
        footer: &Footer,
        conjuncts: &[CompiledConjunct],
        preloaded: &FxHashMap<u32, BufferHandle>,
        zone_cache: Option<&DecodedZoneStatsCache>,
        object_id: ObjectId,
        session: &VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Vec<Range<u64>>, FxHashSet<FieldId>)> {
        Self::evaluate::<true>(
            footer, conjuncts, preloaded, zone_cache, object_id, session, io,
        )
        .await
        .map(|(pruned, satisfiable)| (pruned.windows, satisfiable))
    }

    async fn evaluate<const SATISFACTION: bool>(
        footer: &Footer,
        conjuncts: &[CompiledConjunct],
        preloaded: &FxHashMap<u32, BufferHandle>,
        zone_cache: Option<&DecodedZoneStatsCache>,
        object_id: ObjectId,
        session: &VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(PrunedWindows, FxHashSet<FieldId>)> {
        let root_layout = footer.layout();
        let full_rows = root_layout.row_count();
        if full_rows == 0 {
            return Ok(Default::default());
        }
        if conjuncts.is_empty()
            || !conjuncts
                .iter()
                .any(|c| c.falsify_proof.is_some() || c.satisfy_proof.is_some())
        {
            return Ok((PrunedWindows::all(full_rows), FxHashSet::default()));
        }

        // The footer can reject the whole file before we request a single zone map.
        if let Some(file_stats) = footer.statistics() {
            let file_source = VortexFileZoneSource::new(
                full_rows,
                Some(Arc::new(file_stats.clone())),
                root_layout.dtype().clone(),
            );
            let file_bounds = file_source.zone_bounds();
            let proofs: Vec<_> = conjuncts
                .iter()
                .filter_map(|c| c.falsify_proof.clone())
                .collect();
            let session = session.clone();
            let rejected = io
                .compute(move |_| {
                    let mut ctx = session.create_execution_ctx();
                    Ok(proofs.iter().any(|proof| {
                        EvidenceEvaluator::eval_compiled_proof_in_memory(
                            proof,
                            &file_bounds,
                            |input, agg, dtype| file_source.bind_zone_stat_sync(input, agg, dtype),
                            &mut ctx,
                        )
                        .is_ok_and(|mask| !mask.is_empty() && mask.value(0))
                    }))
                })
                .await?;
            if rejected {
                return Ok(Default::default());
            }
        }

        let mut maps = FileZoneMaps {
            footer,
            preloaded,
            zone_cache,
            object_id,
            session,
            inputs: Vec::new(),
        };
        let mut live = RowSet::from_range(0..full_rows);
        for conjunct in conjuncts {
            if let Some(proof) = &conjunct.falsify_proof {
                live = maps
                    .evaluate(proof, io, move |rejected| match rejected {
                        Some(rows) => live.difference(&rows),
                        None => live,
                    })
                    .await?;
                if live.is_empty() {
                    return Ok(Default::default());
                }
            }
        }

        // A zone proven true may have been eliminated by another conjunct
        // with different cuts. Only attribute satisfaction on surviving rows.
        let mut satisfiable = FxHashSet::default();
        if SATISFACTION {
            for conjunct in conjuncts {
                if let Some(proof) = &conjunct.satisfy_proof
                    && {
                        let live = live.clone();
                        maps.evaluate(proof, io, move |proven| {
                            proven.is_some_and(|rows| !live.intersect(&rows).is_empty())
                        })
                        .await?
                    }
                {
                    match conjunct.filter_cols.indices() {
                        Some(ids) => satisfiable.extend(ids.iter().copied()),
                        None => {
                            let fields = root_layout.dtype().as_struct_fields_opt();
                            satisfiable.extend((0..fields.map_or(1, |f| f.nfields())).map(FieldId));
                        }
                    }
                }
            }
        }
        let pruned = io
            .compute(move |_| {
                Ok(PrunedWindows {
                    rows: live.len(),
                    windows: live.to_runs_vec(),
                })
            })
            .await?;
        Ok((pruned, satisfiable))
    }
}

/// One open of one file. Share physical facts, including misses, between
/// proofs in this open. Never cache a result of evaluating a predicate.
struct FileZoneMaps<'a> {
    footer: &'a Footer,
    preloaded: &'a FxHashMap<u32, BufferHandle>,
    zone_cache: Option<&'a DecodedZoneStatsCache>,
    object_id: ObjectId,
    session: &'a VortexSession,
    inputs: Vec<(BoundExpression, Option<Arc<ZoneFacts>>)>,
}

impl FileZoneMaps<'_> {
    async fn evaluate<T: Send + 'static>(
        &mut self,
        proof: &Arc<CompiledProof>,
        io: &mut IoCx<'_>,
        apply: impl FnOnce(Option<RowSet>) -> T + Send + 'static,
    ) -> VortexResult<T> {
        // Acquire only this proof's physical inputs. Core owns refinement,
        // including the loss of precision at another input's boundaries.
        for slot in &*proof.stat_slots {
            if self.inputs.iter().any(|(key, _)| key == &slot.input) {
                continue;
            }
            let facts = self.column(&slot.input, io).await?;
            self.inputs.push((slot.input.clone(), facts));
        }
        let inputs = self.inputs.clone();
        let proof = Arc::clone(proof);
        let rows = self.footer.layout().row_count();
        let session = self.session.clone();
        io.compute(move |_| {
            let result = proof.evaluate_resident(
                rows,
                |input| {
                    Ok(inputs
                        .iter()
                        .find(|(key, _)| key == input)
                        .and_then(|(_, facts)| facts.clone()))
                },
                &mut session.create_execution_ctx(),
            )?;
            Ok(apply(result.map(|proof| proof.rows())))
        })
        .await
    }

    async fn column(
        &self,
        input: &BoundExpression,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let root = self.footer.layout();
        let Some(id) = FieldMaskOps::physical_field(input, root.dtype()) else {
            return Ok(None);
        };
        let field = if input.is_root() {
            Arc::clone(root)
        } else {
            // Only Struct has a validity slot followed by one slot per field.
            if root.as_opt::<Struct>().is_none() {
                return Ok(None);
            }
            let Some(field) = root.slot(id.0 + 1)? else {
                return Ok(None);
            };
            field
        };
        if field.row_count() != root.row_count() || field.dtype() != input.dtype() {
            return Ok(None);
        }
        let Some((bounds, stats)) = self.native_zones(&field, io).await? else {
            return Ok(None);
        };
        let input = input.clone();
        io.compute(move |_| Ok(Some(Arc::new(ZoneFacts::column(bounds, input, stats)?))))
            .await
    }

    /// Each chunk has its own zone boundaries. Keep an unknown range
    /// when a sibling chunk has no zone map.
    async fn native_zones(
        &self,
        layout: &LayoutRef,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Option<(ZoneBounds, Vec<Option<ZoneStats>>)>> {
        let row_count = layout.row_count();
        if let Some(zoned) = layout.as_opt::<Zoned>() {
            let Some(spec) = zoned.zone_maps().first() else {
                return Ok(None);
            };
            let zone_len = u64::try_from(spec.zone_len()).unwrap_or(0);
            let Some(table) = layout.slot(1)? else {
                return Ok(None);
            };
            if zone_len == 0 || table.row_count() != row_count.div_ceil(zone_len) {
                return Ok(None);
            }
            let Some(stats) = self
                .decode_stats(
                    &table,
                    layout.dtype(),
                    spec.aggregate_fns(),
                    zone_len,
                    row_count,
                    io,
                )
                .await?
            else {
                return Ok(None);
            };
            let bounds = ZoneBounds::Fixed {
                rows_per_zone: zone_len,
                row_count,
            };
            return io
                .compute(move |_| Ok(Some((bounds, stats.into_iter().map(Some).collect()))))
                .await;
        }

        let Some(chunked) = layout.as_opt::<Chunked>() else {
            return Ok(None);
        };
        let mut chunks = Vec::new();
        let mut start = 0_u64;
        for idx in 0..chunked.nchildren() {
            let rows = chunked.child_row_count(idx);
            if rows == 0 {
                continue;
            }
            let Some(end) = start.checked_add(rows).filter(|&end| end <= row_count) else {
                return Ok(None);
            };
            let Some(child) = layout.slot(idx)? else {
                return Ok(None);
            };
            if child.row_count() != rows || child.dtype() != layout.dtype() {
                return Ok(None);
            }
            let zones = Box::pin(self.native_zones(&child, io)).await?;
            chunks.push((start..end, zones));
            start = end;
        }
        if start != row_count {
            return Ok(None);
        }
        io.compute(move |_| {
            let mut ranges = Vec::new();
            let mut stats = Vec::new();
            for (chunk, zones) in chunks {
                if let Some((bounds, entries)) = zones {
                    for (z, stat) in entries.into_iter().enumerate() {
                        let Some(range) = bounds.zone_row_range(z) else {
                            return Ok(None);
                        };
                        ranges.push(chunk.start + range.start..chunk.start + range.end);
                        stats.push(stat);
                    }
                } else {
                    ranges.push(chunk);
                    stats.push(None);
                }
            }
            if stats.iter().all(Option::is_none) {
                return Ok(None);
            }
            Ok(Some((ZoneBounds::Ragged(ranges.into()), stats)))
        })
        .await
    }

    async fn decode_stats(
        &self,
        table: &LayoutRef,
        dtype: &DType,
        aggregates: &[AggregateFnRef],
        zone_len: u64,
        rows: u64,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Option<Vec<ZoneStats>>> {
        if table.as_opt::<Flat>().is_some() {
            let Some(&segment) = table.segment_ids().first() else {
                return Ok(None);
            };
            let id = *segment;
            let zones = usize::try_from(table.row_count()).unwrap_or(0);
            let object = self.object_id;
            let cache = self.zone_cache.cloned();
            let handle = if cache
                .as_ref()
                .is_some_and(|c| c.contains_for_object(object, id))
            {
                None
            } else {
                resolve_preloaded_or_fetch_segment(
                    id,
                    self.preloaded,
                    self.footer.segment_map(),
                    object,
                    io,
                )
                .await?
            };
            let table = table.clone();
            let dtype = dtype.clone();
            let aggregates = aggregates.to_vec();
            let session = self.session.clone();
            return io
                .compute(move |_| {
                    let mut ctx = session.create_execution_ctx();
                    if let Some(cache) = &cache
                        && cache.contains_for_object(object, id)
                    {
                        let stats = cache.get_or_extract_for_object(object, id, |table| {
                            extract_zone_stats_from_struct(table, &dtype, &aggregates, &mut ctx)
                        })?;
                        return Ok((stats.len() == zones).then(|| stats.to_vec()));
                    }
                    let (Some(handle), Some(flat)) = (handle, table.as_opt::<Flat>()) else {
                        return Ok(None);
                    };
                    let st = decode_flat_stats_handle(&table, flat, handle, &session)?;
                    let stats = extract_zone_stats_from_struct(&st, &dtype, &aggregates, &mut ctx)?;
                    if stats.len() != zones {
                        return Ok(None);
                    }
                    if let Some(cache) = cache {
                        let prebuilt = build_prebuilt_stat_columns(&stats, &dtype, zone_len, rows);
                        cache.insert_with_prebuilt_for_object(
                            object,
                            id,
                            st,
                            Arc::from(stats.as_slice()),
                            Arc::new(prebuilt),
                        );
                    }
                    Ok(Some(stats))
                })
                .await;
        }

        let Some(chunked) = table.as_opt::<Chunked>() else {
            return Ok(None);
        };
        let mut stats = Vec::new();
        let mut remaining = rows;
        for idx in 0..chunked.nchildren() {
            let Some(child) = table.slot(idx)? else {
                return Ok(None);
            };
            if child.row_count() != chunked.child_row_count(idx) {
                return Ok(None);
            }
            let covered = child.row_count().saturating_mul(zone_len).min(remaining);
            let Some(sub) =
                Box::pin(self.decode_stats(&child, dtype, aggregates, zone_len, covered, io))
                    .await?
            else {
                return Ok(None);
            };
            stats.push(sub);
            remaining -= covered;
        }
        let expected = usize::try_from(table.row_count()).ok();
        io.compute(move |_| {
            let stats: Vec<_> = stats.into_iter().flatten().collect();
            Ok((expected == Some(stats.len())).then_some(stats))
        })
        .await
    }
}
