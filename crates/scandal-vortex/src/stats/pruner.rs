//! File-level statistics and native per-column zone maps for Vortex scans.

use std::ops::Range;
use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::{AggregateFnRef, AggregateFnSatisfaction};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::stats::Stat;
use vortex_error::VortexResult;
use vortex_file::Footer;
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::struct_::Struct;
use vortex_layout::layouts::zoned::Zoned;
use vortex_session::VortexSession;

use scandal::compile::CompiledConjunct;
use scandal::compile::evidence::{ProofColumn, ZoneTable};
use scandal::io::ObjectId;
use scandal::plan::{BoundFieldExt, FieldOrdinal, IoContext, ZoneSource};

use crate::registry::{DecodedZoneStatsCache, VortexSharedState};

use super::source::VortexFileZoneSource;
use super::{decode_flat_stats_handle, resolve_preloaded_or_fetch_segment};
use crate::registry::DecodedTable;

use scandal::format::{OpeningEvidence, PrunedWindows, ZoneDemand, ZoneInputs, ZonePart};

/// Resolve physical statistics in their native chunk and zone coordinates.
pub(crate) struct FileZoneMaps<'a> {
    pub(crate) footer: &'a Footer,
    pub(crate) state: Option<&'a VortexSharedState>,
    pub(crate) preloaded: &'a FxHashMap<u32, BufferHandle>,
    pub(crate) zone_cache: Option<&'a DecodedZoneStatsCache>,
    pub(crate) object_id: ObjectId,
    pub(crate) session: &'a VortexSession,
}

impl FileZoneMaps<'_> {
    pub(crate) fn slot(&self, layout: &LayoutRef, index: usize) -> VortexResult<Option<LayoutRef>> {
        match self.state {
            Some(state) => state.get_or_try_slot(layout, index),
            None => layout.slot(index),
        }
    }

    pub(crate) fn evidence(&self) -> OpeningEvidence<'_, Self> {
        let root = self.footer.layout();
        let whole = self.footer.statistics().map(|stats| {
            Arc::new(VortexFileZoneSource::new(
                root.row_count(),
                Some(Arc::new(stats.clone())),
                root.dtype().clone(),
            )) as Arc<dyn ZoneSource>
        });
        OpeningEvidence::new(root.row_count(), root.dtype(), whole, self, self.session)
    }

    /// Returns `true` when every `ZonedLayout` statistics table referenced by any
    /// `falsify_proof` or `satisfy_proof` in `conjuncts` is already resident (in
    /// `preloaded` or `zone_cache`), guaranteeing 0-I/O satisfaction checks.
    pub(crate) fn all_proof_inputs_resident(
        &self,
        conjuncts: &[CompiledConjunct],
    ) -> VortexResult<bool> {
        for c in conjuncts {
            for proof in [&c.falsify_proof, &c.satisfy_proof].into_iter().flatten() {
                for slot in proof.stat_slots.iter() {
                    if let Some(parts) = self.describe(&slot.input)?
                        && !Self::resident(&parts)
                    {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    }
}

impl ZoneInputs for FileZoneMaps<'_> {
    type Descriptor = Vec<ZonePart<StatsTable>>;

    fn describe(&self, input: &BoundExpression) -> VortexResult<Option<Self::Descriptor>> {
        let root = self.footer.layout();
        let Some(id) = input.physical_field(root.dtype()) else {
            return Ok(None);
        };
        let field = if input.is_root() {
            Arc::clone(root)
        } else {
            // Only Struct has a validity slot followed by one slot per field.
            if root.dtype().is_nullable() || root.as_opt::<Struct>().is_none() {
                return Ok(None);
            }
            let Some(field) = self.slot(root, id.0 + 1)? else {
                return Ok(None);
            };
            field
        };
        if field.row_count() != root.row_count() || field.dtype() != input.dtype() {
            return Ok(None);
        }
        let mut parts = Vec::new();
        self.describe_layout(&field, 0, &mut parts)?;
        Ok((!parts.is_empty()).then_some(parts))
    }

    fn resident(parts: &Self::Descriptor) -> bool {
        parts.iter().all(|part| part.resident)
    }

    fn has_resident_parts(&self, parts: &Self::Descriptor) -> bool {
        parts.iter().any(|part| part.resident)
    }

    fn supports(parts: &Self::Descriptor, agg: &AggregateFnRef) -> bool {
        // Extrema can come from current, bounded or legacy zone tables.
        // Other requests can be synthesized (e.g. all-null from null counts).
        let Some(stat @ (Stat::Min | Stat::Max)) = Stat::from_aggregate_fn(agg) else {
            return true;
        };
        parts.iter().any(|part| {
            let table = &part.table;
            let Some(fields) = table.layout.dtype().as_struct_fields_opt() else {
                return false;
            };
            fields.find(stat.name()).is_some()
                || fields.find(agg.to_string()).is_some()
                || table.aggregates.iter().any(|stored| {
                    !matches!(stored.can_satisfy(agg), AggregateFnSatisfaction::No)
                        && fields.find(stored.to_string()).is_some()
                })
                || super::extract::bounded_field(fields, &table.aggregates, stat).is_some()
        })
    }

    async fn column(
        &self,
        input: &BoundExpression,
        parts: &Self::Descriptor,
        demand: &ZoneDemand<'_>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Option<ProofColumn>> {
        let root = self.footer.layout();
        let dtype = input.dtype();
        demand
            .resolve(
                root.row_count(),
                input,
                parts,
                io,
                |part, scope| async move {
                    let mut session = scope.session();
                    let mut io = IoContext::new(&scope, &mut session);
                    self.decode_table(part, dtype, &mut io).await
                },
            )
            .await
    }
}

pub(crate) struct StatsTable {
    layout: LayoutRef,
    aggregates: Arc<[AggregateFnRef]>,
    zone_len: u64,
    rows: u64,
}

impl FileZoneMaps<'_> {
    // A chunk without statistics contributes an unknown gap. No request is
    // issued while walking either the data layout or the statistics layout.
    fn describe_layout(
        &self,
        layout: &LayoutRef,
        base: u64,
        parts: &mut Vec<ZonePart<StatsTable>>,
    ) -> VortexResult<()> {
        if let Some(zoned) = layout.as_opt::<Zoned>() {
            let Some(spec) = zoned.zone_maps().first() else {
                return Ok(());
            };
            let zone_len = u64::try_from(spec.zone_len()).unwrap_or(0);
            let Some(table) = self.slot(layout, 1)? else {
                return Ok(());
            };
            if zone_len != 0 && table.row_count() == layout.row_count().div_ceil(zone_len) {
                self.describe_table(
                    &table,
                    base..base + layout.row_count(),
                    zone_len,
                    spec.aggregate_fns(),
                    parts,
                )?;
            }
        } else if let Some(chunks) = layout.as_opt::<Chunked>() {
            let mut pos = 0;
            for idx in 0..chunks.nchildren() {
                let rows = chunks.child_row_count(idx);
                if rows > layout.row_count() - pos {
                    break;
                }
                if rows != 0
                    && let Some(child) = self.slot(layout, idx)?
                    && child.row_count() == rows
                    && child.dtype() == layout.dtype()
                {
                    self.describe_layout(&child, base + pos, parts)?;
                }
                pos += rows;
            }
        }
        Ok(())
    }

    fn describe_table(
        &self,
        table: &LayoutRef,
        span: Range<u64>,
        zone_len: u64,
        aggregates: &Arc<[AggregateFnRef]>,
        parts: &mut Vec<ZonePart<StatsTable>>,
    ) -> VortexResult<()> {
        if let Some(flat) = table.as_opt::<Flat>() {
            let id = *flat.segment_id();
            let resident = self.preloaded.contains_key(&id)
                || self
                    .zone_cache
                    .is_some_and(|cache| cache.contains_for_object(self.object_id, id));
            parts.push(ZonePart {
                resident,
                zone_rows: zone_len,
                table: StatsTable {
                    layout: table.clone(),
                    aggregates: Arc::clone(aggregates),
                    zone_len,
                    rows: span.end - span.start,
                },
                rows: span,
            });
        } else if let Some(chunks) = table.as_opt::<Chunked>() {
            let mut pos = span.start;
            for idx in 0..chunks.nchildren() {
                let count = chunks.child_row_count(idx);
                let end = pos
                    .saturating_add(count.saturating_mul(zone_len))
                    .min(span.end);
                if pos < end
                    && let Some(child) = self.slot(table, idx)?
                    && child.row_count() == count
                {
                    self.describe_table(&child, pos..end, zone_len, aggregates, parts)?;
                }
                pos = end;
            }
        }
        Ok(())
    }

    async fn decode_table(
        &self,
        part: &StatsTable,
        dtype: &DType,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Option<Arc<dyn ZoneTable>>> {
        let table = &part.layout;
        let aggregates = Arc::clone(&part.aggregates);
        let zone_len = part.zone_len;
        let rows = part.rows;
        if let Some(flat) = table.as_opt::<Flat>() {
            let id = *flat.segment_id();
            let zones = usize::try_from(table.row_count()).unwrap_or(0);
            let object = self.object_id;
            let cache = self.zone_cache.cloned();
            if let Some(hit) = cache.as_ref().and_then(|c| c.table(object, id))
                && hit.raw.len() == zones
                && hit.columns.matches(dtype, zone_len, rows, &aggregates)
            {
                return Ok(Some(hit));
            }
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
            let session = self.session.clone();
            return io
                .compute(move |_| {
                    let mut ctx = session.create_execution_ctx();
                    let decoded = if let Some(hit) =
                        cache.as_ref().and_then(|c| c.table(object, id))
                    {
                        hit
                    } else {
                        let (Some(handle), Some(flat)) = (handle, table.as_opt::<Flat>()) else {
                            return Ok(None);
                        };
                        let raw = decode_flat_stats_handle(&table, flat, handle, &session)?;
                        let Some(decoded) = DecodedTable::new(
                            raw,
                            &dtype,
                            zone_len,
                            rows,
                            Arc::clone(&aggregates),
                            &mut ctx,
                        )?
                        else {
                            return Ok(None);
                        };
                        match cache {
                            Some(cache) => cache.insert(object, id, decoded),
                            None => Arc::new(decoded),
                        }
                    };
                    if decoded.raw.len() != zones
                        || !decoded.columns.matches(&dtype, zone_len, rows, &aggregates)
                    {
                        return Ok(None);
                    }
                    Ok(Some(decoded as Arc<dyn ZoneTable>))
                })
                .await;
        }

        Ok(None)
    }
}

/// Sans-IO file-level and per-zone `ZonedLayout` statistics pruner for Vortex scans.
pub struct VortexZonePruner;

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
        io: &mut IoContext<'_>,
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
        io: &mut IoContext<'_>,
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
        io: &mut IoContext<'_>,
    ) -> VortexResult<PrunedWindows> {
        FileZoneMaps {
            state: None,
            footer,
            preloaded,
            zone_cache,
            object_id,
            session,
        }
        .evidence()
        .evaluate::<false>(conjuncts, io)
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
        io: &mut IoContext<'_>,
    ) -> VortexResult<(Vec<Range<u64>>, FxHashSet<FieldOrdinal>)> {
        FileZoneMaps {
            state: None,
            footer,
            preloaded,
            zone_cache,
            object_id,
            session,
        }
        .evidence()
        .evaluate::<true>(conjuncts, io)
        .await
        .map(|(pruned, satisfiable)| (pruned.windows, satisfiable))
    }
}
