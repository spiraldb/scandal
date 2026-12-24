//! File-level statistics and native per-column zone maps for Vortex scans.

use std::ops::Range;
use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};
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

use super::parts::{ZonePart, resolve_zone_parts};
use super::read::{TableInput, TableRead};
use super::source::VortexFileZoneSource;

use scandal::format::{OpeningEvidence, PrunedWindows, ZoneDemand, ZoneInputs};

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
        parts.iter().any(|part| part.table.supports(agg))
    }

    fn for_aggregate(
        mut parts: Self::Descriptor,
        agg: &AggregateFnRef,
    ) -> Option<Self::Descriptor> {
        parts.retain(|part| part.table.supports(agg));
        (!parts.is_empty()).then_some(parts)
    }

    fn cold_object(&self) -> Option<ObjectId> {
        Some(self.object_id)
    }

    fn cold_evidence_bytes(&self, parts: &Self::Descriptor) -> Option<usize> {
        let segment_map = self.footer.segment_map();
        let mut total = 0usize;
        for part in parts {
            if part.resident {
                continue;
            }
            if let Some(flat) = part.table.layout.as_opt::<Flat>()
                && let Some(spec) = segment_map.get(*flat.segment_id() as usize)
            {
                total = total.saturating_add(usize::try_from(spec.length).unwrap_or(usize::MAX));
            }
        }
        (total > 0).then_some(total)
    }

    fn estimated_payload_bytes(&self, io: &IoContext<'_>) -> Option<u64> {
        io.scheduler().object_len(self.object_id).or_else(|| {
            let sum: u64 = self
                .footer
                .segment_map()
                .iter()
                .map(|spec| u64::from(spec.length))
                .sum();
            (sum > 0).then_some(sum)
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
        resolve_zone_parts(
            demand,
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

impl StatsTable {
    fn supports(&self, agg: &AggregateFnRef) -> bool {
        // Extrema can come from current, bounded or legacy zone tables.
        // Other requests can be synthesized (e.g. all-null from null counts).
        let Some(stat @ (Stat::Min | Stat::Max)) = Stat::from_aggregate_fn(agg) else {
            return true;
        };
        let Some(fields) = self.layout.dtype().as_struct_fields_opt() else {
            return false;
        };
        fields.find(stat.name()).is_some()
            || fields.find(agg.to_string()).is_some()
            || self.aggregates.iter().any(|stored| {
                !matches!(stored.can_satisfy(agg), AggregateFnSatisfaction::No)
                    && fields.find(stored.to_string()).is_some()
            })
            || super::extract::bounded_field(fields, &self.aggregates, stat).is_some()
    }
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
        let Some(flat) = part.layout.as_opt::<Flat>() else {
            return Ok(None);
        };
        let id = *flat.segment_id();
        if let Some(hit) = self
            .zone_cache
            .and_then(|cache| cache.table(self.object_id, id))
        {
            if hit.raw.len() as u64 == part.layout.row_count()
                && hit
                    .columns
                    .matches(dtype, part.zone_len, part.rows, &part.aggregates)
            {
                return Ok(Some(hit));
            }
            return Ok(None);
        }
        let input = self.preloaded.get(&id).cloned().map(TableInput::Encoded);
        TableRead {
            object: self.object_id,
            id,
            cache: self.zone_cache.cloned(),
            session: self.session.clone(),
            layout: part.layout.clone(),
            dtype: dtype.clone(),
            aggregates: Arc::clone(&part.aggregates),
            zone_len: part.zone_len,
            rows: part.rows,
        }
        .stage(input, self.footer.segment_map(), false, io, |table| {
            Ok(table.map(|table| table as Arc<dyn ZoneTable>))
        })
        .await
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
