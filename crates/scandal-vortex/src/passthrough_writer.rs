//! Compact sorted runs into one Vortex file. Copy independent segments from
//! disjoint zones, remapping encoding IDs. Decode any shared inputs that cannot
//! be spliced. Compress overlapping batches directly into the output segment
//! sequence, then finalize zone summaries and the footer once.

mod blocks;

use crate::splits::unwrap_aux_wrappers;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::Arc;

use flatbuffers::{FlatBufferBuilder, WIPOffset};
use vortex_array::aggregate_fn::fns::bounded_max::{BoundedMax, BoundedMaxOptions};
use vortex_array::aggregate_fn::fns::bounded_min::{BoundedMin, BoundedMinOptions};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::{
    AggregateFnRef, AggregateFnVTableExt, EmptyOptions, NumericalAggregateOpts,
};
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{Dict as DictEnc, DictArray, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::dtype::{DType, FieldName, Nullability, StructFields};
use vortex_array::flatbuffers::array as fba;
use vortex_array::memory::BufferAllocatorRef;
use vortex_array::scalar::Scalar;
use vortex_array::serde::SerializeOptions;
use vortex_array::validity::Validity;
use vortex_array::{
    ArrayContext, ArrayRef, Canonical, IntoArray, MaskFuture, VortexSessionExecute,
};
use vortex_buffer::{Alignment, ByteBuffer, ByteBufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_file::{FileStatistics, Footer, MAGIC_BYTES, SegmentSpec};
use vortex_io::VortexWrite;
use vortex_layout::layouts::chunked::{Chunked, ChunkedLayout};
use vortex_layout::layouts::dict::Dict;
use vortex_layout::layouts::file_stats::{
    AggregateStat, AggregateStats, try_postorder_stats_layout,
};
use vortex_layout::layouts::flat::{Flat, FlatLayout};
use vortex_layout::layouts::struct_::{Struct, StructLayout};
use vortex_layout::layouts::table::TableStrategy;
use vortex_layout::layouts::zoned::{Zoned, ZonedLayout};
use vortex_layout::segments::SegmentId;
use vortex_layout::{LayoutChildType, LayoutContext, LayoutRef, layout_children};
use vortex_session::VortexSession;
use vortex_session::registry::ReadContext;

use scandal::host::HostIoDriver;
use scandal::io::{ByteRead, FetchPriority, IoScheduler, ReadBatchBuilder, ReadBatchStep};
use scandal::kernel::ZoneGallop;
use scandal::operator::merge::{Merge, MergeKey, MergeProgress, MergeStats};

use crate::VortexRun;

/// Default zone length (`8,192` rows) matching upstream `WriteStrategyBuilder`.
const DEFAULT_ZONE_BLOCK_ROWS: usize = 8_192;

/// Default variable-length bounded min/max truncation width (`64` bytes) matching upstream `ZonedLayout`.
const DEFAULT_BOUNDED_STAT_BYTES: usize = 64;

/// Drain at piece boundaries so the next piece starts with less than this much staged data.
const STAGING_BYTES: usize = 64 * 1024;

/// Telemetry recorded by [`VortexPassthroughWriter`] during LSM compaction.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct PassthroughWriteStats {
    /// Number of disjoint `MergeProgress::PassthroughZone` windows copied verbatim without decode/re-encode.
    pub passthrough_zones: usize,
    /// Total rows emitted via zero-recompression passthrough zones.
    pub passthrough_rows: u64,
    /// Total raw compressed segment bytes copied verbatim from input SSTs into the output `.vortex` file.
    pub passthrough_bytes_copied: u64,
    /// Number of overlapping `MergeProgress::Batch` windows compressed.
    pub recompressed_batches: usize,
    /// Total rows compressed across overlapping batches.
    pub recompressed_rows: u64,
    /// Total bytes written to the output `.vortex` file (header + segments + footer + postscript + EOF).
    pub output_bytes: u64,
}

/// Completed output summary returned by [`VortexPassthroughWriter::compact`] and [`VortexPassthroughWriter::finish`].
#[derive(Clone, Debug)]
pub struct PassthroughWriteResult {
    /// Serialized `Footer` of the newly written compacted `.vortex` file.
    pub footer: Footer,
    ///Passthrough vs recompression write telemetry.
    pub write_stats: PassthroughWriteStats,
    /// Underlying `MergeStats` from `Merge`.
    pub merge_stats: MergeStats,
}

/// One contiguous piece of a column's output stream together with its exact zone-summary partials.
#[derive(Clone, Debug)]
struct ColumnPiece {
    layout: LayoutRef,
    /// Sub-zone summary pieces whose row counts sum to `layout.row_count()`, or `None` when stats
    /// are unavailable for this column.
    zones: Option<Vec<ZoneSummaryPiece>>,
}

#[derive(Clone, Debug)]
struct ZoneSummaryPiece {
    row_count: u64,
    /// One partial `Scalar` per `AggregateFnRef` in `ColumnZoneBuilder::agg_fns` (`None` = unknown/skip).
    partials: Vec<Option<vortex_array::scalar::Scalar>>,
}

/// Accumulates per-column data chunks + per-zone statistics across both zero-decode passthrough
/// zones (sliced directly from the source SST's `ZonedLayout` auxiliary stats table!) and newly
/// compressed batches.
struct ColumnZoneBuilder {
    col_dtype: DType,
    zone_len: usize,
    agg_fns: Arc<[AggregateFnRef]>,
    state_dtypes: Vec<DType>,
    non_nullable_partial: Vec<bool>,
}

type FinishedZoneTable = (ArrayRef, NonZeroUsize, Arc<[AggregateFnRef]>);

impl ColumnZoneBuilder {
    fn new(col_dtype: DType, zone_len: usize) -> Self {
        let candidates = default_zoned_aggregate_fns(&col_dtype);
        let mut kept_fns = Vec::with_capacity(candidates.len());
        let mut state_dtypes = Vec::with_capacity(candidates.len());
        let mut non_nullable_partial = Vec::with_capacity(candidates.len());
        for af in candidates.iter() {
            if let Ok(acc) = af.accumulator(&col_dtype)
                && let Ok(sc) = acc.partial_scalar()
            {
                kept_fns.push(af.clone());
                non_nullable_partial.push(!sc.dtype().is_nullable());
                state_dtypes.push(sc.dtype().as_nullable());
            }
        }
        Self {
            col_dtype,
            zone_len: zone_len.max(1),
            agg_fns: kept_fns.into(),
            state_dtypes,
            non_nullable_partial,
        }
    }

    fn is_supported(&self) -> bool {
        !self.agg_fns.is_empty()
    }

    /// Extracts exact partial scalars for `[row_range.start .. row_range.end)` directly from the
    /// source SST's `ZonedLayout` stats segment (supporting both top-level `ZonedLayout` and
    /// `ChunkedLayout` of per-group `ZonedLayout` children from prior L1->L2 compactions!) with
    /// `0` data decode!
    #[expect(clippy::too_many_arguments)]
    fn extract_from_source_zoned(
        &self,
        source_idx: usize,
        src: &VortexRun,
        source_field_layout: &LayoutRef,
        row_range: &Range<u64>,
        seg_buffers: &rustc_hash::FxHashMap<u32, BufferHandle>,
        decoded_zone_tables: &mut rustc_hash::FxHashMap<(usize, u32), Option<StructArray>>,
        session: &VortexSession,
    ) -> VortexResult<Option<Vec<ZoneSummaryPiece>>> {
        if !self.is_supported() {
            return Ok(None);
        }
        if row_range.is_empty() {
            return Ok(Some(Vec::new()));
        }
        if let Some(zoned) = source_field_layout.as_opt::<Zoned>() {
            let src_zone_len = zoned
                .zone_maps()
                .first()
                .and_then(|zm| u64::try_from(zm.zone_len()).ok())
                .unwrap_or(0);
            if src_zone_len == 0 || !row_range.start.is_multiple_of(src_zone_len) {
                return Ok(None);
            }
            let full_rows = source_field_layout.row_count();
            if row_range.end < full_rows && !row_range.end.is_multiple_of(src_zone_len) {
                return Ok(None);
            }
            // Match the declared partial states, including options such as
            // max_bytes. An absent aggregate cannot invalidate its siblings.
            let Some(spec) = zoned.zone_maps().first() else {
                return Ok(None);
            };
            let Some(stats_layout) = source_field_layout.slot(1)? else {
                return Ok(None);
            };
            let Some(flat) = stats_layout.as_opt::<Flat>() else {
                return Ok(None);
            };
            let seg_id = *flat.segment_id();
            let mut ctx = session.create_execution_ctx();
            let stats_struct = if let Some(cached) = decoded_zone_tables.get(&(source_idx, seg_id))
            {
                let Some(st) = cached else {
                    return Ok(None);
                };
                st.clone()
            } else {
                let raw_handle = seg_buffers
                    .get(&seg_id)
                    .cloned()
                    .or_else(|| src.preloaded_segment(seg_id));
                let Some(buf) = raw_handle else {
                    return Ok(None);
                };
                let decoded =
                    crate::stats::decode_flat_stats_handle(&stats_layout, flat, buf, session)?;
                let valid = decoded.all_valid(&mut ctx)?;
                if valid {
                    decoded_zone_tables.insert((source_idx, seg_id), Some(decoded.clone()));
                    decoded
                } else {
                    decoded_zone_tables.insert((source_idx, seg_id), None);
                    return Ok(None);
                }
            };
            let nzones = stats_struct.len();
            if nzones as u64 != full_rows.div_ceil(src_zone_len) {
                return Ok(None);
            }
            let mut probes: Vec<_> = self
                .agg_fns
                .iter()
                .zip(&self.state_dtypes)
                .map(|(af, dtype)| {
                    if !spec.aggregate_fns().contains(af) {
                        return None;
                    }
                    stats_struct
                        .unmasked_field_by_name_opt(af.to_string())
                        .filter(|field| field.dtype().eq_ignore_nullability(dtype))
                        .map(|field| field.repeated_probe())
                })
                .collect();
            if probes.iter().all(Option::is_none) {
                return Ok(None);
            }

            let z_start = usize::try_from(row_range.start / src_zone_len).unwrap_or(0);
            let z_end = usize::try_from(row_range.end.div_ceil(src_zone_len)).unwrap_or(0);
            if z_end > nzones {
                return Ok(None);
            }

            let mut out = Vec::with_capacity(z_end.saturating_sub(z_start));
            for z in z_start..z_end {
                let z_lo = (z as u64) * src_zone_len;
                let z_hi = (z_lo + src_zone_len).min(full_rows).min(row_range.end);
                let piece_rows = z_hi.saturating_sub(z_lo.max(row_range.start));
                if piece_rows == 0 {
                    continue;
                }
                let mut partials = Vec::with_capacity(self.agg_fns.len());
                for (agg_i, probe_opt) in probes.iter_mut().enumerate() {
                    if let Some(probe) = probe_opt {
                        let sc = probe.execute_scalar(z, &mut ctx)?;
                        if self.non_nullable_partial[agg_i] && sc.is_null() {
                            partials.push(None);
                        } else {
                            partials.push(Some(sc.cast(&self.state_dtypes[agg_i])?));
                        }
                    } else {
                        partials.push(None);
                    }
                }
                out.push(ZoneSummaryPiece {
                    row_count: piece_rows,
                    partials,
                });
            }
            return Ok(Some(out));
        }

        if let Some(chunked) = source_field_layout.as_opt::<Chunked>() {
            let mut out = Vec::new();
            for (idx, sub_range) in overlapping_chunks(chunked, row_range) {
                let Some(child) = chunked.slot(idx)? else {
                    return Ok(None);
                };
                let Some(sub_pieces) = self.extract_from_source_zoned(
                    source_idx,
                    src,
                    &child,
                    &sub_range,
                    seg_buffers,
                    decoded_zone_tables,
                    session,
                )?
                else {
                    return Ok(None);
                };
                out.extend(sub_pieces);
            }
            return Ok(Some(out));
        }

        Ok(None)
    }

    /// Computes zone-aligned partial scalars over a newly merged `ArrayRef` column chunk.
    fn compute_array_zones(
        &self,
        col_arr: &ArrayRef,
        session: &VortexSession,
    ) -> VortexResult<Option<Vec<ZoneSummaryPiece>>> {
        if !self.is_supported() {
            return Ok(None);
        }
        if col_arr.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let mut ctx = session.create_execution_ctx();
        let total = col_arr.len();
        let mut out = Vec::with_capacity(total.div_ceil(self.zone_len));
        let mut offset = 0usize;
        while offset < total {
            let take_len = (total - offset).min(self.zone_len);
            let sub = if offset == 0 && take_len == total {
                col_arr.clone()
            } else {
                col_arr.slice(offset..offset + take_len)?
            };
            let mut partials = Vec::with_capacity(self.agg_fns.len());
            for (i, af) in self.agg_fns.iter().enumerate() {
                let mut acc = af.accumulator(&self.col_dtype)?;
                acc.accumulate(&sub, &mut ctx)?;
                let sc = acc.partial_scalar()?.cast(&self.state_dtypes[i])?;
                partials.push(Some(sc));
            }
            out.push(ZoneSummaryPiece {
                row_count: u64::try_from(take_len).unwrap_or(0),
                partials,
            });
            offset += take_len;
        }
        Ok(Some(out))
    }

    /// Folds `pieces` covering `total_rows` into fixed `self.zone_len`-row zones when aligned,
    /// returning `Ok(None)` if pieces cross a fixed zone boundary without sub-zone splits.
    fn build_zone_table(
        &self,
        pieces: &[ZoneSummaryPiece],
        total_rows: u64,
    ) -> VortexResult<Option<FinishedZoneTable>> {
        if !self.is_supported() || total_rows == 0 || pieces.is_empty() {
            return Ok(None);
        }
        let Some(nz_zone_len) = NonZeroUsize::new(self.zone_len) else {
            return Ok(None);
        };
        let zone_cap = self.zone_len as u64;
        let expected_zones = usize::try_from(total_rows.div_ceil(zone_cap)).unwrap_or(0);
        if expected_zones == 0 {
            return Ok(None);
        }

        // A row count cannot cross a destination boundary without decoding.
        // Derive the contributing ranges once for all aggregate columns.
        let mut ranges = Vec::with_capacity(expected_zones);
        let mut first = 0;
        let mut rows = 0;
        for (idx, piece) in pieces.iter().enumerate() {
            rows += piece.row_count;
            if rows > zone_cap {
                return Ok(None);
            }
            if rows == zone_cap || idx + 1 == pieces.len() {
                ranges.push(first..idx + 1);
                first = idx + 1;
                rows = 0;
            }
        }
        if ranges.len() != expected_zones
            || pieces.iter().map(|p| p.row_count).sum::<u64>() != total_rows
        {
            return Ok(None);
        }
        let mut names = Vec::new();
        let mut fields = Vec::new();
        let mut aggregates = Vec::new();
        for (idx, af) in self.agg_fns.iter().enumerate() {
            if pieces.iter().any(|p| {
                p.partials[idx].is_none()
                    || (self.non_nullable_partial[idx]
                        && p.partials[idx].as_ref().is_some_and(Scalar::is_null))
            }) {
                continue;
            }
            let dtype = &self.state_dtypes[idx];
            let mut builder =
                builder_with_capacity_in(dtype, expected_zones, BufferAllocatorRef::static_ref());
            for range in &ranges {
                let parts = &pieces[range.clone()];
                if let [part] = parts
                    && let Some(sc) = &part.partials[idx]
                {
                    builder.append_scalar(sc)?;
                } else {
                    let mut acc = af.accumulator(&self.col_dtype)?;
                    for scalar in parts.iter().filter_map(|p| p.partials[idx].as_ref()) {
                        acc.combine_partials(&scalar.cast(acc.partial_scalar()?.dtype())?)?;
                    }
                    builder.append_scalar(&acc.partial_scalar()?.cast(dtype)?)?;
                }
            }
            names.push(FieldName::from(af.to_string()));
            fields.push(builder.finish());
            aggregates.push(af.clone());
        }
        if fields.is_empty() {
            return Ok(None);
        }
        let table =
            StructArray::try_new(names.into(), fields, expected_zones, Validity::NonNullable)?
                .into_array();
        Ok(Some((table, nz_zone_len, aggregates.into())))
    }

    /// A whole-file partial is legal only when every output row contributes.
    /// A missing state for one aggregate does not weaken any other aggregate.
    fn file_stats(&self, pieces: &[ColumnPiece]) -> VortexResult<AggregateStats> {
        let mut stats = Vec::new();
        if pieces.is_empty()
            || pieces.iter().any(|p| {
                p.zones.as_ref().is_none_or(|zones| {
                    zones.iter().map(|zone| zone.row_count).sum::<u64>() != p.layout.row_count()
                })
            })
        {
            return Ok(AggregateStats::new(stats));
        }
        for (idx, af) in self.agg_fns.iter().enumerate() {
            let mut acc = af.accumulator(&self.col_dtype)?;
            let mut complete = true;
            for zone in pieces.iter().filter_map(|p| p.zones.as_ref()).flatten() {
                let Some(sc) = zone.partials[idx]
                    .as_ref()
                    .filter(|s| !(self.non_nullable_partial[idx] && s.is_null()))
                else {
                    complete = false;
                    break;
                };
                acc.combine_partials(&sc.cast(acc.partial_scalar()?.dtype())?)?;
            }
            if complete {
                stats.push(AggregateStat::try_from_partial(
                    af.clone(),
                    acc.partial_scalar()?,
                    &self.col_dtype,
                )?);
            }
        }
        Ok(AggregateStats::new(stats))
    }

    /// Assembles the final column `LayoutRef` from `col_pieces`:
    /// - Fast path (`KeepAll` or zone-multiple batches): wraps the entire column in a single
    ///   top-level `ZonedLayout(ChunkedLayout(...))`.
    /// - Deduplicated batch path (`LastWriteWins` / `Combine` where merged batches have non-zone-multiple
    ///   row counts): groups maximal contiguous runs of `zone_len`-aligned pieces and wraps **each**
    ///   group in its own exact `ZonedLayout` inside `ChunkedLayout`, preserving 100% exact zone
    ///   pruning across every single passthrough zone and recompressed batch with zero extra decode!
    fn assemble_zoned_column(
        &self,
        total_rows: u64,
        col_pieces: Vec<ColumnPiece>,
        segments: &mut SegmentCollector,
        array_ctx: &ArrayContext,
        session: &VortexSession,
    ) -> VortexResult<LayoutRef> {
        if col_pieces.is_empty() || total_rows == 0 {
            let layouts: Vec<LayoutRef> = col_pieces.into_iter().map(|cp| cp.layout).collect();
            return Ok(assemble_column_data_layout(
                total_rows,
                self.col_dtype.clone(),
                layouts,
            ));
        }

        let all_have_zones = col_pieces.iter().all(|cp| cp.zones.is_some());
        if all_have_zones {
            let flat_zones: Vec<ZoneSummaryPiece> = col_pieces
                .iter()
                .filter_map(|cp| cp.zones.as_ref())
                .flatten()
                .cloned()
                .collect();
            if let Some(table) = self.build_zone_table(&flat_zones, total_rows)? {
                let layouts: Vec<LayoutRef> = col_pieces.into_iter().map(|cp| cp.layout).collect();
                let data_layout =
                    assemble_column_data_layout(total_rows, self.col_dtype.clone(), layouts);
                return serialize_zoned_wrapper(data_layout, table, segments, array_ctx, session);
            }
        }

        // Group `col_pieces` into maximal contiguous `ZonedLayout`-aligned runs!
        // Any run ends immediately after a piece whose `row_count` is not a multiple of `zone_len`
        // (such as the tail of a deduplicated `LastWriteWins`/`Combine` batch), so the next
        // `zone_len`-aligned passthrough zone starts a fresh exact `ZonedLayout` group!
        let zone_cap = self.zone_len as u64;
        let mut group_layouts: Vec<LayoutRef> = Vec::new();
        let mut cur_layouts: Vec<LayoutRef> = Vec::new();
        let mut cur_zones: Vec<ZoneSummaryPiece> = Vec::new();
        let mut cur_rows = 0_u64;
        let mut cur_has_stats = true;

        let flush_group = |cur_layouts: &mut Vec<LayoutRef>,
                           cur_zones: &mut Vec<ZoneSummaryPiece>,
                           cur_rows: &mut u64,
                           cur_has_stats: &mut bool,
                           segments: &mut SegmentCollector,
                           out: &mut Vec<LayoutRef>|
         -> VortexResult<()> {
            if cur_layouts.is_empty() {
                return Ok(());
            }
            let layouts = std::mem::take(cur_layouts);
            let zones = std::mem::take(cur_zones);
            let rows = *cur_rows;
            let has_stats = *cur_has_stats;
            *cur_rows = 0;
            *cur_has_stats = true;

            let data_layout = assemble_column_data_layout(rows, self.col_dtype.clone(), layouts);
            if has_stats && let Some(table) = self.build_zone_table(&zones, rows)? {
                out.push(serialize_zoned_wrapper(
                    data_layout,
                    table,
                    segments,
                    array_ctx,
                    session,
                )?);
            } else {
                out.push(data_layout);
            }
            Ok(())
        };

        for cp in col_pieces {
            let piece_rows = cp.layout.row_count();
            let piece_has_zones = cp.zones.is_some();

            // If we already have open group items and either stats availability changes OR adding
            // `cp` would violate zone alignment inside the open group, flush the open group first!
            let can_append = !cur_layouts.is_empty()
                && cur_has_stats == piece_has_zones
                && cur_rows.is_multiple_of(zone_cap);
            if !cur_layouts.is_empty() && !can_append {
                flush_group(
                    &mut cur_layouts,
                    &mut cur_zones,
                    &mut cur_rows,
                    &mut cur_has_stats,
                    segments,
                    &mut group_layouts,
                )?;
            }

            if cur_layouts.is_empty() {
                cur_has_stats = piece_has_zones;
            }
            cur_rows = cur_rows.saturating_add(piece_rows);
            cur_layouts.push(cp.layout);
            if let Some(zs) = cp.zones {
                cur_zones.extend(zs);
            }

            if !cur_rows.is_multiple_of(zone_cap) {
                flush_group(
                    &mut cur_layouts,
                    &mut cur_zones,
                    &mut cur_rows,
                    &mut cur_has_stats,
                    segments,
                    &mut group_layouts,
                )?;
            }
        }
        flush_group(
            &mut cur_layouts,
            &mut cur_zones,
            &mut cur_rows,
            &mut cur_has_stats,
            segments,
            &mut group_layouts,
        )?;

        Ok(assemble_column_data_layout(
            total_rows,
            self.col_dtype.clone(),
            group_layouts,
        ))
    }
}

fn serialize_zoned_wrapper(
    data_layout: LayoutRef,
    table: FinishedZoneTable,
    segments: &mut SegmentCollector,
    array_ctx: &ArrayContext,
    session: &VortexSession,
) -> VortexResult<LayoutRef> {
    let (stats_arr, nz_zone_len, agg_fns) = table;
    let stats_rows = u64::try_from(stats_arr.len()).unwrap_or(0);
    let stats_dt = stats_arr.dtype().clone();
    let stats_bufs = stats_arr.serialize(
        array_ctx,
        session,
        &SerializeOptions {
            offset: 0,
            include_padding: true,
        },
    )?;
    let stats_seg_id = segments.append_array(&stats_bufs)?;
    let stats_flat = FlatLayout::new(
        stats_rows,
        stats_dt,
        stats_seg_id,
        ReadContext::new(array_ctx.to_ids()),
    )
    .into_layout();
    Ok(ZonedLayout::try_new(data_layout, stats_flat, nz_zone_len, agg_fns)?.into_layout())
}

fn default_zoned_aggregate_fns(dtype: &DType) -> Arc<[AggregateFnRef]> {
    let (max, min) = match dtype {
        DType::Utf8(_) | DType::Binary(_) => {
            let max_bytes =
                NonZeroUsize::new(DEFAULT_BOUNDED_STAT_BYTES).unwrap_or(NonZeroUsize::MIN);
            (
                BoundedMax.bind(BoundedMaxOptions { max_bytes }),
                BoundedMin.bind(BoundedMinOptions { max_bytes }),
            )
        }
        _ => (
            Max.bind(NumericalAggregateOpts::skip_nans()),
            Min.bind(NumericalAggregateOpts::skip_nans()),
        ),
    };
    Arc::from([
        max,
        min,
        NanCount.bind(EmptyOptions),
        NullCount.bind(EmptyOptions),
    ])
}

/// Appends aligned Vortex segments to an in-memory / streaming output buffer and tracks `SegmentSpec`s.
struct SegmentCollector {
    /// File offset of the first byte still staged in memory.
    written: u64,
    bytes: ByteBufferMut,
    specs: Vec<SegmentSpec>,
}

impl SegmentCollector {
    fn new() -> Self {
        let mut bytes = ByteBufferMut::with_capacity(STAGING_BYTES);
        bytes.extend_from_slice(&MAGIC_BYTES);
        Self {
            written: 0,
            bytes,
            specs: Vec::new(),
        }
    }

    fn append_array(&mut self, buffers: &[ByteBuffer]) -> VortexResult<SegmentId> {
        let alignment = buffers
            .first()
            .map_or_else(Alignment::none, ByteBuffer::alignment);
        self.append_segment(buffers, alignment)
    }

    fn append_segment(
        &mut self,
        buffers: &[ByteBuffer],
        alignment: Alignment,
    ) -> VortexResult<SegmentId> {
        let seg_id = SegmentId::from(
            u32::try_from(self.specs.len())
                .map_err(|_| vortex_err!("SegmentId u32 overflow in VortexPassthroughWriter"))?,
        );
        let cur_off = self.current_offset()?;
        let start_off = cur_off
            .checked_next_multiple_of(alignment.as_usize() as u64)
            .ok_or_else(|| vortex_err!("segment alignment overflow"))?;
        let pad = usize::try_from(start_off - cur_off)
            .map_err(|_| vortex_err!("segment padding overflow"))?;
        if pad > 0 {
            self.bytes.push_n(0u8, pad);
        }
        let mut total_len = 0usize;
        for b in buffers {
            self.bytes.extend_from_slice(b.as_slice());
            total_len = total_len
                .checked_add(b.len())
                .ok_or_else(|| vortex_err!("segment length overflow"))?;
        }
        let len_u32 = u32::try_from(total_len)
            .map_err(|_| vortex_err!("segment exceeds u32::MAX bytes: {total_len}"))?;
        self.specs.push(SegmentSpec {
            offset: start_off,
            length: len_u32,
            alignment,
        });
        Ok(seg_id)
    }

    fn current_offset(&self) -> VortexResult<u64> {
        self.written
            .checked_add(self.bytes.len() as u64)
            .ok_or_else(|| vortex_err!("file offset overflow"))
    }

    async fn drain<W: VortexWrite>(&mut self, sink: &mut W) -> VortexResult<()> {
        let end = self.current_offset()?;
        let body = std::mem::take(&mut self.bytes).freeze();
        sink.write_all(body).await?;
        self.written = end;
        Ok(())
    }
}

/// Zero-recompression `.vortex` compaction writer consuming [`MergeProgress`] from [`Merge`].
pub struct VortexPassthroughWriter {
    session: VortexSession,
    runs: Vec<VortexRun>,
    dtype: DType,
    struct_fields: StructFields,
    blocks: TableStrategy,
    array_ctx: ArrayContext,
    segments: SegmentCollector,
    /// Optional struct-level validity chunks (used only when top-level `dtype` is nullable).
    validity_chunks: Vec<LayoutRef>,
    /// Per-field (`0..nfields`) accumulated `(LayoutRef, Option<Vec<ZoneSummaryPiece>>)` pieces.
    field_pieces: Vec<Vec<ColumnPiece>>,
    /// Per-field (`0..nfields`) zone-map builders.
    field_zone_builders: Vec<ColumnZoneBuilder>,
    /// Cached decoded `zones_0` `StructArray`s per `(source_idx, seg_id)` across passthrough zones.
    decoded_zone_tables: rustc_hash::FxHashMap<(usize, u32), Option<StructArray>>,
    total_rows: u64,
    stats: PassthroughWriteStats,
}

impl VortexPassthroughWriter {
    /// Creates a new `VortexPassthroughWriter` over `runs` (`0..K`, matching `Merge`'s `source_idx` order).
    pub fn try_new(
        session: VortexSession,
        runs: Vec<VortexRun>,
        dtype: DType,
    ) -> VortexResult<Self> {
        Self::try_with_zone_block_rows(session, runs, dtype, DEFAULT_ZONE_BLOCK_ROWS)
    }

    /// Creates a new `VortexPassthroughWriter` with an explicit `zone_block_rows` granularity.
    pub fn try_with_zone_block_rows(
        session: VortexSession,
        runs: Vec<VortexRun>,
        dtype: DType,
        zone_block_rows: usize,
    ) -> VortexResult<Self> {
        let Some(sf) = dtype.as_struct_fields_opt().cloned() else {
            vortex_bail!("VortexPassthroughWriter requires a top-level Struct DType, got {dtype}");
        };
        let nfields = sf.nfields();
        let zone_rows = zone_block_rows.max(1);
        let field_zone_builders = (0..nfields)
            .filter_map(|i| sf.field_by_index(i))
            .map(|fdt| ColumnZoneBuilder::new(fdt, zone_rows))
            .collect();

        Ok(Self {
            blocks: blocks::block_strategy(&session, zone_rows),
            session,
            runs,
            dtype,
            struct_fields: sf,

            array_ctx: ArrayContext::empty(),
            segments: SegmentCollector::new(),
            validity_chunks: Vec::new(),
            field_pieces: (0..nfields).map(|_| Vec::new()).collect(),
            field_zone_builders,
            decoded_zone_tables: rustc_hash::FxHashMap::default(),
            total_rows: 0,
            stats: PassthroughWriteStats::default(),
        })
    }

    /// Verifies source identity before driving `merge` with its scheduler and writing all
    /// passthrough zones (zero-recompression byte splice!) and merged batches into `sink`.
    ///
    /// Start with a fresh merge and an empty sink. The first piece is written immediately.
    /// Later writes stage at most 64 KiB plus one zone or batch, awaiting the sink before
    /// advancing the merge. This limit applies only to staged data during the merge.
    /// Layouts, segment specs and zone summaries grow with the output. Finalization can
    /// additionally buffer a whole column's zone statistics and the serialized footer.
    ///
    /// Success includes shutting down the sink, even when passed by reference.
    /// For object stores this commits the upload. Errors or cancellation can
    /// leave a partial file. Discard the destination on failure.
    pub async fn compact<K, W>(
        mut self,
        merge: &mut Merge<K>,
        driver: &dyn HostIoDriver,
        mut sink: W,
    ) -> VortexResult<PassthroughWriteResult>
    where
        K: MergeKey,
        W: VortexWrite + Unpin,
    {
        // Equal schemas and row counts do not identify a file. Check every
        // source before consuming any merge progress so callers can retry.
        vortex_ensure!(
            merge.is_fresh(),
            "Passthrough compaction requires a fresh merge"
        );
        vortex_ensure!(
            self.total_rows == 0 && self.segments.specs.is_empty(),
            "Passthrough compaction requires an empty writer"
        );
        vortex_ensure!(
            self.runs.len() == merge.num_sources(),
            "Writer has {} runs for {} merge sources",
            self.runs.len(),
            merge.num_sources()
        );
        vortex_ensure!(
            merge.projects_all_fields(),
            "Passthrough compaction requires a full merge projection"
        );
        for (index, run) in self.runs.iter().enumerate() {
            let plan = run.plan_on(merge.scheduler())?;
            vortex_ensure!(
                plan.dtype() == &self.dtype,
                "Writer schema does not match merge source {index}"
            );
            vortex_ensure!(
                merge
                    .source_plan(index)
                    .is_some_and(|source| Arc::ptr_eq(source, &plan)),
                "Writer run {index} does not match the merge source"
            );
        }

        let mut ctx = self.session.create_execution_ctx();
        loop {
            match merge.step()? {
                MergeProgress::Compute(work) => {
                    merge.complete(work.execute_with(&mut ctx))?;
                    continue;
                }
                MergeProgress::PassthroughZone {
                    source_idx,
                    source_row_range,
                    ..
                } => {
                    self.write_passthrough_zone(
                        source_idx,
                        source_row_range,
                        merge.scheduler(),
                        driver,
                    )
                    .await?;
                }
                MergeProgress::Batch(batch) => {
                    self.write_recompressed_batch(batch).await?;
                }
                MergeProgress::Yield => {
                    // Merge yields between completed windows or before a refill.
                    // It has no outstanding read here. Awaiting a driver batch
                    // could park this writer on another consumer's transfer.
                    tokio::task::yield_now().await;
                    continue;
                }
                MergeProgress::Blocked(waiter) => {
                    merge.scheduler().drive_or_wait(driver, 128, waiter).await?;
                    continue;
                }
                MergeProgress::Done => break,
            }
            if self.segments.written == 0 || self.segments.bytes.len() >= STAGING_BYTES {
                self.segments.drain(&mut sink).await?;
            }
        }
        let merge_stats = merge.stats();
        let (footer, write_stats) = self.finish(&mut sink).await?;
        // A multipart sink can acknowledge a flush without uploading its tail.
        sink.shutdown().await?;
        Ok(PassthroughWriteResult {
            footer,
            write_stats,
            merge_stats,
        })
    }

    /// Copies a disjoint `PassthroughZone` `[source_row_range.start .. source_row_range.end)` from `runs[source_idx]`
    /// directly into the output file **without decompressing or re-compressing its data buffers**!
    ///
    /// If a column inside `runs[source_idx]` uses a non-spliceable cross-zone layout (such as a
    /// file-wide `DictLayout` shared across multiple zones where `[source_row_range)` is not a standalone
    /// chunk boundary), falls back cleanly on a per-slot basis while splicing all chunk-aligned
    /// `FlatLayout` columns verbatim.
    async fn write_passthrough_zone(
        &mut self,
        source_idx: usize,
        source_row_range: Range<u64>,
        scheduler: &Arc<IoScheduler>,
        driver: &dyn HostIoDriver,
    ) -> VortexResult<()> {
        if source_row_range.is_empty() {
            return Ok(());
        }
        let Some(src) = self.runs.get(source_idx) else {
            vortex_bail!(
                "PassthroughZone source_idx {source_idx} out of bounds for {} runs",
                self.runs.len()
            );
        };
        let root = src.footer().layout();
        vortex_ensure!(
            root.dtype() == &self.dtype,
            "PassthroughZone run {source_idx} dtype {} != writer dtype {}",
            root.dtype(),
            self.dtype
        );

        let nfields = self.struct_fields.nfields();
        let nullable_struct = self.dtype.is_nullable();

        let mut slot_actions: Vec<Option<SlotAction>> = Vec::with_capacity(nfields + 1);
        let mut needed_seg_ids: Vec<u32> = Vec::new();

        for slot_idx in 0..=nfields {
            if slot_idx == 0 && !nullable_struct {
                slot_actions.push(None);
                continue;
            }
            let Some(slot_layout) = root.slot(slot_idx)? else {
                vortex_bail!("PassthroughZone source root missing slot {slot_idx}");
            };
            let action = SlotAction::plan(&slot_layout, &source_row_range)?;
            match &action {
                SlotAction::ZeroDecodeFlat { leaves } => {
                    for leaf in leaves {
                        for id in leaf.segment_ids() {
                            needed_seg_ids.push(*id);
                        }
                    }
                    if slot_idx >= 1 && !nullable_struct {
                        let mut stats_seg_ids = Vec::new();
                        collect_zoned_stats_segments_for_range(
                            &slot_layout,
                            &source_row_range,
                            &mut stats_seg_ids,
                        )?;
                        for sid in stats_seg_ids {
                            if !self.decoded_zone_tables.contains_key(&(source_idx, sid))
                                && src.preloaded_segment(sid).is_none()
                            {
                                needed_seg_ids.push(sid);
                            }
                        }
                    }
                }
                SlotAction::ReencodeSlot { layout, rows } => {
                    collect_data_segments_for_range(layout, rows, &mut needed_seg_ids)?;
                }
            }
            slot_actions.push(Some(action));
        }

        needed_seg_ids.sort_unstable();
        needed_seg_ids.dedup();

        // Fetch all required raw segment bytes from `src.object_id` in ONE coalesced `IoScheduler` wave!
        let seg_buffers = fetch_raw_segments(src, &needed_seg_ids, scheduler, driver).await?;

        let mut copied_data_bytes = 0_u64;
        for (slot_idx, action_opt) in slot_actions.into_iter().enumerate() {
            let Some(action) = action_opt else {
                continue;
            };
            match action {
                SlotAction::ZeroDecodeFlat { leaves } => {
                    let mut spliced_leaves = Vec::with_capacity(leaves.len());
                    for leaf in leaves {
                        let Some(flat) = leaf.as_opt::<Flat>() else {
                            vortex_bail!("expected FlatLayout in passthrough leaf");
                        };
                        let old_seg_id = *flat.segment_id();
                        let raw_handle = seg_buffers.get(&old_seg_id).ok_or_else(|| {
                            vortex_err!(
                                "missing fetched segment {old_seg_id} in passthrough splice"
                            )
                        })?;
                        let raw_host = raw_handle.try_to_host_sync()?;
                        let src_spec = src
                            .footer()
                            .segment_map()
                            .get(usize::try_from(old_seg_id).unwrap_or(usize::MAX))
                            .ok_or_else(|| vortex_err!("missing SegmentSpec for {old_seg_id}"))?;

                        let (spliced_bufs, spliced_align, verbatim_bytes) =
                            remap_flat_segment_zero_decode(
                                &raw_host,
                                src_spec.alignment,
                                flat.array_ctx(),
                                flat.array_tree(),
                                &self.array_ctx,
                            )?;
                        copied_data_bytes = copied_data_bytes.saturating_add(verbatim_bytes);
                        let new_seg_id =
                            self.segments.append_segment(&spliced_bufs, spliced_align)?;
                        let new_flat = FlatLayout::new(
                            leaf.row_count(),
                            leaf.dtype().clone(),
                            new_seg_id,
                            ReadContext::new(self.array_ctx.to_ids()),
                        )
                        .into_layout();
                        spliced_leaves.push(new_flat);
                    }

                    if slot_idx == 0 {
                        self.validity_chunks.extend(spliced_leaves);
                    } else {
                        let field_idx = slot_idx - 1;
                        let zone_rows = source_row_range.end.saturating_sub(source_row_range.start);
                        let field_dt = self
                            .struct_fields
                            .field_by_index(field_idx)
                            .ok_or_else(|| vortex_err!("missing struct field {field_idx}"))?;
                        let piece_layout =
                            assemble_column_data_layout(zone_rows, field_dt, spliced_leaves);
                        let zones = if !nullable_struct {
                            let slot_layout = root
                                .slot(slot_idx)?
                                .ok_or_else(|| vortex_err!("missing struct slot {slot_idx}"))?;
                            self.field_zone_builders[field_idx].extract_from_source_zoned(
                                source_idx,
                                src,
                                &slot_layout,
                                &source_row_range,
                                &seg_buffers,
                                &mut self.decoded_zone_tables,
                                &self.session,
                            )?
                        } else {
                            None
                        };
                        self.field_pieces[field_idx].push(ColumnPiece {
                            layout: piece_layout,
                            zones,
                        });
                    }
                }
                SlotAction::ReencodeSlot {
                    layout: data_only_layout,
                    rows,
                } => {
                    let seg_source = Arc::new(FetchedMapSegmentSource {
                        map: seg_buffers.clone(),
                    });
                    let reader = data_only_layout.new_reader(
                        "passthrough_slot_fallback".into(),
                        seg_source,
                        &self.session,
                        &vortex_layout::LayoutReaderContext::default(),
                    )?;
                    let len = usize::try_from(
                        source_row_range.end.saturating_sub(source_row_range.start),
                    )
                    .unwrap_or(0);
                    let mask = MaskFuture::ready(vortex_mask::Mask::new_true(len));
                    let expr = vortex_expr::root().bind(data_only_layout.dtype())?;
                    let slot_arr = reader.projection_evaluation(&rows, &expr, mask)?.await?;
                    let slot_arr = strip_shared_for_serialize(slot_arr, &self.session)?;

                    let bufs = slot_arr.serialize(
                        &self.array_ctx,
                        &self.session,
                        &SerializeOptions {
                            offset: 0,
                            include_padding: true,
                        },
                    )?;
                    let new_seg_id = self.segments.append_array(&bufs)?;
                    let new_flat = FlatLayout::new(
                        u64::try_from(slot_arr.len()).unwrap_or(0),
                        slot_arr.dtype().clone(),
                        new_seg_id,
                        ReadContext::new(self.array_ctx.to_ids()),
                    )
                    .into_layout();
                    if slot_idx == 0 {
                        self.validity_chunks.push(new_flat);
                    } else {
                        let field_idx = slot_idx - 1;
                        let zones = if !nullable_struct {
                            self.field_zone_builders[field_idx]
                                .compute_array_zones(&slot_arr, &self.session)?
                        } else {
                            None
                        };
                        self.field_pieces[field_idx].push(ColumnPiece {
                            layout: new_flat,
                            zones,
                        });
                    }
                }
            }
        }

        let zone_rows = source_row_range.end.saturating_sub(source_row_range.start);
        self.total_rows = self.total_rows.saturating_add(zone_rows);
        self.stats.passthrough_zones += 1;
        self.stats.passthrough_rows = self.stats.passthrough_rows.saturating_add(zone_rows);
        self.stats.passthrough_bytes_copied = self
            .stats
            .passthrough_bytes_copied
            .saturating_add(copied_data_bytes);
        Ok(())
    }

    /// Encode one overlapping batch as independent compressed column blocks.
    /// Discard the writer on error. Some encoded segments may already be staged.
    pub async fn write_recompressed_batch(&mut self, batch: ArrayRef) -> VortexResult<()> {
        if batch.is_empty() {
            return Ok(());
        }
        vortex_ensure!(
            batch.dtype() == &self.dtype,
            "Merged batch dtype {} != writer dtype {}",
            batch.dtype(),
            self.dtype
        );
        let batch_rows = u64::try_from(batch.len()).unwrap_or(0);

        let root = self.encode_blocks(batch.clone()).await?;
        let slot = |idx| {
            root.slot(idx)?
                .ok_or_else(|| vortex_err!("missing output slot {idx}"))
        };
        // Raw child values hidden by a null parent cannot prove zone bounds.
        let fields = if self.dtype.is_nullable() {
            None
        } else {
            Some(batch.execute::<StructArray>(&mut self.session.create_execution_ctx())?)
        };
        // Publish the columns together after all summaries have succeeded.
        let mut columns = Vec::with_capacity(self.field_pieces.len());
        for (idx, builder) in self.field_zone_builders.iter().enumerate() {
            let zones = if let Some(fields) = &fields {
                builder.compute_array_zones(fields.unmasked_field(idx), &self.session)?
            } else {
                None
            };
            columns.push(ColumnPiece {
                layout: slot(idx + 1)?,
                zones,
            });
        }

        if self.dtype.is_nullable() {
            self.validity_chunks.push(slot(0)?);
        }
        for (pieces, column) in self.field_pieces.iter_mut().zip(columns) {
            pieces.push(column);
        }
        self.total_rows = self.total_rows.saturating_add(batch_rows);
        self.stats.recompressed_batches += 1;
        self.stats.recompressed_rows = self.stats.recompressed_rows.saturating_add(batch_rows);
        Ok(())
    }

    /// Finalizes the output `StructLayout` (wrapping each column in exact `ZonedLayout`s with
    /// freshly serialized auxiliary zone-stats segments), serializes the Vortex `Footer` +
    /// postscript + 8-byte `VTXF` EOF, and flushes the complete `.vortex` file to `sink`.
    /// Manual callers retain responsibility for shutting down the sink to
    /// commit multipart uploads. [`Self::compact`] handles this automatically.
    pub async fn finish<W>(mut self, sink: &mut W) -> VortexResult<(Footer, PassthroughWriteStats)>
    where
        W: VortexWrite + Unpin,
    {
        let nfields = self.struct_fields.nfields();
        let nullable_struct = self.dtype.is_nullable();
        let mut struct_children: Vec<LayoutRef> =
            Vec::with_capacity(nfields + usize::from(nullable_struct));

        if nullable_struct {
            let val_dt = DType::Bool(Nullability::NonNullable);
            let val_layout = assemble_column_data_layout(
                self.total_rows,
                val_dt,
                std::mem::take(&mut self.validity_chunks),
            );
            struct_children.push(val_layout);
        }

        let mut field_statistics = Vec::with_capacity(nfields);
        for field_idx in 0..nfields {
            let field_dt = self
                .struct_fields
                .field_by_index(field_idx)
                .ok_or_else(|| vortex_err!("missing struct field {field_idx}"))?;
            let col_pieces = std::mem::take(&mut self.field_pieces[field_idx]);
            if !nullable_struct {
                field_statistics.push(self.field_zone_builders[field_idx].file_stats(&col_pieces)?);
            }
            let final_col_layout = if !nullable_struct {
                self.field_zone_builders[field_idx].assemble_zoned_column(
                    self.total_rows,
                    col_pieces,
                    &mut self.segments,
                    &self.array_ctx,
                    &self.session,
                )?
            } else {
                let layouts = col_pieces.into_iter().map(|cp| cp.layout).collect();
                assemble_column_data_layout(self.total_rows, field_dt, layouts)
            };

            struct_children.push(final_col_layout);
            if self.segments.written != 0 && self.segments.bytes.len() >= STAGING_BYTES {
                self.segments.drain(sink).await?;
            }
        }

        let root_layout =
            StructLayout::new(self.total_rows, self.dtype.clone(), struct_children).into_layout();
        let footer_offset = self.segments.current_offset()?;
        let segment_specs: Arc<[SegmentSpec]> = self.segments.specs.into();
        let array_read_ctx = ReadContext::new(self.array_ctx.to_ids());

        // Nullable parents need validity-aware summaries. Nested entries
        // remain absent unless they correspond to a complete top-level field.
        let statistics = if field_statistics.iter().all(AggregateStats::is_empty) {
            None
        } else {
            let nested: Vec<_> = try_postorder_stats_layout(&self.dtype)?
                .into_iter()
                .map(|(path, _)| {
                    if let [vortex_array::dtype::Field::Name(name)] = path.parts()
                        && let Some(idx) = self.struct_fields.find(name)
                    {
                        field_statistics[idx].clone()
                    } else {
                        AggregateStats::new(vec![])
                    }
                })
                .collect();
            Some(FileStatistics::new_with_dtype(
                nested.into(),
                field_statistics.into(),
                &self.dtype,
            ))
        };
        let footer = Footer::new(root_layout, segment_specs, statistics, array_read_ctx);
        let footer_buffers = footer
            .clone()
            .into_serializer(&self.session)
            .with_layout_context(LayoutContext::default())
            .with_offset(footer_offset)
            .serialize()?;

        let mut total_written = footer_offset;
        if !self.segments.bytes.is_empty() {
            sink.write_all(self.segments.bytes.freeze()).await?;
        }
        for fb in footer_buffers {
            total_written = total_written.saturating_add(u64::try_from(fb.len()).unwrap_or(0));
            sink.write_all(fb).await?;
        }
        sink.flush().await?;
        self.stats.output_bytes = total_written;
        Ok((footer, self.stats))
    }
}

/// Unwraps in-memory `vortex.shared` / `vortex.scalar_fn` wrappers attached by `DictLayoutReader`
/// (e.g. `ScalarFn(GetItem, Shared(StructArray))` around `DictArray::values()`) so `DictArray` can
/// serialize cleanly into a self-contained `FlatLayout` segment while preserving 100% of dictionary
/// compression.
fn strip_shared_for_serialize(arr: ArrayRef, session: &VortexSession) -> VortexResult<ArrayRef> {
    if let Some(dict) = arr.as_opt::<DictEnc>() {
        let mut ctx = session.create_execution_ctx();
        let codes = if contains_unserializable_node(dict.codes()) {
            dict.codes()
                .clone()
                .execute::<Canonical>(&mut ctx)?
                .into_array()
        } else {
            dict.codes().clone()
        };
        let vals = dict
            .values()
            .clone()
            .execute::<Canonical>(&mut ctx)?
            .into_array();
        return DictArray::try_new(codes, vals).map(IntoArray::into_array);
    }
    if contains_unserializable_node(&arr) {
        let mut ctx = session.create_execution_ctx();
        return arr
            .execute::<Canonical>(&mut ctx)
            .map(IntoArray::into_array);
    }
    Ok(arr)
}

fn contains_unserializable_node(arr: &ArrayRef) -> bool {
    let enc_id = arr.encoding_id();
    let id = enc_id.as_ref();
    if id == "vortex.shared" || id == "vortex.scalar_fn" || id == "vortex.chunked" {
        return true;
    }
    arr.children().iter().any(contains_unserializable_node)
}

fn assemble_column_data_layout(
    total_rows: u64,
    dtype: DType,
    mut chunks: Vec<LayoutRef>,
) -> LayoutRef {
    if chunks.len() == 1 && chunks[0].row_count() == total_rows {
        return chunks.remove(0);
    }
    ChunkedLayout::new(total_rows, dtype, layout_children(chunks)).into_layout()
}

/// Seek in Vortex's existing chunk offsets without materializing any children.
/// The last start at or before the requested row skips repeated offsets from
/// empty chunks. Return only nonempty intersections in child-local coordinates.
fn overlapping_chunks(
    layout: &ChunkedLayout,
    rows: &Range<u64>,
) -> impl Iterator<Item = (usize, Range<u64>)> {
    let offset = move |idx| {
        let Some(LayoutChildType::Chunk((_, start))) = layout.slot_type(idx) else {
            unreachable!("every ChunkedLayout child has a row offset")
        };
        start
    };
    let n = layout.nchildren();
    let first =
        ZoneGallop::partition_point_from(0, n, |i| offset(i) <= rows.start).saturating_sub(1);
    (first..n)
        .map(move |i| (i, offset(i)))
        .take_while(move |&(_, start)| start < rows.end)
        .filter_map(move |(i, start)| {
            let lo = rows.start.saturating_sub(start);
            let hi = (rows.end - start).min(layout.child_row_count(i));
            (lo < hi).then_some((i, lo..hi))
        })
}

/// Decide each column independently. Building a reader on the original
/// chunked layout would allocate one reader slot per chunk for every zone.
enum SlotAction {
    ZeroDecodeFlat { leaves: Vec<LayoutRef> },
    ReencodeSlot { layout: LayoutRef, rows: Range<u64> },
}

impl SlotAction {
    fn plan(layout: &LayoutRef, rows: &Range<u64>) -> VortexResult<Self> {
        let mut pieces = Vec::new();
        Self::collect(layout, rows, &mut pieces)?;
        let mut total = 0_u64;
        let mut selected = 0_u64;
        let mut splice = true;
        let start = pieces.first().map_or(0, |(_, r)| r.start);
        let mut leaves = Vec::with_capacity(pieces.len());
        for (piece, range) in pieces {
            splice &= piece.is::<Flat>() && range.start == 0 && range.end == piece.row_count();
            total = total
                .checked_add(piece.row_count())
                .ok_or_else(|| vortex_err!("chunk coverage overflow"))?;
            selected += range.end - range.start;
            leaves.push(piece);
        }
        vortex_ensure!(
            selected == rows.end - rows.start,
            "incomplete passthrough coverage"
        );
        if splice {
            Ok(Self::ZeroDecodeFlat { leaves })
        } else {
            Ok(Self::ReencodeSlot {
                layout: assemble_column_data_layout(total, layout.dtype().clone(), leaves),
                rows: start..start + selected,
            })
        }
    }

    fn collect(
        layout: &LayoutRef,
        rows: &Range<u64>,
        pieces: &mut Vec<(LayoutRef, Range<u64>)>,
    ) -> VortexResult<()> {
        let data = unwrap_aux_wrappers(layout)?;
        vortex_ensure!(
            rows.end <= data.row_count(),
            "passthrough range outside layout"
        );
        if let Some(chunks) = data.as_opt::<Chunked>() {
            for (index, range) in overlapping_chunks(chunks, rows) {
                let child = chunks
                    .slot(index)?
                    .ok_or_else(|| vortex_err!("missing chunk {index}"))?;
                Self::collect(&child, &range, pieces)?;
            }
        } else if !rows.is_empty() {
            pieces.push((data, rows.clone()));
        }
        Ok(())
    }
}

/// Collects `ZonedLayout` auxiliary stats segment IDs overlapping `row_range` (handling both
/// top-level `Zoned` and `Chunked` of `Zoned` children).
fn collect_zoned_stats_segments_for_range(
    layout: &LayoutRef,
    row_range: &Range<u64>,
    out: &mut Vec<u32>,
) -> VortexResult<()> {
    if row_range.is_empty() {
        return Ok(());
    }
    if layout.is::<Zoned>() {
        if let Some(st_ly) = layout.slot(1)? {
            for res in st_ly.depth_first_traversal() {
                let node = res?;
                for sid in node.segment_ids() {
                    out.push(*sid);
                }
            }
        }
        return Ok(());
    }
    if let Some(chunked) = layout.as_opt::<Chunked>() {
        let children = chunked.children();
        for (idx, sub_range) in overlapping_chunks(chunked, row_range) {
            if children.child_is_indivisible(idx) {
                continue;
            }
            if let Some(child) = chunked.slot(idx)? {
                collect_zoned_stats_segments_for_range(&child, &sub_range, out)?;
            }
        }
    }
    Ok(())
}

/// Collects ONLY the data segment IDs required to evaluate `row_range` on `layout` (avoiding
/// $O(Z^2)$ full-column traversal on `DictLayout` / `ChunkedLayout` fallback columns!).
fn collect_data_segments_for_range(
    layout: &LayoutRef,
    row_range: &Range<u64>,
    out: &mut Vec<u32>,
) -> VortexResult<()> {
    if row_range.is_empty() {
        return Ok(());
    }
    let unwrapped = unwrap_aux_wrappers(layout)?;
    for sid in unwrapped.segment_ids() {
        out.push(*sid);
    }
    if unwrapped.is::<Flat>() {
        return Ok(());
    }
    if let Some(chunked) = unwrapped.as_opt::<Chunked>() {
        for (idx, sub_range) in overlapping_chunks(chunked, row_range) {
            if let Some(child) = chunked.slot(idx)? {
                collect_data_segments_for_range(&child, &sub_range, out)?;
            }
        }
        return Ok(());
    }
    if unwrapped.is::<Dict>() {
        // `Dict::slot(0)` is the shared dictionary values table (`0..values.row_count()`), while
        // `Dict::slot(1)` is the row-aligned codes layout (`row_range`).
        if let Some(values) = unwrapped.slot(0)? {
            let val_rows = values.row_count();
            collect_data_segments_for_range(&values, &(0..val_rows), out)?;
        }
        if let Some(codes) = unwrapped.slot(1)? {
            collect_data_segments_for_range(&codes, row_range, out)?;
        }
        return Ok(());
    }
    if unwrapped.is::<Struct>() {
        for child in unwrapped.children()? {
            collect_data_segments_for_range(&child, row_range, out)?;
        }
        return Ok(());
    }
    for res in unwrapped.depth_first_traversal() {
        let node = res?;
        for sid in node.segment_ids() {
            out.push(*sid);
        }
    }
    Ok(())
}

async fn fetch_raw_segments(
    src: &VortexRun,
    seg_ids: &[u32],
    scheduler: &Arc<IoScheduler>,
    driver: &dyn HostIoDriver,
) -> VortexResult<rustc_hash::FxHashMap<u32, BufferHandle>> {
    let mut map = rustc_hash::FxHashMap::default();
    if seg_ids.is_empty() {
        return Ok(map);
    }
    let mut missing = Vec::with_capacity(seg_ids.len());
    for &sid in seg_ids {
        if let Some(pre) = src.preloaded_segment(sid) {
            map.insert(sid, pre);
        } else {
            missing.push(sid);
        }
    }
    if missing.is_empty() {
        return Ok(map);
    }
    let scope = scheduler.scope();
    let mut io_sess = scope.session();
    let mut builder = ReadBatchBuilder::with_capacity(missing.len());
    for &sid in &missing {
        let spec = src
            .footer()
            .segment_map()
            .get(usize::try_from(sid).unwrap_or(usize::MAX))
            .ok_or_else(|| vortex_err!("SegmentId({sid}) out of bounds in source footer"))?;
        builder.add_fetch(scandal::io::ReadTarget::new(
            src.object_id(),
            ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
        ));
    }
    let batch = scope.submit_batch(&mut io_sess, builder, FetchPriority::Normal);

    loop {
        match batch.poll() {
            ReadBatchStep::Ready(res) => {
                let handles = res.map_err(|e| vortex_err!("{e}"))?;
                for (&sid, h) in missing.iter().zip(handles) {
                    map.insert(sid, h);
                }
                return Ok(map);
            }
            ReadBatchStep::Blocked(waiter) => scheduler.drive_or_wait(driver, 128, waiter).await?,
        }
    }
}

/// Zero-decode segment splicer:
/// - Keeps the raw compressed data buffers (`[0 .. data_end)`) **100% untouched** (`ByteBuffer::slice`,
///   zero decompression, zero re-compression!).
/// - Inspects the tiny trailing `fba::Array` metadata flatbuffer: if `src_array_ctx` encoding indices
///   already match `dst_array_ctx`, reuses the entire segment buffer verbatim; otherwise rewrites ONLY
///   the ~100-byte `fba::Array` flatbuffer suffix with `dst_array_ctx`-interned encoding IDs!
fn remap_flat_segment_zero_decode(
    raw_segment: &ByteBuffer,
    segment_alignment: Alignment,
    src_ctx: &ReadContext,
    inline_array_tree: Option<&ByteBuffer>,
    dst_ctx: &ArrayContext,
) -> VortexResult<(Vec<ByteBuffer>, Alignment, u64)> {
    let (data_prefix, tree_bytes) = if let Some(inline_tree) = inline_array_tree {
        (raw_segment.clone(), inline_tree.clone())
    } else {
        vortex_ensure!(
            raw_segment.len() >= 4,
            "FlatLayout segment shorter than 4-byte flatbuffer trailer ({})",
            raw_segment.len()
        );
        let tail = &raw_segment.as_slice()[raw_segment.len() - 4..];
        let fb_len = u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]) as usize;
        vortex_ensure!(
            raw_segment.len() >= 4 + fb_len,
            "FlatLayout segment ({}) shorter than declared flatbuffer ({fb_len} + 4)",
            raw_segment.len()
        );
        let fb_start = raw_segment.len() - 4 - fb_len;
        (
            raw_segment.slice_with_alignment(0..fb_start, segment_alignment),
            raw_segment.slice_with_alignment(fb_start..fb_start + fb_len, Alignment::none()),
        )
    };

    let aligned_tree = vortex_array::flatbuffers::FlatBuffer::align_from(tree_bytes);
    let fb_array = fba::root_as_array(aligned_tree.as_ref())
        .map_err(|e| vortex_err!("Invalid FlatLayout Array flatbuffer: {e}"))?;
    let fb_root = fb_array
        .root()
        .ok_or_else(|| vortex_err!("FlatLayout Array flatbuffer missing root ArrayNode"))?;

    // Intern all encoding IDs referenced in `fb_root` into `dst_ctx` and check if every `u16` index
    // is already identical!
    let mut indices_identical = inline_array_tree.is_none();
    check_and_intern_encodings(&fb_root, src_ctx, dst_ctx, &mut indices_identical)?;

    let verbatim_data_bytes = u64::try_from(data_prefix.len()).unwrap_or(0);
    if indices_identical {
        // Fast path: 100% of `raw_segment` (compressed buffers + flatbuffer + length trailer) is
        // copied verbatim as a single aligned `ByteBuffer`!
        let full_bytes = u64::try_from(raw_segment.len()).unwrap_or(0);
        return Ok((vec![raw_segment.clone()], segment_alignment, full_bytes));
    }

    // Rewrite ONLY the small `fba::Array` flatbuffer trailer with remapped `encoding: u16` IDs,
    // leaving `data_prefix` (all compressed `ALP`/`FSST`/`FoR`/`FastLanes`/`Zstd` buffers + internal
    // padding) 100% untouched!
    let mut fbb = FlatBufferBuilder::new();
    let new_root = clone_array_node_with_remapped_ctx(&mut fbb, &fb_root, src_ctx, dst_ctx)?;
    let new_buffers = fb_array.buffers().map(|bufs| {
        let vec_bufs: Vec<fba::Buffer> = bufs.iter().cloned().collect();
        fbb.create_vector(&vec_bufs)
    });
    let new_array = fba::Array::create(
        &mut fbb,
        &fba::ArrayArgs {
            root: Some(new_root),
            buffers: new_buffers,
        },
    );
    fbb.finish_minimal(new_array);
    let (fb_vec, fb_start) = fbb.collapse();
    let fb_end = fb_vec.len();
    let new_fb_buf = ByteBuffer::from(fb_vec).slice(fb_start..fb_end);
    let new_fb_len = u32::try_from(new_fb_buf.len())
        .map_err(|_| vortex_err!("rewritten Array flatbuffer exceeds u32::MAX"))?;

    // Pad `data_prefix.len()` to `FlatBuffer::alignment()` (8 bytes) just like `ArrayRef::serialize`!
    let fb_align = vortex_array::flatbuffers::FlatBuffer::alignment().as_usize();
    let pad = data_prefix.len().next_multiple_of(fb_align) - data_prefix.len();
    let max_align = segment_alignment.max(vortex_array::flatbuffers::FlatBuffer::alignment());

    let mut out_bufs = Vec::with_capacity(5);
    out_bufs.push(ByteBuffer::zeroed_aligned(0, max_align));
    if !data_prefix.is_empty() {
        out_bufs.push(data_prefix);
    }
    if pad > 0 {
        out_bufs.push(ByteBuffer::zeroed(pad));
    }
    out_bufs.push(new_fb_buf);
    out_bufs.push(ByteBuffer::copy_from(new_fb_len.to_le_bytes()));

    Ok((out_bufs, max_align, verbatim_data_bytes))
}

fn check_and_intern_encodings(
    node: &fba::ArrayNode<'_>,
    src_ctx: &ReadContext,
    dst_ctx: &ArrayContext,
    indices_identical: &mut bool,
) -> VortexResult<()> {
    let old_idx = node.encoding();
    let id = src_ctx
        .resolve(old_idx)
        .ok_or_else(|| vortex_err!("Unknown source array encoding index {old_idx}"))?;
    let new_idx = dst_ctx
        .intern(&id)
        .ok_or_else(|| vortex_err!("Array encoding {id} rejected by output ArrayContext"))?;
    if new_idx != old_idx {
        *indices_identical = false;
    }
    if let Some(children) = node.children() {
        for i in 0..children.len() {
            let child = children.get(i);
            check_and_intern_encodings(&child, src_ctx, dst_ctx, indices_identical)?;
        }
    }
    Ok(())
}

fn clone_array_node_with_remapped_ctx<'fb>(
    fbb: &mut FlatBufferBuilder<'fb>,
    node: &fba::ArrayNode<'_>,
    src_ctx: &ReadContext,
    dst_ctx: &ArrayContext,
) -> VortexResult<WIPOffset<fba::ArrayNode<'fb>>> {
    let old_idx = node.encoding();
    let id = src_ctx
        .resolve(old_idx)
        .ok_or_else(|| vortex_err!("Unknown source array encoding index {old_idx}"))?;
    let new_idx = dst_ctx
        .intern(&id)
        .ok_or_else(|| vortex_err!("Array encoding {id} rejected by output ArrayContext"))?;

    let metadata = node.metadata().map(|m| fbb.create_vector(m.bytes()));
    let children = if let Some(ch) = node.children() {
        let mut built = Vec::with_capacity(ch.len());
        for i in 0..ch.len() {
            let c = ch.get(i);
            built.push(clone_array_node_with_remapped_ctx(
                fbb, &c, src_ctx, dst_ctx,
            )?);
        }
        Some(fbb.create_vector(&built))
    } else {
        None
    };
    let buffers = node
        .buffers()
        .map(|b| fbb.create_vector_from_iter(b.iter()));
    let stats = node.stats().map(|st| clone_array_stats(fbb, &st));

    Ok(fba::ArrayNode::create(
        fbb,
        &fba::ArrayNodeArgs {
            encoding: new_idx,
            metadata,
            children,
            buffers,
            stats,
        },
    ))
}

fn clone_array_stats<'fb>(
    fbb: &mut FlatBufferBuilder<'fb>,
    st: &fba::ArrayStats<'_>,
) -> WIPOffset<fba::ArrayStats<'fb>> {
    let min = st.min().map(|v| fbb.create_vector(v.bytes()));
    let max = st.max().map(|v| fbb.create_vector(v.bytes()));
    let sum = st.sum().map(|v| fbb.create_vector(v.bytes()));

    fba::ArrayStats::create(
        fbb,
        &fba::ArrayStatsArgs {
            min,
            min_precision: st.min_precision(),
            max,
            max_precision: st.max_precision(),
            sum,
            is_sorted: st.is_sorted(),
            is_strict_sorted: st.is_strict_sorted(),
            is_constant: st.is_constant(),
            null_count: st.null_count(),
            uncompressed_size_in_bytes: st.uncompressed_size_in_bytes(),
            nan_count: st.nan_count(),
        },
    )
}

struct FetchedMapSegmentSource {
    map: rustc_hash::FxHashMap<u32, BufferHandle>,
}

impl vortex_layout::segments::SegmentSource for FetchedMapSegmentSource {
    fn request(&self, id: SegmentId) -> vortex_layout::segments::SegmentFuture {
        let res = self
            .map
            .get(&*id)
            .cloned()
            .ok_or_else(|| vortex_err!("SegmentId({id}) not in FetchedMapSegmentSource"));
        Box::pin(futures::future::ready(res))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nested_chunk_ranges_match_flat_row_ownership() -> VortexResult<()> {
        let dtype = DType::Bool(Nullability::NonNullable);
        let flat = |rows, id: u32| {
            FlatLayout::new(
                rows,
                dtype.clone(),
                SegmentId::from(id),
                ReadContext::new([]),
            )
            .into_layout()
        };
        let group = |rows, children| {
            ChunkedLayout::new(rows, dtype.clone(), layout_children(children)).into_layout()
        };
        let inner = group(4, vec![flat(0, 2), flat(3, 3), flat(0, 4), flat(1, 5)]);
        let root = group(
            8,
            vec![flat(2, 0), flat(0, 1), inner, flat(2, 6), flat(0, 7)],
        );
        let owners = [0_u32, 0, 3, 3, 3, 5, 6, 6];
        for start in 0..=owners.len() {
            for end in start..=owners.len() {
                let mut expected = owners[start..end].to_vec();
                expected.dedup();
                let rows = start as u64..end as u64;
                let mut segments = Vec::new();
                collect_data_segments_for_range(&root, &rows, &mut segments)?;
                assert_eq!(segments, expected, "{rows:?}");
                let aligned = |i| i == 0 || i == owners.len() || owners[i - 1] != owners[i];
                match SlotAction::plan(&root, &rows)? {
                    SlotAction::ZeroDecodeFlat { leaves } => {
                        assert!(rows.is_empty() || (aligned(start) && aligned(end)));
                        assert_eq!(leaves.len(), expected.len());
                    }
                    SlotAction::ReencodeSlot {
                        layout,
                        rows: local,
                    } => {
                        assert!(!aligned(start) || !aligned(end));
                        let mut actual = Vec::new();
                        collect_data_segments_for_range(&layout, &local, &mut actual)?;
                        assert_eq!(actual, expected);
                        assert_eq!(local.end - local.start, rows.end - rows.start);
                        assert_eq!(
                            local.start,
                            owners[..start]
                                .iter()
                                .rev()
                                .take_while(|&&key| key == owners[start])
                                .count() as u64
                        );
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn nullable_null_and_nan_count_with_nulls_does_not_abort() -> VortexResult<()> {
        use vortex_array::dtype::PType;
        let col_dtype = DType::Primitive(PType::F64, Nullability::Nullable);
        let builder = ColumnZoneBuilder::new(col_dtype.clone(), 10);
        let null_u64 = Scalar::null(DType::Primitive(PType::U64, Nullability::Nullable));
        let null_idx = builder
            .agg_fns
            .iter()
            .position(|af| af.to_string().contains("null_count"))
            .ok_or_else(|| vortex_err!("null_count in default_zoned_aggregate_fns"))?;
        let nan_idx = builder
            .agg_fns
            .iter()
            .position(|af| af.to_string().contains("nan_count"))
            .ok_or_else(|| vortex_err!("nan_count in default_zoned_aggregate_fns"))?;
        let mut p1 = vec![None; builder.agg_fns.len()];
        p1[null_idx] = Some(null_u64.clone());
        p1[nan_idx] = Some(null_u64);
        let mut p2 = vec![None; builder.agg_fns.len()];
        p2[null_idx] = Some(Scalar::primitive(1u64, Nullability::Nullable));
        p2[nan_idx] = Some(Scalar::primitive(0u64, Nullability::Nullable));
        let zones = vec![
            ZoneSummaryPiece {
                row_count: 5,
                partials: p1,
            },
            ZoneSummaryPiece {
                row_count: 5,
                partials: p2,
            },
        ];
        // Unknown-count pieces must be omitted rather than corrupted into 0.
        let zone_table = builder.build_zone_table(&zones, 10)?;
        assert!(zone_table.is_none());
        let pieces = vec![ColumnPiece {
            layout: vortex_layout::layouts::flat::FlatLayout::new(
                10,
                col_dtype,
                vortex_layout::segments::SegmentId::from(0),
                ReadContext::new([]),
            )
            .into_layout(),
            zones: Some(zones),
        }];
        let stats = builder.file_stats(&pieces)?;
        assert!(stats.is_empty());
        Ok(())
    }
}
