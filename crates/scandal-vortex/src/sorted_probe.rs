//! Sans-IO Vortex `ZonedLayout` zone-span extractor and [`SortedProbe`] opener (`#[cfg(feature = "probe")]`).

use std::sync::Arc;

use vortex_array::VortexSessionExecute;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldPath};
use vortex_error::VortexResult;
use vortex_file::{Footer, SegmentSpec};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::struct_::Struct;
use vortex_layout::layouts::zoned::Zoned;
use vortex_session::VortexSession;

use crate::VortexRun;
use crate::format::VortexZoneTable;
use crate::stats::{VortexFileZoneSource, decode_flat_stats_handle};
use scandal::format::ZoneAnswers;
use scandal::io::{ByteRead, FetchPriority, IoScheduler, ObjectId, ReadBatch, ReadTarget};
use scandal::kernel::{CompositeKeySpec, ProbeKey, RowKey, SortOrder};
use scandal::operator::probe::{KeySpanRequest, SortedProbe, SortedProbeOrderMode, ZoneKeySpans};
use scandal::plan::{ColMask, FieldId, MetadataRequest, NodeIo};

/// Resolved Vortex `ZonedLayout` statistics segment descriptor (`slot(1)`) without an active `ReadBatch`,
/// scoped to `[base_row .. base_row + row_count)`.
#[derive(Clone, Debug)]
pub struct VortexZoneMetaSpec {
    pub target: ReadTarget,
    /// Key type, narrowed to non-nullable when proven by the footer.
    pub column_dtype: DType,
    pub base_row: u64,
    pub zone_len: u64,
    pub row_count: u64,
    pub stats_layout: LayoutRef,
    pub session: VortexSession,
}

/// Pending sans-IO fetch of a Vortex column's `ZonedLayout` auxiliary stats segment (`slot(1)`).
#[derive(Debug)]
pub struct PendingVortexZoneRead {
    pub batch: ReadBatch,
    pub spec: VortexZoneMetaSpec,
}

/// Sans-IO helper extracting `Vec<(Range<u64>, ZoneKeySpan<K>)>` for `key_col` from a Vortex `Footer`.
pub struct VortexKeySpans;

impl VortexKeySpans {
    /// Resolves all `ZonedLayout` stats segment descriptors covering `key_col` (`0..row_count`),
    /// supporting both a single top-level `ZonedLayout` and a `ChunkedLayout` of per-group
    /// `ZonedLayout` children (`Ok(None)` if `key_col` is not fully covered by `ZonedLayout`s).
    pub fn resolve_specs(
        footer: &Footer,
        key_col: FieldId,
        object_id: ObjectId,
        session: &VortexSession,
    ) -> VortexResult<Option<Vec<VortexZoneMetaSpec>>> {
        let root = footer.layout();
        let row_count = root.row_count();
        if row_count == 0 {
            return Ok(None);
        }
        let field_layout = if root.dtype().is_struct() {
            // Child statistics do not include the struct's own validity.
            if root.as_opt::<Struct>().is_none() || root.dtype().is_nullable() {
                return Ok(None);
            }
            let Some(expected) = root
                .dtype()
                .as_struct_fields_opt()
                .and_then(|sf| sf.field_by_index(key_col.0))
            else {
                return Ok(None);
            };
            let Some(fl) = root.slot(key_col.0 + 1)? else {
                return Ok(None);
            };
            if fl.dtype() != &expected {
                return Ok(None);
            }
            fl
        } else if key_col.0 == 0 {
            Arc::clone(root)
        } else {
            return Ok(None);
        };

        if field_layout.row_count() != row_count {
            return Ok(None);
        }
        let mut out = Vec::new();
        if !collect_zoned_specs_recursive(
            &field_layout,
            0,
            footer.segment_map(),
            object_id,
            session,
            &mut out,
        )? || out.is_empty()
        {
            return Ok(None);
        }
        // A file-wide exact zero remains true in each segment, even if its
        // zone map omitted null counts. Never transfer a positive file count.
        if field_layout.dtype().is_nullable()
            && let Some(stats) = footer.statistics()
        {
            let path = root
                .dtype()
                .as_struct_fields_opt()
                .and_then(|fields| fields.field_name(key_col.0))
                .map_or_else(FieldPath::root, |name| FieldPath::from_name(name.clone()));
            if let Some((facts, dtype)) = stats.get_by_path(&path)
                && dtype == field_layout.dtype()
                && VortexFileZoneSource::physical_column_stats(facts, dtype)
                    .is_some_and(|zone| zone.null_count == Some(0))
            {
                for spec in &mut out {
                    spec.column_dtype = dtype.as_nonnullable();
                }
            }
        }
        Ok(Some(out))
    }

    /// Resolves the `ReadTarget` and decode metadata for `key_col`'s single top-level `ZonedLayout`
    /// stats segment without submitting I/O (`Ok(None)` if `key_col` is unzoned or multi-group).
    pub fn resolve_spec(
        footer: &Footer,
        key_col: FieldId,
        object_id: ObjectId,
        session: &VortexSession,
    ) -> VortexResult<Option<VortexZoneMetaSpec>> {
        let Some(mut specs) = Self::resolve_specs(footer, key_col, object_id, session)? else {
            return Ok(None);
        };
        if specs.len() == 1 {
            Ok(specs.pop())
        } else {
            Ok(None)
        }
    }

    /// Initiates a 0-syscall `FetchPriority::Pioneer` fetch of `key_col`'s `ZonedLayout` stats segment
    /// (or returns `Ok(None)` if the column is not wrapped in `ZonedLayout`).
    pub fn start_load(
        footer: &Footer,
        key_col: FieldId,
        object_id: ObjectId,
        session: &VortexSession,
        io: &mut NodeIo<'_>,
    ) -> VortexResult<Option<PendingVortexZoneRead>> {
        let Some(spec) = Self::resolve_spec(footer, key_col, object_id, session)? else {
            return Ok(None);
        };
        let batch = io.submit_detached(spec.target, FetchPriority::Pioneer);
        Ok(Some(PendingVortexZoneRead { batch, spec }))
    }

    /// Decodes a completed single-segment fetch.
    pub fn decode_spans<K: ProbeKey>(
        pending: &PendingVortexZoneRead,
        handle: BufferHandle,
        order: SortOrder,
    ) -> VortexResult<Option<ZoneKeySpans<K>>> {
        Self::decode_spec(&pending.spec, handle, order)
    }

    /// Uses the same typed questions and bounds as an opened file's zone table.
    pub fn decode_spec<K: ProbeKey>(
        spec: &VortexZoneMetaSpec,
        handle: BufferHandle,
        order: SortOrder,
    ) -> VortexResult<Option<ZoneKeySpans<K>>> {
        let Some(request) = KeySpanRequest::new(&spec.column_dtype, FieldId(0)) else {
            return Ok(None);
        };
        let Some(answers) = spec.answers(handle, request.questions())? else {
            return Ok(None);
        };
        let mut ctx = spec.session.create_execution_ctx();
        let spans = request.resolve(&answers, spec.row_count, order, &mut ctx)?;
        Ok(spans.map(|spans| spec.in_file_rows(spans)))
    }

    /// A composite prefix uses row encoding's float and null order. Neither a nullable
    /// prefix nor an arbitrary NaN payload fits in a pair of non-null numeric bounds.
    pub fn decode_composite_leading_spec(
        spec: &VortexZoneMetaSpec,
        handle: BufferHandle,
        key_spec: &CompositeKeySpec,
    ) -> VortexResult<Option<ZoneKeySpans<RowKey>>> {
        let Some(request) = KeySpanRequest::new(&spec.column_dtype, FieldId(0)) else {
            return Ok(None);
        };
        let Some(answers) = spec.answers(handle, request.questions())? else {
            return Ok(None);
        };
        let mut ctx = spec.session.create_execution_ctx();
        let spans = request.resolve_prefix(&answers, spec.row_count, key_spec, &mut ctx)?;
        Ok(spans.map(|spans| spec.in_file_rows(spans)))
    }
}

impl VortexZoneMetaSpec {
    fn answers(
        &self,
        handle: BufferHandle,
        requests: &[MetadataRequest],
    ) -> VortexResult<Option<ZoneAnswers>> {
        let Some(flat) = self.stats_layout.as_opt::<Flat>() else {
            return Ok(None);
        };
        if self.zone_len == 0
            || self.row_count == 0
            || self.base_row.checked_add(self.row_count).is_none()
            || self.stats_layout.row_count() != self.row_count.div_ceil(self.zone_len)
        {
            return Ok(None);
        }
        if usize::try_from(self.stats_layout.row_count()).is_err() {
            return Ok(None);
        }
        let stats = decode_flat_stats_handle(&self.stats_layout, flat, handle, &self.session)?;
        let mut ctx = self.session.create_execution_ctx();
        if !stats.all_valid(&mut ctx)? {
            return Ok(None);
        }
        let table = VortexZoneTable::new(
            &stats,
            self.zone_len,
            self.row_count,
            self.column_dtype.clone(),
            false,
            &mut ctx,
        )?;
        let Some(columns) = requests
            .iter()
            .map(|request| table.answer(request, &mut ctx))
            .collect::<VortexResult<Option<Vec<_>>>>()?
        else {
            return Ok(None);
        };
        let answers = ZoneAnswers {
            zone_row_counts: table.rows().clone(),
            columns,
            fine: false,
        };
        Ok(Some(answers))
    }

    fn in_file_rows<K>(&self, mut spans: ZoneKeySpans<K>) -> ZoneKeySpans<K> {
        // The complete extent was checked before decoding this segment.
        for (range, _) in &mut spans {
            range.start += self.base_row;
            range.end += self.base_row;
        }
        spans
    }
}

fn collect_zoned_specs_recursive(
    layout: &LayoutRef,
    base_row: u64,
    segment_map: &[SegmentSpec],
    object_id: ObjectId,
    session: &VortexSession,
    out: &mut Vec<VortexZoneMetaSpec>,
) -> VortexResult<bool> {
    let row_count = layout.row_count();
    if row_count == 0 {
        return Ok(true);
    }
    if let Some(zoned) = layout.as_opt::<Zoned>() {
        let zone_len = zoned
            .zone_maps()
            .first()
            .and_then(|zm| u64::try_from(zm.zone_len()).ok())
            .unwrap_or(0);
        if zone_len == 0 {
            return Ok(false);
        }
        let Some(stats_layout) = layout.slot(1)? else {
            return Ok(false);
        };
        if stats_layout.as_opt::<Flat>().is_none() {
            return Ok(false);
        }
        let seg_ids = stats_layout.segment_ids();
        let Some(&seg_id) = seg_ids.first() else {
            return Ok(false);
        };
        let seg_idx = usize::try_from(*seg_id).unwrap_or(usize::MAX);
        let Some(spec) = segment_map.get(seg_idx) else {
            return Ok(false);
        };
        let target = ReadTarget::new(
            object_id,
            ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
        );
        out.push(VortexZoneMetaSpec {
            target,
            column_dtype: layout.dtype().clone(),
            base_row,
            zone_len,
            row_count,
            stats_layout,
            session: session.clone(),
        });
        return Ok(true);
    }
    if let Some(chunked) = layout.as_opt::<Chunked>() {
        let mut cur = base_row;
        for idx in 0..chunked.nchildren() {
            let c_len = chunked.child_row_count(idx);
            if c_len > 0 {
                let Some(child) = layout.slot(idx)? else {
                    return Ok(false);
                };
                if child.row_count() != c_len || child.dtype() != layout.dtype() {
                    return Ok(false);
                }
                if !collect_zoned_specs_recursive(
                    &child,
                    cur,
                    segment_map,
                    object_id,
                    session,
                    out,
                )? {
                    return Ok(false);
                }
            }
            let Some(next) = cur.checked_add(c_len) else {
                return Ok(false);
            };
            cur = next;
        }
        return Ok(cur - base_row == row_count);
    }
    Ok(false)
}

/// Extension trait opening a [`SortedProbe<K>`] over a sorted Vortex file (`Footer` + lowered `Plan`).
pub trait VortexSortedProbeExt<K: ProbeKey>: Sized {
    /// Opens a `SortedProbe` over a sorted Vortex file, queuing its `ZonedLayout` auxiliary stats
    /// segment onto `scheduler` (`FetchPriority::Pioneer`) before probing begins.
    fn open_vortex(
        run: VortexRun,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self>;
}

impl<K: ProbeKey + 'static> VortexSortedProbeExt<K> for SortedProbe<K> {
    fn open_vortex(
        run: VortexRun,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        let plan = run.plan_on(&scheduler)?;
        let read_plan = run.key_span_read_plan(key_col)?;
        let probe = SortedProbe::open(plan, key_col, proj_cols, order, order_mode, scheduler);
        Ok(match read_plan {
            Some(read_plan) => probe.with_key_span_read_plan(read_plan),
            None => probe,
        })
    }
}

/// Extension trait opening a [`SortedProbe<RowKey>`] over a sorted Vortex file ordered by a
/// multi-column (or complex-type) [`CompositeKeySpec`] powered by `vortex-row`!
pub trait VortexCompositeSortedProbeExt: Sized {
    /// Opens a `SortedProbe<RowKey>` over a sorted Vortex file ordered by `key_spec`, queuing
    /// leading-column `ZonedLayout` statistics onto `scheduler` (`FetchPriority::Pioneer`) for $O(\log Z)$
    /// `ZoneGallop` zone skipping.
    fn open_vortex_composite(
        run: VortexRun,
        key_spec: CompositeKeySpec,
        proj_cols: ColMask,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self>;
}

impl VortexCompositeSortedProbeExt for SortedProbe<RowKey> {
    fn open_vortex_composite(
        run: VortexRun,
        key_spec: CompositeKeySpec,
        proj_cols: ColMask,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        let plan = run.plan_on(&scheduler)?;
        let read_plan = run.prefix_read_plan(&key_spec)?;
        let probe = SortedProbe::open_composite(plan, key_spec, proj_cols, order_mode, scheduler);
        Ok(match read_plan {
            Some(read_plan) => probe.with_key_span_read_plan(read_plan),
            None => probe,
        })
    }
}
