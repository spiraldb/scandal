//! Reading zone maps: prefetching every zoned column's stats segment at open, and decoding one
//! column's per-zone statistics on first use.

use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;

use futures::future::try_join_all;
use rustc_hash::FxHashMap;
use scandal::io::{ByteRead, ObjectId, Priority, ReadBatchBuilder, ReadBatchStep, ReadTarget};
use scandal::plan::{FieldId, IoCx};
use vortex_array::arrays::StructArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::serde::SerializedArray;
use vortex_array::{ExecutionCtx, VortexSessionExecute as _};
use vortex_error::{VortexResult, vortex_err};
use vortex_file::Footer;
use vortex_layout::LayoutRef;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::zoned::Zoned;
use vortex_layout::segments::{SegmentId, SegmentSource};

use super::zone_table::VortexZoneTable;
use super::{VortexFileMetadata, VortexZoneStatEntry};

/// A column's zone length and one statistics entry per zone.
pub(super) type ZoneStatColumn = (u64, Arc<[VortexZoneStatEntry]>);

/// Where one column's zone map lives in the file.
struct ZoneMap {
    column_dtype: DType,
    stats_layout: LayoutRef,
    zone_len: u64,
    zones: usize,
    segment: u32,
    read: ByteRead,
}

impl VortexFileMetadata {
    /// Column `col`'s zone length and per-zone statistics, decoded from its zone map on first use;
    /// `None` when the column has no usable zone map.
    pub(super) async fn zone_stat_column(
        &self,
        col: FieldId,
        object: ObjectId,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Option<ZoneStatColumn>> {
        if let Some(cached) = self.zone_bounds.read().get(&col) {
            return Ok(cached.clone());
        }
        let decoded = match self.locate_zone_map(col)? {
            None => None,
            Some(map) => {
                let handle = match self.zone_segments.get(&map.segment) {
                    Some(handle) => handle.clone(),
                    None => {
                        fetch_one(
                            io,
                            ReadTarget {
                                object,
                                read: map.read,
                            },
                        )
                        .await?
                    }
                };
                Some((map.zone_len, self.decode_zone_map(&map, handle)?))
            }
        };
        self.zone_bounds.write().insert(col, decoded.clone());
        Ok(decoded)
    }

    /// Like [`Self::zone_stat_column`], but without I/O: `None` also when the column's zone map
    /// was not prefetched or does not decode.
    pub(super) fn prefetched_zone_stat_column(&self, col: FieldId) -> Option<ZoneStatColumn> {
        if let Some(cached) = self.zone_bounds.read().get(&col) {
            return cached.clone();
        }
        let Some(map) = self.locate_zone_map(col).ok()? else {
            self.zone_bounds.write().insert(col, None);
            return None;
        };
        let handle = self.zone_segments.get(&map.segment)?.clone();
        let decoded = (map.zone_len, self.decode_zone_map(&map, handle).ok()?);
        self.zone_bounds.write().insert(col, Some(decoded.clone()));
        Some(decoded)
    }

    /// Top-level column `col`'s layout.
    pub(super) fn field_layout(&self, col: FieldId) -> Option<LayoutRef> {
        let root = self.footer.layout();
        if root.dtype().is_struct() {
            root.slot(col.0 + 1).ok().flatten()
        } else {
            (col.0 == 0).then(|| Arc::clone(root))
        }
    }

    /// Rows per zone of column `col`'s zone map, when it has one.
    pub(super) fn zone_len(&self, col: FieldId) -> Option<u64> {
        self.field_layout(col)?
            .as_opt::<Zoned>()?
            .zone_maps()
            .first()
            .and_then(|zm| u64::try_from(zm.zone_len()).ok())
            .filter(|&zl| zl > 0)
    }

    /// Where column `col`'s zone map lives, or `None` when it has no usable one.
    fn locate_zone_map(&self, col: FieldId) -> VortexResult<Option<ZoneMap>> {
        let Some(field_layout) = self.field_layout(col) else {
            return Ok(None);
        };
        let Some(zone_len) = field_layout
            .as_opt::<Zoned>()
            .and_then(|z| z.zone_maps().first().map(|zm| zm.zone_len()))
            .and_then(|zl| u64::try_from(zl).ok())
            .filter(|&zl| zl > 0)
        else {
            return Ok(None);
        };
        let Some(stats_layout) = field_layout.slot(1)? else {
            return Ok(None);
        };
        if stats_layout.as_opt::<Flat>().is_none() {
            return Ok(None);
        }
        let Some(&segment) = stats_layout.segment_ids().first() else {
            return Ok(None);
        };
        let segment = *segment;
        let Some(spec) = usize::try_from(segment)
            .ok()
            .and_then(|i| self.footer.segment_map().get(i))
        else {
            return Ok(None);
        };
        let zones = usize::try_from(stats_layout.row_count()).unwrap_or(0);
        if zones == 0 {
            return Ok(None);
        }
        Ok(Some(ZoneMap {
            column_dtype: field_layout.dtype().clone(),
            stats_layout,
            zone_len,
            zones,
            segment,
            read: ByteRead::Range {
                offset: spec.offset,
                len: spec.length,
                alignment: spec.alignment,
            },
        }))
    }

    fn decode_zone_map(
        &self,
        map: &ZoneMap,
        handle: BufferHandle,
    ) -> VortexResult<Arc<[VortexZoneStatEntry]>> {
        let mut ctx = self.session.create_execution_ctx();
        let stats = self.decode_stats_table(map, handle, &mut ctx)?;
        let entries =
            VortexZoneStatEntry::decode_all(&stats, map.zones, &map.column_dtype, &mut ctx)?;
        Ok(Arc::from(entries))
    }

    /// Column `col`'s prefetched zone map as a canonical zone table, decoded on first use and
    /// kept; `None` when the column has no usable, prefetched zone map.
    pub(super) fn prefetched_zone_table(&self, col: FieldId) -> Option<Arc<VortexZoneTable>> {
        if let Some(cached) = self.zone_tables.read().get(&col) {
            return cached.clone();
        }
        let table = self.decode_zone_table(col).ok().flatten().map(Arc::new);
        self.zone_tables.write().entry(col).or_insert(table).clone()
    }

    fn decode_zone_table(&self, col: FieldId) -> VortexResult<Option<VortexZoneTable>> {
        let Some(map) = self.locate_zone_map(col)? else {
            return Ok(None);
        };
        let Some(handle) = self.zone_segments.get(&map.segment).cloned() else {
            return Ok(None);
        };
        let mut ctx = self.session.create_execution_ctx();
        let stats = self.decode_stats_table(&map, handle, &mut ctx)?;
        VortexZoneTable::new(
            &stats,
            map.zone_len,
            self.footer.layout().row_count(),
            map.column_dtype,
            self.file_proven_sorted(col),
            &mut ctx,
        )
        .map(Some)
    }

    /// The zone map's stats table: one field per statistic, one row per zone.
    fn decode_stats_table(
        &self,
        map: &ZoneMap,
        handle: BufferHandle,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<StructArray> {
        let flat = map
            .stats_layout
            .as_opt::<Flat>()
            .ok_or_else(|| vortex_err!("zone map is not a flat layout"))?;
        let parts = match flat.array_tree() {
            Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree.clone(), handle)?,
            None => SerializedArray::try_from(handle)?,
        };
        let array = parts.decode(
            map.stats_layout.dtype(),
            map.zones,
            flat.array_ctx(),
            &self.session,
        )?;
        array.execute::<StructArray>(ctx)
    }

    /// Reads the zone-map segment of every zoned top-level column in one batch.
    pub(super) async fn prefetch_zone_segments(
        footer: &Footer,
        object: ObjectId,
        io: &mut IoCx<'_>,
    ) -> VortexResult<FxHashMap<u32, BufferHandle>> {
        let wanted: Vec<(u32, ReadTarget)> = Self::zone_segment_ids(footer)?
            .into_iter()
            .filter_map(|raw_id| {
                let spec = usize::try_from(raw_id)
                    .ok()
                    .and_then(|i| footer.segment_map().get(i))?;
                Some((
                    raw_id,
                    ReadTarget {
                        object,
                        read: ByteRead::Range {
                            offset: spec.offset,
                            len: spec.length,
                            alignment: spec.alignment,
                        },
                    },
                ))
            })
            .collect();
        if wanted.is_empty() {
            return Ok(FxHashMap::default());
        }
        let handles = fetch_batch(io, wanted.iter().map(|&(_, target)| target), true).await?;
        Ok(wanted.into_iter().map(|(id, _)| id).zip(handles).collect())
    }

    /// Requests the zone-map segment of every zoned top-level column from `segments`.
    pub(super) async fn request_zone_segments(
        footer: &Footer,
        segments: &dyn SegmentSource,
    ) -> VortexResult<FxHashMap<u32, BufferHandle>> {
        let ids = Self::zone_segment_ids(footer)?;
        let handles =
            try_join_all(ids.iter().map(|&id| segments.request(SegmentId::from(id)))).await?;
        Ok(ids.into_iter().zip(handles).collect())
    }

    /// The zone-map segments of every zoned top-level column, each once.
    fn zone_segment_ids(footer: &Footer) -> VortexResult<Vec<u32>> {
        let root = footer.layout();
        let mut ids: Vec<u32> = Vec::new();
        for idx in 0..root.nslots().saturating_sub(1) {
            let Some(field_layout) = root.slot(idx + 1)? else {
                continue;
            };
            if field_layout.as_opt::<Zoned>().is_none() {
                continue;
            }
            let Some(stats_layout) = field_layout.slot(1)? else {
                continue;
            };
            for seg_id in stats_layout.segment_ids() {
                let raw_id = *seg_id;
                if !ids.contains(&raw_id) {
                    ids.push(raw_id);
                }
            }
        }
        Ok(ids)
    }
}

/// Fetches one zone-map segment without retaining it in `io`'s scope.
async fn fetch_one(io: &mut IoCx<'_>, target: ReadTarget) -> VortexResult<BufferHandle> {
    fetch_batch(io, [target], false)
        .await?
        .pop()
        .ok_or_else(|| vortex_err!("empty ReadBatch result"))
}

/// Fetches `targets` as one `Pioneer` batch, flushing under `io`'s scope when `in_scope`.
async fn fetch_batch(
    io: &mut IoCx<'_>,
    targets: impl IntoIterator<Item = ReadTarget>,
    in_scope: bool,
) -> VortexResult<Vec<BufferHandle>> {
    let targets: Vec<ReadTarget> = targets.into_iter().collect();
    let mut builder = ReadBatchBuilder::with_capacity(targets.len());
    for target in targets {
        let _ = builder.add_fetch(target);
    }
    let batch = io.session_mut().submit_batch(builder, Priority::Pioneer);
    if in_scope {
        io.flush();
    } else {
        let scheduler = Arc::clone(io.scheduler());
        scheduler.flush(io.session_mut(), None);
    }
    poll_fn(|cx| match batch.poll() {
        ReadBatchStep::Ready(res) => Poll::Ready(res.map_err(|e| vortex_err!("{e}"))),
        ReadBatchStep::Blocked(waiter) => {
            if waiter.register(cx.waker().clone()) {
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        }
    })
    .await
}
