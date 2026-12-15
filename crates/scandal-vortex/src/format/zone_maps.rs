//! Retain maps already in the footer read. Acquire missing evidence on demand.

use std::sync::Arc;

use futures::future::try_join_all;
use rustc_hash::{FxHashMap, FxHashSet};
use scandal::io::{ByteRead, FetchPriority, ObjectId, ReadTarget};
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
use vortex_layout::layouts::struct_::Struct;
use vortex_layout::layouts::zoned::Zoned;
use vortex_layout::segments::{SegmentId, SegmentSource};

use super::zone_table::VortexZoneTable;
use super::{VortexFileNode, zone_stats};
use crate::builder::FooterTail;
use scandal::format::FileZones;

/// Where one column's zone map lives in the file.
struct ZoneMap {
    column_dtype: DType,
    stats_layout: LayoutRef,
    zone_len: u64,
    zones: usize,
    segment: u32,
}

impl VortexFileNode {
    /// Decode a resident column only on demand. A missing map stays unknown.
    pub(super) fn prefetched_zones(&self, col: FieldId) -> Option<Arc<FileZones>> {
        if let Some(cached) = self.scalar_zones.read().get(&col) {
            return cached.clone();
        }
        let map = self.locate_zone_map(col).ok()??;
        let handle = self.zone_segments.get(&map.segment)?.clone();
        let mut ctx = self.session.create_execution_ctx();
        let stats = self.decode_stats_table(&map, handle, &mut ctx).ok()?;
        let zones = zone_stats::decode_zones(
            &stats,
            map.zone_len,
            self.footer.layout().row_count(),
            self.file_proven_sorted(col),
            &map.column_dtype,
            &mut ctx,
        )
        .ok()
        .map(Arc::new);
        self.scalar_zones
            .write()
            .entry(col)
            .or_insert(zones)
            .clone()
    }

    /// Top-level column `col`'s layout.
    pub(super) fn field_layout(&self, col: FieldId) -> Option<LayoutRef> {
        let root = self.footer.layout();
        if root.dtype().is_struct() {
            root.as_opt::<Struct>()?;
            root.slot(col.0.checked_add(1)?).ok().flatten()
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
        let Some(_) = usize::try_from(segment)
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
        }))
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

    pub(super) fn resident_zone_segments(
        footer: &Footer,
        tail: &FooterTail,
    ) -> VortexResult<FxHashMap<u32, BufferHandle>> {
        let mut segments = FxHashMap::default();
        for id in Self::zone_segment_ids(footer)? {
            let spec = footer
                .segment_map()
                .get(id as usize)
                .ok_or_else(|| vortex_err!("unknown zone map segment {id}"))?;
            if let Some(handle) = tail.segment(spec)? {
                segments.insert(id, handle);
            }
        }
        Ok(segments)
    }

    /// Create an execution-local view for consumers that need synchronous zone
    /// answers. Predicate proofs and ordinary scans fetch via their zone source.
    pub(super) async fn with_required_zones(
        &self,
        object: ObjectId,
        columns: impl Iterator<Item = FieldId> + Send,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Self> {
        let mut wanted = FxHashMap::default();
        for column in columns {
            let Some(map) = self.locate_zone_map(column)? else {
                continue;
            };
            if !self.zone_segments.contains_key(&map.segment) {
                let spec = &self.footer.segment_map()[map.segment as usize];
                wanted.insert(
                    map.segment,
                    ReadTarget::new(
                        object,
                        ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
                    ),
                );
            }
        }
        if wanted.is_empty() {
            return Ok(self.clone());
        }
        let (ids, targets): (Vec<_>, Vec<_>) = wanted.into_iter().unzip();
        let handles = io
            .submit_fetch(targets, FetchPriority::Pioneer)
            .wait()
            .await?;
        let mut file = self.clone();
        Arc::make_mut(&mut file.zone_segments).extend(ids.into_iter().zip(handles));
        // A cached absence on the original file does not apply to this view.
        file.scalar_zones = Arc::default();
        file.zone_tables = Arc::default();
        file.zone_answers = Arc::default();
        Ok(file)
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
        let mut ids = Vec::new();
        let mut seen = FxHashSet::default();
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
                if seen.insert(raw_id) {
                    ids.push(raw_id);
                }
            }
        }
        Ok(ids)
    }
}

#[cfg(test)]
mod tests;
