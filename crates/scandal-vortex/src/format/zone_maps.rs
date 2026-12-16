//! Retain zone maps covered by the footer read. Planning requests other maps on demand.

use rustc_hash::{FxHashMap, FxHashSet};
use scandal::plan::{FieldOrdinal, IoContext};
use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_err};
use vortex_file::Footer;
use vortex_layout::layouts::zoned::Zoned;

use super::VortexFileNode;
use crate::builder::FooterTail;
use crate::stats::FileZoneMaps;

/// Where one column's zone map lives in the file.
impl FileZoneMaps<'_> {
    pub(super) fn field_layout(&self, col: FieldOrdinal) -> Option<vortex_layout::LayoutRef> {
        self.footer.layout().slot(col.0 + 1).ok().flatten()
    }

    pub(super) fn zone_len(&self, col: FieldOrdinal) -> Option<u64> {
        self.field_layout(col)?
            .as_opt::<Zoned>()?
            .zone_maps()
            .first()
            .and_then(|zm| u64::try_from(zm.zone_len()).ok())
    }
}

impl VortexFileNode {
    /// Keep only zone maps already present in the footer tail without issuing I/O.
    pub(super) async fn resident_zone_segments(
        footer: &Footer,
        tail: FooterTail,
        io: &mut IoContext<'_>,
    ) -> VortexResult<FxHashMap<u32, BufferHandle>> {
        // Resolving a field slot materializes its layout. A metadata-only tail
        // cannot supply zone maps, so leave unrelated fields unopened.
        if !tail.covers_segments(footer.segment_map()) {
            return Ok(FxHashMap::default());
        }
        let footer = footer.clone();
        io.compute(move |_| {
            let mut segments = FxHashMap::default();
            for id in Self::zone_segment_ids(&footer)? {
                let spec = footer
                    .segment_map()
                    .get(id as usize)
                    .ok_or_else(|| vortex_err!("unknown zone map segment {id}"))?;
                if let Some(handle) = tail.segment(spec)? {
                    segments.insert(id, handle);
                }
            }
            Ok(segments)
        })
        .await
    }

    /// The zone-map segments of every zoned top-level column, each once.
    fn zone_segment_ids(footer: &Footer) -> VortexResult<FxHashSet<u32>> {
        let root = footer.layout();
        let mut ids = FxHashSet::default();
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
                ids.insert(*seg_id);
            }
        }
        Ok(ids)
    }
}
