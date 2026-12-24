//! Price only the data segments touched by surviving rows and physical fields.

use scandal::io::{ByteRead, ReadTarget};
use scandal::plan::{FieldMaskExt, RowSet};
use vortex_array::dtype::{Field, FieldMask};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::struct_::Struct;

use super::FileZoneMaps;
use crate::splits::unwrap_aux_wrappers_cached;

impl FileZoneMaps<'_> {
    pub(super) fn segment_target(&self, id: u32) -> Option<ReadTarget> {
        let spec = self.footer.segment_map().get(id as usize)?;
        Some(ReadTarget::new(
            self.object_id,
            ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
        ))
    }

    /// Return true when the caller has enough information. Unsupported
    /// layouts or unavailable slots contribute no speculative savings.
    pub(super) fn visit_data(
        &self,
        layout: &LayoutRef,
        base: u64,
        masks: &[FieldMask],
        live: &RowSet,
        visit: &mut dyn FnMut(ReadTarget) -> bool,
    ) -> bool {
        let Ok(data) = unwrap_aux_wrappers_cached(layout, self.state) else {
            return false;
        };
        if let Some(flat) = data.as_opt::<Flat>() {
            let id = *flat.segment_id();
            return !self.preloaded.contains_key(&id) && self.segment_target(id).is_some_and(visit);
        }
        if let Some(chunks) = data.as_opt::<Chunked>() {
            let mut start = base;
            for i in 0..chunks.nchildren() {
                let end = start.saturating_add(chunks.child_row_count(i));
                if live.overlaps_range(start..end)
                    && let Ok(Some(child)) = self.slot(&data, i)
                    && self.visit_data(&child, start, masks, live, visit)
                {
                    return true;
                }
                start = end;
            }
        } else if data.as_opt::<Struct>().is_some()
            && let Some(fields) = data.dtype().as_struct_fields_opt()
        {
            for i in masks.resolve_struct_indices(data.dtype()) {
                if let Some(name) = fields.field_name(i)
                    && let Ok(Some(child)) = self.slot(&data, i + 1)
                    && self.visit_data(
                        &child,
                        base,
                        &masks.step(&Field::Name(name.clone())),
                        live,
                        visit,
                    )
                {
                    return true;
                }
            }
        }
        false
    }
}
