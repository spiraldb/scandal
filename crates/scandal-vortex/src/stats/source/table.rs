//! One decoded physical zone table per object and segment. Windows borrow
//! statistics from the shared table without caching their own copies.

use std::sync::Arc;

use vortex_array::VortexSessionExecute;
use vortex_array::arrays::StructArray;
use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_err};
use vortex_layout::layouts::flat::Flat;

use scandal::compile::ZoneStats;
use scandal::io::{ByteRead, ReadTarget};
use scandal::plan::{EvidenceCost, IoCx};

use super::VortexZoneSource;
use crate::stats::extract::{build_prebuilt_from_struct, extract_zone_stats_from_struct};
use crate::stats::{await_zone_read_batch, decode_flat_stats_handle, stage_zone_read_batch};

impl VortexZoneSource {
    fn target(&self) -> Option<ReadTarget> {
        let spec = self
            .segment_map
            .get(usize::try_from(self.segment_id).ok()?)?;
        Some(ReadTarget::new(
            self.object_id,
            ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
        ))
    }

    pub(super) fn cost(&self) -> Option<EvidenceCost> {
        if self
            .shared_state
            .decoded_zone_stats()
            .contains_for_object(self.object_id, self.segment_id)
            || self
                .shared_state
                .get_preloaded_for_object(self.object_id, self.segment_id)
                .is_some()
        {
            return Some(EvidenceCost::InMemory);
        }
        let spec = self
            .segment_map
            .get(usize::try_from(self.segment_id).ok()?)?;
        Some(EvidenceCost::RequiresIo {
            estimated_bytes: usize::try_from(spec.length).unwrap_or(usize::MAX),
        })
    }

    fn decoded(&self) -> Option<StructArray> {
        let (table, _, columns) = self
            .shared_state
            .decoded_zone_stats()
            .get_full_for_object(self.object_id, self.segment_id)?;
        (table.len() == self.window.physical.len()
            && columns
                .col_dtype
                .as_ref()
                .is_none_or(|dtype| dtype == &self.col_dtype))
        .then_some(table)
    }

    fn decode(&self, handle: BufferHandle) -> VortexResult<Option<StructArray>> {
        let Some(flat) = self.stats_layout.as_opt::<Flat>() else {
            return Ok(None);
        };
        let table = decode_flat_stats_handle(&self.stats_layout, flat, handle, &self.session)?;
        let columns = build_prebuilt_from_struct(
            &table,
            &self.col_dtype,
            &self.aggregate_fns,
            self.window.zone_len,
            self.window.full_rows,
            &mut self.session.create_execution_ctx(),
        )?;
        self.shared_state
            .decoded_zone_stats()
            .insert_with_prebuilt_for_object(
                self.object_id,
                self.segment_id,
                table,
                Arc::from([]),
                Arc::new(columns),
            );
        Ok(self.decoded())
    }

    pub(super) fn resident_table(&self) -> VortexResult<Option<StructArray>> {
        if let Some(table) = self.decoded() {
            return Ok(Some(table));
        }
        let Some(handle) = self
            .shared_state
            .get_preloaded_for_object(self.object_id, self.segment_id)
        else {
            return Ok(None);
        };
        self.decode(handle)
    }

    pub(super) async fn stats_table(&self, io: &mut IoCx<'_>) -> VortexResult<Option<StructArray>> {
        if let Some(table) = self.resident_table()? {
            return Ok(Some(table));
        }
        let Some(target) = self.target() else {
            return Ok(None);
        };
        let handle = await_zone_read_batch(stage_zone_read_batch(io, target, true)).await?;
        // A sibling window may have completed the same acquisition.
        match self.decoded() {
            Some(table) => Ok(Some(table)),
            None => self.decode(handle),
        }
    }

    pub(super) fn zone_stats(&self) -> VortexResult<Arc<[ZoneStats]>> {
        let stats = self
            .shared_state
            .decoded_zone_stats()
            .get_or_extract_for_object(self.object_id, self.segment_id, |table| {
                extract_zone_stats_from_struct(
                    table,
                    &self.col_dtype,
                    &self.aggregate_fns,
                    &mut self.session.create_execution_ctx(),
                )
            })?;
        if stats.len() != self.window.physical.len() {
            return Err(vortex_err!(
                "zone statistics do not match physical partition"
            ));
        }
        Ok(stats)
    }

    /// Explicitly warm a ranking key. Later scoring is a non-blocking probe.
    pub(crate) async fn prepare_stats(&self, io: &mut IoCx<'_>) -> VortexResult<()> {
        if self.stats_table(io).await?.is_some() {
            self.zone_stats()?;
        }
        Ok(())
    }
}
