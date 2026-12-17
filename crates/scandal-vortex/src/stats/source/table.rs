//! One decoded physical zone table per object and segment. Windows borrow
//! statistics from the shared table without caching their own copies.

use std::sync::Arc;

use crate::format::VortexZoneTable;
use crate::registry::DecodedTable;
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::arrays::StructArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::expr::BoundExpression;
use vortex_error::VortexResult;
use vortex_layout::layouts::flat::Flat;

use scandal::compile::ZoneStats;
use scandal::compile::evidence::{ZoneFacts, ZoneTable};
use scandal::io::{ByteRead, FormatBatch, ReadTarget};
use scandal::plan::{EvidenceCost, IoContext};
use vortex_array::ArrayRef;
use vortex_array::{ExecutionCtx, dtype::DType};
use vortex_session::VortexSession;

use super::VortexZoneSource;

use crate::stats::{await_zone_read_batch, decode_flat_stats_handle, stage_zone_read_batch};

impl ZoneTable for DecodedTable {
    fn zones(&self) -> usize {
        self.raw.len()
    }

    fn stats(&self, ctx: &mut ExecutionCtx) -> VortexResult<Arc<[Option<ZoneStats>]>> {
        self.stats(ctx)
    }

    fn proof_column(
        &self,
        agg: &AggregateFnRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        self.columns.proof_column(agg, ctx)
    }
}

/// A resident proof uses only the physical ordinals of this split. Keep
/// scalar materialization lazy even when many workers open the same table.
pub(super) struct WindowTable {
    pub(super) table: Arc<DecodedTable>,
    pub(super) window: super::ZoneWindow,
    pub(super) session: VortexSession,
}

impl ZoneTable for WindowTable {
    fn zones(&self) -> usize {
        self.window.ordinals.len()
    }

    fn stats(&self, _: &mut ExecutionCtx) -> VortexResult<Arc<[Option<ZoneStats>]>> {
        let mut ctx = self.session.create_execution_ctx();
        if self.window.rows == (0..self.window.full_rows) {
            return self.table.stats(&mut ctx);
        }
        if let Some(stats) = self.table.stats.get() {
            return Ok(self.window.projected_stats(stats).into());
        }
        // Independent workers must not each unpack the entire physical table
        // for a scalar fallback on their own split.
        (0..self.zones())
            .map(|zone| {
                let Some((idx, rows, physical)) = self.window.coverage(zone) else {
                    return Ok(None);
                };
                let stats = self.table.columns.stat_at(idx, &mut ctx)?;
                Ok(Some(stats.project_to_subrange(rows, physical)))
            })
            .collect()
    }

    fn proof_column(
        &self,
        agg: &AggregateFnRef,
        _: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        self.window
            .proof_column(&self.table, agg, &mut self.session.create_execution_ctx())
    }
}

pub(super) enum TableInput {
    Absent,
    Decoded(Arc<DecodedTable>),
    Encoded(BufferHandle),
}

pub(super) enum StagedTable<'s> {
    Resident(TableInput),
    Read(FormatBatch<'s>),
}

impl StagedTable<'_> {
    pub(super) async fn resolve(self) -> VortexResult<TableInput> {
        match self {
            Self::Resident(input) => Ok(input),
            Self::Read(batch) => Ok(TableInput::Encoded(await_zone_read_batch(batch).await?)),
        }
    }
}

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

    fn decoded(&self) -> Option<Arc<DecodedTable>> {
        let table = self
            .shared_state
            .decoded_zone_stats()
            .table(self.object_id, self.segment_id)?;
        table
            .columns
            .matches(
                &self.col_dtype,
                self.window.zone_len,
                self.window.full_rows,
                &self.aggregate_fns,
            )
            .then_some(table)
    }

    fn decode(&self, handle: BufferHandle) -> VortexResult<Option<Arc<DecodedTable>>> {
        let Some(flat) = self.stats_layout.as_opt::<Flat>() else {
            return Ok(None);
        };
        let raw = decode_flat_stats_handle(&self.stats_layout, flat, handle, &self.session)?;
        let Some(table) = DecodedTable::new(
            raw,
            &self.col_dtype,
            self.window.zone_len,
            self.window.full_rows,
            Arc::clone(&self.aggregate_fns),
            &mut self.session.create_execution_ctx(),
        )?
        else {
            return Ok(None);
        };
        let inserted =
            self.shared_state
                .decoded_zone_stats()
                .insert(self.object_id, self.segment_id, table);
        Ok(inserted
            .columns
            .matches(
                &self.col_dtype,
                self.window.zone_len,
                self.window.full_rows,
                &self.aggregate_fns,
            )
            .then_some(inserted))
    }

    pub(super) fn resident_table(&self) -> Option<TableInput> {
        if let Some(table) = self.decoded() {
            return Some(TableInput::Decoded(table));
        }
        self.shared_state
            .get_preloaded_for_object(self.object_id, self.segment_id)
            .map(TableInput::Encoded)
    }

    pub(super) fn prepare_table<'s>(
        &self,
        input: Option<TableInput>,
        io: &mut IoContext<'s>,
    ) -> StagedTable<'s> {
        if let Some(input) = input {
            return StagedTable::Resident(input);
        }
        let Some(target) = self.target() else {
            return StagedTable::Resident(TableInput::Absent);
        };
        StagedTable::Read(stage_zone_read_batch(io, target, true))
    }

    pub(super) fn decode_table(
        &self,
        input: TableInput,
    ) -> VortexResult<Option<Arc<DecodedTable>>> {
        match input {
            TableInput::Absent => Ok(None),
            TableInput::Decoded(table) => Ok(Some(table)),
            // A sibling window may have completed the same acquisition.
            TableInput::Encoded(handle) => match self.decoded() {
                Some(table) => Ok(Some(table)),
                None => self.decode(handle),
            },
        }
    }

    pub(super) fn facts(
        &self,
        table: &DecodedTable,
        input: BoundExpression,
    ) -> VortexResult<ZoneFacts> {
        let stats = table.stats(&mut self.session.create_execution_ctx())?;
        if self.window.local == self.window.physical
            && self.window.rows == (0..self.window.full_rows)
        {
            ZoneFacts::shared_column(self.window.local.clone(), input, stats)
        } else {
            ZoneFacts::column(
                self.window.local.clone(),
                input,
                self.window.projected_stats(&stats),
            )
        }
    }

    /// Bind the same physical partition for ranking and for dynamic
    /// proofs over the parent struct. Scoring alone never rejects a row.
    pub(crate) async fn prepare_stats(
        &self,
        field: BoundExpression,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Option<ZoneFacts>> {
        let input = self
            .prepare_table(self.resident_table(), io)
            .resolve()
            .await?;
        let source = self.clone();
        io.compute(move |_| {
            source
                .decode_table(input)?
                .map(|table| source.facts(&table, field))
                .transpose()
        })
        .await
    }
}

impl DecodedTable {
    pub(crate) fn new(
        raw: StructArray,
        dtype: &DType,
        zone_len: u64,
        rows: u64,
        aggregates: Arc<[AggregateFnRef]>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Self>> {
        if zone_len == 0 || raw.len() as u64 != rows.div_ceil(zone_len) || !raw.all_valid(ctx)? {
            return Ok(None);
        }
        let columns = VortexZoneTable::new(&raw, zone_len, rows, dtype.clone(), aggregates, ctx)?;
        Ok(Some(Self {
            raw,
            columns,
            stats: Default::default(),
        }))
    }
}
