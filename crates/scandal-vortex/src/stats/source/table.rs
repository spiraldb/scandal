//! One decoded physical zone table per object and segment. Windows borrow
//! statistics from the shared table without caching their own copies.

use std::sync::Arc;

use crate::format::VortexZoneTable;
use crate::registry::DecodedTable;
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::arrays::StructArray;
use vortex_array::expr::BoundExpression;
use vortex_error::VortexResult;

use scandal::compile::ZoneStats;
use scandal::compile::evidence::{ZoneFacts, ZoneTable};
use scandal::plan::EvidenceCost;
use vortex_array::ArrayRef;
use vortex_array::{ExecutionCtx, dtype::DType};
use vortex_session::VortexSession;

use super::VortexZoneSource;
use crate::stats::read::{TableInput, TableRead};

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

impl VortexZoneSource {
    pub(super) fn table_read(&self) -> TableRead {
        TableRead {
            object: self.object_id,
            id: self.segment_id,
            cache: Some(self.shared_state.decoded_zone_stats().as_ref().clone()),
            session: self.session.clone(),
            layout: self.stats_layout.clone(),
            dtype: self.col_dtype.clone(),
            aggregates: Arc::clone(&self.aggregate_fns),
            zone_len: self.window.zone_len,
            rows: self.window.full_rows,
        }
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

    pub(super) fn decoded(&self) -> Option<Arc<DecodedTable>> {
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

    pub(super) fn resident_table(&self) -> Option<TableInput> {
        if let Some(table) = self.decoded() {
            return Some(TableInput::Decoded(table));
        }
        self.shared_state
            .get_preloaded_for_object(self.object_id, self.segment_id)
            .map(TableInput::Encoded)
    }

    // The synchronous resident API runs on the caller's compute turn.
    pub(super) fn decode_table(
        &self,
        input: TableInput,
    ) -> VortexResult<Option<Arc<DecodedTable>>> {
        match input {
            TableInput::Absent => Ok(None),
            TableInput::Decoded(table) => Ok(Some(table)),
            TableInput::Encoded(_) => {
                if let Some(table) = self.table_read().decode(input)? {
                    self.shared_state.decoded_zone_stats().insert(
                        self.object_id,
                        self.segment_id,
                        table,
                    );
                }
                Ok(self.decoded())
            }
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
        let columns = VortexZoneTable::new(&raw, zone_len, rows, dtype.clone(), aggregates);
        Ok(Some(Self {
            raw,
            columns,
            stats: Default::default(),
        }))
    }
}
