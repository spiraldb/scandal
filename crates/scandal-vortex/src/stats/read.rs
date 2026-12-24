//! Single-segment zone table acquisition. Decoding and caller-specific projection
//! share a compute turn. Only the caller accepting the result publishes it.

use std::sync::Arc;

use futures::future::BoxFuture;
use scandal::format::{FetchDecode, ResidentBytes};
use scandal::io::{ByteRead, ObjectId, ReadTarget};
use scandal::plan::IoContext;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::{ExecutionCtx, VortexSessionExecute};
use vortex_error::{VortexResult, vortex_err};
use vortex_file::SegmentSpec;
use vortex_layout::LayoutRef;
use vortex_layout::layouts::flat::Flat;
use vortex_session::VortexSession;

use super::decode_flat_stats_handle;
use crate::registry::{DecodedTable, DecodedZoneStatsCache};

pub(super) enum TableInput {
    Absent,
    Decoded(Arc<DecodedTable>),
    Encoded(BufferHandle),
}

pub(super) struct TableRead {
    pub object: ObjectId,
    pub id: u32,
    pub cache: Option<DecodedZoneStatsCache>,
    pub session: VortexSession,
    pub layout: LayoutRef,
    pub dtype: DType,
    pub aggregates: Arc<[AggregateFnRef]>,
    pub zone_len: u64,
    pub rows: u64,
}

impl TableRead {
    fn matches(&self, table: &DecodedTable) -> bool {
        table.raw.len() as u64 == self.layout.row_count()
            && table
                .columns
                .matches(&self.dtype, self.zone_len, self.rows, &self.aggregates)
    }

    pub fn decode(&self, input: TableInput) -> VortexResult<Option<Arc<DecodedTable>>> {
        let handle = match input {
            TableInput::Absent => return Ok(None),
            TableInput::Decoded(table) => return Ok(self.matches(&table).then_some(table)),
            TableInput::Encoded(handle) => handle,
        };
        // A sibling window may have completed the same acquisition.
        if let Some(hit) = self
            .cache
            .as_ref()
            .and_then(|cache| cache.table(self.object, self.id))
        {
            return Ok(self.matches(&hit).then_some(hit));
        }
        let Some(flat) = self.layout.as_opt::<Flat>() else {
            return Ok(None);
        };
        let raw = decode_flat_stats_handle(&self.layout, flat, handle, &self.session)?;
        Ok(DecodedTable::new(
            raw,
            &self.dtype,
            self.zone_len,
            self.rows,
            Arc::clone(&self.aggregates),
            &mut self.session.create_execution_ctx(),
        )?
        .map(Arc::new))
    }

    pub fn stage<'a, T: Send + 'static>(
        self,
        input: Option<TableInput>,
        segments: &[SegmentSpec],
        retain: bool,
        io: &'a mut IoContext<'_>,
        apply: impl FnOnce(Option<Arc<DecodedTable>>) -> VortexResult<T> + Send + 'static,
    ) -> BoxFuture<'a, VortexResult<T>> {
        let target = if input.is_none() {
            segments.get(self.id as usize).map(|spec| {
                ReadTarget::new(
                    self.object,
                    ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
                )
            })
        } else {
            None
        };
        let extent = io.scheduler().object_len(self.object);
        let (cache, object, id) = (self.cache.clone(), self.object, self.id);
        let pending = io.fetch_decode(Project {
            table: self,
            target,
            extent,
            retain,
            input,
            apply,
        });
        Box::pin(async move {
            let (answer, fresh) = pending.await?;
            if let (Some(cache), Some(table)) = (cache, fresh) {
                cache.insert(object, id, table);
            }
            Ok(answer)
        })
    }
}

struct Project<F> {
    table: TableRead,
    target: Option<ReadTarget>,
    extent: Option<u64>,
    retain: bool,
    input: Option<TableInput>,
    apply: F,
}

impl<T, F> FetchDecode for Project<F>
where
    T: Send + 'static,
    F: FnOnce(Option<Arc<DecodedTable>>) -> VortexResult<T> + Send + 'static,
{
    type Output = (T, Option<Arc<DecodedTable>>);

    fn targets(&self) -> &[ReadTarget] {
        self.target.as_slice()
    }

    fn extent(&self) -> Option<(ObjectId, u64)> {
        Some((self.table.object, self.extent?))
    }

    fn retain(&self) -> bool {
        self.retain
    }

    fn decode(
        self,
        mut buffers: Vec<BufferHandle>,
        _: &ResidentBytes<'_>,
        _: &mut ExecutionCtx,
    ) -> VortexResult<Self::Output> {
        let input = match self.input {
            Some(input) => input,
            None if self.target.is_none() => TableInput::Absent,
            None => TableInput::Encoded(
                buffers
                    .pop()
                    .ok_or_else(|| vortex_err!("missing zone segment"))?,
            ),
        };
        let encoded = matches!(input, TableInput::Encoded(_));
        let table = self.table.decode(input)?;
        let fresh = if encoded { table.clone() } else { None };
        Ok(((self.apply)(table)?, fresh))
    }
}
