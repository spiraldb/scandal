//! Batched acquisition of sorted key bounds across runs and physical groups.

use std::fmt;
use std::ops::ControlFlow;
use std::sync::Arc;

use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::ZoneKeySpans;
use crate::io::{
    FetchPriority, IoScheduler, IoScope, IoSession, ReadBatch, ReadBatchBuilder, ReadBatchStep,
    ReadTarget,
};
use crate::kernel::{CompositeKeySpec, SortOrder};
use crate::plan::{FieldOrdinal, Plan};
use crate::sync::Waiter;

type Decoder<K> =
    Box<dyn FnOnce(BufferHandle, SortOrder) -> VortexResult<Option<ZoneKeySpans<K>>> + Send>;

/// Statistics reads for one sorted run. The physical plan and scheduler identify
/// the open file. The format must derive the plan, read targets and decoders
/// from the same snapshot and physical key. The scheduler checks object
/// consistency across reads but cannot verify a decoder's provenance. Keep
/// this construction private to the opened format object.
pub struct KeySpanReadPlan<K> {
    plan: Arc<Plan>,
    scheduler: Arc<IoScheduler>,
    key: FieldOrdinal,
    composite: Option<CompositeKeySpec>,
    groups: Vec<(ReadTarget, Decoder<K>)>,
}

impl<K> KeySpanReadPlan<K> {
    /// Starts a description without submitting I/O. Empty descriptions cost no reads.
    #[must_use]
    pub fn new(
        plan: Arc<Plan>,
        scheduler: Arc<IoScheduler>,
        key: FieldOrdinal,
        composite: Option<CompositeKeySpec>,
    ) -> Self {
        Self {
            plan,
            scheduler,
            key,
            composite,
            groups: Vec::new(),
        }
    }

    /// Adds a physical group in row order. Return file-relative ranges, or
    /// `None` for unknown bounds. A gap prevents whole-run merge passthrough.
    pub fn push(
        &mut self,
        target: ReadTarget,
        decode: impl FnOnce(BufferHandle, SortOrder) -> VortexResult<Option<ZoneKeySpans<K>>>
        + Send
        + 'static,
    ) {
        self.groups.push((target, Box::new(decode)));
    }
}

pub(crate) struct PendingKeySpanReads<K> {
    batch: ReadBatch,
    runs: Vec<(usize, Vec<Decoder<K>>)>,
}

impl<K> fmt::Debug for PendingKeySpanReads<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingKeySpanReads")
            .field("batch", &self.batch)
            .field("runs", &self.runs.len())
            .finish()
    }
}

impl<K> PendingKeySpanReads<K> {
    pub(crate) fn submit<'a>(
        read_plans: Vec<(usize, KeySpanReadPlan<K>)>,
        plan: impl Fn(usize) -> Option<&'a Arc<Plan>>,
        key: FieldOrdinal,
        composite: Option<&CompositeKeySpec>,
        scope: &IoScope,
        session: &mut IoSession,
        requests: &mut usize,
    ) -> VortexResult<Option<Self>> {
        let mut builder = ReadBatchBuilder::default();
        let mut runs = Vec::new();
        for (index, read_plan) in read_plans {
            let Some((first, _)) = read_plan.groups.first() else {
                continue;
            };
            vortex_ensure!(
                plan(index).is_some_and(|p| Arc::ptr_eq(p, &read_plan.plan))
                    && Arc::ptr_eq(scope.scheduler(), &read_plan.scheduler)
                    && read_plan.key == key
                    && read_plan.composite.as_ref() == composite
                    && read_plan
                        .groups
                        .iter()
                        .all(|(target, _)| target.object == first.object),
                "Key metadata does not belong to sorted run {index}"
            );
            let mut decoders = Vec::with_capacity(read_plan.groups.len());
            for (target, decode) in read_plan.groups {
                builder.add_fetch(target);
                decoders.push(decode);
            }
            runs.push((index, decoders));
        }
        if runs.is_empty() {
            return Ok(None);
        }
        *requests += builder.fetch_len();
        let batch = scope.submit_batch(session, builder, FetchPriority::Pioneer);
        Ok(Some(Self { batch, runs }))
    }

    /// Detach the ready slots and their decoders from the I/O continuation.
    pub(crate) fn poll(&mut self) -> VortexResult<ControlFlow<Waiter, KeySpanInputs<K>>> {
        match self.batch.poll() {
            ReadBatchStep::Blocked(waiter) => Ok(ControlFlow::Break(waiter)),
            ReadBatchStep::Ready(result) => Ok(ControlFlow::Continue(KeySpanInputs {
                handles: result.map_err(|e| vortex_err!("{e}"))?,
                runs: std::mem::take(&mut self.runs),
            })),
        }
    }
}

pub(crate) struct KeySpanInputs<K> {
    handles: Vec<BufferHandle>,
    runs: Vec<(usize, Vec<Decoder<K>>)>,
}

impl<K> KeySpanInputs<K> {
    /// ReadBatch returns handles in slot order, including duplicate targets.
    /// Consume every slot even when a group is unknown. The probe accepts
    /// sparse coverage and merge validates a complete partition before use.
    pub(crate) fn decode(self, order: SortOrder) -> VortexResult<Vec<(usize, ZoneKeySpans<K>)>> {
        let mut handles = self.handles.into_iter();
        let mut decoded = Vec::with_capacity(self.runs.len());
        for (index, groups) in self.runs {
            let mut spans = Vec::new();
            for decode in groups {
                let handle = handles
                    .next()
                    .ok_or_else(|| vortex_err!("Missing key metadata slot"))?;
                if let Some(group) = decode(handle, order)? {
                    if spans.is_empty() {
                        spans = group;
                    } else {
                        spans.extend(group);
                    }
                }
            }
            if !spans.is_empty() {
                decoded.push((index, spans));
            }
        }
        Ok(decoded)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vortex_array::buffer::BufferHandle;
    use vortex_array::dtype::DType;
    use vortex_buffer::ByteBuffer;
    use vortex_error::VortexResult;

    use super::{Decoder, KeySpanReadPlan, PendingKeySpanReads};
    use crate::io::{
        ByteRead, FetchPriority, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec,
        PhysicalReadResult, ReadBatchBuilder, ReadTarget,
    };
    use crate::kernel::{SortOrder, ZoneKeySpan};
    use crate::plan::{FieldOrdinal, Plan};

    #[test]
    fn rejects_misbound_groups_before_submitting_any_run() {
        let scheduler = Arc::new(IoScheduler::default());
        let scope = scheduler.scope();
        let mut session = scope.session();
        let plan = Arc::new(Plan::Empty { dtype: DType::Null });
        let key = FieldOrdinal(0);
        let read_plan = || {
            let mut read_plan =
                KeySpanReadPlan::<i64>::new(Arc::clone(&plan), Arc::clone(&scheduler), key, None);
            read_plan.push(
                ReadTarget::new(ObjectId(0), ByteRead::range(0, 8)),
                |_, _| Ok(None),
            );
            read_plan
        };
        let mut wrong_file = read_plan();
        wrong_file.plan = Arc::new(Plan::Empty { dtype: DType::Null });
        let mut wrong_namespace = read_plan();
        wrong_namespace.scheduler = Arc::new(IoScheduler::default());
        let mut wrong_key = read_plan();
        wrong_key.key = FieldOrdinal(1);
        let mut mixed_objects = read_plan();
        mixed_objects.push(
            ReadTarget::new(ObjectId(1), ByteRead::range(8, 8)),
            |_, _| Ok(None),
        );
        for mismatch in [wrong_file, wrong_namespace, wrong_key, mixed_objects] {
            let mut requests = 0;
            let result = PendingKeySpanReads::submit(
                vec![(0, read_plan()), (1, mismatch)],
                |_| Some(&plan),
                key,
                None,
                &scope,
                &mut session,
                &mut requests,
            );
            assert!(result.is_err());
            assert_eq!(requests, 0);
        }
    }

    fn group(row: u64) -> Decoder<i64> {
        Box::new(move |handle, _| {
            let key = handle.as_host().as_slice()[0];
            Ok((key != 0).then(|| {
                let value = i64::from(key);
                vec![(
                    row..row + 1,
                    ZoneKeySpan::Bounded {
                        min: value,
                        max: value,
                        has_nulls: false,
                    },
                )]
            }))
        })
    }

    #[test]
    fn missing_middle_group_preserves_slot_order_and_other_runs() -> VortexResult<()> {
        let io = Arc::new(IoScheduler::default());
        let scope = io.scope();
        let mut session = scope.session();
        let mut builder = ReadBatchBuilder::with_capacity(5);
        let object = io.register(ObjectSpec::new(
            ObjectIdentity::named("spans"),
            5,
            None,
            Some(5),
        ));
        for offset in 0..5 {
            builder.add_fetch(ReadTarget::new(object, ByteRead::range(offset, 1)));
        }
        let batch = scope.submit_batch(&mut session, builder, FetchPriority::Normal);
        let mut reads = Vec::new();
        assert_eq!(io.take_reads(5, &mut reads), 5);
        let mut wave = PendingKeySpanReads {
            batch,
            runs: vec![
                (0, vec![group(0), group(1), group(2)]),
                (2, vec![group(0), group(1)]),
            ],
        };
        let order = SortOrder::ascending_sql();
        for (slot, key) in [(4, 52), (2, 33), (0, 11), (3, 41), (1, 0)] {
            assert!(wave.poll()?.is_break());
            let read = reads
                .iter()
                .find(|r| r.read == ByteRead::range(slot, 1))
                .expect("published key group");
            io.complete(
                read.id,
                Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(ByteBuffer::full(key, 1)),
                    None,
                )),
            );
        }
        let inputs = wave.poll()?.continue_value().expect("all key groups ready");
        let installed = inputs.decode(order)?;
        assert_eq!(installed.len(), 2);
        assert_eq!(installed[0].0, 0);
        assert_eq!(installed[1].0, 2);
        let sparse = &installed[0].1;
        assert_eq!(sparse.len(), 2);
        assert_eq!(sparse[1].0, 2..3);
        assert!(matches!(sparse[1].1, ZoneKeySpan::Bounded { min: 33, .. }));
        assert!(!ZoneKeySpan::covers(sparse, 3, order));
        let complete = &installed[1].1;
        assert!(ZoneKeySpan::covers(complete, 2, order));
        assert!(matches!(
            complete[0].1,
            ZoneKeySpan::Bounded { min: 41, .. }
        ));
        Ok(())
    }
}
