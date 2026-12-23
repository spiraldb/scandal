//! One whole-file lowering for sorted probes and merges.

use std::sync::Arc;

use scandal::io::{IoScheduler, ObjectId, ObjectSpec};
use scandal::kernel::{CompositeKeySpec, ProbeKey, RowKey, SortOrder};
use scandal::operator::ordered::{KeySpanReadPlan, ZoneKeySpans};
use scandal::plan::{FieldOrdinal, IoContext, Plan};
use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_bail};
use vortex_file::Footer;
use vortex_session::VortexSession;

use super::VortexPlanBuilder;
use crate::ordered::{VortexKeySpans, VortexZoneMetaSpec};
use crate::registry::VortexSharedState;

/// A whole-file plan and the physical metadata from the same open. Object IDs
/// are local to the scheduler that opened the run.
#[derive(Clone, Debug)]
pub struct VortexRun {
    footer: Footer,
    plan: Arc<Plan>,
    shared_state: Arc<VortexSharedState>,
    object_id: ObjectId,
    session: VortexSession,
    scheduler: Arc<IoScheduler>,
}

impl VortexRun {
    /// Opens a sorted file without pruning or changing physical row coordinates.
    pub async fn open(
        object: &ObjectSpec,
        session: VortexSession,
        target_morsel_rows: Option<u64>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Self> {
        let id = io.bind_object(object)?;
        VortexPlanBuilder::new(session, id)
            .with_target_morsel_rows(target_morsel_rows)
            .open_run(io)
            .await
    }

    #[must_use]
    pub const fn footer(&self) -> &Footer {
        &self.footer
    }

    #[cfg(feature = "merge")]
    pub(crate) const fn object_id(&self) -> ObjectId {
        self.object_id
    }

    #[cfg(feature = "merge")]
    pub(crate) fn preloaded_segment(&self, seg_id: u32) -> Option<BufferHandle> {
        self.shared_state
            .get_preloaded_for_object(self.object_id, seg_id)
    }

    /// Returns the whole-file plan after checking the object ID namespace.
    pub fn plan_on(&self, scheduler: &Arc<IoScheduler>) -> VortexResult<Arc<Plan>> {
        if !Arc::ptr_eq(scheduler, &self.scheduler) {
            vortex_bail!("Vortex run belongs to a different I/O scheduler");
        }
        Ok(Arc::clone(&self.plan))
    }

    /// Describes a primitive key's metadata for a mixed-format merge or sorted probe.
    pub fn key_span_read_plan<K: ProbeKey + 'static>(
        &self,
        key: FieldOrdinal,
    ) -> VortexResult<Option<KeySpanReadPlan<K>>> {
        self.group_read_plan(key, None, VortexKeySpans::decode_spec::<K>)
    }

    pub(crate) fn prefix_read_plan(
        &self,
        key: &CompositeKeySpec,
    ) -> VortexResult<Option<KeySpanReadPlan<RowKey>>> {
        let prefix = key.clone();
        self.group_read_plan(
            key.leading().field,
            Some(key.clone()),
            move |spec, handle, _| {
                VortexKeySpans::decode_composite_leading_spec(spec, handle, &prefix)
            },
        )
    }

    fn group_read_plan<K>(
        &self,
        key: FieldOrdinal,
        composite: Option<CompositeKeySpec>,
        decode: impl Fn(
            &VortexZoneMetaSpec,
            BufferHandle,
            SortOrder,
        ) -> VortexResult<Option<ZoneKeySpans<K>>>
        + Clone
        + Send
        + 'static,
    ) -> VortexResult<Option<KeySpanReadPlan<K>>> {
        let Some(groups) = VortexKeySpans::resolve_specs_with_state(
            &self.footer,
            key,
            self.object_id,
            &self.session,
            Some(&self.shared_state),
        )?
        else {
            return Ok(None);
        };
        let mut read_plan = KeySpanReadPlan::new(
            Arc::clone(&self.plan),
            Arc::clone(&self.scheduler),
            key,
            composite,
        );
        for spec in groups {
            let decode = decode.clone();
            if let Some(pre) = self
                .shared_state
                .get_preloaded_for_object(self.object_id, spec.segment_id)
            {
                read_plan
                    .push_resident_buffer(pre, move |handle, order| decode(&spec, handle, order));
            } else {
                read_plan.push(spec.target, move |handle, order| {
                    decode(&spec, handle, order)
                });
            }
        }
        Ok(Some(read_plan))
    }

    #[cfg(test)]
    pub(crate) fn zone_spec(&self, key: FieldOrdinal) -> VortexResult<Option<VortexZoneMetaSpec>> {
        VortexKeySpans::resolve_spec(&self.footer, key, self.object_id, &self.session)
    }
}

impl VortexPlanBuilder {
    pub(crate) async fn open_run(self, io: &mut IoContext<'_>) -> VortexResult<VortexRun> {
        let scheduler = Arc::clone(io.scheduler());
        let (footer, plan, shared_state) = self
            .open_for_with_state(scheduler.object_len(self.object_id), None, io)
            .await?;
        if plan.row_domain().exact_rows() != Some(footer.layout().row_count())
            || plan.dtype() != footer.layout().dtype()
        {
            vortex_bail!("Sorted Vortex run requires a whole-file lowering");
        }
        Ok(VortexRun {
            footer,
            plan,
            shared_state,
            object_id: self.object_id,
            session: self.session,
            scheduler,
        })
    }
}
