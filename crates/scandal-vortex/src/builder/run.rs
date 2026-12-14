//! One whole-file lowering for sorted probes and merges.

use std::sync::Arc;

use scandal::io::{IoScheduler, ObjectId, ObjectSpec};
use scandal::kernel::{CompositeKeySpec, ProbeKey, RowKey, SortOrder};
use scandal::operator::probe::{KeySpanReadPlan, ZoneKeySpans};
use scandal::plan::{FieldId, NodeIo, Plan};
use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_bail};
use vortex_file::Footer;
use vortex_session::VortexSession;

use super::VortexPlanBuilder;
use crate::sorted_probe::{VortexKeySpans, VortexZoneMetaSpec};

/// A whole-file plan and the physical metadata from the same open. Object IDs
/// are local to the scheduler that opened the run.
#[derive(Clone, Debug)]
pub struct VortexRun {
    footer: Footer,
    plan: Arc<Plan>,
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
        io: &mut NodeIo<'_>,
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
        key: FieldId,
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
        key: FieldId,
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
        let Some(groups) =
            VortexKeySpans::resolve_specs(&self.footer, key, self.object_id, &self.session)?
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
            read_plan.push(spec.target, move |handle, order| {
                decode(&spec, handle, order)
            });
        }
        Ok(Some(read_plan))
    }

    #[cfg(test)]
    pub(crate) fn zone_spec(&self, key: FieldId) -> VortexResult<Option<VortexZoneMetaSpec>> {
        VortexKeySpans::resolve_spec(&self.footer, key, self.object_id, &self.session)
    }
}

impl VortexPlanBuilder {
    pub(crate) async fn open_run(self, io: &mut NodeIo<'_>) -> VortexResult<VortexRun> {
        let scheduler = Arc::clone(io.scheduler());
        let (footer, plan) = self
            .open_sans_io(scheduler.object_len(self.object_id), io)
            .await?;
        if !plan.has_exact_physical_rows()
            || plan.estimated_physical_rows() != footer.layout().row_count()
            || plan.dtype() != footer.layout().dtype()
        {
            vortex_bail!("Sorted Vortex run requires a whole-file lowering");
        }
        Ok(VortexRun {
            footer,
            plan,
            object_id: self.object_id,
            session: self.session,
            scheduler,
        })
    }
}
