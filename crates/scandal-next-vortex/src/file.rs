//! From the end of a file to its plan.

use std::sync::Arc;

use scandal::plan::FieldOrdinal;
use scandal_next::plan::{Cell, Evidence, FloatOrder, Plan, SortDirection, SortKey, Span, Step};
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::is_sorted::{IsSorted, IsSortedOptions};
use vortex_array::dtype::FieldPath;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_file::{DeserializeStep, Footer};
use vortex_layout::layouts::struct_::Struct;
use vortex_layout::segments::SegmentId;
use vortex_session::VortexSession;

use crate::column::Column;
use crate::stats;

/// What every part of a file's plan can use without a read.
pub(crate) struct File {
    object: u32,
    pub footer: Footer,
    pub session: VortexSession,
    len: u64,
}

impl File {
    pub fn segment(&self, id: SegmentId) -> VortexResult<Span> {
        let spec = self
            .footer
            .segment_map()
            .get(*id as usize)
            .ok_or_else(|| vortex_err!("no segment {id}"))?;
        vortex_ensure!(
            spec.offset <= self.len && u64::from(spec.length) <= self.len - spec.offset,
            "segment {id} ends after the file"
        );
        Ok(Span {
            object: self.object,
            offset: spec.offset,
            len: spec.length,
        })
    }

    fn plan(self) -> VortexResult<Plan> {
        let root = Arc::clone(self.footer.layout());
        if !root.is::<Struct>() {
            vortex_bail!(
                "a Vortex file with a {} layout at its root is not supported",
                root.encoding_id()
            );
        }
        let file = Arc::new(self);
        let plan = Column::structure(&file, &root)?;
        // One zone for the whole file, from the footer.
        let Some(stats) = file.footer.statistics() else {
            return Ok(plan);
        };
        let mut plan = plan;
        for (i, name) in root.dtype().as_struct_fields().names().iter().enumerate() {
            let Some((column, dtype)) = stats.get_by_path(&FieldPath::from_name(name.clone()))
            else {
                continue;
            };
            if root.dtype().as_struct_fields().field_by_index(i).as_ref() == Some(dtype)
                && [false, true].into_iter().any(|strict| {
                    column
                        .get(&IsSorted.bind(IsSortedOptions { strict }))
                        .as_exact()
                        .and_then(|v| v.as_bool_opt()?.value())
                        == Some(true)
                })
            {
                plan = plan.with_evidence(Evidence::Sorted(
                    [SortKey {
                        field: FieldOrdinal(i),
                        direction: SortDirection::Ascending,
                        nulls: None,
                        comparator: FloatOrder::TotalOrder,
                    }]
                    .into(),
                ));
            }
        }
        let (object, len) = (file.object, file.len);
        let footer = Cell::ready(file);
        let zones: Vec<_> = (0..root.dtype().as_struct_fields().names().len())
            .map(|i| {
                Cell::zones(footer.clone(), move |file| {
                    stats::file(file, FieldOrdinal(i))?
                        .ok_or_else(|| vortex_err!("missing column statistics"))
                }).keyed::<File>(object, len, i)
            })
            .collect();
        let evidence = Evidence::Zones(Arc::new(move |path| {
            let [field] = path else { return None };
            zones.get(field.0).cloned()
        }));
        Ok(plan.with_evidence(evidence))
    }
}

/// The plan of one file of `len` bytes.
pub fn open(object: u32, len: u64, session: &VortexSession) -> Cell<Arc<Plan>> {
    let session = session.clone();
    Cell::trailer(object, len, move |(tail, prefix)| {
        // Starting the deserializer at the postscript makes its first
        // missing offset exact, even when the whole footer is resident.
        let end = tail
            .len()
            .checked_sub(8)
            .ok_or_else(|| vortex_err!("short Vortex trailer"))?;
        let n = u16::from_le_bytes([tail[end + 2], tail[end + 3]]) as usize;
        let at = end
            .checked_sub(n)
            .ok_or_else(|| vortex_err!("short Vortex postscript"))?;
        let mut reader =
            Footer::deserializer(tail.slice_unaligned(at..), session.clone()).with_size(len);
        let footer = match reader.deserialize()? {
            DeserializeStep::Done(footer) => footer,
            DeserializeStep::NeedMoreData { offset, .. } => {
                let start = len - tail.len() as u64;
                if offset < start && prefix.is_none() {
                    return Ok(Step::More(Span {
                        object,
                        offset,
                        len: u32::try_from(start - offset)?,
                    }));
                }
                reader.prefix_data(tail.slice_unaligned(..at));
                if let Some(bytes) = prefix {
                    reader.prefix_data(bytes.clone());
                }
                let DeserializeStep::Done(footer) = reader.deserialize()? else {
                    vortex_bail!("incomplete Vortex footer")
                };
                footer
            }
            _ => vortex_bail!("the Vortex footer is incomplete"),
        };
        let tail = reader.buffer().clone();
        let weight = tail.len() + footer.approx_byte_size().unwrap_or(tail.len());
        let file = File {
            object,
            footer,
            session: session.clone(),
            len,
        };
        let plan = file
            .plan()?
            .holding_bytes(object, len - tail.len() as u64, tail);
        Ok(Step::Ready(Arc::new(plan), weight))
    }).keyed::<File>(object, len, 0)
}

impl File {
    pub fn ctx(&self) -> vortex_array::ExecutionCtx {
        self.session.create_execution_ctx()
    }
}
