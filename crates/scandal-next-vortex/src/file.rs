//! From the end of a file to its plan.

use std::sync::{Arc, OnceLock};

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
    parsed: Arc<Parsed>,
    pub session: VortexSession,
    len: u64,
}

pub(crate) struct Parsed {
    pub footer: Footer,
    zones: Vec<OnceLock<Arc<OnceLock<Arc<scandal_next::condition::ZoneTable>>>>>,
    tail: vortex_buffer::ByteBuffer,
}

impl std::ops::Deref for File {
    type Target = Parsed;
    fn deref(&self) -> &Parsed { &self.parsed }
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

        let zones = vec![OnceLock::new(); root.dtype().as_struct_fields().names().len()];
        let evidence = Evidence::Zones(Arc::new(move |path| {
            let &[field] = path else { return None };
            Some(zones.get(field.0)?.get_or_init(|| {
                let slot = file.zones[field.0].get_or_init(Default::default).clone();
                let file = file.clone();
                Cell::derived(slot, move || {
                    stats::file(&file, field)?.ok_or_else(|| vortex_err!("missing column statistics"))
                })
            }).clone())
        }));
        Ok(plan.with_evidence(evidence))
    }
}

/// The plan of one file of `len` bytes.
pub fn open(object: u32, len: u64, session: &VortexSession) -> Cell<Arc<Plan>> {
    let session = session.clone();
    let decode = session.clone();
    let parsed = Cell::read((Span::trailer(object, len), None::<Span>), move |(tail, prefix)| {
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
            Footer::deserializer(vortex_buffer::ByteBuffer::copy_from(&tail[at..]), decode.clone()).with_size(len);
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
                reader.prefix_data(vortex_buffer::ByteBuffer::copy_from(&tail[..at]));
                if let Some(bytes) = prefix {
                    reader.prefix_data(vortex_buffer::ByteBuffer::copy_from(bytes.as_slice()));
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
        let n = footer.dtype().as_struct_fields_opt().map_or(0, |s| s.nfields());
        Ok(Step::Ready(Parsed { footer, tail, zones: vec![OnceLock::new(); n] }, weight))
    }).keyed::<Parsed>(object, len, 0);
    Cell::read(parsed, move |parsed| {
        let file = File { object, len, session: session.clone(), parsed: parsed.clone() };
        let tail = &parsed.tail;
        let plan = file.plan()?.holding_bytes(object, len - tail.len() as u64, tail.clone());
        Ok(Step::Ready(Arc::new(plan), 0))
    })
}

impl File {
    pub fn ctx(&self) -> vortex_array::ExecutionCtx {
        self.session.create_execution_ctx()
    }
}
