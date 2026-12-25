//! From the end of a file to its plan.

use std::sync::{Arc, OnceLock};

use scandal::plan::FieldOrdinal;
use scandal_next::condition::ZoneTable;
use scandal_next::plan::{Cell, Children, Evidence, Need, Plan, Span, Step};
use vortex_array::VortexSessionExecute;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_file::{DeserializeStep, Footer};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::struct_::{Struct, StructLayout};
use vortex_layout::segments::SegmentId;
use vortex_session::VortexSession;

use crate::column::Column;
use crate::stats;

/// What every part of a file's plan can use without a read.
pub(crate) struct File {
    object: u32,
    pub footer: Footer,
    pub session: VortexSession,
    /// The end of the file, which holds more than the footer.
    tail: (u64, ByteBuffer),
    /// Cells must be the same on every visit, so what holds them is built once and kept.
    fields: Box<[OnceLock<Arc<Plan>>]>,
    zones: Box<[OnceLock<Option<Cell<ZoneTable>>>]>,
}

/// Where the bytes of a segment come from.
pub(crate) enum Segment {
    /// They came with the footer.
    Here(ByteBuffer),
    Away(Need),
}

impl File {
    pub fn segment(&self, id: SegmentId) -> VortexResult<Segment> {
        let spec = self.footer.segment_map().get(*id as usize).ok_or_else(|| vortex_err!("no segment {id}"))?;
        let (start, tail) = &self.tail;
        if let Some(from) = spec.offset.checked_sub(*start) {
            let from = usize::try_from(from)?;
            let to = from + spec.length as usize;
            vortex_ensure!(to <= tail.len(), "segment {id} ends after the file");
            return Ok(Segment::Here(tail.slice_unaligned(from..to)));
        }
        Ok(Segment::Away(Need::Bytes(Span { object: self.object, offset: spec.offset, len: spec.length })))
    }

    fn plan(self) -> VortexResult<Arc<Plan>> {
        let root = Arc::clone(self.footer.layout());
        let Some(columns) = root.as_opt::<Struct>().cloned() else {
            vortex_bail!("a Vortex file with a {} layout at its root is not supported", root.encoding_id());
        };
        let file = Arc::new(self);
        let (fields, zones) = (Arc::clone(&file), file);
        let fields = Children::new(move |field| fields.field(&columns, field));
        // One zone for the whole file, from the footer.
        let evidence = Evidence::Zones(Arc::new(move |path| if let [field] = path { zones.zones(*field) } else { None }));
        Ok(Arc::new(Plan::structure(root.row_count(), root.dtype().clone(), fields).with_evidence(evidence)))
    }

    fn zones(&self, field: FieldOrdinal) -> Option<Cell<ZoneTable>> {
        self.zones.get(field.0)?.get_or_init(|| stats::file(self, field).ok().flatten().map(Cell::ready)).clone()
    }

    fn field(self: &Arc<Self>, columns: &StructLayout, field: usize) -> VortexResult<Arc<Plan>> {
        let at = self.fields.get(field).ok_or_else(|| vortex_err!("no field {field}"))?;
        if let Some(plan) = at.get() {
            return Ok(Arc::clone(plan));
        }
        let layout: LayoutRef = columns.slot(StructLayout::field_slot(field))?.ok_or_else(|| vortex_err!("no layout for field {field}"))?;
        let plan = Column::new(self, &layout).plan(&layout).map_err(|e| {
            e.with_context(format!("Vortex column {}", columns.struct_fields().names()[field]))
        })?;
        // Whoever was first wins, so that everybody sees the same cells.
        Ok(Arc::clone(at.get_or_init(|| Arc::new(plan))))
    }
}

/// How much of the end to read at once.
const TAIL: u64 = 64 << 10;

/// The plan of one file of `len` bytes.
pub fn open(object: u32, len: u64, session: &VortexSession) -> Cell<Arc<Plan>> {
    let session = session.clone();
    let start = len - TAIL.min(len);
    Cell::new(vec![Need::Bytes(Span { object, offset: start, len: (len - start) as u32 })], move |inputs| {
        let mut reader = Footer::deserializer(inputs.bytes(0).clone(), session.clone()).with_size(len);
        if inputs.len() > 1 {
            reader.prefix_data(inputs.bytes(1).clone());
        }
        let footer = match reader.deserialize()? {
            DeserializeStep::Done(footer) => footer,
            DeserializeStep::NeedMoreData { offset, len } if inputs.len() == 1 => {
                return Ok(Step::More(vec![Need::Bytes(Span { object, offset, len: u32::try_from(len)? })]));
            }
            _ => vortex_bail!("the Vortex footer is incomplete"),
        };
        let tail = reader.buffer().clone();
        let weight = tail.len() + footer.approx_byte_size().unwrap_or(tail.len());
        let fields = footer.dtype().as_struct_fields_opt().map_or(0, |fields| fields.nfields());
        let file = File {
            object,
            footer,
            session: session.clone(),
            tail: (len - tail.len() as u64, tail),
            fields: (0..fields).map(|_| OnceLock::new()).collect(),
            zones: (0..fields).map(|_| OnceLock::new()).collect(),
        };
        Ok(Step::Ready(file.plan()?, weight))
    })
}

impl File {
    pub fn ctx(&self) -> vortex_array::ExecutionCtx {
        self.session.create_execution_ctx()
    }
}
