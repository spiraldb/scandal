//! From the end of a file to its plan.

use std::sync::{Arc, OnceLock};

use scandal::plan::FieldOrdinal;
use scandal_next::plan::{Cell, Evidence, FloatOrder, Plan, SortDirection, SortKey, Span, Step};
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::fns::is_sorted::IsSorted;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::dtype::Field;
use vortex_array::dtype::session::DTypeSession;
use vortex_array::session::ArraySession;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_file::{DeserializeStep, Footer};
use vortex_layout::layouts::struct_::Struct;
use vortex_layout::segments::SegmentId;
use vortex_layout::session::LayoutSession;
use vortex_session::{SessionExt, VortexSession};

use crate::column::Column;
use crate::stats;

/// What every part of a file's plan can use without a read.
pub(crate) struct File {
    object: u32,
    pub footer: Footer,
    parsed: Arc<Parsed>,
    pub session: VortexSession,
    len: u64,
}

// Lazy layout children keep their decoder. Give it only format registries,
// so sharing the footer cannot retain a host runtime or allocator.
fn metadata_session(source: &VortexSession) -> VortexSession {
    let session = VortexSession::empty();
    session.register((*source.get::<LayoutSession>()).clone());
    session.register((*source.get::<DTypeSession>()).clone());
    session.register((*source.get::<ArraySession>()).clone());
    session.register((*source.get::<AggregateFnSession>()).clone());
    if source.allows_unknown() {
        session.allow_unknown();
    }
    session
}

struct Parsed {
    columns: Option<crate::footer::Columns>,
    footer: Footer,
    tail: vortex_buffer::ByteBuffer,
    zones: OnceLock<Arc<[OnceLock<Arc<scandal_next::condition::ZoneTable>>]>>,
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
        let stats = file.footer.statistics();
        if stats.is_none() && file.parsed.columns.is_none() {
            return Ok(plan);
        };
        let mut plan = plan;
        let fields = root.dtype().as_struct_fields();
        let mut positions = vec![None; fields.names().len()];
        let sorted = |plan: Plan, i| {
            plan.with_evidence(Evidence::Sorted(
                [SortKey {
                    field: FieldOrdinal(i),
                    direction: SortDirection::Ascending,
                    nulls: None,
                    comparator: FloatOrder::TotalOrder,
                }]
                .into(),
            ))
        };
        if let Some(columns) = &file.parsed.columns {
            for i in columns.sorted() {
                plan = sorted(plan, i);
            }
        }
        if let Some(stats) = stats {
            for (index, path) in stats.paths().iter().enumerate() {
                let [Field::Name(name)] = path.parts() else {
                    continue;
                };
                let Some(i) = fields.find(name) else { continue };
                let (column, dtype) = stats.get(index);
                if !root.dtype().is_nullable() {
                    positions[i] = Some(index);
                }
                // Both strict and non-strict sortedness imply ascending order.
                // Inspect the stored functions without binding a pair per field.
                if column.iter().any(|entry| {
                    entry.aggregate_fn().is::<IsSorted>()
                        && entry
                            .value()
                            .as_ref()
                            .as_exact()
                            .and_then(|v| v.as_bool_opt()?.value())
                            == Some(true)
                }) && fields.field_by_index(i).as_ref() == Some(dtype)
                {
                    plan = sorted(plan, i);
                }
            }
        }

        let evidence = Evidence::Zones(Arc::new(move |path| {
            let &[field] = path else { return None };
            let dtype = file.footer.dtype();
            if dtype.is_nullable() {
                return None;
            }
            let dtype = dtype.as_struct_fields().field_by_index(field.0)?;
            let index = if let Some(columns) = &file.parsed.columns {
                columns.get(field.0, &dtype, &file.session)?;
                field.0
            } else {
                let index = (*positions.get(field.0)?)?;
                if &dtype != file.footer.statistics()?.get(index).1 {
                    return None;
                }
                index
            };
            let slots = file
                .parsed
                .zones
                .get_or_init(|| vec![OnceLock::new(); positions.len()].into());
            let file = Arc::clone(&file);
            Some(Cell::derived(Arc::clone(slots), field.0, move || {
                let stats = if let Some(columns) = &file.parsed.columns {
                    columns
                        .get(index, &dtype, &file.session)
                        .ok_or_else(|| vortex_err!("missing file statistics"))?
                } else {
                    file.footer
                        .statistics()
                        .ok_or_else(|| vortex_err!("missing file statistics"))?
                        .get(index)
                        .0
                };
                stats::file(&file, stats, &dtype)
            }))
        }));
        Ok(plan.with_evidence(evidence))
    }
}

/// The plan of one file of `len` bytes.
pub fn open(object: u32, len: u64, session: &VortexSession) -> Cell<Arc<Plan>> {
    let session = session.clone();
    let decode = session.clone();
    let parsed = Cell::read(
        (Span::trailer(object, len), None::<Span>),
        move |(tail, prefix)| {
            let tail: vortex_buffer::ByteBuffer = match prefix {
                Some(head) => [head.as_slice(), tail.as_slice()].concat().into(),
                None => tail.clone(),
            };
            let (step, columns, extra) =
                crate::footer::read(&tail, len, metadata_session(&decode))?;
            let footer = match step {
                DeserializeStep::Done(footer) => footer,
                DeserializeStep::NeedFileSize => vortex_bail!("missing Vortex file size"),
                DeserializeStep::NeedMoreData { offset, .. } => {
                    let start = len - tail.len() as u64;
                    vortex_ensure!(
                        prefix.is_none() && offset < start,
                        "incomplete Vortex footer"
                    );
                    return Ok(Step::More(Span {
                        object,
                        offset,
                        len: u32::try_from(start - offset)?,
                    }));
                }
            };
            let weight = tail.len() + extra;
            Ok(Step::Ready(
                Parsed {
                    footer,
                    columns,
                    tail,
                    zones: OnceLock::new(),
                },
                weight,
            ))
        },
    )
    .keyed::<Parsed>(object, len, 0);
    Cell::read(parsed, move |parsed| {
        let tail = &parsed.tail;
        let file = File {
            object,
            len,
            session: session.clone(),
            parsed: Arc::clone(&parsed),
            footer: parsed.footer.clone(),
        };
        let plan = file
            .plan()?
            .holding_bytes(object, len - tail.len() as u64, tail.clone());
        Ok(Step::Ready(Arc::new(plan), 0))
    })
}

impl File {
    pub fn ctx(&self) -> vortex_array::ExecutionCtx {
        self.session.create_execution_ctx()
    }
}
