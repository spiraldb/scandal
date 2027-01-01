//! From the end of a file to its plan.

use std::sync::{Arc, OnceLock};

use scandal::plan::{Cell, FloatOrder, Order, Plan, SortDirection, SortKey, Span, Step};
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::dtype::session::DTypeSession;
use vortex_array::session::ArraySession;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_file::Footer;
use vortex_layout::layouts::file_stats::AggregateStats;
use vortex_layout::segments::SegmentId;
use vortex_layout::session::LayoutSession;
use vortex_session::{SessionExt, VortexSession};

use crate::column::Column;
use crate::stats;

/// What every part of a file's plan can use without a read.
pub(crate) struct File {
    object: u32,
    pub footer: Footer,
    columns: Option<crate::footer::Columns>,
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
        let file = Arc::new(self);
        let root = file.footer.layout();
        let plan = Column::table(&file, root)?;
        // One zone for the whole file, from the footer.
        let order = Arc::clone(&file);
        let plan = plan.with_order(Order::ByField(Arc::new(move |field| {
            let columns = order.columns.as_ref()?;
            columns
                .sorted(field.0, order.footer.dtype(), &order.session)
                .then_some(SortKey {
                    field,
                    direction: SortDirection::Ascending,
                    nulls: None,
                    comparator: FloatOrder::TotalOrder,
                })
        })));
        if root.dtype().is_nullable() {
            return Ok(plan);
        }
        let count = root.dtype().as_struct_fields().nfields();
        let zones = OnceLock::new();
        Ok(plan.with_field_zones(move |path| {
            let &[field] = path else {
                let (values, dtype) =
                    file.columns
                        .as_ref()?
                        .nested(path, file.footer.dtype(), &file.session)?;
                return stats::file(&file, &values, &dtype, None)
                    .ok()
                    .map(Cell::ready);
            };
            let dtype = file
                .footer
                .dtype()
                .as_struct_fields()
                .field_by_index(field.0)?;
            if file
                .columns
                .as_ref()
                .and_then(|c| c.get(field.0, &dtype, &file.session))
                .is_none()
            {
                Column::dictionary_entries(file.footer.layout(), field.0, false)?;
            }
            let slots = zones.get_or_init(|| vec![OnceLock::new(); count]);
            Some(
                slots[field.0]
                    .get_or_init(|| {
                        let file = Arc::clone(&file);
                        Cell::derived(move || {
                            let stats = file
                                .columns
                                .as_ref()
                                .and_then(|c| c.get(field.0, &dtype, &file.session));
                            stats::file(
                                &file,
                                stats.unwrap_or(&AggregateStats::default()),
                                &dtype,
                                Some(field.0),
                            )
                        })
                    })
                    .clone(),
            )
        }))
    }
}

/// The plan of one file of `len` bytes.
pub fn open(object: u32, len: u64, session: &VortexSession) -> Cell<Arc<Plan>> {
    open_tail(Span::trailer(object, len), session)
}

/// Parse the selected suffix and lend its segments to the file.
pub fn open_tail(tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
    let object = tail.object;
    let len = tail.offset + u64::from(tail.len);
    let session = session.clone();
    let parsed = Cell::keyed(tail, len, |(tail, mut inputs), &len| {
        let prefix = inputs.next();
        let tail: vortex_buffer::ByteBuffer = match prefix {
            Some(head) => [head.as_slice(), tail.as_slice()].concat().into(),
            None => tail.clone(),
        };
        crate::footer::read(tail, len)
    });
    Cell::read(parsed, move |parsed| {
        let tail = &parsed.tail;
        let (footer, columns) = parsed.bind(&metadata_session(&session))?;
        let file = File {
            object,
            len,
            session: session.clone(),
            columns,
            footer,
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
