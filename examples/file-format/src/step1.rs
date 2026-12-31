use std::sync::Arc;

use scandal::plan::{Cell, Children, ColumnPlan, Plan, Span, Step};
use vortex_array::dtype::{DType, Nullability::NonNullable, PType};
use vortex_array::memory::MemorySessionExt;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::fixture::{Footer, MAGIC, Range, TRAILER};
use crate::{File, Layout, decode_i64, decode_strings, schema};

impl Layout {
    pub fn open_file(self, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
        let object = tail.object;
        let file_len = tail.offset + u64::from(tail.len);
        let file = File {
            object,
            len: file_len,
            session: session.clone(),
        };
        Cell::read((tail, None::<Span>), move |(tail, prefix)| {
            vortex_ensure!(tail.len() >= TRAILER, "file too short");
            let end = tail.len() - TRAILER;
            vortex_ensure!(&tail[end + 4..] == MAGIC, "bad magic");
            let size = u32::from_le_bytes(
                tail[end..end + 4]
                    .try_into()
                    .map_err(|_| vortex_err!("missing footer size"))?,
            ) as usize;
            let offset = (file_len - TRAILER as u64)
                .checked_sub(size as u64)
                .ok_or_else(|| vortex_err!("footer larger than file"))?;
            // A large footer needs only the prefix missing from the tail.
            let footer = if size <= end {
                self.parse_footer(&tail[end - size..end])?
            } else if let Some(prefix) = prefix {
                self.parse_footer(&[&prefix[..], &tail[..end]].concat())?
            } else {
                return Ok(Step::More(Span {
                    object,
                    offset,
                    len: u32::try_from(size - end)?,
                }));
            };
            let plan = file.build_plan(footer, self)?.holding_bytes(
                object,
                file_len - tail.len() as u64,
                tail.clone(),
            );
            Ok(Step::Ready(Arc::new(plan), size.saturating_add(tail.len())))
        })
    }
}

impl File {
    fn build_plan(&self, footer: Footer, layout: Layout) -> VortexResult<Plan> {
        let mut parts = Vec::new();
        for group in footer.groups {
            let rows = group.rows;
            let mut ids = self.ids(rows, group.ids)?;
            if layout == Layout::Paged {
                ids = self.refine(ids, rows, group.ids)?;
            }
            let statuses = match group.dictionary {
                None => self.strings(rows, group.statuses)?,
                Some((dict, count)) => self.dictionary(rows, group.statuses, dict, count)?,
            };
            let cols = Children::resident(vec![Arc::new(ids), Arc::new(statuses)]);
            parts.push(Arc::new(Plan::group(rows, schema(), cols)?));
        }
        let plan = Plan::concat(schema(), parts)?;
        if footer.bounds.is_empty() {
            return Ok(plan);
        }
        self.with_statistics(plan, &footer.bounds)
    }

    pub(crate) fn ids(&self, rows: u64, range: Range) -> VortexResult<ColumnPlan> {
        vortex_ensure!(
            rows.checked_mul(8) == Some(range.len),
            "wrong i64 byte length"
        );
        let allocator = self.session.allocator();
        Ok(ColumnPlan::array(
            rows,
            DType::Primitive(PType::I64, NonNullable),
            self.span(range)?,
            move |bytes| decode_i64(bytes, allocator.clone()),
        ))
    }

    pub(crate) fn strings(&self, rows: u64, range: Range) -> VortexResult<ColumnPlan> {
        let allocator = self.session.allocator();
        Ok(ColumnPlan::array(
            rows,
            DType::Utf8(NonNullable),
            self.span(range)?,
            move |bytes| decode_strings(bytes, allocator.clone()),
        ))
    }
}
