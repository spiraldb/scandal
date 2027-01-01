use std::sync::Arc;

use scandal::plan::{Cell, Children, ColumnPlan, Plan, Span, Step};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::builders::{ArrayBuilder, VarBinViewBuilder};
use vortex_array::dtype::{DType, Nullability::NonNullable, PType};
use vortex_array::memory::MemorySessionExt;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{BufferAllocatorRef, BufferMut};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::fixture::{Group, MAGIC, Range, TRAILER};
use crate::{File, Layout, schema};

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
            let plan = self.build_plan(&file, footer)?.holding_bytes(
                object,
                file_len - tail.len() as u64,
                tail.clone(),
            );
            Ok(Step::Ready(Arc::new(plan), size.saturating_add(tail.len())))
        })
    }
}

impl File {
    pub(crate) fn plain_plan(&self, groups: Vec<Group>) -> VortexResult<Plan> {
        self.groups(groups, Self::ids, Self::statuses)
    }

    pub(crate) fn ids(&self, group: &Group) -> VortexResult<ColumnPlan> {
        self.id_range(group.rows, group.ids)
    }

    pub(crate) fn statuses(&self, group: &Group) -> VortexResult<ColumnPlan> {
        self.strings(group.rows, group.statuses)
    }

    pub(crate) fn groups(
        &self,
        groups: Vec<Group>,
        ids: impl Fn(&Self, &Group) -> VortexResult<ColumnPlan>,
        statuses: impl Fn(&Self, &Group) -> VortexResult<ColumnPlan>,
    ) -> VortexResult<Plan> {
        let mut parts = Vec::new();
        for group in groups {
            let columns = Children::resident(vec![
                Arc::new(ids(self, &group)?),
                Arc::new(statuses(self, &group)?),
            ]);
            parts.push(Arc::new(Plan::group(group.rows, schema(), columns)?));
        }
        Plan::concat(schema(), parts)
    }

    pub(crate) fn id_range(&self, rows: u64, range: Range) -> VortexResult<ColumnPlan> {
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

fn decode_i64(bytes: &[u8], allocator: BufferAllocatorRef) -> VortexResult<ArrayRef> {
    vortex_ensure!(bytes.len().is_multiple_of(8), "truncated id");
    let mut values = BufferMut::with_capacity_in(bytes.len() / 8, allocator);
    for chunk in bytes.as_chunks::<8>().0 {
        values.push(i64::from_le_bytes(*chunk));
    }
    Ok(PrimitiveArray::new(values.freeze(), Validity::NonNullable).into_array())
}

fn decode_strings(mut bytes: &[u8], allocator: BufferAllocatorRef) -> VortexResult<ArrayRef> {
    let mut out = VarBinViewBuilder::with_capacity_in(DType::Utf8(NonNullable), 0, allocator);
    while !bytes.is_empty() {
        let (len, rest) = bytes
            .split_first_chunk::<4>()
            .ok_or_else(|| vortex_err!("truncated string length"))?;
        let n = u32::from_le_bytes(*len) as usize;
        vortex_ensure!(rest.len() >= n, "truncated string body");
        let s = std::str::from_utf8(&rest[..n]).map_err(|e| vortex_err!("{e}"))?;
        out.append_value(s);
        bytes = &rest[n..];
    }
    Ok(out.finish())
}
