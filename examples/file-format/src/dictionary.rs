use std::sync::Arc;

use scandal::plan::{ColumnPlan, Plan};
use vortex_array::IntoArray;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability::NonNullable, PType};
use vortex_array::memory::MemorySessionExt;
use vortex_array::validity::Validity;
use vortex_buffer::BufferMut;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::File;
use crate::fixture::{Footer, Group};

impl File {
    pub(crate) fn dictionary_plan(&self, footer: Footer) -> VortexResult<Plan> {
        let Footer { groups, bounds } = footer;
        let plan = self.groups(groups, Self::ids, Self::dictionary)?;
        self.with_statistics(plan, &bounds)
    }

    pub(crate) fn dictionary(&self, group: &Group) -> VortexResult<ColumnPlan> {
        let (dict, count) = group
            .dictionary
            .ok_or_else(|| vortex_err!("missing dictionary"))?;
        let rows = group.rows;
        let codes = group.statuses;
        let entries = self.strings(count, dict)?;
        vortex_ensure!(
            rows.checked_mul(2) == Some(codes.len),
            "wrong u16 byte length"
        );
        let allocator = self.session.allocator();
        let codes = ColumnPlan::array(
            rows,
            DType::Primitive(PType::U16, NonNullable),
            self.span(codes)?,
            move |bytes| {
                let mut values = BufferMut::with_capacity_in(bytes.len() / 2, allocator.clone());
                for chunk in bytes.as_chunks::<2>().0 {
                    values.push(u16::from_le_bytes(*chunk));
                }
                Ok(PrimitiveArray::new(values.freeze(), Validity::NonNullable).into_array())
            },
        );
        ColumnPlan::dict(Arc::new(codes), Arc::new(entries))
    }
}
