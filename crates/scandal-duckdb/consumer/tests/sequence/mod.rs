// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use scandal_duckdb_adapter::DatabaseRef;
use scandal_next::format::{FileFormat, Formats};
use scandal_next::plan::{Cell, Children, ColumnPlan, Plan, Span, Step};
use scandal_next::session::new_scan_session;
use vortex_array::IntoArray;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, PType, StructFields};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_session::VortexSession;

#[derive(Debug)]
pub struct SequenceFormat;

impl FileFormat for SequenceFormat {
    fn name(&self) -> &str {
        "sequence"
    }

    fn extensions(&self) -> &[&str] {
        &["seq"]
    }

    fn open(&self, tail: Span, _: &VortexSession) -> Cell<Arc<Plan>> {
        Cell::read(tail, |bytes| {
            vortex_ensure!(bytes.len() == 1, "expected a one-byte sequence seed");
            let ty = DType::Primitive(PType::I64, Nullability::NonNullable);
            let fields = StructFields::new(["id", "payload"].into(), vec![ty.clone(); 2]);
            let dtype = DType::Struct(fields, Nullability::NonNullable);
            let columns = [0, i64::from(bytes[0])].map(|seed| {
                Arc::new(ColumnPlan::array(
                    4,
                    ty.clone(),
                    Vec::<Span>::new(),
                    move |_| Ok(PrimitiveArray::from_iter(seed..seed + 4).into_array()),
                ))
            });
            let plan = Plan::group(4, dtype, Children::resident(columns.into()))?;
            Ok(Step::Ready(Arc::new(plan), 0))
        })
    }
}

pub fn register(db: &DatabaseRef) -> VortexResult<()> {
    db.register_next_formats_with(new_scan_session(), Formats::new().file(SequenceFormat))
}
