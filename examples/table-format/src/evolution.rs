use std::sync::Arc;

use scandal::plan::{Cell, Names, Plan, SchemaEvolution, Step};
use vortex_error::vortex_ensure;

pub(crate) fn bind_footer(
    input: Cell<Arc<Plan>>,
    expected: u64,
    table: Arc<SchemaEvolution>,
) -> Cell<Arc<Plan>> {
    Cell::read(input, move |file| {
        vortex_ensure!(file.rows() == expected, "row count mismatch");
        // Binding here preserves lazy opening and lets predicates see missing fields as null.
        let bound = table.bind_file(&file, Names::Exact, &[])?;
        Ok(Step::Ready(bound, 0))
    })
}
