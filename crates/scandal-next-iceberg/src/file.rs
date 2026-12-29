//! Bind top-level Iceberg identities before exposing any groups or statistics.
use std::sync::Arc;

use crate::metadata::NameMapping;
use scandal_next::plan::Plan;
use scandal_next::plan::SchemaEvolution;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

pub fn bind(
    file: &Arc<Plan>,
    table: &SchemaEvolution,
    mapping: &NameMapping,
    session: &VortexSession,
) -> VortexResult<Arc<Plan>> {
    let embedded = if let Some(fields) = file.field_ids() {
        let mut ids = Vec::with_capacity(fields.len());
        for field in fields {
            if let Some(id) = field.id {
                mapping.check_children(id, &field.child_ids)?;
            }
            ids.push(field.id);
        }
        Some(ids)
    } else {
        None
    };
    let ids = NameMapping::physical_ids(Some(mapping), file.dtype(), embedded, |id| {
        table.missing_default(id).is_some()
    })?;
    let columns = table.resolve_fields(file.dtype(), Some(&ids), true)?;
    file.project_file(table.table_dtype(), columns, session)
}
