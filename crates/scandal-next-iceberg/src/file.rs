//! Bind top-level Iceberg identities before exposing any groups or statistics.
use std::sync::Arc;

use scandal::plan::SchemaEvolution;
use scandal_iceberg::metadata::NameMapping;
use scandal_next::plan::Plan;
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_error::VortexResult;
use vortex_session::VortexSession;

pub fn bind(
    file: &Arc<Plan>,
    table: &SchemaEvolution,
    mapping: &NameMapping,
    session: &VortexSession,
) -> VortexResult<Arc<Plan>> {
    let embedded = file
        .file_fields()
        .map(|fields| fields.iter().map(|field| field.id).collect());
    let ids = NameMapping::physical_ids(Some(mapping), file.dtype(), embedded, |id| {
        table.missing_default(id).is_some()
    })?;
    let columns = if ids.iter().all(Option::is_none) {
        // Explicitly ignored fields and partition constants must never match by name.
        table.resolve_mappings(
            &DType::Struct(StructFields::empty(), Nullability::NonNullable),
            None,
        )?
    } else {
        table.resolve_mappings(file.dtype(), Some(&ids))?
    };
    file.project_file(table.table_dtype(), columns, session)
}
