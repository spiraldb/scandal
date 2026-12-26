//! Bind logical fields once per footer. Keep group and column construction lazy.
use std::sync::Arc;

use scandal::kernel::RowSet;
use scandal::plan::{FieldMapping, SchemaEvolution};
use scandal_iceberg::metadata::NameMapping;
use scandal_next::plan::{Cell, Children, Evidence, Plan, Span};
use scandal_next_parquet::File;
use vortex_array::arrays::ConstantArray;
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_array::IntoArray;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};

pub fn bind(
    file: Arc<File>,
    table: &SchemaEvolution,
    mapping: Option<&NameMapping>,
    deletes: Option<Cell<RowSet>>,
) -> VortexResult<Plan> {
    let schema = file.metadata().file_metadata().schema_descr().root_schema();
    let embedded = schema.get_fields().iter().map(|field| {
        let info = field.get_basic_info();
        info.has_id().then(|| info.id())
    }).collect();
    let ids = NameMapping::physical_ids(mapping, file.dtype(), Some(embedded), |id| table.missing_default(id).is_some())?;
    let columns = if ids.iter().all(Option::is_none) {
        // Every field was explicitly ignored. Never fall back to matching by name.
        table.resolve_mappings(&DType::Struct(StructFields::empty(), Nullability::NonNullable), None)?
    } else {
        table.resolve_mappings(file.dtype(), Some(&ids))?
    };
    let columns = Arc::new(columns.into_iter().zip(table.fields()).map(|(mapping, field)| {
        (mapping, field.dtype.clone())
    }).collect::<Vec<_>>());
    let row_ends = file.row_ends();
    let dtype = table.table_dtype().clone();
    let plan = Plan::lazy(dtype.clone(), row_ends.clone(), {
        let (groups, ends) = (file.clone(), row_ends.clone());
        let columns = columns.clone();
        move |i| {
            let end = ends[i];
            let start = i.checked_sub(1).map_or(0, |prev| ends[prev]);
            let rows = end - start;
            let (groups, columns) = (groups.clone(), columns.clone());
            let logical = Children::new(move |index| {
                let (mapping, dtype) = &columns[index];
                match mapping {
                    FieldMapping::Physical(field) => groups.column(i, *field, Some(dtype)),
                    FieldMapping::Constant(value) => {
                        vortex_ensure!(!dtype.is_nested(), "nested Iceberg constants unsupported");
                        let value = value.clone();
                        let plan = Plan::array(rows, dtype.clone(), Vec::<Span>::new(), move |_| {
                            Ok(ConstantArray::new(value.clone(), rows as usize).into_array())
                        });
                        Ok(Arc::new(plan))
                    }
                    _ => vortex_bail!("unsupported Iceberg field mapping"),
                }
            });
            Ok(Arc::new(Plan::group(rows, dtype.clone(), logical)?))
        }
    })?;
    // Reuse physical row-group statistics only in unchanged value domains.
    let plan = plan.with_evidence(Evidence::Zones(Arc::new(move |path| {
        let [index] = path else { return None };
        let (FieldMapping::Physical(source), target) = columns.get(index.0)? else { return None };
        let dtype = file.dtype().as_struct_fields_opt()?.field_by_index(source.0)?;
        if &dtype != target { return None }
        file.zones(*source)
    })));
    // The positions of one data file are one set, so its flags are one leaf over the whole file.
    match deletes {
        Some(set) => Plan::deleting(Arc::new(plan), set),
        None => Ok(plan),
    }
}
