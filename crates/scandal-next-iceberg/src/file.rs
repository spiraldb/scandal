//! Bind logical fields once per footer. Keep group and column construction lazy.
use std::sync::Arc;

use scandal::kernel::RowSet;
use scandal::plan::{FieldMapping, FieldOrdinal, SchemaEvolution};
use scandal_iceberg::metadata::NameMapping;
use scandal_next::condition::{InclusiveUpper, Zone, ZoneTable};
use scandal_next::plan::{Cell, Children, ColumnPlan, Evidence, Plan};
use scandal_next_parquet::File;
use vortex_array::ExecutionCtx;
use vortex_array::dtype::{DType, Nullability, PType, StructFields};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};
use vortex_session::VortexSession;

pub fn bind(
    file: Arc<File>,
    table: &SchemaEvolution,
    mapping: Option<&NameMapping>,
    deletes: Option<Cell<RowSet>>,
    session: &VortexSession,
) -> VortexResult<Plan> {
    let schema = file.metadata().file_metadata().schema_descr().root_schema();
    let embedded = schema
        .get_fields()
        .iter()
        .map(|field| {
            let info = field.get_basic_info();
            info.has_id().then(|| info.id())
        })
        .collect();
    let ids = NameMapping::physical_ids(mapping, file.dtype(), Some(embedded), |id| {
        table.missing_default(id).is_some()
    })?;
    let columns = if ids.iter().all(Option::is_none) {
        // Every field was explicitly ignored. Never fall back to matching by name.
        table.resolve_mappings(
            &DType::Struct(StructFields::empty(), Nullability::NonNullable),
            None,
        )?
    } else {
        table.resolve_mappings(file.dtype(), Some(&ids))?
    };
    let columns = Arc::new(
        columns
            .into_iter()
            .zip(table.fields())
            .map(|(mapping, field)| (mapping, field.dtype.clone()))
            .collect::<Vec<_>>(),
    );
    let row_ends = file.row_ends();
    let dtype = table.table_dtype().clone();
    let group_session = session.clone();
    let plan = Plan::lazy(dtype.clone(), Arc::clone(row_ends), {
        let (groups, ends) = (Arc::clone(&file), Arc::clone(row_ends));
        let columns = Arc::clone(&columns);
        move |i| {
            let end = ends[i];
            let start = i.checked_sub(1).map_or(0, |prev| ends[prev]);
            let rows = end - start;
            let (groups, columns) = (Arc::clone(&groups), Arc::clone(&columns));
            let (zone_file, zone_columns, zone_session) = (
                Arc::clone(&groups),
                Arc::clone(&columns),
                group_session.clone(),
            );
            let logical = Children::new(move |index| {
                let (mapping, dtype) = &columns[index];
                match mapping {
                    FieldMapping::Physical(field) => groups.column(i, *field, Some(dtype)),
                    FieldMapping::Constant(value) => {
                        vortex_ensure!(!dtype.is_nested(), "nested Iceberg constants unsupported");
                        Ok(Arc::new(ColumnPlan::constant(rows, value.clone())))
                    }
                    _ => vortex_bail!("unsupported Iceberg field mapping"),
                }
            });
            let group = Plan::group(rows, dtype.clone(), logical)?.with_evidence(Evidence::Zones(
                Arc::new(move |path| {
                    let [index] = path else { return None };
                    let (FieldMapping::Physical(source), target) = zone_columns.get(index.0)?
                    else {
                        return None;
                    };
                    widen_zones(&zone_file, *source, target, Some((i, rows)), &zone_session)
                }),
            ));
            Ok(Arc::new(group))
        }
    })?;
    let file_session = session.clone();
    let plan = plan.with_evidence(Evidence::Zones(Arc::new(move |path| {
        let [index] = path else { return None };
        let (FieldMapping::Physical(source), target) = columns.get(index.0)? else {
            return None;
        };
        widen_zones(&file, *source, target, None, &file_session)
    })));
    // The positions of one data file are one set, so its flags are one leaf over the whole file.
    match deletes {
        Some(set) => Plan::deleting(Arc::new(plan), set),
        None => Ok(plan),
    }
}

fn is_exact_widening(from: &DType, to: &DType) -> bool {
    if from.is_nullable() && !to.is_nullable() {
        return false;
    }
    if from.eq_ignore_nullability(to) {
        return true;
    }
    match (from, to) {
        (DType::Primitive(PType::I32, _), DType::Primitive(PType::I64, _))
        | (DType::Primitive(PType::F32, _), DType::Primitive(PType::F64, _)) => true,
        (DType::Decimal(src, _), DType::Decimal(dst, _)) => {
            src.scale() == dst.scale() && src.precision() <= dst.precision()
        }
        _ => false,
    }
}

fn widen_zones(
    file: &File,
    source: FieldOrdinal,
    target: &DType,
    single_group: Option<(usize, u64)>,
    session: &VortexSession,
) -> Option<Cell<ZoneTable>> {
    let dtype = file
        .dtype()
        .as_struct_fields_opt()?
        .field_by_index(source.0)?;
    if &dtype == target && single_group.is_none() {
        return file.zones(source);
    }
    if !is_exact_widening(&dtype, target) {
        return None;
    }
    let physical = file.zones(source)?;
    let same_domain = dtype.eq_ignore_nullability(target);
    let target = target.clone();
    let session = session.clone();
    Some(Cell::zones(physical, move |table| {
        let mut ctx = ExecutionCtx::new(session.clone());
        let nullable_target = target.as_nullable();
        let (indices, row_ends) = match single_group {
            Some((group, rows)) => (group..group + 1, [rows].into()),
            None => (0..table.row_ends().len(), Arc::clone(table.row_ends())),
        };
        let mut zones = Vec::with_capacity(indices.len());
        for i in indices {
            let claim = table.claim(i, &mut ctx)?;
            let min = claim.min.and_then(|v| v.cast(&nullable_target).ok());
            let upper = claim
                .upper
                .and_then(|InclusiveUpper(v)| v.cast(&nullable_target).ok().map(InclusiveUpper));
            let min_exact = claim.min_exact && min.is_some();
            let max_exact = claim.max_exact && upper.is_some();
            zones.push(Zone {
                min,
                upper,
                null_count: claim.null_count,
                nan_count: claim.nan_count,
                min_exact,
                max_exact,
                sum: if same_domain { claim.sum } else { None },
                distinct_count: claim.distinct_count,
            });
        }
        ZoneTable::from_zones(target.clone(), row_ends, &zones, &mut ctx)
    }))
}
