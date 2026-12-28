//! Bind file constants twice from the same values: as directory zones before
//! opening a file, and as fields of each row group when it is visited.
use std::sync::Arc;

use scandal::plan::FieldMapping;
use vortex_array::ExecutionCtx;
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};

use super::{Cell, Children, ColumnPlan, Directory, Evidence, FieldOrdinal, Plan, Shape, Step};
use crate::condition::{Zone, ZoneTable};

impl Directory {
    /// Each column has one value per file in listing order.
    pub fn with_columns(
        first: Arc<Plan>,
        files: usize,
        footer: impl Fn(usize) -> Option<Cell<Arc<Plan>>> + Send + Sync + 'static,
        columns: Vec<(String, Vec<Scalar>)>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Arc<Plan>> {
        if columns.is_empty() {
            return Self::discover(first, files, footer);
        }
        vortex_ensure!((1..=Self::MAX_FILES).contains(&files), "invalid file count {files}");
        let fields = first.dtype().as_struct_fields();
        let mut names = fields.names().iter().cloned().collect::<Vec<_>>();
        let mut types = fields.fields().collect::<Vec<_>>();
        let mut evidence = vec![None; names.len()];
        let ends = Self::row_ends(files);
        let mut values = Vec::new();
        for (name, column) in columns {
            vortex_ensure!(column.len() == files, "expected {files} values for {name}");
            let ty = column[0].dtype().clone();
            vortex_ensure!(column.iter().all(|s| s.dtype() == &ty), "inconsistent type for {name}");
            vortex_ensure!(fields.find(&name).is_none(), "duplicate column {name}");
            names.push(name.into());
            types.push(ty.clone());
            let zones = column.iter().map(|v| Zone::constant(v, Self::STRIDE)).collect::<Vec<_>>();
            evidence.push(Some(Cell::ready(ZoneTable::from_zones(ty, Arc::clone(&ends), &zones, ctx)?)));
            values.push(column);
        }
        let dtype = DType::Struct(StructFields::try_new(names.into(), types)?, Nullability::NonNullable);
        let expected = first.dtype().clone();
        let bind = move |i: usize, file: &Arc<Plan>| {
            vortex_ensure!(file.dtype() == &expected, "different file schemas");
            let mut map = (0..expected.as_struct_fields().nfields()).map(|j| FieldMapping::Physical(FieldOrdinal(j))).collect::<Vec<_>>();
            map.extend(values.iter().map(|v| FieldMapping::Constant(v[i].clone())));
            project(file, &dtype, &Arc::new(map))
        };
        let first = bind(0, &first)?;
        let bind = Arc::new(bind);
        let root = Self::discover(first, files, move |i| {
            let cell = footer(i)?;
            let bind = Arc::clone(&bind);
            Some(Cell::read(cell, move |file| Ok(Step::Ready(bind(i, &file)?, 0))))
        })?;
        if files == 1 { return Ok(root) }
        let mut root = Arc::into_inner(root).expect("fresh directory");
        root.evidence.push(Evidence::Zones(Arc::new(move |path| {
            let [field] = path else { return None };
            evidence.get(field.0)?.clone()
        })));
        Ok(Arc::new(root))
    }
}

fn project(file: &Arc<Plan>, dtype: &DType, mapping: &Arc<Vec<FieldMapping>>) -> VortexResult<Arc<Plan>> {
    let source = Arc::clone(file);
    let map = Arc::clone(mapping);
    let rows = file.rows();
    let mut plan = match file.shape() {
        Shape::Concat { row_ends, .. } => {
            let schema = dtype.clone();
            Plan::lazy(dtype.clone(), Arc::clone(row_ends), move |i| project(&source.get(i)?, &schema, &map))?
        }
        Shape::Struct { .. } => Plan::group(rows, dtype.clone(), Children::new(move |i| {
            match &map[i] {
                FieldMapping::Physical(field) => source.field(field.0),
                FieldMapping::Constant(s) => Ok(Arc::new(ColumnPlan::constant(rows, s.clone()))),
                _ => vortex_bail!("unsupported directory field"),
            }
        }))?,
        _ => vortex_bail!("expected a file or row group"),
    };
    plan.dense = file.dense;
    plan.evidence.clone_from(&file.evidence);
    Ok(Arc::new(plan))
}
