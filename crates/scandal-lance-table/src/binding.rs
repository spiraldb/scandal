//! Manifest IDs select the storage columns for each field, in the order of
//! the current schema. Only struct children share their parent's row domain.

use std::sync::Arc;

use hashbrown::HashMap;
use lance_core::datatypes::Field;
use scandal::fields::Path;
use scandal::plan::{Cell, ColumnPlan, FieldOrdinal, PhysicalPath, Plan, Step, TargetField};
use vortex_array::dtype::DType;

use vortex_error::{VortexResult, vortex_ensure, vortex_err};

pub(super) fn path(fields: &[Field], id: i32) -> VortexResult<Path> {
    fn find(fields: &[Field], id: i32, path: &mut Vec<FieldOrdinal>) -> bool {
        for (i, field) in fields.iter().enumerate() {
            path.push(FieldOrdinal(i));
            if field.id == id || field.logical_type.is_struct() && find(&field.children, id, path) {
                return true;
            }
            path.pop();
        }
        false
    }
    let mut path = Vec::new();
    vortex_ensure!(find(fields, id, &mut path), "no Lance row field {id}");
    Ok(path.as_slice().into())
}

fn leaves(field: &Field, out: &mut Vec<i32>) {
    if field.is_leaf() || field.is_blob() || field.is_packed_struct() {
        out.push(field.id);
    } else {
        for child in &field.children {
            leaves(child, out);
        }
    }
}

pub(super) fn field(
    rows: u64,
    field: &Field,
    dtype: DType,
    owners: &HashMap<i32, (usize, usize)>,
    files: &[Cell<Arc<Plan>>],
) -> VortexResult<Arc<ColumnPlan>> {
    if field.is_leaf()
        && let Some(&(file, column)) = owners.get(&field.id)
    {
        let ty = dtype.clone();
        let plan = Cell::read(files[file].clone(), move |file| {
            vortex_ensure!(
                file.rows() == rows,
                "Lance fragment and file row counts differ"
            );
            Ok(Step::Ready(file.physical_column(column, &ty)?, 0))
        });
        return Ok(Arc::new(ColumnPlan::unopened(rows, dtype, plan)));
    }
    let target = TargetField::new(field.name.as_str(), dtype);
    target.bind_paths(rows, |path, ty| {
        let mut field = field;
        for index in path {
            field = field
                .children
                .get(index.0)
                .ok_or_else(|| vortex_err!("missing Lance field"))?;
        }
        if ty.is_struct() && !field.is_packed_struct() {
            return Ok(None);
        }
        let depth = path.len();
        let mut ids = vec![];
        leaves(field, &mut ids);
        let mut inputs = Vec::new();
        let layout = ids
            .iter()
            .map(|id| {
                let &(file, column) = owners.get(id)?;
                let index = inputs.iter().position(|i| *i == file).unwrap_or_else(|| {
                    inputs.push(file);
                    inputs.len() - 1
                });
                Some((index, column))
            })
            .collect::<Vec<_>>();
        if inputs.is_empty() {
            return Ok(None);
        }
        let inputs = inputs
            .into_iter()
            .map(|i| files[i].clone())
            .collect::<Vec<_>>();
        let field_type = ty.clone();
        let ty = ty.clone();
        let get = Cell::read(inputs, move |files| {
            let files = files
                .map(|file| Arc::clone(file.as_ref()))
                .collect::<Vec<_>>();
            vortex_ensure!(
                files.iter().all(|f| f.rows() == rows),
                "Lance fragment and file row counts differ"
            );
            Ok(Step::Ready(
                Plan::physical_field(&files, &layout, &ty, depth)?,
                0,
            ))
        });
        Ok(Some(PhysicalPath::unopened(rows, field_type, depth, get)))
    })
}
