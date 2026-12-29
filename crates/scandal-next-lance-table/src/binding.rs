//! Manifest IDs select the storage columns for each field, in the order of
//! the current schema. Only struct children share their parent's row domain.

use std::collections::BTreeMap;
use std::sync::Arc;

use hashbrown::HashMap;
use lance_core::datatypes::Field;
use scandal_next::fields::Path;
use scandal_next::plan::{Cell, Children, ColumnPlan, FieldOrdinal, Plan, Shape, Step};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;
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

/// A file contributes a subset of the physical leaves of the requested field.
/// Each input remains independent until its values or validity are needed.
struct Source {
    plan: Cell<Arc<ColumnPlan>>,
    paths: Vec<Vec<FieldOrdinal>>,
}

impl Source {
    fn child(&self, i: usize) -> Option<Self> {
        let paths: Vec<_> = self
            .paths
            .iter()
            .filter_map(|p| p.strip_prefix(&[FieldOrdinal(i)]).map(<[_]>::to_vec))
            .collect();
        if paths.is_empty() {
            return None;
        }
        let plan = Cell::read(self.plan.clone(), move |parent| {
            let parent = match parent.shape() {
                Shape::Validity { child, .. } => child,
                _ => parent.as_ref(),
            };
            Ok(Step::Ready(parent.field(i)?, 0))
        });
        Some(Self { plan, paths })
    }

    fn flags(&self, rows: u64, path: Vec<FieldOrdinal>) -> Arc<ColumnPlan> {
        let flags = Cell::read(self.plan.clone(), move |parent| {
            let Shape::Validity { valid, .. } = parent.shape() else {
                return Err(vortex_err!("missing Lance struct validity"));
            };
            Ok(Step::Ready(
                valid.flags_for(std::iter::once(path.as_slice())),
                0,
            ))
        });
        Arc::new(ColumnPlan::packed(
            rows,
            DType::Bool(Nullability::NonNullable),
            flags,
        ))
    }
}

fn leaves(field: &Field, out: &mut Vec<(i32, Vec<FieldOrdinal>)>) {
    if field.is_leaf() || field.is_blob() || field.is_packed_struct() {
        out.push((field.id, vec![]));
        return;
    }
    for (i, child) in field.children.iter().enumerate() {
        let start = out.len();
        leaves(child, out);
        for (_, path) in &mut out[start..] {
            if field.logical_type.is_struct() {
                path.insert(0, FieldOrdinal(i));
            } else {
                // A repeated field is one row-domain path regardless of its leaf count.
                path.clear();
            }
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
    if field.is_leaf() {
        let Some(&(file, index)) = owners.get(&field.id) else {
            return missing(rows, field, dtype);
        };
        let target = dtype.clone();
        let plan = Cell::read(files[file].clone(), move |file| {
            vortex_ensure!(
                file.rows() == rows,
                "Lance fragment and file row counts differ"
            );
            Ok(Step::Ready(file.physical_column(index, &target)?, 0))
        });
        return Ok(Arc::new(ColumnPlan::unopened(rows, dtype, plan)));
    }
    let mut ids = Vec::new();
    leaves(field, &mut ids);
    let mut by_file = BTreeMap::new();
    for (leaf, (id, path)) in ids.iter().enumerate() {
        if let Some(&(file, column)) = owners.get(id) {
            let (layout, paths) = by_file
                .entry(file)
                .or_insert_with(|| (vec![None; ids.len()], Vec::new()));
            layout[leaf] = Some(column);
            if paths.last() != Some(path) {
                paths.push(path.clone());
            }
        }
    }
    let sources = by_file
        .into_iter()
        .map(|(file, (layout, paths))| {
            let target = dtype.clone();
            let plan = Cell::read(files[file].clone(), move |file| {
                vortex_ensure!(
                    file.rows() == rows,
                    "Lance fragment and file row counts differ"
                );
                Ok(Step::Ready(file.physical_field(&layout, &target)?, 0))
            });
            Source { plan, paths }
        })
        .collect();
    assemble(rows, field, dtype, sources)
}

fn missing(rows: u64, field: &Field, dtype: DType) -> VortexResult<Arc<ColumnPlan>> {
    vortex_ensure!(
        dtype.is_nullable(),
        "missing required Lance field {}",
        field.id
    );
    Ok(Arc::new(ColumnPlan::constant(rows, Scalar::null(dtype))))
}

fn assemble(
    rows: u64,
    field: &Field,
    dtype: DType,
    mut sources: Vec<Source>,
) -> VortexResult<Arc<ColumnPlan>> {
    if sources.len() == 1 {
        let source = sources.remove(0);
        return Ok(Arc::new(ColumnPlan::unopened(rows, dtype, source.plan)));
    }
    if sources.is_empty() {
        return missing(rows, field, dtype);
    }
    let DType::Struct(fields, _) = &dtype else {
        return Err(vortex_err!(
            "Lance field {} spans multiple element domains",
            field.id
        ));
    };
    // Every descendant records the enclosing struct's validity. Let the
    // engine select a copy from the file and path used by the projection.
    let validity = if dtype.is_nullable() {
        let flags = sources
            .iter()
            .flat_map(|source| {
                source
                    .paths
                    .iter()
                    .map(move |path| (path.clone(), source.flags(rows, path.clone())))
            })
            .collect();
        Some(ColumnPlan::struct_flags(flags)?)
    } else {
        None
    };
    let mut children = vec![];
    for (i, (child, ty)) in field.children.iter().zip(fields.fields()).enumerate() {
        let inputs = sources
            .iter()
            .filter_map(|source| source.child(i))
            .collect();
        children.push(assemble(rows, child, ty, inputs)?);
    }
    let mut plan = ColumnPlan::structure(rows, dtype, Children::resident(children), validity)?;
    for source in sources {
        plan = plan.holding(&source.plan);
    }
    Ok(Arc::new(plan))
}
