//! Bind a table field to a physical file column without reading it.
use std::sync::Arc;

use rustc_hash::FxHashSet;
use scandal::plan::SchemaEvolution;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::{AnyCell, Children, ColumnPlan, Plan, Shape};

#[derive(Default)]
pub(super) struct FileFields {
    iceberg: Option<Vec<IcebergField>>,
    columns: Option<Vec<Option<usize>>>,
}

/// Iceberg field IDs only. Native storage IDs belong to the file reader.
pub struct IcebergField {
    pub id: Option<i32>,
    /// Descendant IDs in schema preorder, including list elements and map keys and values.
    pub child_ids: Vec<Option<i32>>,
}

impl Plan {
    fn check_fields(&self, count: usize) -> VortexResult<()> {
        vortex_ensure!(
            self.dtype()
                .as_struct_fields_opt()
                .is_some_and(|f| f.nfields() == count),
            "file field count mismatch"
        );
        Ok(())
    }

    pub fn with_iceberg_ids(mut self, fields: Vec<IcebergField>) -> VortexResult<Self> {
        self.check_fields(fields.len())?;
        self.file_fields.get_or_insert_default().iceberg = Some(fields);
        Ok(self)
    }

    pub fn iceberg_ids(&self) -> Option<&[IcebergField]> {
        self.file_fields.as_ref()?.iceberg.as_deref()
    }

    /// Nonordinal storage indexes for a fragment manifest. A structural field
    /// without a single physical column has no index.
    pub fn with_physical_columns(mut self, columns: Vec<Option<usize>>) -> VortexResult<Self> {
        self.check_fields(columns.len())?;
        let mut unique = FxHashSet::default();
        for index in columns.iter().flatten() {
            vortex_ensure!(unique.insert(*index), "duplicate physical column {index}");
        }
        self.file_fields.get_or_insert_default().columns = Some(columns);
        Ok(self)
    }

    /// Carry a file's visibility to every column of a vertical fragment.
    /// Positions stay physical, including across group boundaries.
    pub fn with_file_deletes(self: &Arc<Self>, file: &Self) -> VortexResult<Arc<Self>> {
        vortex_ensure!(
            file.rows() == self.rows(),
            "fragment and file row counts differ"
        );
        let mut parts = Vec::new();
        let mut held = self.held.clone();
        file.collect_deletes(0, &mut parts, &mut held)?;
        if parts.is_empty() {
            return Ok(Arc::clone(self));
        }
        let child = match self.shape() {
            Shape::Deletes { child, deleted } => {
                parts.push((0, Arc::clone(deleted)));
                child
            }
            _ => self,
        };
        let flags = ColumnPlan::any_flag(self.rows(), parts)?;
        let mut group = Self::deletes(Arc::clone(child), Arc::new(flags))?;
        group.held = held;
        group.objects = Arc::clone(&self.objects);
        Ok(Arc::new(group))
    }

    fn collect_deletes(
        &self,
        mut start: u64,
        parts: &mut Vec<(u64, Arc<ColumnPlan>)>,
        held: &mut Vec<Arc<dyn AnyCell>>,
    ) -> VortexResult<()> {
        held.extend_from_slice(&self.held);
        if self.is_dense() {
            return Ok(());
        }
        match self.shape() {
            Shape::Deletes { deleted, child } => {
                parts.push((start, Arc::clone(deleted)));
                child.collect_deletes(start, parts, held)?;
            }
            Shape::Concat { row_ends, .. } => {
                for i in 0..row_ends.len() {
                    let child = self.get(i)?;
                    child.collect_deletes(start, parts, held)?;
                    start += child.rows();
                }
            }
            _ => {
                return Err(vortex_err!(
                    "cannot establish file visibility for a vertical fragment"
                ));
            }
        }
        Ok(())
    }

    /// Bind by storage index. The fragment applies file deletes to all columns
    /// with `with_file_deletes`, even if this column is never requested.
    pub fn physical_column(&self, column: usize, target: &DType) -> VortexResult<Arc<ColumnPlan>> {
        let ordinal = match self.file_fields.as_ref().and_then(|f| f.columns.as_ref()) {
            Some(fields) => fields
                .iter()
                .position(|&index| index == Some(column))
                .ok_or_else(|| vortex_err!("no flat field at column {column}"))?,
            None => column,
        };
        self.column_as(ordinal, target)
    }

    fn column_as(&self, ordinal: usize, target: &DType) -> VortexResult<Arc<ColumnPlan>> {
        let mut result = if let Shape::Deletes { child, .. } = self.shape() {
            child.column_as(ordinal, target)?
        } else if let Shape::Concat { row_ends, .. } = self.shape() {
            let parts = (0..row_ends.len())
                .map(|i| self.get(i)?.column_as(ordinal, target))
                .collect::<VortexResult<_>>()?;
            Arc::new(ColumnPlan::concat(target.clone(), parts)?)
        } else {
            self.field_as(ordinal, target.clone())?
        };
        if !self.held.is_empty() {
            if let Some(plan) = Arc::get_mut(&mut result) {
                plan.held.extend_from_slice(&self.held);
            } else {
                let mut plan = ColumnPlan::concat(target.clone(), vec![result])?;
                plan.held.clone_from(&self.held);
                result = Arc::new(plan);
            }
        }
        Ok(result)
    }

    pub(super) fn field_as(&self, ordinal: usize, target: DType) -> VortexResult<Arc<ColumnPlan>> {
        let rows = self.rows();
        let ty = self
            .dtype()
            .as_struct_fields()
            .field_by_index(ordinal)
            .ok_or_else(|| vortex_err!("missing field {ordinal}"))?;
        vortex_ensure!(
            SchemaEvolution::is_safe_promotion(&ty, &target) || ty.eq_ignore_nullability(&target),
            "cannot read {ty} as {target}"
        );
        // A nullability-only widening uses the same validity wrapper for
        // every reader. Ask for typed decoding on a value conversion or
        // when a fragment manifest requires non-null values.
        let child = if ty != target
            && ty.as_nullable() != target
            && !ty.is_nested()
            && let Shape::Struct {
                fields: Children::Lazy(get),
            } = self.shape()
        {
            let child = get(ordinal, Some(&target))?;
            vortex_ensure!(
                child.rows() == rows && (child.dtype() == &ty || child.dtype() == &target),
                "wrong field {ordinal} layout"
            );
            child
        } else {
            self.field(ordinal)?
        };

        if child.dtype() == &target {
            Ok(child)
        } else if child.dtype().as_nullable() == target {
            // Widening a required column introduces no nulls in
            // this file. Its page bounds and membership still apply.
            let evidence = child.evidence.clone();
            let mut widened = ColumnPlan::nullable(
                child,
                Arc::new(ColumnPlan::constant(rows, Scalar::from(true))),
            )?;
            widened.evidence = evidence;
            Ok(Arc::new(widened))
        } else {
            vortex_ensure!(
                SchemaEvolution::is_safe_promotion(child.dtype(), &target),
                "cannot read {} as {target}",
                child.dtype()
            );
            Ok(Arc::new(ColumnPlan::array(
                rows,
                target.clone(),
                child.array_value()?,
                move |array| array.as_ref().clone().cast(target.clone()),
            )))
        }
    }
}
