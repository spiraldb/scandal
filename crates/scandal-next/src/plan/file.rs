//! Bind a table field to a physical file column without reading it.
use std::any::Any;
use std::sync::Arc;

use crate::plan::SchemaEvolution;
use rustc_hash::FxHashSet;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use super::{Children, ColumnPlan, FieldOrdinal, Plan, Shape};

type Storage = dyn Any + Send + Sync;
type Bind = dyn Fn(&[Option<(&Storage, usize)>], &DType) -> VortexResult<ColumnPlan> + Send + Sync;

struct PhysicalField {
    file: Box<Storage>,
    bind: Box<Bind>,
}

#[derive(Default)]
pub(super) struct FileMetadata {
    pub(super) counts: Option<Arc<[super::Count]>>,
    field_ids: Option<Vec<FieldIds>>,
    columns: Option<Vec<Option<usize>>>,
    physical: Option<PhysicalField>,
    validity_sources: Vec<(Vec<FieldOrdinal>, Arc<ColumnPlan>)>,
}

/// Logical field IDs recorded in a file. Native storage IDs belong to the file reader.
pub struct FieldIds {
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

    pub fn with_field_ids(mut self, fields: Vec<FieldIds>) -> VortexResult<Self> {
        self.check_fields(fields.len())?;
        self.file_metadata.get_or_insert_default().field_ids = Some(fields);
        Ok(self)
    }

    pub fn field_ids(&self) -> Option<&[FieldIds]> {
        self.file_metadata.as_ref()?.field_ids.as_deref()
    }

    /// Nonordinal storage indexes for a fragment manifest. A structural field
    /// without a single physical column has no index.
    pub fn with_physical_columns(mut self, columns: Vec<Option<usize>>) -> VortexResult<Self> {
        self.check_fields(columns.len())?;
        let mut unique = FxHashSet::default();
        for index in columns.iter().flatten() {
            vortex_ensure!(unique.insert(*index), "duplicate physical column {index}");
        }
        self.file_metadata.get_or_insert_default().columns = Some(columns);
        Ok(self)
    }

    /// A storage format whose nested fields span physical columns can
    /// bind those leaves in the order requested by a table schema.
    pub fn with_physical_fields<T: Any + Send + Sync>(
        mut self,
        file: T,
        bind: fn(&[Option<(&T, usize)>], &DType) -> VortexResult<ColumnPlan>,
    ) -> Self {
        self.file_metadata.get_or_insert_default().physical = Some(PhysicalField {
            file: Box::new(file),
            bind: Box::new(move |columns, target| {
                let inputs = columns
                    .iter()
                    .map(|column| {
                        column
                            .map(|(file, index)| {
                                let file = file.downcast_ref::<T>().ok_or_else(|| {
                                    vortex_err!("incompatible physical field readers")
                                })?;
                                Ok((file, index))
                            })
                            .transpose()
                    })
                    .collect::<VortexResult<Vec<_>>>()?;
                bind(&inputs, target)
            }),
        });
        self
    }

    /// File and column indexes in target preorder. Leaves sharing a repeated
    /// parent must be bound together even when they live in different files.
    pub fn physical_field(
        files: &[Arc<Plan>],
        columns: &[Option<(usize, usize)>],
        target: &DType,
    ) -> VortexResult<Arc<ColumnPlan>> {
        let first = files
            .first()
            .ok_or_else(|| vortex_err!("no physical files"))?;
        let physical = files
            .iter()
            .map(|file| file.file_metadata.as_ref()?.physical.as_ref())
            .collect::<Option<Vec<_>>>();
        let Some(physical) = physical else {
            let [Some((0, index))] = columns else {
                vortex_bail!("file cannot bind nested physical columns")
            };
            return first.physical_column(*index, target);
        };
        let inputs = columns
            .iter()
            .map(|column| {
                column
                    .map(|(i, index)| {
                        let file = physical
                            .get(i)
                            .ok_or_else(|| vortex_err!("missing physical file {i}"))?;
                        Ok((file.file.as_ref(), index))
                    })
                    .transpose()
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let mut plan = (physical[0].bind)(&inputs, target)?;
        for file in files {
            plan.check(target, file.rows..=file.rows, "physical field")?;
            plan.held.extend_from_slice(&file.held);
        }
        Ok(Arc::new(plan))
    }

    /// Visit the row tree in physical order, stopping at the first exclusion.
    pub(crate) fn visit(
        self: &Arc<Self>,
        start: u64,
        enter: &mut impl FnMut(u64, &Arc<Self>) -> VortexResult<bool>,
    ) -> VortexResult<bool> {
        if !enter(start, self)? {
            return Ok(false);
        }
        match self.shape() {
            Shape::Struct { .. } => (),
            Shape::Unopened(_) if self.is_dense() => (),
            Shape::Deletes { child, .. } => return child.visit(start, enter),
            Shape::Concat { row_ends, .. } => {
                for (i, end) in row_ends.iter().enumerate() {
                    let child = self.get(i)?;
                    if !child.visit(start + end - child.rows(), enter)? {
                        return Ok(false);
                    }
                }
            }
            _ => vortex_bail!("unsupported scan input: {self:?} below a file"),
        }
        Ok(true)
    }

    /// Apply file-local masks to the same positions in every sibling column.
    pub fn with_file_deletes(self: &Arc<Self>, file: &Arc<Self>) -> VortexResult<Arc<Self>> {
        vortex_ensure!(
            file.rows == self.rows,
            "fragment and file row counts differ"
        );
        if file.is_dense() {
            return Ok(self.clone());
        }
        let mut group = self.clone();
        let mut parts = Vec::new();
        let mut held = Vec::new();
        file.visit(0, &mut |start, node| {
            held.extend_from_slice(&node.held);
            if let Shape::Deletes { deleted, .. } = node.shape() {
                if deleted.rows == self.rows {
                    group = Arc::new(Self::deletes(group.clone(), deleted.clone())?);
                } else {
                    parts.push((start, deleted.clone()));
                }
            }
            Ok(true)
        })?;
        if !parts.is_empty() {
            let flags = ColumnPlan::any_flag(self.rows, parts)?;
            group = Arc::new(Self::deletes(group, flags)?);
        }
        if let Some(node) = Arc::get_mut(&mut group) {
            node.held = held;
            node.objects = Arc::clone(&self.objects);
        }
        Ok(group)
    }

    /// Bind by storage index. The fragment applies file deletes to all columns
    /// with `with_file_deletes`, even if this column is never requested.
    pub fn physical_column(&self, column: usize, target: &DType) -> VortexResult<Arc<ColumnPlan>> {
        let ordinal = match self.file_metadata.as_ref().and_then(|f| f.columns.as_ref()) {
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

impl ColumnPlan {
    /// A struct's validity may be repeated in each descendant stream.
    /// Each path relative to the struct supplies the same flags.
    pub fn struct_flags(sources: Vec<(Vec<FieldOrdinal>, Arc<Self>)>) -> VortexResult<Arc<Self>> {
        let first = sources
            .first()
            .ok_or_else(|| vortex_err!("no validity source"))?;
        let rows = first.1.rows();
        let ty = DType::Bool(false.into());
        for (_, plan) in &sources {
            plan.check(&ty, rows..=rows, "struct flags")?;
        }
        if sources.len() == 1 {
            return Ok(first.1.clone());
        }
        let mut plan = Self::packed(rows, ty, super::Cell::ready(first.1.clone()));
        plan.file_metadata.get_or_insert_default().validity_sources = sources;
        Ok(Arc::new(plan))
    }

    /// Prefer a flag stream from a requested descendant, when the file offers one.
    pub fn flags_for<'a>(
        self: &Arc<Self>,
        descendants: impl Iterator<Item = &'a [FieldOrdinal]>,
    ) -> Arc<Self> {
        if let Some(metadata) = &self.file_metadata {
            for path in descendants {
                if let Some((_, flags)) = metadata.validity_sources.iter().find(|(p, _)| p == path)
                {
                    return flags.clone();
                }
            }
        }
        self.clone()
    }
}
