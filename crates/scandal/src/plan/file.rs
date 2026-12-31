//! Bind a table field to a physical file column without reading it.
use std::any::Any;
use std::sync::{Arc, OnceLock};

use rustc_hash::FxHashSet;

use vortex_array::dtype::{DType, Nullability};

use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use super::{Cell, Children, ColumnPlan, FieldOrdinal, Plan, SchemaEvolution, Shape, Step};

/// Each step pairs the child ordinal with its enclosing struct’s nullability.
pub type Ancestors = [(FieldOrdinal, Nullability)];

type BindFields<T> = fn(&[Option<(&T, usize)>], &DType, &Ancestors) -> VortexResult<PhysicalPath>;
type Layout = [Option<(usize, usize)>];
type Bind =
    dyn Fn(&[Arc<Plan>], &Layout, &DType, &Ancestors) -> VortexResult<PhysicalPath> + Send + Sync;

struct PhysicalField {
    file: Box<dyn Any + Send + Sync>,
    bind: Box<Bind>,
}

#[derive(Clone, Default)]
pub(super) struct FileMetadata {
    pub(super) orders: smallvec::SmallVec<[super::Order; 1]>,
    pub(super) counts: Option<Arc<[super::Count]>>,
    field_ids: Option<Vec<FieldIds>>,
    columns: Option<Vec<Option<usize>>>,
    physical: Option<Arc<PhysicalField>>,
    pub(super) validity_sources: Vec<(Vec<FieldOrdinal>, Arc<ColumnPlan>)>,
}

/// Logical field IDs recorded in a file. Native storage IDs belong to the file reader.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FieldIds {
    pub id: Option<i32>,
    /// Struct fields, a list element, or a map key and value, in file order.
    pub children: Vec<Self>,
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
        bind: BindFields<T>,
    ) -> Self {
        self.file_metadata.get_or_insert_default().physical = Some(Arc::new(PhysicalField {
            file: Box::new(file),
            bind: Box::new(move |files, columns, target, depth| {
                let mut inputs = Vec::with_capacity(columns.len());
                for column in columns {
                    let Some((i, index)) = *column else {
                        inputs.push(None);
                        continue;
                    };
                    let file = files
                        .get(i)
                        .and_then(|file| file.file_metadata.as_ref()?.physical.as_ref())
                        .and_then(|input| input.file.downcast_ref::<T>())
                        .ok_or_else(|| vortex_err!("missing or incompatible physical file {i}"))?;
                    inputs.push(Some((file, index)));
                }
                bind(&inputs, target, depth)
            }),
        }));
        self
    }

    /// Only leaves of one repeated value share offset and element coordinates.
    pub fn physical_field(
        files: &[Arc<Plan>],
        columns: &[Option<(usize, usize)>],
        target: &DType,
        depth: &Ancestors,
    ) -> VortexResult<PhysicalPath> {
        let first = files
            .first()
            .ok_or_else(|| vortex_err!("no physical files"))?;
        if let Some(physical) = first
            .file_metadata
            .as_ref()
            .and_then(|m| m.physical.as_ref())
        {
            let mut path = (physical.bind)(files, columns, target, depth)?;
            for plan in std::iter::once(&mut path.values).chain(&mut path.flags) {
                if let Some(plan) = Arc::get_mut(plan) {
                    for file in files {
                        plan.held.extend_from_slice(&file.held);
                    }
                }
            }
            return Ok(path);
        }
        let [Some((0, index))] = columns else {
            vortex_bail!("file cannot bind nested physical columns")
        };
        vortex_ensure!(depth.is_empty(), "file has no ancestor validity");
        Ok(PhysicalPath {
            values: first.physical_column(*index, target)?,
            flags: vec![],
        })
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
            self.field_as(ordinal, Some(target))?.promote(target)?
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
        if sources
            .iter()
            .all(|(_, flags)| Arc::ptr_eq(flags, &first.1))
        {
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
            if let Some((_, flags)) = metadata.validity_sources.first() {
                return flags.clone();
            }
        }
        self.clone()
    }
}

/// One independently addressable column with its enclosing struct flags, outermost first.
#[derive(Clone)]
pub struct PhysicalPath {
    pub values: Arc<ColumnPlan>,
    pub flags: Vec<Arc<ColumnPlan>>,
}

impl Cell<PhysicalPath> {
    /// Values and ancestor flags depend on one shared layout.
    pub fn stream(&self, index: Option<usize>) -> Cell<Arc<ColumnPlan>> {
        Cell::read(self.clone(), move |p| Ok(Step::Ready(p.stream(index)?, 0)))
    }
}

impl PhysicalPath {
    fn stream(&self, index: Option<usize>) -> VortexResult<Arc<ColumnPlan>> {
        index
            .map_or(Some(&self.values), |i| self.flags.get(i))
            .cloned()
            .ok_or_else(|| vortex_err!("missing ancestor flags"))
    }

    pub fn try_new(
        ty: DType,
        depth: usize,
        build: impl Fn(DType, Option<usize>) -> VortexResult<ColumnPlan>,
    ) -> VortexResult<Self> {
        Ok(Self {
            values: Arc::new(build(ty, None)?),
            flags: (0..depth)
                .map(|i| build(DType::Bool(false.into()), Some(i)).map(Arc::new))
                .collect::<VortexResult<_>>()?,
        })
    }

    pub fn unopened(rows: u64, ty: DType, depth: usize, path: Cell<Self>) -> VortexResult<Self> {
        Self::try_new(ty, depth, |dtype, i| {
            Ok(ColumnPlan::unopened(rows, dtype, path.stream(i)))
        })
    }

    /// Retain one layout for the streams of each requested page.
    pub fn lazy(
        ty: DType,
        depth: usize,
        ends: Arc<[u64]>,
        page: impl Fn(usize) -> VortexResult<Self> + Send + Sync + 'static,
    ) -> VortexResult<Self> {
        let slots: Vec<OnceLock<Self>> = if depth == 0 {
            vec![]
        } else {
            (0..ends.len()).map(|_| OnceLock::new()).collect()
        };
        let get = Arc::new(move |i: usize, part| {
            let Some(slot) = slots.get(i) else {
                return Ok(page(i)?.values);
            };
            if slot.get().is_none() {
                let _ = slot.set(page(i)?);
            }
            slot.get().expect("page initialized").stream(part)
        });
        Self::try_new(ty, depth, |dtype, part| {
            let get = get.clone();
            ColumnPlan::lazy(dtype, ends.clone(), move |i| get(i, part))
        })
    }
}

type Witness = (Vec<FieldOrdinal>, Vec<Arc<ColumnPlan>>);
impl PhysicalPath {
    /// A format can store a struct as one column or expose its children separately.
    /// Visit each physical path in depth-first order, stopping at repeated values.
    pub fn bind(
        ty: &DType,
        rows: u64,
        mut locate: impl FnMut(&Ancestors, &DType) -> VortexResult<Option<Self>>,
    ) -> VortexResult<Arc<ColumnPlan>> {
        let mut path = vec![];
        let mut sources = vec![];
        Self::visit(ty, rows, &mut path, &mut sources, &mut locate)?
            .map_or_else(|| Self::missing(ty, rows), Ok)
    }

    fn missing(ty: &DType, rows: u64) -> VortexResult<Arc<ColumnPlan>> {
        Ok(Arc::new(ColumnPlan::constant(
            rows,
            SchemaEvolution::missing(ty)?,
        )))
    }

    fn visit(
        ty: &DType,
        rows: u64,
        path: &mut Vec<(FieldOrdinal, Nullability)>,
        sources: &mut Vec<Witness>,
        locate: &mut impl FnMut(&Ancestors, &DType) -> VortexResult<Option<Self>>,
    ) -> VortexResult<Option<Arc<ColumnPlan>>> {
        let depth = path.len();
        if let Some(column) = locate(path, ty)? {
            vortex_ensure!(column.flags.len() == depth, "missing ancestor flags");
            sources.push((path.iter().map(|p| p.0).collect(), column.flags));
            return column.values.promote(ty).map(Some);
        }
        let DType::Struct(fields, n) = ty else {
            return Ok(None);
        };
        let start = sources.len();
        let mut children = Vec::with_capacity(fields.nfields());
        for (i, child) in fields.fields().enumerate() {
            path.push((FieldOrdinal(i), *n));
            children.push(Self::visit(&child, rows, path, sources, locate)?);
            path.pop();
        }
        let sources = &sources[start..];
        if sources.is_empty() && (ty.is_nullable() || !children.is_empty()) {
            return Ok(None);
        }
        let valid = ty
            .is_nullable()
            .then(|| {
                ColumnPlan::struct_flags(
                    sources
                        .iter()
                        .map(|(p, flags)| (p[depth..].to_vec(), flags[depth].clone()))
                        .collect(),
                )
            })
            .transpose()?;
        let children = children
            .into_iter()
            .zip(fields.fields())
            .map(|(child, ty)| child.map_or_else(|| Self::missing(&ty, rows), Ok))
            .collect::<VortexResult<_>>()?;
        Ok(Some(Arc::new(ColumnPlan::structure(
            rows,
            ty.clone(),
            Children::resident(children),
            valid,
        )?)))
    }
}
