//! Fields of nested structs, and the columns that are read for them.

use std::ops::Deref;
use std::sync::Arc;

use crate::compile::ScanMasks;
use crate::plan::{ColumnSelection, Emit, FieldOrdinal};
use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use vortex_array::arrays::{ConstantArray, StructArray};
use vortex_array::dtype::{DType, Field as Part, FieldMask, FieldName, FieldNames, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::is_not_null::IsNotNull;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::{get_item, pack, root};
use vortex_functions::byte_length::ByteLength;
use vortex_functions::is_null::IsNull;
use vortex_functions::list_length::ListLength;
use vortex_functions::list_transform::{ListTransform, ListTransformOptions};

use crate::plan::{ColumnPlan, FieldPath, Span};

/// An owned [`FieldPath`] from the root of a scan. Only structs have fields.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Path(SmallVec<[FieldOrdinal; 2]>);

impl Path {
    /// Project ordinal paths in caller order, naming each result after its final field.
    pub fn project(dtype: &DType, paths: Vec<Self>) -> VortexResult<Emit> {
        let mut fields = Fields::new(dtype);
        let mut entries = Vec::with_capacity(paths.len());
        for path in paths {
            let mut expr = root();
            let mut name = None;
            for depth in 1..=path.len() {
                let field = fields.get(&path[..depth])?;
                expr = get_item(field.name.clone(), expr);
                name = Some(field.name.clone());
            }
            entries.push((
                name.ok_or_else(|| vortex_err!("the root itself is not a field"))?,
                expr,
            ));
        }
        Ok(Emit::Project(
            pack(entries, Nullability::NonNullable).bind(dtype)?,
        ))
    }
}

impl Deref for Path {
    type Target = FieldPath;
    fn deref(&self) -> &FieldPath {
        &self.0
    }
}
impl From<FieldOrdinal> for Path {
    fn from(field: FieldOrdinal) -> Self {
        Self(SmallVec::from_slice(&[field]))
    }
}
impl From<&FieldPath> for Path {
    fn from(path: &FieldPath) -> Self {
        Self(path.into())
    }
}

/// One logical field, shared by all uses of its path. Only the root has no parent.
pub(crate) struct Field {
    pub(crate) path: Path,
    pub(crate) dtype: DType,
    pub(crate) name: FieldName,
    parent: Option<Arc<Field>>,
}

impl Field {
    /// A struct contributes its validity. Its children have their own columns.
    pub(crate) fn column_dtype(&self) -> &DType {
        if self.dtype.is_struct() {
            &DType::Bool(Nullability::NonNullable)
        } else {
            &self.dtype
        }
    }

    pub(crate) fn names(&self) -> Vec<&FieldName> {
        let mut names: Vec<_> = std::iter::successors(Some(self), |f| f.parent.as_deref())
            .take(self.path.len())
            .map(|f| &f.name)
            .collect();
        names.reverse();
        names
    }

    pub(crate) fn nullable_parents(&self) -> impl Iterator<Item = &Arc<Field>> {
        std::iter::successors(self.parent.as_ref(), |f| f.parent.as_ref())
            .filter(|f| f.dtype.is_nullable())
    }

    pub(crate) fn nulls(&self) -> impl Iterator<Item = usize> {
        std::iter::once(self)
            .filter(|f| f.dtype.is_nullable())
            .chain(self.nullable_parents().map(Arc::as_ref))
            .map(|f| f.path.len())
    }

    /// What an expression reads below this field, as masks from here.
    pub(crate) fn wanted_by(&self, expr: &BoundExpression) -> Vec<FieldMask> {
        if !self.values_read(expr) {
            return vec![];
        }
        let names = self.names();
        ScanMasks::referenced_field_masks(expr)
            .into_iter()
            .filter_map(|mask| match mask {
                FieldMask::All => Some(FieldMask::All),
                FieldMask::Exact(path) | FieldMask::Prefix(path) => {
                    let parts = path.parts();
                    let shared = parts
                        .iter()
                        .zip(&names)
                        .all(|(part, name)| matches!(part, Part::Name(n) if n == *name));
                    shared.then(|| {
                        if parts.len() <= names.len() {
                            FieldMask::All
                        } else {
                            FieldMask::Exact(parts[names.len()..].to_vec().into())
                        }
                    })
                }
            })
            .collect()
    }

    pub(crate) fn reads_byte_length(&self, expr: &BoundExpression) -> bool {
        (expr.is::<ByteLength>() && self.matches(expr.child(0)))
            || expr
                .children()
                .iter()
                .any(|child| self.reads_byte_length(child))
    }

    /// Every use of this list only asks which elements are null.
    pub(crate) fn element_nulls_only(&self, expr: &BoundExpression) -> bool {
        if let Some(ListTransformOptions::Bound(lambda)) = expr.as_opt::<ListTransform>()
            && self.matches(expr.child(0))
        {
            let body = lambda.body();
            return (body.is::<IsNull>() || body.is::<IsNotNull>())
                && body.child(0).is::<GetItem>()
                && body.child(0).child(0).is_root();
        }
        if expr.is_root() || self.matches(expr) {
            return false;
        }
        expr.children().iter().all(|e| self.element_nulls_only(e))
    }

    /// Whether more is read of the field than its length and its nulls.
    fn values_read(&self, expr: &BoundExpression) -> bool {
        if (expr.is::<IsNull>() || expr.is::<IsNotNull>() || expr.is::<ListLength>())
            && self.matches(expr.child(0))
        {
            return false;
        }
        let mut parents = std::iter::successors(self.parent.as_deref(), |f| f.parent.as_deref());
        if (expr.is::<IsNull>() || expr.is::<IsNotNull>())
            && parents.clone().any(|f| f.matches(expr.child(0)))
        {
            return false;
        }
        if self.matches(expr) || parents.clone().any(|f| f.matches(expr)) {
            return true;
        }
        if expr.is::<GetItem>() && parents.any(|f| f.matches(expr.child(0))) {
            return false;
        }
        expr.children().iter().any(|e| self.values_read(e))
    }

    /// Match a compiler statistic to an already bound input, including after an advice update.
    pub(crate) fn matches(&self, expr: &BoundExpression) -> bool {
        match &self.parent {
            None => expr.is_root(),
            Some(parent) => {
                expr.as_opt::<GetItem>() == Some(&self.name) && parent.matches(expr.child(0))
            }
        }
    }
}

/// Only used during binding. Each requested path and its prefixes have one definition.
pub(crate) struct Fields {
    pub(crate) root: Arc<Field>,
    paths: FxHashMap<Path, (Arc<Field>, Option<usize>)>,
    pub(crate) columns: Vec<Arc<Field>>,
}

impl Fields {
    pub(crate) fn new(root: &DType) -> Self {
        let root = Arc::new(Field {
            path: Path::from(&[][..]),
            dtype: root.clone(),
            name: "".into(),
            parent: None,
        });
        let mut paths = FxHashMap::default();
        paths.insert(root.path.clone(), (root.clone(), None));
        Self {
            root,
            paths,
            columns: vec![],
        }
    }

    pub(crate) fn get(&mut self, path: &FieldPath) -> VortexResult<Arc<Field>> {
        let Some((last, prefix)) = path.split_last() else {
            return Ok(self.root.clone());
        };
        if let Some((field, _)) = self.paths.get(path) {
            return Ok(field.clone());
        }
        let parent = self.get(prefix)?;
        let schema = parent
            .dtype
            .as_struct_fields_opt()
            .ok_or_else(|| vortex_err!("no field {path:?}"))?;
        let dtype = schema
            .field_by_index(last.0)
            .ok_or_else(|| vortex_err!("no field {path:?}"))?;
        let name = schema.names()[last.0].clone();
        let field = Arc::new(Field {
            path: path.into(),
            name,
            dtype,
            parent: Some(parent),
        });
        self.paths.insert(field.path.clone(), (field.clone(), None));
        Ok(field)
    }

    pub(crate) fn named(&mut self, parts: &[Part]) -> VortexResult<Arc<Field>> {
        let mut field = self.root.clone();
        for part in parts {
            let Part::Name(name) = part else { break };
            // A list is read whole, including anything below it.
            let Some(schema) = field.dtype.as_struct_fields_opt() else {
                break;
            };
            let index = schema
                .find(name)
                .ok_or_else(|| vortex_err!("no field {name} in {}", field.dtype))?;
            let mut path = field.path.clone();
            path.0.push(FieldOrdinal(index));
            field = self.get(&path)?;
        }
        Ok(field)
    }

    pub(crate) fn projection(&mut self, expr: &BoundExpression) -> VortexResult<Input> {
        let fields = match ScanMasks::compute_for_emit(expr) {
            ColumnSelection::Indices(ids) => ids
                .into_iter()
                .map(|id| self.get(&[id]))
                .collect::<VortexResult<_>>()?,
            ColumnSelection::Masks(masks) => self.read(masks)?,
        };
        self.input(&fields, expr)
    }

    /// Schema order, with no descendants of an already requested field.
    pub(crate) fn read(
        &mut self,
        masks: impl IntoIterator<Item = FieldMask>,
    ) -> VortexResult<SmallVec<[Arc<Field>; 2]>> {
        let mut fields = SmallVec::<[Arc<Field>; 2]>::new();
        for mask in masks {
            let field = match mask {
                FieldMask::Exact(path) | FieldMask::Prefix(path) => self.named(path.parts())?,
                FieldMask::All => self.root.clone(),
            };
            if field.path.is_empty() && self.root.dtype.is_struct() {
                return (0..self.root.dtype.as_struct_fields().nfields())
                    .map(|i| self.get(&[FieldOrdinal(i)]))
                    .collect();
            }
            fields.push(field);
        }
        fields.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        fields.dedup_by(|part, field| part.path.starts_with(&field.path));
        Ok(fields)
    }

    /// The expansion reads a filtered list. A predicate on the parent must
    /// still see the original list, so it claims its own slot on first use.
    pub(crate) fn take_list(&mut self, field: &Field) -> usize {
        self.paths
            .get_mut(&field.path)
            .unwrap()
            .1
            .take()
            .expect("bound list")
    }

    fn column(&mut self, field: &Arc<Field>) -> usize {
        let (_, slot) = self.paths.get_mut(&field.path).expect("bound field");
        *slot.get_or_insert_with(|| {
            self.columns.push(field.clone());
            self.columns.len() - 1
        })
    }

    /// A bound expression sees a partial root with the enclosing structs intact.
    pub(crate) fn input(
        &mut self,
        fields: &[Arc<Field>],
        expr: &BoundExpression,
    ) -> VortexResult<Input> {
        let validity_only = (expr.is::<IsNull>() || expr.is::<IsNotNull>())
            && expr.child(0).dtype().is_struct()
            && fields.iter().any(|field| field.matches(expr.child(0)));
        let mut columns = SmallVec::new();
        let value = self.value(&self.root.clone(), &mut columns, fields, validity_only)?;
        Ok(Input { columns, value })
    }

    fn value(
        &mut self,
        field: &Arc<Field>,
        columns: &mut SmallVec<[usize; 2]>,
        requested: &[Arc<Field>],
        validity_only: bool,
    ) -> VortexResult<Value> {
        let mut take = || {
            let at = self.column(field);
            columns.push(at);
            at
        };
        let Some(schema) = field.dtype.as_struct_fields_opt() else {
            return Ok(Value::Column(take()));
        };
        let validity = field.dtype.is_nullable().then(&mut take);
        // A selected empty struct still demands its structural edge.
        if field.parent.is_some() && schema.nfields() == 0 && validity.is_none() {
            take();
        }
        let mut names = vec![];
        let mut fields = vec![];
        let depth = field.path.len();
        let mut visit = |index, descendants: &[Arc<Field>]| -> VortexResult<()> {
            let mut path = field.path.clone();
            path.0.push(index);
            let child = self.get(&path)?;
            names.push(child.name.clone());
            fields.push(self.value(&child, columns, descendants, validity_only)?);
            Ok(())
        };
        if requested.first().is_some_and(|f| f.path.len() <= depth) {
            if !validity_only {
                for i in 0..schema.nfields() {
                    visit(FieldOrdinal(i), requested)?;
                }
            }
        } else {
            for group in requested.chunk_by(|a, b| a.path[depth] == b.path[depth]) {
                visit(group[0].path[depth], group)?;
            }
        }
        Ok(Value::Struct {
            names: names.into(),
            fields,
            validity,
        })
    }
}

impl std::borrow::Borrow<FieldPath> for Path {
    fn borrow(&self) -> &FieldPath {
        self
    }
}

#[derive(Clone)]
pub(crate) struct Input {
    pub(crate) columns: SmallVec<[usize; 2]>,
    value: Value,
}

#[derive(Clone)]
enum Value {
    Column(usize),
    Struct {
        names: FieldNames,
        fields: Vec<Value>,
        validity: Option<usize>,
    },
}

impl Input {
    pub(crate) fn build(
        &self,
        len: usize,
        mut get: impl FnMut(usize) -> VortexResult<ArrayRef>,
    ) -> VortexResult<ArrayRef> {
        self.value.build(len, &mut |_, column| get(column), 0, None)
    }

    /// Substitute the one field's dictionary at its depth. Only ancestor validity remains.
    pub(crate) fn trial(
        &self,
        field: &Field,
        values: &ArrayRef,
        null_at: Option<usize>,
    ) -> VortexResult<ArrayRef> {
        let mut get =
            |depth, _| Ok(ConstantArray::new(null_at != Some(depth), values.len()).into_array());
        self.value
            .build(values.len(), &mut get, 0, Some((field.path.len(), values)))
    }
}

impl Value {
    fn build(
        &self,
        len: usize,
        get: &mut dyn FnMut(usize, usize) -> VortexResult<ArrayRef>,
        depth: usize,
        trial: Option<(usize, &ArrayRef)>,
    ) -> VortexResult<ArrayRef> {
        if let Some((at, values)) = trial
            && depth == at
        {
            return Ok(values.clone());
        }
        let Self::Struct {
            names,
            fields,
            validity,
        } = self
        else {
            let Self::Column(column) = self else {
                unreachable!()
            };
            return get(depth, *column);
        };
        let fields = fields
            .iter()
            .map(|field| field.build(len, get, depth + 1, trial))
            .collect::<VortexResult<Vec<_>>>()?;
        let validity = validity.map_or(Ok(Validity::NonNullable), |column| {
            get(depth, column).map(Validity::Array)
        })?;
        Ok(StructArray::try_new(names.clone(), fields, len, validity)?.into_array())
    }
}

/// Explicit validity for a nullable struct with no stored nulls.
pub fn all_valid(rows: u64) -> Arc<ColumnPlan> {
    Arc::new(ColumnPlan::array(
        rows,
        DType::Bool(Nullability::NonNullable),
        Vec::<Span>::new(),
        move |_| Ok(ConstantArray::new(true, usize::try_from(rows)?).into_array()),
    ))
}
