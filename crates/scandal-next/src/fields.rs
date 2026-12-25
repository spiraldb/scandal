//! Fields of nested structs, and the columns that are read for them.

use std::ops::Deref;
use std::sync::{Arc, LazyLock};

use rustc_hash::FxHashMap;
use scandal::plan::FieldOrdinal;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use smallvec::SmallVec;
use vortex_array::arrays::{ConstantArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldName, FieldNames, Nullability};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_err};

use crate::plan::{ErasedCodec, FieldPath, Inputs, Leaf, Opened, Piece, Plan, Step};

/// An owned [`FieldPath`] from the root of a scan. Only structs have fields.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Path(SmallVec<[FieldOrdinal; 2]>);

impl Deref for Path {
    type Target = FieldPath;
    fn deref(&self) -> &FieldPath { &self.0 }
}
impl From<FieldOrdinal> for Path {
    fn from(field: FieldOrdinal) -> Self { Self(SmallVec::from_slice(&[field])) }
}
impl From<&FieldPath> for Path {
    fn from(path: &FieldPath) -> Self { Self(path.into()) }
}

/// One logical field, shared by all uses of its path. Only the root has no parent.
pub(crate) struct Field {
    pub(crate) path: Path,
    pub(crate) dtype: DType,
    pub(crate) name: FieldName,
    parent: Option<Arc<Field>>,
}

impl Field {
    pub(crate) fn at(&self, depth: usize) -> &Self {
        let mut field = self;
        while field.path.len() > depth { field = field.parent.as_deref().unwrap(); }
        field
    }

    pub(crate) fn nulls(&self) -> impl Iterator<Item = usize> {
        std::iter::successors(Some(self), |field| field.parent.as_deref())
            .filter(|field| field.dtype.is_nullable()).map(|field| field.path.len())
    }

    pub(crate) fn below_nullable(&self) -> bool { self.nulls().any(|depth| depth < self.path.len()) }

    /// Match a compiler statistic to an already bound input, including after an advice update.
    pub(crate) fn matches(&self, expr: &BoundExpression) -> bool {
        match &self.parent {
            None => expr.is_root(),
            Some(parent) => expr.as_opt::<GetItem>() == Some(&self.name) && parent.matches(expr.child(0)),
        }
    }
}

/// Only used during binding. Each requested path and its prefixes have one definition.
pub(crate) struct Fields {
    pub(crate) root: Arc<Field>,
    paths: FxHashMap<Path, Arc<Field>>,
    pub(crate) columns: Vec<Arc<Field>>,
}

impl Fields {
    pub(crate) fn new(root: &DType) -> Self {
        let root = Arc::new(Field { path: Path::from(&[][..]), dtype: root.clone(), name: "".into(), parent: None });
        Self { root, paths: FxHashMap::default(), columns: vec![] }
    }

    pub(crate) fn get(&mut self, path: &FieldPath) -> VortexResult<Arc<Field>> {
        let Some((last, prefix)) = path.split_last() else { return Ok(self.root.clone()) };
        if let Some(field) = self.paths.get(path) { return Ok(field.clone()) }
        let parent = self.get(prefix)?;
        let schema = parent.dtype.as_struct_fields_opt().ok_or_else(|| vortex_err!("no field {path:?}"))?;
        let dtype = schema.field_by_index(last.0).ok_or_else(|| vortex_err!("no field {path:?}"))?;
        let name = schema.names()[last.0].clone();
        let field = Arc::new(Field { path: path.into(), name, dtype, parent: Some(parent) });
        self.paths.insert(field.path.clone(), field.clone());
        Ok(field)
    }

    pub(crate) fn named<'a>(&mut self, names: impl Iterator<Item = &'a FieldName>) -> VortexResult<Arc<Field>> {
        let mut field = self.root.clone();
        for name in names {
            // A list is read whole, including anything below it.
            let Some(schema) = field.dtype.as_struct_fields_opt() else { break };
            let index = schema.find(name).ok_or_else(|| vortex_err!("no field {name} in {}", field.dtype))?;
            let mut path = field.path.clone();
            path.0.push(FieldOrdinal(index));
            field = self.get(&path)?;
        }
        Ok(field)
    }

    /// A physical column holds either the value or a struct's validity.
    pub(crate) fn column(&mut self, field: &Arc<Field>) -> usize {
        self.columns.iter().position(|other| Arc::ptr_eq(other, field)).unwrap_or_else(|| {
            self.columns.push(field.clone());
            self.columns.len() - 1
        })
    }

    pub(crate) fn project(&mut self, field: &Arc<Field>) -> VortexResult<Input> {
        let mut columns = SmallVec::new();
        let mut parent = field.parent.as_ref();
        while let Some(field) = parent {
            if field.dtype.is_nullable() { columns.push(self.column(field)); }
            parent = field.parent.as_ref();
        }
        columns.reverse();
        let above = columns.len();
        let value = self.value(field, &mut columns, &|_| true)?;
        Ok(Input { columns, above, value })
    }

    /// A predicate sees a partial root with the enclosing structs intact.
    pub(crate) fn input(&mut self, fields: &[Arc<Field>], validity_only: bool) -> VortexResult<Input> {
        let mut columns = SmallVec::new();
        let include = |path: &Path| fields.iter().any(|f| f.path.starts_with(path) || !validity_only && path.starts_with(&f.path));
        let value = self.value(&self.root.clone(), &mut columns, &include)?;
        Ok(Input { columns, above: 0, value })
    }

    fn value(&mut self, field: &Arc<Field>, columns: &mut SmallVec<[usize; 2]>, include: &dyn Fn(&Path) -> bool) -> VortexResult<Value> {
        let mut take = || {
            let at = self.column(field);
            columns.push(at);
            at
        };
        let Some(schema) = field.dtype.as_struct_fields_opt() else { return Ok(Value::Column(take())) };
        let validity = field.dtype.is_nullable().then(&mut take);
        // A selected empty struct still demands its structural edge.
        if field.parent.is_some() && schema.nfields() == 0 && validity.is_none() { take(); }
        let mut names = vec![];
        let mut fields = vec![];
        let mut path = field.path.clone();
        for index in 0..schema.nfields() {
            path.0.push(FieldOrdinal(index));
            if include(&path) {
                let child = self.get(&path)?;
                names.push(child.name.clone());
                fields.push(self.value(&child, columns, include)?);
            }
            path.0.pop();
        }
        Ok(Value::Struct { names: names.into(), fields, validity })
    }
}

impl std::borrow::Borrow<FieldPath> for Path {
    fn borrow(&self) -> &FieldPath { self }
}

pub(crate) struct Input {
    pub(crate) columns: SmallVec<[usize; 2]>,
    above: usize,
    value: Value,
}

enum Value { Column(usize), Struct { names: FieldNames, fields: Vec<Value>, validity: Option<usize> } }

impl Input {
    pub(crate) fn build(&self, len: usize, get: &dyn Fn(usize) -> VortexResult<ArrayRef>) -> VortexResult<ArrayRef> {
        let mut array = self.value.build(len, &|_, column| get(column), 0, None)?;
        for column in &self.columns[..self.above] { array = array.mask(get(*column)?)?; }
        Ok(array)
    }

    /// Substitute the one field's dictionary at its depth. Only ancestor validity remains.
    pub(crate) fn trial(&self, field: &Field, values: &ArrayRef, null_at: Option<usize>) -> VortexResult<ArrayRef> {
        let get = |depth, _| Ok(ConstantArray::new(null_at != Some(depth), values.len()).into_array());
        self.value.build(values.len(), &get, 0, Some((field.path.len(), values)))
    }
}

impl Value {
    fn build(&self, len: usize, get: &dyn Fn(usize, usize) -> VortexResult<ArrayRef>, depth: usize, trial: Option<(usize, &ArrayRef)>) -> VortexResult<ArrayRef> {
        if let Some((at, values)) = trial && depth == at { return Ok(values.clone()) }
        let Self::Struct { names, fields, validity } = self else {
            let Self::Column(column) = self else { unreachable!() };
            return get(depth, *column);
        };
        let fields = fields.iter().map(|field| field.build(len, get, depth + 1, trial)).collect::<VortexResult<Vec<_>>>()?;
        let validity = validity.map_or(Ok(Validity::NonNullable), |column| get(depth, column).map(Validity::Array))?;
        Ok(StructArray::try_new(names.clone(), fields, len, validity)?.into_array())
    }
}

/// Stands for the validity of a struct that has none in its plan.
struct AllValid;

impl ErasedCodec for AllValid {
    fn output_type(&self) -> DType { DType::Bool(Nullability::NonNullable) }
    fn open_erased(&self, _: u32, _: u32, _: &Inputs) -> VortexResult<Step<Opened>> { Ok(Step::Ready(Arc::new(()), 0)) }
    fn decode_erased(&self, run: &[Piece], _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        Ok(ConstantArray::new(true, run.iter().map(|piece| piece.mask.true_count()).sum()).into_array())
    }
}

pub(crate) fn all_valid(rows: u64) -> Arc<Plan> {
    static CODEC: LazyLock<Arc<dyn ErasedCodec>> = LazyLock::new(|| Arc::new(AllValid));
    let leaf = Leaf { layout: 0, part: 0, inputs: SmallVec::new(), likely: SmallVec::new(), codec: Arc::clone(&CODEC) };
    Arc::new(Plan::leaf(rows, leaf))
}
