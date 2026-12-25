//! Fields of nested structs, and the columns that are read for them.

use std::ops::Deref;
use std::sync::{Arc, LazyLock};

use scandal::plan::FieldOrdinal;
use smallvec::SmallVec;
use vortex_array::arrays::{ConstantArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldName, FieldNames, Nullability};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use crate::plan::{Codec, FieldPath, Inputs, Leaf, Opened, Piece, Plan, Step};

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

/// The type of a field, and whether it is null wherever some struct around it is.
pub fn resolve(root: &DType, path: &FieldPath) -> VortexResult<(DType, bool)> {
    let (mut dtype, mut nullable) = (root.clone(), false);
    for field in path {
        nullable |= dtype.is_nullable();
        dtype = dtype.as_struct_fields_opt().and_then(|fields| fields.field_by_index(field.0)).ok_or_else(|| vortex_err!("no field {path:?}"))?;
    }
    Ok((dtype, nullable))
}

/// What is read on its own: a field that is no struct, or where a struct is not null.
#[derive(PartialEq, Eq)]
pub struct Column { pub path: Path, pub is_validity: bool }

impl Column {
    /// Steps from the root down to its leaves. The validity of a struct is one below it.
    pub fn depth(&self) -> usize { self.path.len() + usize::from(self.is_validity) }
}

/// A field that somebody wants, made from columns.
pub struct Field {
    pub path: Path,
    /// All that it takes, by position. It is null where one of the first `above` is false.
    pub columns: SmallVec<[usize; 2]>,
    above: usize,
    value: Value,
}

enum Value { Column(usize), Struct { names: FieldNames, fields: Vec<Value>, validity: Option<usize> } }

/// The position of a column, which is added if it is new.
fn position(columns: &mut Vec<Column>, column: Column) -> usize {
    columns.iter().position(|other| *other == column).unwrap_or_else(|| { columns.push(column); columns.len() - 1 })
}

impl Field {
    pub fn new(root: &DType, path: &Path, columns: &mut Vec<Column>) -> VortexResult<Self> {
        let (dtype, _) = resolve(root, path)?;
        let mut takes = SmallVec::new();
        for depth in 1..path.len() {
            let ancestor = Path::from(&path[..depth]);
            if resolve(root, &ancestor)?.0.is_nullable() {
                takes.push(position(columns, Column { path: ancestor, is_validity: true }));
            }
        }
        let above = takes.len();
        let value = Value::new(&dtype, path, columns, &mut takes);
        Ok(Self { path: path.clone(), columns: takes, above, value })
    }

    /// Of the field alone, without the structs around it.
    pub fn name(&self, root: &DType) -> VortexResult<FieldName> {
        let Some((last, around)) = self.path.split_last() else { vortex_bail!("the root has no name") };
        Ok(resolve(root, around)?.0.as_struct_fields().names()[last.0].clone())
    }

    /// `get` returns columns of `len` rows.
    pub fn build(&self, len: usize, get: &dyn Fn(usize) -> VortexResult<ArrayRef>) -> VortexResult<ArrayRef> {
        let mut array = self.value.build(len, get)?;
        for column in &self.columns[..self.above] {
            array = array.mask(get(*column)?)?;
        }
        Ok(array)
    }
}

impl Value {
    fn new(dtype: &DType, path: &Path, columns: &mut Vec<Column>, takes: &mut SmallVec<[usize; 2]>) -> Self {
        let mut take = |is_validity| {
            let at = position(columns, Column { path: path.clone(), is_validity });
            takes.push(at);
            at
        };
        let Some(schema) = dtype.as_struct_fields_opt() else { return Self::Column(take(false)) };
        let validity = dtype.is_nullable().then(|| take(true));
        let fields = schema.fields().enumerate().map(|(i, dtype)| {
            let mut path = path.clone();
            path.0.push(FieldOrdinal(i));
            Self::new(&dtype, &path, columns, takes)
        }).collect();
        Self::Struct { names: schema.names().clone(), fields, validity }
    }

    fn build(&self, len: usize, get: &dyn Fn(usize) -> VortexResult<ArrayRef>) -> VortexResult<ArrayRef> {
        let Self::Struct { names, fields, validity } = self else {
            let Self::Column(column) = self else { unreachable!("the other variant") };
            return get(*column);
        };
        let fields = fields.iter().map(|field| field.build(len, get)).collect::<VortexResult<Vec<_>>>()?;
        let validity = validity.map_or(Ok(Validity::NonNullable), |column| get(column).map(Validity::Array))?;
        Ok(StructArray::try_new(names.clone(), fields, len, validity)?.into_array())
    }
}

/// A struct with only these fields, each at its path. The paths are sorted and none holds another. The
/// structs around a field are never null here, because the field itself is null where one of them is.
pub fn nest(root: &DType, fields: &[(&FieldPath, ArrayRef)], len: usize) -> VortexResult<ArrayRef> {
    let schema = root.as_struct_fields_opt().ok_or_else(|| vortex_err!("only structs have fields"))?;
    let (mut names, mut arrays) = (vec![], vec![]);
    for same in fields.chunk_by(|a, b| a.0[0] == b.0[0]) {
        let ordinal = same[0].0[0].0;
        let dtype = schema.field_by_index(ordinal).ok_or_else(|| vortex_err!("no field {ordinal}"))?;
        names.push(schema.names()[ordinal].clone());
        arrays.push(match same {
            [([_], array)] => array.clone(),
            _ => {
                vortex_ensure!(same.iter().all(|(path, _)| path.len() > 1), "internal: a field and a part of it");
                nest(&dtype, &same.iter().map(|(path, array)| (&path[1..], array.clone())).collect::<Vec<_>>(), len)?
            }
        });
    }
    Ok(StructArray::try_new(names.into_iter().collect(), arrays, len, Validity::NonNullable)?.into_array())
}

/// Stands for the validity of a struct that has none in its plan.
struct AllValid;

impl Codec for AllValid {
    fn open(&self, _: u32, _: &Inputs) -> VortexResult<Step<Opened>> { Ok(Step::Ready(Arc::new(()), 0)) }
    fn decode(&self, run: &[Piece], _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        Ok(ConstantArray::new(true, run.iter().map(|piece| piece.mask.true_count()).sum()).into_array())
    }
}

pub fn all_valid(rows: u64) -> Arc<Plan> {
    static CODEC: LazyLock<Arc<dyn Codec>> = LazyLock::new(|| Arc::new(AllValid));
    let leaf = Leaf { part: 0, inputs: SmallVec::new(), likely: SmallVec::new(), codec: Arc::clone(&CODEC) };
    Arc::new(Plan::leaf(rows, DType::Bool(Nullability::NonNullable), leaf))
}
