//! What a format supplies. Everything here is synchronous and says nothing about a query.

use std::any::Any;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::RowSet;
use scandal::plan::FieldOrdinal;
use smallvec::SmallVec;
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use crate::condition::ZoneTable;

/// Bytes of one object. The host maps object ids to files.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Span {
    pub object: u32,
    pub offset: u64,
    pub len: u32,
}

/// The one way format code asks for more. The function runs again with every input so far, in the
/// order they were asked for.
pub enum Step<T> {
    /// A value and the bytes it keeps resident, without those of values that it was given.
    Ready(T, usize),
    More(Vec<Need>),
}

#[derive(Clone)]
pub enum Need {
    Bytes(Span),
    /// A value shared by several users, such as a dictionary or an offset index.
    Value(Arc<dyn AnyCell>),
}

pub enum Input {
    Bytes(ByteBuffer),
    Value(Value),
}

/// Inputs in the order they were asked for.
pub struct Inputs<'a>(pub &'a [Input]);

impl Inputs<'_> {
    pub fn len(&self) -> usize { self.0.len() }
    pub fn is_empty(&self) -> bool { self.0.is_empty() }
    pub fn bytes(&self, i: usize) -> &ByteBuffer {
        match &self.0[i] { Input::Bytes(b) => b, Input::Value(_) => panic!("input {i} is a value") }
    }
    pub fn value<T: Send + Sync + 'static>(&self, i: usize) -> Arc<T> {
        match &self.0[i] {
            Input::Value(v) => Arc::clone(v).downcast().expect("cell type"),
            Input::Bytes(_) => panic!("input {i} is bytes"),
        }
    }
}

pub type Value = Arc<dyn Any + Send + Sync>;

type Parse<T> = Box<dyn Fn(&Inputs) -> VortexResult<Step<T>> + Send + Sync>;

/// Something that is made once for several users, such as a footer, an offset index or a dictionary. It
/// holds no value and no state: these belong to the scan that is resolving it. Its identity is its
/// allocation, which clones share, so a format makes it once, in the node that all of its users are below,
/// and hands out clones.
///
/// The value stays for as long as the node that declares the cell with [`Plan::holding`], or names it as
/// evidence, refinement or deletes, is explored or in use by a batch. Any other value stays while its
/// immediate user does, and after that while there is memory to spare. Declared too low, it may be read
/// again. Too high, it stays longer than it has to. The rows are the same.
pub struct Cell<T>(Arc<CellInner<T>>);

enum CellInner<T> {
    Ready(Arc<T>),
    Read { inputs: Vec<Need>, likely: Vec<Need>, parse: Parse<T> },
}

impl<T> Clone for Cell<T> { fn clone(&self) -> Self { Self(Arc::clone(&self.0)) } }

impl<T: Send + Sync + 'static> Cell<T> {
    /// A value that keeps an input alive must hold the `Arc` that it was given, so that the scan can tell.
    pub fn new(inputs: Vec<Need>, parse: impl Fn(&Inputs) -> VortexResult<Step<T>> + Send + Sync + 'static) -> Self {
        Self::with_likely(inputs, vec![], parse)
    }
    /// `likely` lists needs that `parse` will probably ask for. The engine may fetch them early.
    pub fn with_likely(inputs: Vec<Need>, likely: Vec<Need>, parse: impl Fn(&Inputs) -> VortexResult<Step<T>> + Send + Sync + 'static) -> Self {
        Self(Arc::new(CellInner::Read { inputs, likely, parse: Box::new(parse) }))
    }
    /// Already known, for example from a footer.
    pub fn ready(value: T) -> Self { Self(Arc::new(CellInner::Ready(Arc::new(value)))) }
    pub fn erase(&self) -> Arc<dyn AnyCell> { self.0.clone() }
}

mod sealed {
    pub trait Sealed {}
    impl<T> Sealed for super::CellInner<T> {}
}

/// The engine's view of a cell. There are no others than [`Cell`].
pub trait AnyCell: sealed::Sealed + Send + Sync {
    fn inputs(&self) -> &[Need];
    fn likely(&self) -> &[Need];
    fn ready(&self) -> Option<Value>;
    fn parse(&self, inputs: &Inputs) -> VortexResult<Step<Value>>;
}

impl<T: Send + Sync + 'static> AnyCell for CellInner<T> {
    fn inputs(&self) -> &[Need] { match self { Self::Ready(_) => &[], Self::Read { inputs, .. } => inputs } }
    fn likely(&self) -> &[Need] { match self { Self::Ready(_) => &[], Self::Read { likely, .. } => likely } }
    fn ready(&self) -> Option<Value> { match self { Self::Ready(value) => Some(Arc::clone(value) as _), Self::Read { .. } => None } }
    fn parse(&self, inputs: &Inputs) -> VortexResult<Step<Value>> {
        Ok(match self {
            Self::Ready(value) => Step::Ready(Arc::clone(value) as _, 0),
            Self::Read { parse, .. } => match parse(inputs)? {
                Step::More(needs) => Step::More(needs),
                Step::Ready(value, weight) => Step::Ready(Arc::new(value) as _, weight),
            },
        })
    }
}

/// Immutable and reusable across scans.
///
/// Among needs that can be wanted together, which are the inputs of a leaf and of the cells it uses, no
/// byte of an object appears twice. Bytes with two users are a cell. A leaf and its `refine` are
/// alternatives and may name the same bytes.
///
/// Rows are addresses. They are dense in a node whose count is known. A node with no shape above the
/// struct level may overstate its rows, and its refinement says how many there are. The addresses
/// between that and what it stated hold none.
#[non_exhaustive]
pub struct Plan {
    /// At most this many, if there is no shape.
    pub rows: u64,
    pub dtype: DType,
    /// None when only `refine` can say more, such as an unopened file.
    pub shape: Option<Shape>,
    /// Covers this node's rows, and so its children before they exist.
    pub evidence: Vec<Evidence>,
    /// The same rows described more finely. The engine may use `shape` as it is, or do both.
    pub refine: Option<Cell<Arc<Plan>>>,
    /// Shared by what is below.
    pub held: Vec<Arc<dyn AnyCell>>,
}

pub enum Shape {
    /// Children partition the rows in order.
    Concat { row_ends: Arc<[u64]>, children: Children },
    /// One child per field, all over this node's rows, and so is `validity`: true where the struct is
    /// not null. Without it no row is null, whatever the type says. What a child holds where the struct
    /// is null means nothing. A field that is a struct has this shape too, and is never one leaf.
    /// `deletes` are rows that do not exist, which only the structs that hold whole rows can say.
    Struct { fields: Children, validity: Option<Arc<Plan>>, deletes: Option<Cell<RowSet>> },
    Leaf(Leaf),
}

/// Costs nothing until visited. Builds a plan on every call. The engine calls once for whatever uses a
/// child together, its evidence and its rows, on both sides of a cut.
#[derive(Clone)]
pub struct Children(Arc<dyn Fn(usize) -> VortexResult<Arc<Plan>> + Send + Sync>);

impl Children {
    pub fn new(get: impl Fn(usize) -> VortexResult<Arc<Plan>> + Send + Sync + 'static) -> Self { Self(Arc::new(get)) }
    pub fn resident(children: Vec<Arc<Plan>>) -> Self { Self::new(move |i| Ok(Arc::clone(&children[i]))) }
    pub fn get(&self, i: usize) -> VortexResult<Arc<Plan>> { (self.0)(i) }
}

/// The smallest unit worth reading on its own, such as a page.
#[derive(Clone)]
pub struct Leaf {
    /// Which piece of the codec's data this is.
    pub part: u32,
    pub inputs: SmallVec<[Need; 2]>,
    /// What `open` will probably ask for next.
    pub likely: SmallVec<[Need; 1]>,
    pub codec: Arc<dyn Codec>,
}

pub type Opened = Value;

/// Leaves that share a codec allocation are decoded together.
pub trait Codec: Send + Sync {
    /// Work done once however many batches use the leaf, such as decompression. The engine holds
    /// the result until the last batch that needs it is done.
    fn open(&self, part: u32, inputs: &Inputs) -> VortexResult<Step<Opened>>;
    /// Selected rows of consecutive leaves as one array.
    fn decode(&self, run: &[Piece], ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef>;
}

pub struct Piece {
    pub opened: Opened,
    /// Rows of the leaf this batch covers.
    pub rows: Range<u64>,
    /// One entry per row in `rows`.
    pub mask: Mask,
}

/// Ordinals from the type of the node that holds the evidence. Empty for the node itself.
pub type FieldPath = [FieldOrdinal];

/// Data about the values of a field in a node's rows. What it says about a condition is not the
/// format's business. None if there is nothing for the field. Below a nullable struct they may count
/// the values that a child holds where the struct is null.
#[non_exhaustive]
pub enum Evidence {
    Zones(Arc<dyn Fn(&FieldPath) -> Option<Cell<ZoneTable>> + Send + Sync>),
    /// Every non-null value of the field in these rows is among these, such as a dictionary that all
    /// pages use. Entries that occur in no row are allowed.
    Values(Arc<dyn Fn(&FieldPath) -> Option<Cell<ArrayRef>> + Send + Sync>),
}

impl Evidence {
    /// A table of the node itself.
    pub fn zones(table: Cell<ZoneTable>) -> Self { Self::Zones(Arc::new(move |path| path.is_empty().then(|| table.clone()))) }
    /// All values of the node itself.
    pub fn values(values: Cell<ArrayRef>) -> Self { Self::Values(Arc::new(move |path| path.is_empty().then(|| values.clone()))) }
    pub(crate) fn is_zones(&self) -> bool { matches!(self, Self::Zones(_)) }
}

impl Plan {
    fn new(rows: u64, dtype: DType, shape: Option<Shape>) -> Self {
        Self { rows, dtype, shape, evidence: vec![], refine: None, held: vec![] }
    }
    pub fn leaf(rows: u64, dtype: DType, leaf: Leaf) -> Self { Self::new(rows, dtype, Some(Shape::Leaf(leaf))) }
    /// Children in row order. `row_ends` are exclusive.
    pub fn concat(dtype: DType, row_ends: Arc<[u64]>, children: Children) -> Self {
        Self::new(row_ends.last().copied().unwrap_or(0), dtype, Some(Shape::Concat { row_ends, children }))
    }
    /// `validity` is a column of non-null booleans over the same rows. `deletes` are local to these rows
    /// and apply even when no fields are requested.
    pub fn structure(rows: u64, dtype: DType, fields: Children, validity: Option<Arc<Plan>>, deletes: Option<Cell<RowSet>>) -> Self {
        Self::new(rows, dtype, Some(Shape::Struct { fields, validity, deletes }))
    }
    /// Nothing is known but the type until `refine` has been read. It has at most `rows_at_most` rows
    /// if this is above the struct level, and exactly as many below.
    pub fn unopened(rows_at_most: u64, dtype: DType, refine: Cell<Arc<Plan>>) -> Self { Self::new(rows_at_most, dtype, None).with_refine(refine) }

    pub fn with_evidence(mut self, evidence: Evidence) -> Self { self.evidence.push(evidence); self }
    pub fn with_refine(mut self, refine: Cell<Arc<Plan>>) -> Self { self.refine = Some(refine); self }
    /// Declares a cell that what is below this node shares.
    pub fn holding<T: Send + Sync + 'static>(mut self, cell: &Cell<T>) -> Self { self.held.push(cell.erase()); self }

    /// The nth zones, or values.
    pub(crate) fn evidence_of(&self, is_zones: bool, nth: usize) -> Option<&Evidence> {
        self.evidence.iter().filter(|evidence| evidence.is_zones() == is_zones).nth(nth)
    }

    pub(crate) fn field(&self, index: usize) -> VortexResult<Arc<Plan>> {
        let Some(Shape::Struct { fields, .. }) = &self.shape else { vortex_bail!("only a struct has fields") };
        let dtype = self.dtype.as_struct_fields_opt().and_then(|fields| fields.field_by_index(index))
            .ok_or_else(|| vortex_err!("no field {index} in {}", self.dtype))?;
        let child = fields.get(index)?;
        vortex_ensure!(child.dtype == dtype, "field {index} has type {}, expected {dtype}", child.dtype);
        vortex_ensure!(child.rows == self.rows, "column {index} has {} rows, not {}", child.rows, self.rows);
        Ok(child)
    }

    /// The child of a `Concat` that holds a row, and where it starts.
    pub(crate) fn child(&self, row: u64) -> VortexResult<(Arc<Plan>, u64)> {
        let Some(Shape::Concat { row_ends, children }) = &self.shape else { vortex_bail!("internal: only a concat has children by row") };
        vortex_ensure!(row_ends.last().copied().unwrap_or(0) == self.rows, "children do not cover their parent");
        let index = row_ends.partition_point(|&end| end <= row);
        let start = index.checked_sub(1).map_or(0, |prev| row_ends[prev]);
        let child = children.get(index)?;
        vortex_ensure!(child.dtype == self.dtype, "child {index} has type {}, expected {}", child.dtype, self.dtype);
        vortex_ensure!(child.rows == row_ends[index] - start, "child {index} has {} rows, not {}", child.rows, row_ends[index] - start);
        Ok((child, start))
    }
}

/// Files whose footers have not been read, one after the other. A row is an address: the file in the
/// high bits, and the row within it below. The addresses past the end of a file hold no rows.
pub struct Directory;

impl Directory {
    /// Addresses from the start of one file to the start of the next, and so the most rows of a file.
    pub const STRIDE: u64 = 1 << 40;
    /// Addresses end where `u64` does.
    pub const MAX_FILES: usize = (u64::MAX / Self::STRIDE) as usize;

    /// `dtype` is the type of the table, which every file must have. Statistics that a catalog keeps
    /// of files are a zone table on this node with the row ends of [`Self::row_ends`].
    ///
    /// Panics with more than [`Self::MAX_FILES`].
    pub fn plan(dtype: DType, files: Vec<Cell<Arc<Plan>>>) -> Plan {
        Self::lazy(dtype, files.len(), move |file| files[file].clone())
    }

    /// Asks for the footer cell of a file when somebody visits it. `footer` keeps to what [`Children`] says
    /// of cells.
    pub fn lazy(dtype: DType, files: usize, footer: impl Fn(usize) -> Cell<Arc<Plan>> + Send + Sync + 'static) -> Plan {
        let (row_ends, child) = (Self::row_ends(files), dtype.clone());
        let children = Children::new(move |file| Ok(Arc::new(Plan::unopened(Self::STRIDE, child.clone(), footer(file)))));
        Plan::concat(dtype, row_ends, children)
    }

    pub fn row_ends(files: usize) -> Arc<[u64]> {
        assert!(files <= Self::MAX_FILES, "{files} files, and there are addresses for {}", Self::MAX_FILES);
        (1..=files as u64).map(|end| end * Self::STRIDE).collect()
    }

    /// File and row within it.
    pub fn locate(address: u64) -> (usize, u64) { ((address / Self::STRIDE) as usize, address % Self::STRIDE) }
}

impl fmt::Debug for Plan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let shape = match &self.shape {
            None => "Unopened".to_string(),
            Some(Shape::Concat { row_ends, .. }) => format!("Concat({})", row_ends.len()),
            Some(Shape::Struct { .. }) => "Struct".to_string(),
            Some(Shape::Leaf(leaf)) => format!("Leaf({})", leaf.part),
        };
        write!(f, "{shape}[{} rows, {} evidence{}]", self.rows, self.evidence.len(), if self.refine.is_some() { ", refinable" } else { "" })
    }
}
