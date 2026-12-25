//! What a format supplies. Everything here is synchronous and says nothing about a query.

use std::any::Any;
use std::fmt;
use std::marker::PhantomData;
use std::ops::{Range, RangeInclusive};
use std::panic::Location;
use std::sync::Arc;

use scandal::kernel::RowSet;
use scandal::plan::FieldOrdinal;
use smallvec::SmallVec;
use vortex_array::arrays::ChunkedArray;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use crate::condition::ZoneTable;
use crate::fields::Field;

mod inputs;

pub use inputs::{Buffer, Handles, Input, Inputs, Need, Request, Requests, Span, Sparse, Step};
use inputs::erase;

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
    ///
    /// The callback receives bound handles. There is no separate input list
    /// to pair with a handle from a different cell or leaf.
    ///
    /// ```
    /// use scandal_next::plan::{Cell, Span, Step};
    /// let header = Span { object: 1, offset: 0, len: 1 };
    /// let count = Cell::read((header, None::<Span>), |(header, body)| {
    ///     let Some(body) = body else {
    ///         return Ok(Step::More(Span { object: 1, offset: 1, len: header[0].into() }));
    ///     };
    ///     Ok(Step::Ready(body.len(), 0))
    /// });
    /// ```
    ///
    /// ```compile_fail,E0308
    /// use scandal_next::plan::{Cell, Step};
    /// let count = Cell::read(Cell::ready(1u16), |value| {
    ///     let wrong: std::sync::Arc<u32> = value;
    ///     Ok(Step::Ready(wrong, 0))
    /// });
    /// ```
    ///
    /// ```compile_fail
    /// use scandal_next::plan::{Cell, Span, Step};
    /// let count: Cell<usize> = Cell::read(None::<Span>, |_| Ok(Step::More(Cell::ready(1))));
    /// ```
    pub fn read<R: Requests>(
        requests: R, parse: impl Fn(Bound<'_, R>) -> VortexResult<Step<T, R::More>> + Send + Sync + 'static,
    ) -> Self {
        Self::read_likely(requests, Vec::<Span>::new(), parse)
    }

    /// Hints are independent of the required handles and never change their shape.
    pub fn read_likely<R: Requests, L: Request>(
        requests: R, likely: Vec<L>, parse: impl Fn(Bound<'_, R>) -> VortexResult<Step<T, R::More>> + Send + Sync + 'static,
    ) -> Self {
        let mut inputs = SmallVec::new();
        let (layout, shape) = requests.declare(&mut inputs);
        let likely = likely.into_iter().map(L::need).collect();
        Self::with_likely(inputs.into_vec(), likely, move |inputs| {
            erase::<_, R>(parse(R::bind(inputs.0, layout, &shape, sealed::Key))?, inputs.0.len(), layout)
        })
    }

    #[cfg(test)]
    pub(crate) fn new(inputs: Vec<Need>, parse: impl Fn(&Inputs) -> VortexResult<Step<T>> + Send + Sync + 'static) -> Self {
        Self::with_likely(inputs, vec![], parse)
    }
    /// `likely` lists needs that `parse` will probably ask for. The engine may fetch them early.
    pub(crate) fn with_likely(inputs: Vec<Need>, likely: Vec<Need>, parse: impl Fn(&Inputs) -> VortexResult<Step<T>> + Send + Sync + 'static) -> Self {
        Self(Arc::new(CellInner::Read { inputs, likely, parse: Box::new(parse) }))
    }
    /// Already known, for example from a footer.
    pub fn ready(value: T) -> Self { Self(Arc::new(CellInner::Ready(Arc::new(value)))) }
    /// Borrow a value supplied at construction without resolving anything.
    pub fn resident(&self) -> Option<&T> {
        match &*self.0 { CellInner::Ready(value) => Some(value), CellInner::Read { .. } => None }
    }

    pub fn erase(&self) -> Arc<dyn AnyCell> { self.0.clone() }
}

mod sealed {
    #[derive(Clone, Copy)]
    pub struct Key;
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

#[derive(Clone)]
pub(crate) struct Retained {
    pub object: u32,
    pub offset: u64,
    pub bytes: ByteBuffer,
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
pub struct Plan {
    rows: u64,
    dtype: DType,
    shape: Shape,
    evidence: Vec<Evidence>,
    held: Vec<Arc<dyn AnyCell>>,
    origin: &'static Location<'static>,
}

pub enum Shape {
    /// Children partition the rows in order.
    Concat { row_ends: Arc<[u64]>, children: Children },
    /// One child per field, all over this node's rows, and so is `validity`: true where the struct is
    /// not null. Without it no row is null, whatever the type says. What a child holds where the struct
    /// is null means nothing. A field that is a struct has this shape too, and is never one leaf.
    /// `deletes` are rows that do not exist, which only the structs that hold whole rows can say.
    Struct { fields: Children, validity: Option<Arc<Plan>>, deletes: Option<Cell<RowSet>> },
    Leaf(Leaf, Option<Cell<Arc<Plan>>>),
    Unopened(Cell<Arc<Plan>>),
}

/// Costs nothing until visited. Builds a plan on every call. The engine calls once for whatever uses a
/// child together, its evidence and its rows, on both sides of a cut.
#[derive(Clone)]
pub struct Children(Arc<dyn Fn(usize) -> VortexResult<Arc<Plan>> + Send + Sync>);

impl Children {
    pub fn new(get: impl Fn(usize) -> VortexResult<Arc<Plan>> + Send + Sync + 'static) -> Self { Self(Arc::new(get)) }
    pub fn resident(children: Vec<Arc<Plan>>) -> Self { Self::new(move |i| children.get(i).cloned().ok_or_else(|| vortex_err!("missing child {i}"))) }
}

/// The smallest unit worth reading on its own, such as a page.
#[derive(Clone)]
pub struct Leaf {
    /// Which piece of the codec's data this is.
    pub(crate) part: u32,
    // One bit for each optional prefix, in the padding after part.
    pub(crate) layout: u32,
    pub(crate) inputs: SmallVec<[Need; 2]>,
    /// What `open` will probably ask for next.
    pub(crate) likely: SmallVec<[Need; 1]>,
    pub(crate) codec: Arc<dyn ErasedCodec>,
}

pub type Opened = Value;

/// Engine interface for interpreters that supply the declared inputs in order.
/// Use [`Codec`] to implement a reader.
#[doc(hidden)]
pub trait ErasedCodec: Send + Sync {
    fn output_type(&self) -> DType;
    /// Work done once however many batches use the leaf, such as decompression. The engine holds
    /// the result until the last batch that needs it is done.
    fn open_erased(&self, part: u32, layout: u32, inputs: &Inputs) -> VortexResult<Step<Opened>>;
    /// Selected rows of consecutive leaves as one array.
    fn decode_erased(&self, run: &[Piece], ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef>;
}

pub struct Piece<T = Opened> {
    pub opened: T,
    /// Rows of the leaf this batch covers.
    pub rows: Range<u64>,
    /// One entry per row in `rows`.
    pub mask: Mask,
}

/// Leaves built with the same Arc are decoded together. Requests and opened
/// values are erased only after the compiler has checked both ends.
pub trait Codec: Send + Sync + 'static {
    type Inputs: Requests<Layout = ()>;
    type Opened: Send + Sync + 'static;
    /// Type shared by every leaf decoded together.
    fn dtype(&self) -> DType;
    fn open(&self, part: u32, inputs: Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>>;
    fn decode(&self, run: Run<'_, Self::Opened>, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef>;

    /// A codec cannot be given another codec's request signature.
    ///
    /// ```compile_fail,E0308
    /// use scandal_next::plan::{Cell, Codec, Span};
    /// fn swapped<C: Codec<Inputs = (Span, Cell<u8>)>>(codec: &std::sync::Arc<C>, span: Span) {
    ///     codec.leaf(0, (Cell::ready(1u8), span));
    /// }
    /// ```
    fn leaf(self: &Arc<Self>, part: u32, requests: Self::Inputs) -> Leaf where Self: Sized {
        let mut inputs = SmallVec::new();
        let (layout, ()) = requests.declare(&mut inputs);
        Leaf { part, inputs, layout, likely: SmallVec::new(), codec: self.clone() }
    }
}

pub type Bound<'a, R> = <R as Requests>::Bound<'a>;
pub type Opening<C> = Step<<C as Codec>::Opened, <<C as Codec>::Inputs as Requests>::More>;

pub struct Run<'a, T>(&'a [Piece], PhantomData<T>);

impl<'a, T: 'static> Run<'a, T> {
    pub fn iter(&self) -> impl ExactSizeIterator<Item = Piece<&'a T>> {
        self.0.iter().map(|piece| Piece {
            opened: piece.opened.downcast_ref().expect("opened by this codec"),
            rows: piece.rows.clone(),
            mask: piece.mask.clone(),
        })
    }
}

impl<C: Codec> ErasedCodec for C {
    fn output_type(&self) -> DType { self.dtype() }
    fn open_erased(&self, part: u32, layout: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        let bound = C::Inputs::bind(inputs.0, layout, &(), sealed::Key);
        Ok(match erase::<_, C::Inputs>(self.open(part, bound)?, inputs.0.len(), layout)? {
            Step::Ready(value, weight) => Step::Ready(Arc::new(value), weight),
            Step::More(more) => Step::More(more),
        })
    }
    fn decode_erased(&self, run: &[Piece], ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let array = self.decode(Run(run, PhantomData), ctx)?;
        let expected = self.dtype();
        vortex_ensure!(array.dtype() == &expected, "a codec returned {} for {expected}", array.dtype());
        Ok(array)
    }
}

impl Leaf {
    pub fn inputs(&self) -> &[Need] { &self.inputs }
    pub fn codec(&self) -> &Arc<dyn ErasedCodec> { &self.codec }

    pub fn open(&self, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        self.codec.open_erased(self.part, self.layout, inputs)
    }

    pub fn likely<R: Request>(mut self, request: R) -> Self {
        self.likely.push(request.need());
        self
    }
}

struct Whole<F> { read: F, dtype: DType, rows: u64 }

impl<F> ErasedCodec for Whole<F>
where F: Fn(&Inputs) -> VortexResult<ArrayRef> + Send + Sync + 'static {
    fn output_type(&self) -> DType { self.dtype.clone() }
    fn open_erased(&self, _: u32, _: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        let array = (self.read)(inputs)?;
        vortex_ensure!(array.len() as u64 == self.rows, "a whole array returned {} rows for {}", array.len(), self.rows);
        vortex_ensure!(array.dtype() == &self.dtype, "a whole array returned {} for {}", array.dtype(), self.dtype);
        let weight = array.nbytes() as usize;
        Ok(Step::Ready(Arc::new(array), weight))
    }
    fn decode_erased(&self, run: &[Piece], _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let run = Run(run, PhantomData::<ArrayRef>);
        let mut pieces = run.iter();
        let select = |piece: Piece<&ArrayRef>| {
            let array = piece.opened.slice(piece.rows.start as usize..piece.rows.end as usize)?;
            if piece.mask.all_true() { Ok(array) } else { array.filter(piece.mask) }
        };
        let first = select(pieces.next().expect("nonempty run"))?;
        if pieces.len() == 0 { return Ok(first) }
        let dtype = first.dtype().clone();
        let arrays: Vec<_> = std::iter::once(Ok(first)).chain(pieces.map(select)).collect::<VortexResult<_>>()?;
        Ok(ChunkedArray::try_new(arrays, dtype)?.into_array())
    }
}

/// Ordinals from the type of the node that holds the evidence. Empty for the node itself.
pub type FieldPath = [FieldOrdinal];

/// Data about the values of a field in a node's rows. What it says about a condition is not the
/// format's business. None if there is nothing for the field. Below a nullable struct they may count
/// the values that a child holds where the struct is null.
#[non_exhaustive]
#[derive(Clone)]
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
    #[track_caller]
    fn new(rows: u64, dtype: DType, shape: Shape) -> Self {
        Self { rows, dtype, shape, evidence: vec![], held: vec![], origin: Location::caller() }
    }

    pub fn rows(&self) -> u64 { self.rows }
    pub fn dtype(&self) -> &DType { &self.dtype }
    pub fn shape(&self) -> &Shape { &self.shape }
    pub fn evidence(&self) -> &[Evidence] { &self.evidence }
    pub(crate) fn held(&self) -> &[Arc<dyn AnyCell>] { &self.held }
    pub fn refinement(&self) -> Option<&Cell<Arc<Plan>>> {
        match &self.shape {
            Shape::Unopened(cell) | Shape::Leaf(_, Some(cell)) => Some(cell),
            _ => None,
        }
    }

    /// Materialize the entire leaf once. Selection is relative to each slice.
    #[track_caller]
    pub fn array<R: Requests + 'static>(
        rows: u64, dtype: DType, requests: R, read: impl Fn(Bound<'_, R>) -> VortexResult<ArrayRef> + Send + Sync + 'static,
    ) -> Self {
        let mut inputs = SmallVec::new();
        let (layout, shape) = requests.declare(&mut inputs);
        let read = move |inputs: &Inputs| read(R::bind(inputs.0, layout, &shape, sealed::Key));
        let codec = Arc::new(Whole { read, dtype, rows });
        Self::leaf(rows, Leaf { part: 0, inputs, layout, likely: SmallVec::new(), codec })
    }

    #[track_caller]
    pub fn leaf(rows: u64, leaf: Leaf) -> Self {
        Self::new(rows, leaf.codec.output_type(), Shape::Leaf(leaf, None))
    }

    /// Children in row order. Row ends are exclusive. Empty children are allowed.
    #[track_caller]
    pub fn concat(dtype: DType, row_ends: Arc<[u64]>, children: Children) -> VortexResult<Self> {
        vortex_ensure!(row_ends.is_sorted(), "descending concat ends at {}", Location::caller());
        Ok(Self::new(row_ends.last().copied().unwrap_or(0), dtype, Shape::Concat { row_ends, children }))
    }

    /// `validity` is a column of non-null booleans over the same rows. `deletes` are local to these rows
    /// and apply even when no fields are requested.
    #[track_caller]
    pub fn structure(rows: u64, dtype: DType, fields: Children, validity: Option<Arc<Plan>>, deletes: Option<Cell<RowSet>>) -> Self {
        Self::new(rows, dtype, Shape::Struct { fields, validity, deletes })
    }
    /// Nothing is known but the type until `refine` has been read. It has at most `rows_at_most` rows
    /// if this is above the struct level, and exactly as many below.
    #[track_caller]
    pub fn unopened(rows_at_most: u64, dtype: DType, refine: Cell<Arc<Plan>>) -> Self { Self::new(rows_at_most, dtype, Shape::Unopened(refine)) }

    pub fn with_evidence(mut self, evidence: Evidence) -> Self { self.evidence.push(evidence); self }
    pub fn with_refine(mut self, refine: Cell<Arc<Plan>>) -> VortexResult<Self> {
        let Shape::Leaf(_, finer) = &mut self.shape else { vortex_bail!("only a leaf can have an optional refinement at {}", self.origin) };
        *finer = Some(refine);
        Ok(self)
    }
    /// Declares a cell that what is below this node shares.
    pub fn holding<T: Send + Sync + 'static>(mut self, cell: &Cell<T>) -> Self { self.held.push(cell.erase()); self }

    /// Bytes already in the parsed value, included in its weight. The engine
    /// can lend them to later requests while this node is held.
    pub fn holding_bytes(self, object: u32, offset: u64, bytes: ByteBuffer) -> Self {
        self.holding(&Cell::ready(Retained { object, offset, bytes }))
    }

    /// The nth zones, or values.
    pub(crate) fn evidence_of(&self, is_zones: bool, nth: usize) -> Option<&Evidence> {
        self.evidence.iter().filter(|evidence| evidence.is_zones() == is_zones).nth(nth)
    }

    /// Child by ordinal, for interpreters walking a struct or concat.
    pub fn get(&self, index: usize) -> VortexResult<Arc<Plan>> {
        self.indexed(index, 0)
    }

    fn indexed(&self, index: usize, depth: usize) -> VortexResult<Arc<Plan>> {
        match &self.shape {
            Shape::Struct { fields, .. } => {
                let schema = self.dtype.as_struct_fields_opt().ok_or_else(|| vortex_err!("expected struct at {}", self.origin))?;
                let dtype = schema.field_by_index(index).ok_or_else(|| vortex_err!("missing field {index} at {}", self.origin))?;
                self.check((fields.0)(index), &dtype, self.rows..=self.rows, 1, format_args!("field {}", schema.names()[index]))
            }
            Shape::Concat { row_ends, children } => {
                let end = *row_ends.get(index).ok_or_else(|| vortex_err!("missing child {index} at {}", self.origin))?;
                let start = index.checked_sub(1).map_or(0, |i| row_ends[i]);
                let rows = end - start;
                self.check((children.0)(index), &self.dtype, rows..=rows, depth, format_args!("concat child {index} ({start}..{end})"))
            }
            _ => vortex_bail!("no child {index} at {}", self.origin),
        }
    }

    /// The query has already bound the ordinal, name and type against the parent schema.
    pub(crate) fn field(&self, field: &Field) -> VortexResult<Arc<Plan>> {
        let Shape::Struct { fields, .. } = &self.shape else { vortex_bail!("expected struct at {}", self.origin) };
        let index = field.path.last().unwrap().0;
        self.check((fields.0)(index), &field.dtype, self.rows..=self.rows, 1, format_args!("field {}", field.name))
    }

    pub(crate) fn validity(&self) -> VortexResult<Arc<Plan>> {
        let Shape::Struct { validity, .. } = &self.shape else { vortex_bail!("expected struct at {}", self.origin) };
        let Some(child) = validity else { return Ok(crate::fields::all_valid(self.rows)) };
        self.check(Ok(child.clone()), &DType::Bool(Nullability::NonNullable), self.rows..=self.rows, 1, "validity")
    }

    pub(crate) fn refined(&self, plan: Arc<Plan>, depth: usize) -> VortexResult<Arc<Plan>> {
        let min = if depth == 0 && matches!(self.shape, Shape::Unopened(_)) { 0 } else { self.rows };
        self.check(Ok(plan), &self.dtype, min..=self.rows, depth, "refinement")
    }

    fn check(&self, child: VortexResult<Arc<Plan>>, dtype: &DType, rows: RangeInclusive<u64>, depth: usize, edge: impl fmt::Display) -> VortexResult<Arc<Plan>> {
        let node = child.map_err(|err| err.with_context(format!("{edge} at {}", self.origin)))?;
        vortex_ensure!(rows.contains(&node.rows), "{edge} at {} has {} rows, expected {rows:?}", self.origin, node.rows);
        vortex_ensure!(node.dtype == *dtype, "{edge} at {} has type {}, expected {dtype}", self.origin, node.dtype);
        match &node.shape {
            Shape::Struct { deletes, .. } => {
                vortex_ensure!(dtype.is_struct(), "{edge} at {} has struct children for {dtype}", self.origin);
                vortex_ensure!(depth == 0 || deletes.is_none(), "{edge} at {} has deletes below a struct field", self.origin);
            }
            Shape::Leaf(..) => vortex_ensure!(!dtype.is_struct(), "{edge} at {} has a leaf in place of a struct", self.origin),
            _ => {}
        }
        Ok(node)
    }

    pub(crate) fn child(&self, row: u64, depth: usize) -> VortexResult<(Arc<Plan>, u64)> {
        let Shape::Concat { row_ends, .. } = &self.shape else { vortex_bail!("expected concat at {}", self.origin) };
        let index = row_ends.partition_point(|&end| end <= row);
        let child = self.indexed(index, depth)?;
        let start = row_ends[index] - child.rows;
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
        Plan::new(files as u64 * Self::STRIDE, dtype, Shape::Concat { row_ends, children })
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
            Shape::Unopened(_) => "Unopened".to_string(),
            Shape::Concat { row_ends, .. } => format!("Concat({})", row_ends.len()),
            Shape::Struct { .. } => "Struct".to_string(),
            Shape::Leaf(leaf, _) => format!("Leaf({})", leaf.part),
        };
        write!(f, "{shape}[{} rows, {} evidence{}]", self.rows, self.evidence.len(), if self.refinement().is_some() { ", refinable" } else { "" })
    }
}
