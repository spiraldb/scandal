//! What a format supplies. Everything here is synchronous and says nothing about a query.

use std::any::Any;
use std::fmt;
use std::marker::PhantomData;
use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::RowSet;
use scandal::plan::FieldOrdinal;
use smallvec::SmallVec;
use vortex_array::dtype::DType;
use vortex_array::arrays::ChunkedArray;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};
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
pub enum Step<T, R = Vec<Need>> {
    /// A value and the bytes it keeps resident, without those of values that it was given.
    Ready(T, usize),
    More(R),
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

#[cfg(test)]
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

/// One request. A span lends bytes, a cell supplies a shared value. Only the
/// engine binds the two, so a handle cannot be applied to another leaf.
pub trait Request: Sized + Send + Sync + 'static {
    type Result<'a>;
    #[doc(hidden)]
    fn need(self) -> Need;
    #[doc(hidden)]
    fn bind(input: &Input, _: sealed::Key) -> Self::Result<'_>;
}

impl Request for Span {
    type Result<'a> = &'a ByteBuffer;
    fn need(self) -> Need { Need::Bytes(self) }
    fn bind(input: &Input, _: sealed::Key) -> &ByteBuffer {
        let Input::Bytes(bytes) = input else { unreachable!("span") };
        bytes
    }
}

impl<T: Send + Sync + 'static> Request for Cell<T> {
    type Result<'a> = Arc<T>;
    fn need(self) -> Need { Need::Value(self.erase()) }
    fn bind(input: &Input, _: sealed::Key) -> Arc<T> {
        let Input::Value(value) = input else { unreachable!("cell") };
        Arc::clone(value).downcast().expect("cell type")
    }
}

/// A buffer read directly or supplied by a shared cell.
pub enum Buffer<T, B = Span> { Read(B), Shared(T) }

impl<T: Send + Sync + 'static> Request for Buffer<Cell<T>> {
    type Result<'a> = Buffer<Arc<T>, &'a ByteBuffer>;
    fn need(self) -> Need { match self { Self::Read(span) => span.need(), Self::Shared(cell) => cell.need() } }
    fn bind(input: &Input, key: sealed::Key) -> Self::Result<'_> {
        match input {
            Input::Bytes(bytes) => Buffer::Read(bytes),
            Input::Value(_) => Buffer::Shared(<Cell<T> as Request>::bind(input, key)),
        }
    }
}

/// A homogeneous group of handles, including later requests from More.
#[derive(Clone)]
pub struct Handles<'a, R>(std::slice::Iter<'a, Input>, PhantomData<R>);

impl<'a, R: Request> Iterator for Handles<'a, R> {
    type Item = R::Result<'a>;
    fn next(&mut self) -> Option<Self::Item> { self.0.next().map(|input| R::bind(input, sealed::Key)) }
    fn size_hint(&self) -> (usize, Option<usize>) { self.0.size_hint() }
}
impl<'a, R: Request> DoubleEndedIterator for Handles<'a, R> {
    fn next_back(&mut self) -> Option<Self::Item> { self.0.next_back().map(|input| R::bind(input, sealed::Key)) }
}
impl<R: Request> ExactSizeIterator for Handles<'_, R> {}

/// A single request, a tuple, or a variable number of requests at the end.
/// Only that final group can grow. Its element type also types Step::More.
pub trait Requests: Sized {
    #[doc(hidden)]
    type Layout: Send + Sync + 'static;
    #[doc(hidden)]
    const OPTIONAL: u32 = 0;
    type Bound<'a>;
    type More;
    #[doc(hidden)]
    fn declare(self, out: &mut SmallVec<[Need; 2]>) -> (u32, Self::Layout);
    #[doc(hidden)]
    fn bind<'a>(inputs: &'a [Input], layout: u32, shape: &'a Self::Layout, _: sealed::Key) -> Self::Bound<'a>;
    #[doc(hidden)]
    fn more(request: Self::More) -> Vec<Need>;
}

impl<R: Request> Requests for R {
    type Layout = ();
    type Bound<'a> = R::Result<'a>;
    type More = std::convert::Infallible;
    fn declare(self, out: &mut SmallVec<[Need; 2]>) -> (u32, Self::Layout) { out.push(self.need()); (0, ()) }
    fn bind<'a>(inputs: &'a [Input], _: u32, _: &'a (), key: sealed::Key) -> Self::Bound<'a> { R::bind(&inputs[0], key) }
    fn more(request: Self::More) -> Vec<Need> { match request {} }
}

impl<R: Request> Requests for Option<R> {
    type Layout = ();
    type Bound<'a> = Option<R::Result<'a>>;
    type More = R;
    fn declare(self, out: &mut SmallVec<[Need; 2]>) -> (u32, Self::Layout) { if let Some(r) = self { out.push(r.need()) } (0, ()) }
    fn bind<'a>(inputs: &'a [Input], _: u32, _: &'a (), key: sealed::Key) -> Self::Bound<'a> { inputs.first().map(|i| R::bind(i, key)) }
    fn more(request: R) -> Vec<Need> { vec![request.need()] }
}

impl<R: Request> Requests for Vec<R> {
    type Layout = ();
    type Bound<'a> = Handles<'a, R>;
    type More = Vec<R>;
    fn declare(self, out: &mut SmallVec<[Need; 2]>) -> (u32, Self::Layout) { for r in self { out.push(r.need()) } (0, ()) }
    fn bind<'a>(inputs: &'a [Input], _: u32, _: &'a (), _: sealed::Key) -> Self::Bound<'a> { Handles(inputs.iter(), PhantomData) }
    fn more(requests: Vec<R>) -> Vec<Need> { requests.into_iter().map(R::need).collect() }
}

/// Empty buffer descriptors occupy a position but never become dependencies.
pub struct Sparse<'a>(std::slice::Iter<'a, Option<Span>>, Handles<'a, Span>);

impl<'a> Iterator for Sparse<'a> {
    type Item = Option<&'a ByteBuffer>;
    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|span| span.map(|_| self.1.next().expect("one handle per span")))
    }
    fn size_hint(&self) -> (usize, Option<usize>) { self.0.size_hint() }
}

impl Requests for Vec<Option<Span>> {
    type Layout = Self;
    type Bound<'a> = Sparse<'a>;
    type More = std::convert::Infallible;
    fn declare(self, out: &mut SmallVec<[Need; 2]>) -> (u32, Self) {
        out.extend(self.iter().flatten().copied().map(Need::Bytes));
        (0, self)
    }
    fn bind<'a>(inputs: &'a [Input], _: u32, shape: &'a Self, _: sealed::Key) -> Sparse<'a> {
        Sparse(shape.iter(), Handles(inputs.iter(), PhantomData))
    }
    fn more(request: Self::More) -> Vec<Need> { match request {} }
}

/// Collect a variable number of requests straight into a leaf's inline storage.
/// Further requests arrive one at a time.
pub struct Many<R>(SmallVec<[Need; 2]>, PhantomData<R>);

impl<R: Request> FromIterator<R> for Many<R> {
    fn from_iter<I: IntoIterator<Item = R>>(requests: I) -> Self {
        Self(requests.into_iter().map(R::need).collect(), PhantomData)
    }
}

impl<R: Request> Requests for Many<R> {
    type Layout = ();
    type Bound<'a> = Handles<'a, R>;
    type More = R;
    fn declare(self, out: &mut SmallVec<[Need; 2]>) -> (u32, Self::Layout) {
        if out.is_empty() { *out = self.0 } else { out.extend(self.0) }
        (0, ())
    }
    fn bind<'a>(inputs: &'a [Input], _: u32, _: &'a (), _: sealed::Key) -> Self::Bound<'a> { Handles(inputs.iter(), PhantomData) }
    fn more(request: R) -> Vec<Need> { vec![request.need()] }
}

impl<R: Request, S: Requests> Requests for (R, S) {
    type Layout = S::Layout;
    const OPTIONAL: u32 = S::OPTIONAL;
    type Bound<'a> = (R::Result<'a>, S::Bound<'a>);
    type More = S::More;
    fn declare(self, out: &mut SmallVec<[Need; 2]>) -> (u32, Self::Layout) { out.push(self.0.need()); self.1.declare(out) }
    fn bind<'a>(inputs: &'a [Input], layout: u32, shape: &'a Self::Layout, key: sealed::Key) -> Self::Bound<'a> {
        (R::bind(&inputs[0], key), S::bind(&inputs[1..], layout, shape, key))
    }
    fn more(request: S::More) -> Vec<Need> { S::more(request) }
}

impl<R: Request, S: Requests> Requests for (Option<R>, S) {
    type Layout = S::Layout;
    const OPTIONAL: u32 = S::OPTIONAL + 1;
    type Bound<'a> = (Option<R::Result<'a>>, S::Bound<'a>);
    type More = S::More;
    fn declare(self, out: &mut SmallVec<[Need; 2]>) -> (u32, Self::Layout) {
        let present = self.0.is_some();
        self.0.declare(out);
        const { assert!(Self::OPTIONAL <= u32::BITS) }
        let (bits, shape) = self.1.declare(out);
        ((bits << 1) | u32::from(present), shape)
    }
    fn bind<'a>(inputs: &'a [Input], layout: u32, shape: &'a Self::Layout, key: sealed::Key) -> Self::Bound<'a> {
        let (head, tail) = inputs.split_at((layout & 1) as usize);
        (head.first().map(|i| R::bind(i, key)), S::bind(tail, layout >> 1, shape, key))
    }
    fn more(request: S::More) -> Vec<Need> { S::more(request) }
}

fn erase<T, R: Requests>(step: Step<T, R::More>) -> Step<T> {
    match step {
        Step::Ready(value, weight) => Step::Ready(value, weight),
        Step::More(needs) => Step::More(R::more(needs)),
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
            Ok(erase::<_, R>(parse(R::bind(inputs.0, layout, &shape, sealed::Key))?))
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
    fn open_erased(&self, part: u32, layout: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        let bound = C::Inputs::bind(inputs.0, layout, &(), sealed::Key);
        Ok(match erase::<_, C::Inputs>(self.open(part, bound)?) {
            Step::Ready(value, weight) => Step::Ready(Arc::new(value), weight),
            Step::More(more) => Step::More(more),
        })
    }
    fn decode_erased(&self, run: &[Piece], ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        self.decode(Run(run, PhantomData), ctx)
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

    /// Materialize the entire leaf once. Selection is relative to each slice.
    pub fn array<R: Requests + 'static>(
        requests: R, read: impl Fn(Bound<'_, R>) -> VortexResult<ArrayRef> + Send + Sync + 'static,
    ) -> Self {
        let mut inputs = SmallVec::new();
        let (layout, shape) = requests.declare(&mut inputs);
        let codec = Arc::new(Whole(move |inputs: &Inputs| read(R::bind(inputs.0, layout, &shape, sealed::Key))));
        Self { part: 0, inputs, layout, likely: SmallVec::new(), codec }
    }
}

struct Whole<F>(F);

impl<F> ErasedCodec for Whole<F>
where F: Fn(&Inputs) -> VortexResult<ArrayRef> + Send + Sync + 'static {
    fn open_erased(&self, _: u32, _: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        let array = (self.0)(inputs)?;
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

    /// The child of a `Concat` that holds a row, and where it starts.
    pub(crate) fn child(&self, row: u64) -> VortexResult<(Arc<Plan>, u64)> {
        let Some(Shape::Concat { row_ends, children }) = &self.shape else { vortex_bail!("internal: only a concat has children by row") };
        vortex_ensure!(row_ends.last().copied().unwrap_or(0) == self.rows, "children do not cover their parent");
        let index = row_ends.partition_point(|&end| end <= row);
        let start = index.checked_sub(1).map_or(0, |prev| row_ends[prev]);
        let child = children.get(index)?;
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
