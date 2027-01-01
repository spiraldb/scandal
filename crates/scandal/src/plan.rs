//! What a format supplies. Everything here is synchronous and says nothing about a query.

use std::any::Any;
use std::fmt;
use std::hash::Hash;
use std::marker::PhantomData;
use std::ops::{Range, RangeInclusive};
use std::panic::Location;
use std::sync::{Arc, OnceLock};

pub use crate::kernel::{NullsOrder, SortDirection};
use crate::operator::scan::ColumnFacts;

mod aggregate;
mod average;
mod emit;
mod fields;
mod float_extremum;
mod integer_sum;
mod nullable_sum;
mod project;
mod schema_evolution;
mod unnest;
pub use crate::kernel::RowSet;
pub(crate) use crate::kernel::float_extremum::TotalOrderFloatPartial;
pub use aggregate::AggRequest;
pub(crate) use aggregate::{NanPolicy, Reduction, SumKind};
pub use emit::Emit;
pub(crate) use fields::FieldMaskExt;
pub(crate) use fields::field_step;
pub use fields::{BoundFieldExt, FieldOrdinal};
pub use float_extremum::{CanonicalFloatExtremum, TotalOrderFloatExtremum, TotalOrderFloatOpts};
pub use integer_sum::{IntegerSum, SumWidth};
pub use nullable_sum::NullableSum;
pub use schema_evolution::{FieldMapping, SchemaEvolution, TargetField};
use smallvec::SmallVec;
pub use unnest::{UnnestNullHandling, UnnestSpec};
pub use vortex_array::aggregate_fn::{
    AccumulatorRef, AggregateArgs, AggregateFnId, AggregateFnRef, AggregateFnVTable,
    AggregateFnVTableExt, EmptyOptions as AggregateEmptyOptions,
};
use vortex_array::arrays::ChunkedArray;
pub use vortex_array::dtype::Field;
use vortex_array::dtype::{DType, Nullability};
pub use vortex_array::expr::BoundExpression;
use vortex_array::memory::MemorySessionExt;
pub use vortex_array::scalar::NumericOperator;
pub use vortex_array::scalar_fn::builtin::operators::{
    BooleanOperator, CompareMode as ScalarCompareMode, CompareOperator, FloatOrder,
};
pub use vortex_array::scalar_fn::{
    Arity, ChildName, EmptyOptions as ScalarEmptyOptions, ExecutionArgs, ScalarFnExecutionResult,
    ScalarFnId, ScalarFnVTable, ScalarFnVTableExt,
};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{BufferAllocatorRef, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
pub use vortex_expr::{
    ArrayExprExt, Expression, ScalarFnExprExt, and, col, compare_with_mode, eq, get_item, gt, lit,
    numeric, or,
};
pub use vortex_functions::dynamic::DynamicExprUpdates;
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::condition::ZoneTable;
use crate::format::FileFormat;
use crate::ledger::Kind;

mod count;
pub use count::Count;
mod deletes;
mod directory;
mod file;
pub use directory::Names;
pub use file::{Ancestors, FieldIds, PhysicalPath};
mod index;
mod list;
pub use index::{Candidates, Index};
mod objects;
pub use objects::Object;
mod dict;
mod inputs;
mod protocol;
pub use protocol::Indexed;
mod interner;
pub use interner::Interner;
mod validity;
pub(crate) use crate::condition::Dictionary;

use inputs::erase;
pub use inputs::{Buffer, Handles, Input, Inputs, Need, Request, Requests, Span, Sparse, Step};

pub type Value = Arc<dyn Any + Send + Sync>;

type FieldZones = Arc<dyn Fn(&FieldPath) -> Option<Cell<ZoneTable>> + Send + Sync>;

type Parse<T> = Box<dyn Fn(&Inputs, Option<&VortexSession>) -> VortexResult<Step<T>> + Send + Sync>;

/// A value shared by several users, such as a footer, an offset index or a dictionary.
/// Make the cell once at a common ancestor and hand out clones. A keyed parse can
/// also share a result across scans. A derived cell owns its own slot.
///
/// The value stays for as long as the node that declares the cell with [`Plan::holding`], or names it as
/// statistics, refinement or deletes, is explored or in use by a batch. Any other value stays while its
/// immediate user does, and after that while there is memory to spare. Declared too low, it may be read
/// again. Too high, it stays longer than it has to. The rows are the same.
pub struct Cell<T>(Arc<CellInner<T>>);

impl Cell<Arc<Plan>> {
    /// A known file end. The parser accepts a suffix at least as long as
    /// the initial trailer and may request the missing prefix once.
    pub fn trailer(
        object: u32,
        size: u64,
        parse: impl Fn((&ByteBuffer, Option<&ByteBuffer>)) -> VortexResult<Step<Arc<Plan>, Span>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self::bind(
            (Span::trailer(object, size), None::<Span>),
            move |args, _| parse(args),
        )
    }
}

impl Cell<ByteBuffer> {
    /// Reuse the bytes while binding their interpretation separately.
    pub fn bytes(span: Span) -> Self {
        Self::read(span, |b| Ok(Step::Ready(b.clone(), b.len())))
            .with_recipe(span.object, crate::values::Recipe::bytes(span))
    }
}

impl Cell<ZoneTable> {
    /// Build a zone table from metadata only when the scan needs it.
    pub fn zones<T: Send + Sync + 'static>(
        metadata: Cell<T>,
        make: impl Fn(&T) -> VortexResult<ZoneTable> + Send + Sync + 'static,
    ) -> Self {
        Self::read(metadata, move |input| {
            let table = make(&input)?;
            let weight = table.weight();
            Ok(Step::Ready(table, weight))
        })
    }
}

// An indexed projection is confined to an object even when its result
// is local. Keep this state out of the ordinary read cell.
struct Pin {
    object: u32,
    indexed: bool,
    recipe: Option<crate::values::Recipe>,
}

enum CellInner<T> {
    Derived(
        OnceLock<Arc<T>>,
        Box<dyn Fn() -> VortexResult<T> + Send + Sync>,
    ),
    Ready(Arc<T>),
    Read {
        inputs: Vec<Need>,
        parse: Parse<T>,
        key: Option<Box<Pin>>,
    },
}

impl<T> Clone for Cell<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T: Send + Sync + 'static> Cell<T> {
    /// A value that keeps an input alive must hold the `Arc` that it was given, so that the scan can tell.
    ///
    /// The callback receives bound handles. There is no separate input list
    /// to pair with a handle from a different cell or leaf.
    ///
    /// ```
    /// use scandal::plan::{Cell, Span, Step};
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
    /// use scandal::plan::{Cell, Step};
    /// let count = Cell::read(Cell::ready(1u16), |value| {
    ///     let wrong: std::sync::Arc<u32> = value;
    ///     Ok(Step::Ready(wrong, 0))
    /// });
    /// ```
    ///
    /// ```compile_fail
    /// use scandal::plan::{Cell, Span, Step};
    /// let count: Cell<usize> = Cell::read(None::<Span>, |_| Ok(Step::More(Cell::ready(1))));
    /// ```
    pub fn read<R: Requests>(
        requests: R,
        parse: impl Fn(Bound<'_, R>) -> VortexResult<Step<T, R::More>> + Send + Sync + 'static,
    ) -> Self {
        Self::bind(requests, move |args, _| parse(args))
    }

    fn bind<R: Requests>(
        requests: R,
        parse: impl Fn(Bound<'_, R>, Option<&VortexSession>) -> VortexResult<Step<T, R::More>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        let mut inputs = SmallVec::new();
        let (layout, shape) = requests.declare(&mut inputs);
        Self::recipe(inputs.into_vec(), move |inputs, session| {
            erase::<_, R>(
                parse(R::bind(inputs.0, layout, &shape, sealed::Key), session)?,
                inputs.0.len(),
                layout,
            )
        })
    }

    fn recipe(
        inputs: Vec<Need>,
        parse: impl Fn(&Inputs, Option<&VortexSession>) -> VortexResult<Step<T>> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(CellInner::Read {
            inputs,
            parse: Box::new(parse),
            key: None,
        }))
    }

    /// Parse one pinned range with explicit options. The parser must be a
    /// function item or a closure without captures. Use `()` for no options.
    ///
    /// ```compile_fail,E0080
    /// use scandal::plan::{Cell, Span, Step};
    /// let scale = 5u8;
    /// let _ = Cell::keyed_range(Span::trailer(0, 1), (), move |b, _| {
    ///     Ok(Step::Ready(b[0] * scale, 1))
    /// });
    /// ```
    pub fn keyed_range<O, F>(span: Span, options: O, parse: F) -> Self
    where
        O: Ord + Hash + Send + Sync + 'static,
        F: Fn(&ByteBuffer, &O) -> VortexResult<Step<T, std::convert::Infallible>>
            + Send
            + Sync
            + 'static,
    {
        Self::pinned::<F, _>(span, span.offset, options, |opts| {
            Self::read(span, move |b| parse(b, &opts))
        })
    }

    /// Parse a range using the host allocator. Supply the range itself if
    /// it is already in hand, for example as part of a larger read.
    pub fn keyed_range_in<O, F>(
        span: Span,
        resident: Option<ByteBuffer>,
        options: O,
        parse: F,
    ) -> Self
    where
        O: Ord + Hash + Send + Sync + 'static,
        F: Fn(
                &ByteBuffer,
                &O,
                &BufferAllocatorRef,
            ) -> VortexResult<Step<T, std::convert::Infallible>>
            + Send
            + Sync
            + 'static,
    {
        Self::pinned::<F, _>(span, span.offset, options, |opts| {
            let parse = move |b: &ByteBuffer, session: Option<&VortexSession>| {
                let allocator = session.map_or_else(
                    || crate::session::new_scan_session().allocator(),
                    MemorySessionExt::allocator,
                );
                parse(b, &opts, &allocator)
            };
            match resident {
                Some(bytes) => Self::bind(Cell::ready(bytes), move |b, session| {
                    vortex_ensure!(b.len() == span.len as usize, "wrong resident range length");
                    parse(&b, session)
                }),
                None => Self::bind(span, parse),
            }
        })
    }

    /// Like [`Self::keyed_range`], with further ranges of the same object
    /// discovered from its bytes. The engine binds each request to that object.
    ///
    /// Only the end of `span` identifies the value. Its start is a guess at how
    /// much to read, which differs between a cold and a later open of one file.
    /// The parser must return an equivalent value for any start.
    pub fn keyed<O, F>(span: Span, options: O, parse: F) -> Self
    where
        O: Ord + Hash + Send + Sync + 'static,
        F: Fn(Bound<'_, (Span, Vec<Span>)>, &O, Interner<'_>) -> VortexResult<Step<T, Vec<Span>>>
            + Send
            + Sync
            + 'static,
    {
        Self::pinned::<F, _>(span, 0, options, |opts| {
            Self::bind((span, Vec::<Span>::new()), move |args, session| {
                let mut step = parse(args, &opts, Interner(session))?;
                if let Step::More(ranges) = &mut step {
                    for range in ranges {
                        range.object = span.object;
                    }
                }
                Ok(step)
            })
        })
    }

    fn pinned<F: 'static, O: Ord + Hash + Send + Sync + 'static>(
        span: Span,
        start: u64,
        options: O,
        make: impl FnOnce(Arc<O>) -> Self,
    ) -> Self {
        const { assert!(size_of::<F>() == 0, "pass captured state as keyed options") }
        let options = Arc::new(options);
        let end = span.offset + u64::from(span.len);
        let recipe = crate::values::Recipe::new::<F, T, _>(start..end, &options);
        make(options).with_recipe(span.object, recipe)
    }

    fn with_recipe(self, object: u32, recipe: crate::values::Recipe) -> Self {
        self.pin(Pin {
            object,
            indexed: false,
            recipe: Some(recipe),
        })
    }

    fn pin(mut self, pin: Pin) -> Self {
        let Some(CellInner::Read { key, .. }) = Arc::get_mut(&mut self.0) else {
            unreachable!("new read")
        };
        *key = Some(Box::new(pin));
        self
    }

    /// Compute a resident value once from its parent and explicit options.
    /// Keep the cell alongside the parent and hand out clones.
    pub fn derived<P, O, F>(parent: Arc<P>, options: O, make: F) -> Self
    where
        P: Send + Sync + 'static,
        O: Send + Sync + 'static,
        F: Fn(&P, &O) -> VortexResult<T> + Send + Sync + 'static,
    {
        const {
            assert!(
                size_of::<F>() == 0,
                "pass captured state as derived options"
            )
        }
        Self(Arc::new(CellInner::Derived(
            OnceLock::new(),
            Box::new(move || make(&parent, &options)),
        )))
    }

    /// Already known, for example from a footer.
    pub fn ready(value: T) -> Self {
        Self(Arc::new(CellInner::Ready(Arc::new(value))))
    }
    /// Borrow a value supplied at construction without resolving anything.
    pub fn resident(&self) -> Option<&T> {
        match &*self.0 {
            CellInner::Derived(slot, _) => slot.get().map(AsRef::as_ref),
            CellInner::Ready(value) => Some(value),
            CellInner::Read { .. } => None,
        }
    }

    // Resolve a recipe from resident inputs only. Never issue a read for an estimate.
    fn local(&self, session: &VortexSession) -> Option<Arc<T>> {
        match &*self.0 {
            CellInner::Ready(value) => return Some(value.clone()),
            CellInner::Derived(slot, _) => {
                if let Some(value) = slot.get() {
                    return Some(value.clone());
                }
            }
            _ => {}
        }
        if self.0.inputs().iter().any(|n| matches!(n, Need::Bytes(_))) {
            return None;
        }
        crate::seam::load(self, session, |_| Err(vortex_err!("nonresident"))).ok()
    }

    pub fn erase(&self) -> Arc<dyn AnyCell> {
        self.0.clone()
    }
}

mod sealed {
    #[derive(Clone, Copy)]
    pub struct Key;
    pub trait Sealed {}
    impl<T> Sealed for super::CellInner<T> {}
}

/// The engine's view of a cell. There are no others than [`Cell`].
pub trait AnyCell: sealed::Sealed + Any + Send + Sync {
    fn recipe(&self) -> Option<(u32, &crate::values::Recipe)>;
    fn requests(&self) -> (&[Need], Option<u32>);
    fn inputs(&self) -> &[Need] {
        self.requests().0
    }
    fn ready(&self) -> Option<Value>;
    fn parse(&self, inputs: &Inputs) -> VortexResult<Step<Value>> {
        self.parse_in(inputs, None)
    }
    fn parse_in(
        &self,
        inputs: &Inputs,
        session: Option<&VortexSession>,
    ) -> VortexResult<Step<Value>>;
}

impl<T: Send + Sync + 'static> AnyCell for CellInner<T> {
    fn recipe(&self) -> Option<(u32, &crate::values::Recipe)> {
        match self {
            Self::Read { key, .. } => key
                .as_ref()
                .and_then(|pin| pin.recipe.as_ref().map(|recipe| (pin.object, recipe))),
            _ => None,
        }
    }
    fn requests(&self) -> (&[Need], Option<u32>) {
        match self {
            Self::Ready(_) | Self::Derived(..) => (&[], None),
            Self::Read { inputs, key, .. } => (
                inputs,
                key.as_ref()
                    .and_then(|pin| pin.indexed.then_some(pin.object)),
            ),
        }
    }
    fn ready(&self) -> Option<Value> {
        match self {
            Self::Derived(slot, _) => slot.get().map(|v| v.clone() as _),
            Self::Ready(value) => Some(Arc::clone(value) as _),
            Self::Read { .. } => None,
        }
    }
    fn parse_in(
        &self,
        inputs: &Inputs,
        session: Option<&VortexSession>,
    ) -> VortexResult<Step<Value>> {
        Ok(match self {
            Self::Derived(slot, make) => {
                let value = Arc::new(make()?);
                Step::Ready(slot.get_or_init(|| value).clone() as _, 0)
            }
            Self::Ready(value) => Step::Ready(Arc::clone(value) as _, 0),
            Self::Read { parse, .. } => match parse(inputs, session)? {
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

impl Retained {
    pub fn lend(&self, span: Span) -> Option<ByteBuffer> {
        let at = usize::try_from(span.offset.checked_sub(self.offset)?).ok()?;
        let end = at + span.len as usize;
        (self.object == span.object && end <= self.bytes.len()).then(|| self.bytes.slice(at..end))
    }
}

/// Immutable and reusable across scans.
///
/// Among needs that can be wanted together, which are the inputs of a leaf and of the cells it uses, no
/// byte of an object appears twice. Bytes with two users are a cell. A leaf and its `refine` are
/// alternatives and may name the same bytes.
///
/// Rows are addresses. A dense node has a record at every address. A node with no shape above the
/// struct level may overstate its rows, and its refinement says how many there are. The addresses
/// between that and what it stated hold none.
#[derive(Clone)]
pub struct Plan<const ROWS: bool = true> {
    rows: u64,
    dtype: DType,
    shape: Shape<ROWS>,
    whole: OnceLock<Cell<Dictionary>>,
    dense: bool,
    finer: Option<Cell<Arc<Self>>>,
    facts: Vec<Fact>,
    held: Vec<Arc<dyn AnyCell>>,
    objects: Arc<[(u32, Object)]>,
    file_metadata: Option<Box<file::FileMetadata>>,
    origin: &'static Location<'static>,
}

/// Fields and all their descendants, including refinements, cannot carry deletes.
pub type ColumnPlan = Plan<false>;

#[derive(Clone)]
pub enum Shape<const ROWS: bool> {
    Dict {
        codes: Arc<ColumnPlan>,
        values: Arc<ColumnPlan>,
    },
    Concat {
        row_ends: Arc<[u64]>,
        children: Children<ROWS>,
    },
    Struct {
        fields: Children,
    },
    /// `child` where `valid` is true and null elsewhere, made by [`ColumnPlan::nullable`]. Only a
    /// column has it.
    Validity {
        child: Arc<ColumnPlan>,
        valid: Arc<ColumnPlan>,
    },
    /// The child's rows but those that `deleted` marks, made by [`Plan::deletes`]. Only a plan of
    /// rows has it.
    Deletes {
        child: Arc<Plan<ROWS>>,
        deleted: Arc<ColumnPlan>,
    },
    /// A list for each row, made by [`ColumnPlan::list`]: the `elements` from one of its `offsets`
    /// to the next, so there is one offset more than there are rows. With `sizes` a list is the
    /// elements from its offset on for its size, and lists may overlap and stand in any order.
    /// The elements are rows of their own. Lists that can be null are this below a validity.
    List {
        offsets: Arc<ColumnPlan>,
        elements: Arc<ColumnPlan>,
        sizes: Option<Arc<ColumnPlan>>,
    },
    Leaf(Leaf),
    Unopened(Cell<Arc<Plan<ROWS>>>),
    Packed(Cell<Arc<ColumnPlan>>),
}

type TypedField<const R: bool> =
    dyn Fn(usize, Option<&DType>) -> VortexResult<Arc<Plan<R>>> + Send + Sync;

/// A lazy child costs nothing until visited. The engine shares one visit across a cut.
#[derive(Clone)]
pub enum Children<const ROWS: bool = false> {
    Resident(Arc<[Arc<Plan<ROWS>>]>),
    Lazy(Arc<TypedField<ROWS>>),
}

impl<const R: bool> Children<R> {
    pub fn new(get: impl Fn(usize) -> VortexResult<Arc<Plan<R>>> + Send + Sync + 'static) -> Self {
        Self::Lazy(Arc::new(move |i, _| get(i)))
    }
    pub fn resident(children: Vec<Arc<Plan<R>>>) -> Self {
        Self::Resident(children.into())
    }
    fn get(&self, i: usize) -> VortexResult<Arc<Plan<R>>> {
        match self {
            Self::Resident(nodes) => nodes
                .get(i)
                .cloned()
                .ok_or_else(|| vortex_err!("missing child {i}")),
            Self::Lazy(get) => get(i, None),
        }
    }
}

impl Children {
    /// A reader that can decode directly into the table's target type.
    pub fn typed(
        get: impl Fn(usize, Option<&DType>) -> VortexResult<Arc<ColumnPlan>> + Send + Sync + 'static,
    ) -> Self {
        Self::Lazy(Arc::new(get))
    }
}

/// The smallest unit worth reading on its own, such as a page.
#[derive(Clone)]
pub struct Leaf {
    /// Which piece of the codec's data this is.
    pub(crate) part: u32,
    // One bit for each optional prefix, in the padding after part.
    pub(crate) layout: u32,
    pub(crate) inputs: SmallVec<[Need; 2]>,
    pub(crate) codec: Arc<dyn ErasedCodec>,
}

pub type Opened = Value;

/// Whether the decoder can cheaply restrict a leaf to an arbitrary row interval.
/// Use Whole until the opened representation proves otherwise.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cuts {
    Anywhere,
    Whole,
}

/// Plan interface for interpreters that supply the declared inputs in order.
/// Use [`Codec`] to implement a reader.
#[doc(hidden)]
pub trait ErasedCodec: Any + Send + Sync {
    fn array_cell(&self) -> Option<&Cell<ArrayRef>> {
        None
    }
    fn output_type(&self) -> DType;
    fn block_end(&self, _part: u32, _row: u64) -> Option<u64> {
        None
    }
    fn cuts(&self, _part: u32, _opened: Option<&Opened>) -> Cuts {
        Cuts::Whole
    }
    /// Work done once however many batches use the leaf, such as decompression. The engine holds
    /// the result until the last batch that needs it is done.
    fn open_erased(&self, part: u32, layout: u32, inputs: &Inputs) -> VortexResult<Step<Opened>>;
    /// Selected rows of consecutive leaves as one array.
    fn decode_erased(
        &self,
        run: &[Piece<Opened, RowSet>],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        self.decode_erased_with_preference(run, false, ctx)
    }

    /// Preserve an encoding when the consumer has a kernel for it.
    fn decode_erased_with_preference(
        &self,
        run: &[Piece<Opened, RowSet>],
        prefer_encoded: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef>;
}

pub struct Piece<T = Opened, S = Mask> {
    pub opened: T,
    /// Rows of the leaf this batch covers.
    pub rows: Range<u64>,
    /// Interpreters select rows in leaf coordinates. Codecs receive a mask local to `rows`.
    pub mask: S,
}

/// Leaves built with the same Arc are decoded together. Requests and opened
/// values are erased only after the compiler has checked both ends.
pub trait Codec: Send + Sync + 'static {
    type Inputs: Requests<Layout = ()>;
    type Opened: Send + Sync + 'static;
    /// Type shared by every leaf decoded together.
    fn dtype(&self) -> DType;
    /// Describe a piece without fetching anything. Before open only the
    /// declared metadata is available. The default needs the whole page.
    fn cuts(&self, _part: u32, _opened: Option<&Self::Opened>) -> Cuts {
        Cuts::Whole
    }
    /// Exclusive end of an independently skippable block, in leaf rows.
    /// None uses the leaf's ordinary cut granularity.
    fn block_end(&self, _part: u32, _row: u64) -> Option<u64> {
        None
    }
    fn open(&self, part: u32, inputs: Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>>;
    fn decode(&self, run: Run<'_, Self::Opened>, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef>;

    /// A codec cannot be given another codec's request signature.
    ///
    /// ```compile_fail,E0308
    /// use scandal::plan::{Cell, Codec, Span};
    /// fn swapped<C: Codec<Inputs = (Span, Cell<u8>)>>(codec: &std::sync::Arc<C>, span: Span) {
    ///     codec.leaf(0, (Cell::ready(1u8), span));
    /// }
    /// ```
    fn leaf(self: &Arc<Self>, part: u32, requests: Self::Inputs) -> Leaf
    where
        Self: Sized,
    {
        let mut inputs = SmallVec::new();
        let (layout, ()) = requests.declare(&mut inputs);
        Leaf {
            part,
            inputs,
            layout,
            codec: self.clone(),
        }
    }
}

pub type Bound<'a, R> = <R as Requests>::Bound<'a>;
pub type Opening<C> = Step<<C as Codec>::Opened, <<C as Codec>::Inputs as Requests>::More>;

pub struct Run<'a, T>(&'a [Piece<Opened, RowSet>], PhantomData<T>, bool);

impl<'a, T: 'static> Run<'a, T> {
    /// The consumer can process an encoded array before ordinary execution.
    pub fn prefer_encoded(&self) -> bool {
        self.2
    }

    /// Every row in each requested span survives the selection.
    pub fn all_selected(&self) -> bool {
        self.0
            .iter()
            .all(|piece| piece.mask.len() == piece.rows.end - piece.rows.start)
    }

    pub fn selected(&self) -> usize {
        self.0.iter().map(|piece| piece.mask.len() as usize).sum()
    }

    /// Intersect an ordered block directory with the selection before
    /// building masks. Even two distant hits need only their block masks.
    pub fn blocks<B, I: IntoIterator<Item = (u64, B)>>(
        &self,
        directory: impl Fn(&'a T) -> I,
    ) -> impl Iterator<Item = Piece<B>> {
        self.0.iter().flat_map(move |piece| {
            let opened = piece.opened.downcast_ref().expect("opened by this codec");
            directory(opened)
                .into_iter()
                .scan(0u64, move |base, (len, opened)| {
                    let start = *base;
                    if start >= piece.rows.end {
                        return None;
                    }
                    *base += len;
                    let lo = start.max(piece.rows.start);
                    let hi = (*base).min(piece.rows.end);
                    Some(piece.mask.slice_to_mask(lo..hi).map(|mask| Piece {
                        opened,
                        rows: lo - start..hi - start,
                        mask,
                    }))
                })
                .flatten()
        })
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = Piece<&'a T>> {
        self.0.iter().map(|piece| Piece {
            opened: piece.opened.downcast_ref().expect("opened by this codec"),
            rows: piece.rows.clone(),
            mask: piece
                .mask
                .slice_to_mask(piece.rows.clone())
                .unwrap_or_else(|| Mask::new_false((piece.rows.end - piece.rows.start) as usize)),
        })
    }
}

impl<C: Codec> ErasedCodec for C {
    fn block_end(&self, part: u32, row: u64) -> Option<u64> {
        Codec::block_end(self, part, row)
    }
    fn output_type(&self) -> DType {
        self.dtype()
    }
    fn cuts(&self, part: u32, opened: Option<&Opened>) -> Cuts {
        Codec::cuts(
            self,
            part,
            opened.map(|a| a.downcast_ref().expect("opened by this codec")),
        )
    }
    fn open_erased(&self, part: u32, layout: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        let bound = C::Inputs::bind(inputs.0, layout, &(), sealed::Key);
        Ok(
            match erase::<_, C::Inputs>(self.open(part, bound)?, inputs.0.len(), layout)? {
                Step::Ready(value, weight) => Step::Ready(Arc::new(value), weight),
                Step::More(more) => Step::More(more),
            },
        )
    }
    fn decode_erased_with_preference(
        &self,
        run: &[Piece<Opened, RowSet>],
        prefer_encoded: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let array = self.decode(Run(run, PhantomData, prefer_encoded), ctx)?;
        let expected = self.dtype();
        vortex_ensure!(
            array.dtype() == &expected,
            "a codec returned {} for {expected}",
            array.dtype()
        );
        Ok(array)
    }
}

impl Leaf {
    pub fn inputs(&self) -> &[Need] {
        &self.inputs
    }
    pub fn codec(&self) -> &Arc<dyn ErasedCodec> {
        &self.codec
    }

    pub fn cuts(&self, opened: Option<&Opened>) -> Cuts {
        self.codec.cuts(self.part, opened)
    }

    pub fn open(&self, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        self.codec.open_erased(self.part, self.layout, inputs)
    }
}

struct Whole {
    array: Cell<ArrayRef>,
    dtype: DType,
}

impl ErasedCodec for Whole {
    fn array_cell(&self) -> Option<&Cell<ArrayRef>> {
        Some(&self.array)
    }
    fn output_type(&self) -> DType {
        self.dtype.clone()
    }
    fn cuts(&self, _: u32, _: Option<&Opened>) -> Cuts {
        Cuts::Anywhere
    }
    fn open_erased(&self, _: u32, _: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        self.array.erase().parse(inputs)
    }
    fn decode_erased_with_preference(
        &self,
        run: &[Piece<Opened, RowSet>],
        prefer_encoded: bool,
        _: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let run = Run(run, PhantomData::<ArrayRef>, prefer_encoded);
        let mut pieces = run.iter();
        let select = |piece: Piece<&ArrayRef>| {
            let array = piece
                .opened
                .slice(piece.rows.start as usize..piece.rows.end as usize)?;
            if piece.mask.all_true() {
                Ok(array)
            } else {
                array.filter(piece.mask)
            }
        };
        let first = select(pieces.next().expect("nonempty run"))?;
        if pieces.len() == 0 {
            return Ok(first);
        }
        let dtype = first.dtype().clone();
        let arrays: Vec<_> = std::iter::once(Ok(first))
            .chain(pieces.map(select))
            .collect::<VortexResult<_>>()?;
        Ok(ChunkedArray::try_new(arrays, dtype)?.into_array())
    }
}

/// Field ordinals relative to a plan node. Empty for the node itself.
pub type FieldPath = [FieldOrdinal];

/// One component of a trusted lexicographic order over this node's rows.
/// The comparator is native scalar order (bytewise for strings), with
/// explicit floating point semantics. Omit incompatible collations.
/// None for null placement means only the non-null subsequence is ordered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SortKey {
    pub field: FieldOrdinal,
    pub direction: SortDirection,
    pub nulls: Option<NullsOrder>,
    pub comparator: FloatOrder,
}

/// Independent orders over a node's rows.
#[derive(Clone)]
pub enum Order {
    /// Only the leading key of a sorted run orders rows independently.
    Run(SortKey),
    /// Look up each field's own order, if known.
    ByField(Arc<dyn Fn(FieldOrdinal) -> Option<SortKey> + Send + Sync>),
}

#[derive(Clone)]
enum Fact {
    Zones(FieldZones),
    Membership(FieldZones),
    Index(Arc<Index>),
    ListLevels(vortex_array::dtype::FieldPath, Cell<Arc<ColumnPlan>>),
}

impl<const R: bool> Plan<R> {
    #[track_caller]
    fn new(rows: u64, dtype: DType, shape: Shape<R>) -> Self {
        let dense = match &shape {
            Shape::Struct { .. } => true,
            Shape::Concat {
                children: Children::Resident(nodes),
                ..
            } => nodes.iter().all(|p| p.dense),
            _ => false,
        };
        Self {
            rows,
            dtype,
            shape,
            dense,
            whole: OnceLock::new(),
            finer: None,
            facts: vec![],
            held: vec![],
            objects: Arc::default(),
            file_metadata: None,
            origin: Location::caller(),
        }
    }

    pub fn rows(&self) -> u64 {
        self.rows
    }
    pub fn dtype(&self) -> &DType {
        &self.dtype
    }
    pub fn shape(&self) -> &Shape<R> {
        &self.shape
    }
    pub(crate) fn held(&self) -> &[Arc<dyn AnyCell>] {
        &self.held
    }
    pub fn refinement(&self) -> Option<&Cell<Arc<Self>>> {
        match &self.shape {
            Shape::Unopened(cell) => Some(cell),
            _ => self.finer.as_ref(),
        }
    }

    /// Materialize the entire leaf once. Selection is relative to each slice.
    #[track_caller]
    pub fn array<Q: Requests + 'static>(
        rows: u64,
        dtype: DType,
        requests: Q,
        read: impl Fn(Bound<'_, Q>) -> VortexResult<ArrayRef> + Send + Sync + 'static,
    ) -> Self {
        let mut inputs = SmallVec::new();
        let (layout, shape) = requests.declare(&mut inputs);
        let expected = dtype.clone();
        let array = Cell::recipe(inputs.to_vec(), move |inputs, _| {
            let array = read(Q::bind(inputs.0, layout, &shape, sealed::Key))?;
            vortex_ensure!(
                array.len() as u64 == rows,
                "a whole array returned {} rows for {}",
                array.len(),
                rows
            );
            vortex_ensure!(
                array.dtype() == &expected,
                "a whole array returned {} for {}",
                array.dtype(),
                expected
            );
            let weight = array.nbytes() as usize;
            Ok(Step::Ready(array, weight))
        });
        let codec = Arc::new(Whole { array, dtype });
        Self::leaf(
            rows,
            Leaf {
                part: 0,
                inputs,
                layout,
                codec,
            },
        )
    }

    #[track_caller]
    pub fn leaf(rows: u64, leaf: Leaf) -> Self {
        Self::new(rows, leaf.codec.output_type(), Shape::Leaf(leaf))
    }

    /// One resident input with independently addressable blocks. A leaf
    /// takes its first block ordinal and its row count. Only a consumer
    /// asking for finer boundaries constructs individual plans.
    pub fn blocks(
        lengths: impl IntoIterator<Item = u64>,
        leaf: impl Fn(usize, u64) -> VortexResult<Self> + Send + Sync + 'static,
    ) -> VortexResult<Self> {
        let mut rows = 0u64;
        let mut ends = Vec::new();
        for len in lengths {
            rows = rows
                .checked_add(len)
                .ok_or_else(|| vortex_err!("block row count overflow"))?;
            ends.push(rows);
        }
        let whole = leaf(0, rows)?;
        if ends.len() <= 1 {
            return Ok(whole);
        }
        let ends: Arc<[u64]> = ends.into();
        let fine = Self::lazy(whole.dtype().clone(), ends.clone(), move |i| {
            let base = if i == 0 { 0 } else { ends[i - 1] };
            leaf(i, ends[i] - base).map(Arc::new)
        })?;
        whole.with_refine(Cell::ready(Arc::new(fine)))
    }

    /// Only lazy children need explicit exclusive ends.
    #[track_caller]
    pub fn lazy(
        dtype: DType,
        row_ends: Arc<[u64]>,
        get: impl Fn(usize) -> VortexResult<Arc<Self>> + Send + Sync + 'static,
    ) -> VortexResult<Self> {
        vortex_ensure!(
            row_ends.is_sorted(),
            "descending concat ends at {}",
            Location::caller()
        );
        Ok(Self::new(
            row_ends.last().copied().unwrap_or(0),
            dtype,
            Shape::Concat {
                row_ends,
                children: Children::new(get),
            },
        ))
    }

    #[track_caller]
    pub fn concat(dtype: DType, nodes: Vec<Arc<Self>>) -> VortexResult<Self> {
        let mut rows = 0u64;
        let mut ends = Vec::with_capacity(nodes.len());
        for (i, node) in nodes.iter().enumerate() {
            node.check_type(&dtype, format_args!("concat child {i}"))?;
            rows = rows
                .checked_add(node.rows)
                .ok_or_else(|| vortex_err!("concat row count overflow"))?;
            ends.push(rows);
        }
        Ok(Self::new(
            rows,
            dtype,
            Shape::Concat {
                row_ends: ends.into(),
                children: Children::resident(nodes),
            },
        ))
    }

    /// A struct is its fields. One that can be null is those under a validity, as
    /// [`ColumnPlan::nullable`] makes it, and needs flags, including explicit ones that are all
    /// true. Rows are never null.
    #[track_caller]
    pub fn structure(
        rows: u64,
        dtype: DType,
        fields: Children,
        validity: Option<Arc<ColumnPlan>>,
    ) -> VortexResult<Self> {
        vortex_ensure!(
            dtype.is_struct() && dtype.is_nullable() == validity.is_some(),
            "invalid struct validity for {dtype} at {}",
            Location::caller()
        );
        let Some(valid) = validity else {
            return Ok(Self::new(rows, dtype, Shape::Struct { fields }));
        };
        vortex_ensure!(
            !R,
            "rows of the nullable type {dtype} at {}",
            Location::caller()
        );
        valid.check(
            &DType::Bool(Nullability::NonNullable),
            rows..=rows,
            "validity",
        )?;
        let child = Arc::new(Plan::new(
            rows,
            dtype.as_nonnullable(),
            Shape::Struct { fields },
        ));
        Ok(Self::new(rows, dtype, Shape::Validity { child, valid }))
    }

    /// Nothing is known but the type until `refine` has been read. It has at most `rows_at_most` rows
    /// if this is above the struct level, and exactly as many below.
    #[track_caller]
    pub fn unopened(rows_at_most: u64, dtype: DType, refine: Cell<Arc<Self>>) -> Self {
        Self::new(rows_at_most, dtype, Shape::Unopened(refine))
    }

    /// Declare an independent sort order over this node's rows.
    pub fn with_order(mut self, order: Order) -> Self {
        let metadata = self.file_metadata.get_or_insert_default();
        metadata.orders.push(order);
        self
    }

    pub fn orders(&self) -> &[Order] {
        self.file_metadata.as_ref().map_or(&[], |m| &m.orders)
    }

    /// Zone statistics for the node itself.
    pub fn with_zones(self, table: Cell<ZoneTable>) -> Self {
        self.with_field_zones(move |path| path.is_empty().then(|| table.clone()))
    }

    /// Zone statistics by relative field path. Return None for unknown paths.
    /// Below a nullable struct, statistics may include values hidden by its nulls.
    pub fn with_field_zones(
        mut self,
        get: impl Fn(&FieldPath) -> Option<Cell<ZoneTable>> + Send + Sync + 'static,
    ) -> Self {
        self.facts.push(Fact::Zones(Arc::new(get)));
        self
    }

    /// A separately priced filter by field path for equality and IN conditions.
    /// Supply a [ZoneTable] with [ZoneTable::with_membership].
    pub fn with_membership(
        mut self,
        get: impl Fn(&FieldPath) -> Option<Cell<ZoneTable>> + Send + Sync + 'static,
    ) -> Self {
        self.facts.push(Fact::Membership(Arc::new(get)));
        self
    }

    /// A snapshot-bound row index for one condition.
    pub fn with_index(mut self, index: Arc<Index>) -> Self {
        self.facts.push(Fact::Index(index));
        self
    }

    /// Zone table lookups in declaration order, without resolving any cells.
    pub fn zone_sources(&self) -> impl Iterator<Item = &FieldZones> {
        self.facts.iter().filter_map(|fact| match fact {
            Fact::Zones(get) => Some(get),
            _ => None,
        })
    }

    pub(crate) fn indexes(&self) -> impl Iterator<Item = &Arc<Index>> {
        self.facts.iter().filter_map(|fact| match fact {
            Fact::Index(index) => Some(index),
            _ => None,
        })
    }

    pub fn with_refine(mut self, refine: Cell<Arc<Self>>) -> VortexResult<Self> {
        vortex_ensure!(
            matches!(
                self.shape,
                Shape::Leaf(_) | Shape::Packed(_) | Shape::Dict { .. } | Shape::Validity { .. }
            ),
            "no coarse alternative at {}",
            self.origin
        );
        self.finer = Some(refine);
        Ok(self)
    }
    /// Declares a cell that what is below this node shares.
    pub fn holding<T: Send + Sync + 'static>(mut self, cell: &Cell<T>) -> Self {
        self.held.push(cell.erase());
        self
    }

    /// Bytes already in the parsed value, included in its weight. The engine
    /// can lend them to later requests while this node is held.
    pub fn holding_bytes(self, object: u32, offset: u64, bytes: ByteBuffer) -> Self {
        self.holding(&Cell::ready(Retained {
            object,
            offset,
            bytes,
        }))
    }

    pub fn field(&self, index: usize) -> VortexResult<Arc<ColumnPlan>> {
        self.field_as(index, None)
    }

    fn field_as(&self, index: usize, target: Option<&DType>) -> VortexResult<Arc<ColumnPlan>> {
        let Shape::Struct { fields, .. } = &self.shape else {
            vortex_bail!("expected struct at {}", self.origin)
        };
        let schema = self.dtype.as_struct_fields();
        let dtype = schema
            .field_by_index(index)
            .ok_or_else(|| vortex_err!("missing field {index} at {}", self.origin))?;
        let name = &schema.names()[index];
        let node = match (fields, target) {
            (Children::Lazy(get), Some(ty))
                if !dtype.is_nested() && &dtype != ty && &dtype.as_nullable() != ty =>
            {
                vortex_ensure!(
                    SchemaEvolution::is_safe_promotion(&dtype, ty)
                        || dtype.eq_ignore_nullability(ty),
                    "cannot read {dtype} as {ty}"
                );
                let child = get(index, Some(ty))?;
                if child.dtype() == ty {
                    child.check(ty, self.rows..=self.rows, format_args!("field {name}"))?;
                    return Ok(child);
                }
                child
            }
            _ => fields
                .get(index)
                .map_err(|e| e.with_context(format!("field {name} at {}", self.origin)))?,
        };
        node.check(&dtype, self.rows..=self.rows, format_args!("field {name}"))?;
        Ok(node)
    }

    pub fn get(&self, index: usize) -> VortexResult<Arc<Self>> {
        let Shape::Concat { row_ends, children } = &self.shape else {
            vortex_bail!("expected concat at {}", self.origin)
        };
        let end = *row_ends
            .get(index)
            .ok_or_else(|| vortex_err!("missing child {index} at {}", self.origin))?;
        let node = children.get(index)?;
        if matches!(children, Children::Lazy(_)) {
            let rows = end - index.checked_sub(1).map_or(0, |i| row_ends[i]);
            node.check(
                &self.dtype,
                rows..=rows,
                format_args!("concat child {index}"),
            )?;
        }
        Ok(node)
    }

    pub(crate) fn refined(&self, plan: Arc<Self>) -> VortexResult<Arc<Self>> {
        let min = if (R || self.rows == u64::MAX && self.whole.get().is_some())
            && matches!(self.shape, Shape::Unopened(_))
        {
            0
        } else {
            self.rows
        };
        plan.check(&self.dtype, min..=self.rows, "refinement")?;
        Ok(plan)
    }

    fn check(
        &self,
        dtype: &DType,
        rows: RangeInclusive<u64>,
        edge: impl fmt::Display,
    ) -> VortexResult<()> {
        vortex_ensure!(
            rows.contains(&self.rows),
            "{edge} at {} has {} rows, expected {rows:?}",
            self.origin,
            self.rows
        );
        self.check_type(dtype, edge)
    }

    fn check_type(&self, dtype: &DType, edge: impl fmt::Display) -> VortexResult<()> {
        #[cfg(test)]
        crate::tests::compare_schema(&self.dtype, dtype);
        vortex_ensure!(
            self.dtype == *dtype,
            "{edge} at {} has type {}, expected {dtype}",
            self.origin,
            self.dtype
        );
        vortex_ensure!(
            !dtype.is_struct() || !matches!(self.shape, Shape::Leaf(..)),
            "{edge} at {} has a leaf in place of a struct",
            self.origin
        );
        Ok(())
    }
}

impl ColumnPlan {
    /// The bytes of a page or chunk describe their own subdivision. Resolve
    /// them with the batch that needs the data, after selection.
    pub fn packed(rows: u64, dtype: DType, contents: Cell<Arc<Self>>) -> Self {
        Self::new(rows, dtype, Shape::Packed(contents))
    }
}

impl Plan {
    /// A file with an exact physical extent from a manifest.
    pub fn file(rows: u64, dtype: DType, footer: Cell<Arc<Self>>, format: &dyn FileFormat) -> Self {
        let mut file = Self::unopened(rows, dtype, footer);
        file.dense = format.dense();
        file
    }

    /// Every address exists and no descendant can hide it.
    pub fn is_dense(&self) -> bool {
        self.dense
    }

    /// The physical prefix known to contain no gaps or deletes. A directory
    /// can certify its schema file without resolving another footer.
    pub fn dense_prefix(&self) -> Option<u64> {
        if self.is_dense() {
            return Some(self.rows());
        }
        self.directory_file(0).map(|(file, _)| file.rows())
    }

    fn directory_file(&self, i: usize) -> Option<(Arc<Self>, usize)> {
        let Shape::Concat { row_ends, .. } = self.shape() else {
            return None;
        };
        if row_ends.first() != Some(&Directory::STRIDE) {
            return None;
        }
        let child = self.get(i).ok()?;
        let file = child.refinement()?.resident()?;
        file.is_dense().then(|| (Arc::clone(file), row_ends.len()))
    }

    /// Reuse whole-table zones converted by a host optimizer. The lookup
    /// must return only already published cells for this snapshot.
    #[cfg(test)]
    pub(crate) fn with_catalog(
        self: Arc<Self>,
        lookup: impl Fn(usize) -> Option<Cell<ZoneTable>> + Send + Sync + 'static,
    ) -> VortexResult<Arc<Self>> {
        let snapshot = Self::concat(self.dtype().clone(), vec![self])?;
        Ok(Arc::new(snapshot.with_field_zones(move |path| {
            let [field] = path else { return None };
            lookup(field.0)
        })))
    }

    /// A file of dense row groups. Build each [Plan::group] lazily from
    /// its ordinal, row count and schema. Return that group with its declarations.
    /// The ends certify the file count even for groups the scan never visits.
    pub fn groups(
        dtype: DType,
        ends: Arc<[u64]>,
        get: impl Fn(usize, u64, DType) -> VortexResult<Self> + Send + Sync + 'static,
    ) -> VortexResult<Self> {
        let schema = dtype.clone();
        let rows = ends.clone();
        let mut plan = Self::lazy(dtype, ends, move |i| {
            let n = rows[i] - i.checked_sub(1).map_or(0, |j| rows[j]);
            let group = get(i, n, schema.clone())?;
            vortex_ensure!(
                matches!(group.shape, Shape::Struct { .. }),
                "expected row group {i}"
            );
            Ok(Arc::new(group))
        })?;
        plan.dense = true;
        Ok(plan)
    }

    /// A row group cannot be supplied as a field, even through a concat or refinement.
    ///
    /// ```compile_fail,E0308
    /// use scandal::plan::{Children, Plan};
    /// use std::sync::Arc;
    /// fn nested(group: Arc<Plan>) -> Children { Children::resident(vec![group]) }
    /// ```
    #[track_caller]
    pub fn group(rows: u64, dtype: DType, fields: Children) -> VortexResult<Self> {
        vortex_ensure!(
            dtype.is_struct() && !dtype.is_nullable(),
            "invalid row group type {dtype} at {}",
            Location::caller()
        );
        Ok(Self::new(rows, dtype, Shape::Struct { fields }))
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

    /// Look up a footer only when visiting its file. If no size is known,
    /// a read of the empty prefix asks the host to pin the object without
    /// transferring data. Publish the recipe before completing that read.
    /// The lookup runs on a scan worker and must never perform I/O.
    pub fn discover(
        first: Arc<Plan>,
        files: usize,
        footer: impl Fn(usize) -> Option<Cell<Arc<Plan>>> + Send + Sync + 'static,
    ) -> VortexResult<Arc<Plan>> {
        vortex_ensure!(
            (1..=Self::MAX_FILES).contains(&files),
            "invalid file count {files}"
        );
        if files == 1 {
            return Ok(first);
        }
        let dtype = first.dtype().clone();
        let first = Cell::ready(first);
        let footer = Arc::new(footer);
        Ok(Arc::new(Self::lazy(dtype, files, move |i| {
            if i == 0 {
                return first.clone();
            }
            if let Some(cell) = footer(i) {
                return cell;
            }
            let open = Span {
                object: i as u32,
                offset: 0,
                len: 0,
            };
            let footer = Arc::clone(&footer);
            Cell::read((open, None::<Cell<Arc<Plan>>>), move |(_, plan)| {
                Ok(match plan {
                    Some(plan) => Step::Ready(Arc::clone(plan.as_ref()), 0),
                    None => Step::More(footer(i).ok_or_else(|| {
                        vortex_err!("object {i} was read without pinning its footer")
                    })?),
                })
            })
        })))
    }

    /// `dtype` is the type of the table, which every file must have. Statistics that a catalog keeps
    /// of files are a zone table on this node with the row ends of [`Self::row_ends`].
    ///
    /// Panics with more than [`Self::MAX_FILES`].
    pub fn plan(dtype: DType, files: Vec<Cell<Arc<Plan>>>) -> Plan {
        Self::lazy(dtype, files.len(), move |file| files[file].clone())
    }

    /// Asks for the footer cell of a file when somebody visits it. `footer` keeps to what [`Children`] says
    /// of cells.
    pub fn lazy(
        dtype: DType,
        files: usize,
        footer: impl Fn(usize) -> Cell<Arc<Plan>> + Send + Sync + 'static,
    ) -> Plan {
        let (row_ends, child) = (Self::row_ends(files), dtype.clone());
        let children = Children::new(move |file| {
            Ok(Arc::new(Plan::unopened(
                Self::STRIDE,
                child.clone(),
                footer(file),
            )))
        });
        Plan::new(
            files as u64 * Self::STRIDE,
            dtype,
            Shape::Concat { row_ends, children },
        )
    }

    pub fn row_ends(files: usize) -> Arc<[u64]> {
        assert!(
            files <= Self::MAX_FILES,
            "{files} files, and there are addresses for {}",
            Self::MAX_FILES
        );
        (1..=files as u64).map(|end| end * Self::STRIDE).collect()
    }

    /// File and row within it.
    pub fn locate(address: u64) -> (usize, u64) {
        ((address / Self::STRIDE) as usize, address % Self::STRIDE)
    }
}

impl<const R: bool> fmt::Debug for Plan<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let shape = match &self.shape {
            Shape::Packed(_) => "Packed".to_string(),
            Shape::Dict { .. } => "Dict".to_string(),
            Shape::Unopened(_) => "Unopened".to_string(),
            Shape::Concat { row_ends, .. } => format!("Concat({})", row_ends.len()),
            Shape::Struct { .. } => "Struct".to_string(),
            Shape::Deletes { .. } => "Deletes".to_string(),
            Shape::Validity { .. } => "Validity".to_string(),
            Shape::List { .. } => "List".to_string(),
            Shape::Leaf(leaf) => format!("Leaf({})", leaf.part),
        };
        write!(
            f,
            "{shape}[{} rows, {} facts{}]",
            self.rows,
            self.facts.len() + self.orders().len(),
            if self.refinement().is_some() {
                ", refinable"
            } else {
                ""
            }
        )
    }
}

impl Plan {
    /// A planner may convert resident metadata but must never issue an optional read.
    pub fn resident_zones(
        &self,
        field: FieldOrdinal,
        session: &VortexSession,
    ) -> Option<Arc<ZoneTable>> {
        self.resident_zones_at(&[field], session)
    }

    /// Whole-relation resident zones for a path through struct fields.
    pub fn resident_zones_at(
        &self,
        path: &[FieldOrdinal],
        session: &VortexSession,
    ) -> Option<Arc<ZoneTable>> {
        // Deletion only narrows the input domain. These are physical
        // statistics, and a selection cannot claim the extrema still occur.
        if let Shape::Deletes { child, .. } = self.shape() {
            return child.resident_zones_at(path, session);
        }
        let zones = self.resident_path(path, session)?;
        // Execution proofs use addresses. Planning counts records, including
        // for an all-null zone whose proof spans an entire reserved slot.
        match self.records() {
            Some(counts) => zones.records(counts).map(Arc::new),
            None => Some(zones),
        }
    }

    /// Only whole-relation zones supply bounds. A listing sample can
    /// suggest a key count without exporting its bounds.
    pub fn column_facts(&self, field: FieldOrdinal, ctx: &mut ExecutionCtx) -> ColumnFacts {
        let Some(dtype) = self
            .dtype()
            .as_struct_fields_opt()
            .and_then(|s| s.field_by_index(field.0))
        else {
            return ColumnFacts::default();
        };
        if let Some(table) = self.resident_zones(field, ctx.session()) {
            let facts = table.column_facts(&dtype, ctx);
            let count = self.count(ctx.session());
            return if count.lower == count.physical {
                facts
            } else {
                facts.after_deletes()
            };
        }
        if let Some((first, files)) = self.directory_file(0)
            && files > 1
            && let Some((last, _)) = self.directory_file(files - 1)
            && let Some(left) = first.resident_zones(field, ctx.session())
            && let Some(right) = last.resident_zones(field, ctx.session())
        {
            return left
                .column_facts(&dtype, ctx)
                .sample(right.column_facts(&dtype, ctx), files as u64);
        }
        ColumnFacts::default()
    }
}

impl<const R: bool> Plan<R> {
    pub(crate) fn resident_path(
        &self,
        path: &FieldPath,
        session: &VortexSession,
    ) -> Option<Arc<ZoneTable>> {
        self.zone_sources().find_map(|get| {
            let table = get(path)?.local(session)?;
            table.covers(self.rows()).then_some(table)
        })
    }

    pub(crate) fn zone_cells<'a>(
        &'a self,
        path: &'a crate::plan::FieldPath,
        membership: bool,
    ) -> impl Iterator<Item = (Kind, Arc<dyn AnyCell>)> + 'a {
        let zones = if R {
            Kind::TreeZones
        } else {
            Kind::ColumnZones
        };
        self.facts.iter().filter_map(move |fact| {
            let (kind, get) = match fact {
                Fact::Zones(get) => (zones, get),
                Fact::Membership(get) if membership => (Kind::Membership, get),
                _ => return None,
            };
            Some((kind, get(path)?.erase()))
        })
    }
}
