use std::sync::Arc;
use vortex_error::VortexExpect;

use scandal_next::plan::{Bound, Buffer, Codec, Cuts, Opening, Piece, Plan, Run as BoundRun, Step};
use vortex_array::{ArrayRef, ExecutionCtx, dtype::DType};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::{Bytes, Cell, Col, Ends, Input, Literal, Node, Parse};

/// A run keeps its piece paths for diagnostics even after a cut.
pub struct Run<'a, T>(BoundRun<'a, Opened<T>>);

struct Opened<T> {
    input: T,
    path: Arc<str>,
}

impl<'a, T: 'static> Run<'a, T> {
    /// Each Piece borrows the full opened leaf. For mask bit k, read the
    /// leaf-local row rows.start + k. Skip false bits and preserve piece order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = Piece<&'a T>> {
        self.0.iter().map(|p| Piece {
            opened: &p.opened.input,
            rows: p.rows,
            mask: p.mask,
        })
    }
}

/// Cost of dividing work on one opened input. A read still takes the full input.
pub enum CutCost {
    Anywhere,
    At(Ends),
    Whole,
    Pending,
}
impl Literal for CutCost {}

/// One decoder instance for all the pieces that can share an output allocation.
pub trait Decoder: Send + Sync + Sized + 'static {
    /// The full result of the leaf's open parser, shared across selections.
    type Opened: Send + Sync + 'static;
    fn dtype(&self) -> DType;
    fn len(&self, input: &Self::Opened) -> u64;
    fn decode(&self, run: Run<'_, Self::Opened>, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef>;

    fn shared(self) -> Arc<Shared<Self>> {
        Shared::new(Arc::new(self))
    }
}

impl<D: Decoder> Shared<D> {
    pub fn new(d: Arc<D>) -> Arc<Self> {
        Arc::new(Shared {
            whole: Arc::new(Adapter(Arc::clone(&d), false)),
            anywhere: Arc::new(Adapter(d, true)),
        })
    }
}

pub struct Shared<D> {
    whole: Arc<Adapter<D>>,
    anywhere: Arc<Adapter<D>>,
}

struct Adapter<D>(Arc<D>, bool);

struct Open<T> {
    read: Box<dyn Fn(ByteBuffer) -> VortexResult<T> + Send + Sync>,
    weight: Box<dyn Fn(&T) -> usize + Send + Sync>,
    rows: u64,
    path: Arc<str>,
}

impl<D: Decoder> Codec for Adapter<D> {
    type Inputs = (Cell<Open<D::Opened>>, Buffer<Cell<ByteBuffer>>);
    type Opened = Opened<D::Opened>;
    fn dtype(&self) -> DType {
        self.0.dtype()
    }
    fn cuts(&self, _: u32, _: Option<&Self::Opened>) -> Cuts {
        if self.1 { Cuts::Anywhere } else { Cuts::Whole }
    }

    fn open(&self, _: u32, (op, raw): Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        let input =
            (op.read)(Bytes::value(raw)).map_err(|err| err.with_context(op.path.to_string()))?;
        let n = self.0.len(&input);
        vortex_ensure!(
            n == op.rows,
            "{} decoder has {n} rows, expected {}. Return the full leaf length from len",
            op.path,
            op.rows
        );
        let weight = (op.weight)(&input);
        Ok(Step::Ready(
            Opened {
                input,
                path: Arc::clone(&op.path),
            },
            weight,
        ))
    }

    fn decode(
        &self,
        run: BoundRun<'_, Self::Opened>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let path = &run.iter().next().vortex_expect("nonempty run").opened.path;
        let count: usize = run.iter().map(|p| p.mask.true_count()).sum();
        let array = self
            .0
            .decode(Run(run), ctx)
            .map_err(|err| err.with_context(path.to_string()))?;
        vortex_ensure!(
            array.len() == count && array.dtype() == &self.dtype(),
            "{path} decoder expected {count} of {}, got {} of {}. Emit one value per true mask bit in run order",
            self.dtype(),
            array.len(),
            array.dtype()
        );
        Ok(array)
    }
}

impl Col {
    pub fn leaf<D: Decoder>(
        p: Parse<Bytes, D::Opened>,
        decoder: &Arc<Shared<D>>,
        cost: Cell<CutCost>,
    ) -> Node {
        let decoder = Arc::clone(decoder);
        Node::new(move |e| {
            let rows = e.rows()?;
            let adapter = match cost.resident() {
                Some(CutCost::Whole) => Arc::clone(&decoder.whole),
                Some(CutCost::Anywhere) => Arc::clone(&decoder.anywhere),
                _ => {
                    return Err(vortex_err!(
                        "leaf needs a known cut cost. Use known(CutCost::Anywhere) for cheap seeks or known(CutCost::Whole) otherwise"
                    ));
                }
            };
            let op = Open {
                read: p.read,
                weight: p.weight,
                rows,
                path: e.path.as_str().into(),
            };
            e.fit(Plan::leaf(
                rows,
                adapter.leaf(0, (Cell::ready(op), p.input.lower())),
            ))
        })
    }
}
