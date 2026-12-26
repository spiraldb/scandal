use std::sync::Arc;

use scandal_next::plan::{Bound, Buffer, Codec, Opening, Plan, Step};
use vortex_array::{ArrayRef, ExecutionCtx, dtype::DType};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_ensure};

use crate::{Bytes, Cell, Col, Ends, Input, Literal, Node, Parse};

pub use scandal_next::plan::Run;

pub enum CutCost { Anywhere, At(Ends), Whole, Pending }
impl Literal for CutCost {}

/// One decoder instance for all the pieces that can share an output allocation.
pub trait Decoder: Send + Sync + Sized + 'static {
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
        Arc::new(Shared { whole: Arc::new(Adapter(d.clone(), false)), anywhere: Arc::new(Adapter(d, true)) })
    }
}

pub struct Shared<D> { whole: Arc<Adapter<D>>, anywhere: Arc<Adapter<D>> }

struct Adapter<D>(Arc<D>, bool);

struct Open<T> {
    read: Box<dyn Fn(ByteBuffer) -> VortexResult<T> + Send + Sync>,
    weight: Box<dyn Fn(&T) -> usize + Send + Sync>,
    rows: u64,
    path: String,
}

impl<D: Decoder> Codec for Adapter<D> {
    type Inputs = (Cell<Open<D::Opened>>, Buffer<Cell<ByteBuffer>>);
    type Opened = D::Opened;
    fn dtype(&self) -> DType { self.0.dtype() }
    fn sliceable(&self) -> bool { self.1 }

    fn open(&self, _: u32, (op, raw): Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        let input = (op.read)(Bytes::value(raw)).map_err(|err| err.with_context(op.path.clone()))?;
        let n = self.0.len(&input);
        vortex_ensure!(n == op.rows, "{} decoder has {n} rows, expected {}", op.path, op.rows);
        let weight = (op.weight)(&input);
        Ok(Step::Ready(input, weight))
    }

    fn decode(&self, run: Run<'_, Self::Opened>, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let count: usize = run.iter().map(|p| p.mask.true_count()).sum();
        let array = self.0.decode(run, ctx)?;
        vortex_ensure!(array.len() == count && array.dtype() == &self.dtype(),
            "decoder expected {count} of {}, got {} of {}", self.dtype(), array.len(), array.dtype());
        Ok(array)
    }
}

impl Col {
    pub fn leaf<D: Decoder>(p: Parse<Bytes, D::Opened>, decoder: &Arc<Shared<D>>, cost: Cell<CutCost>) -> Node {
        let decoder = decoder.clone();
        Node::new(move |e| {
            let rows = e.rows()?;
            let adapter = match cost.resident() {
                Some(CutCost::Whole) => decoder.whole.clone(),
                Some(CutCost::Anywhere) => decoder.anywhere.clone(),
                _ => return Err(vortex_error::vortex_err!("engine only supports constant Anywhere or Whole cuts")),
            };
            let op = Open { read: p.read, weight: p.weight, rows, path: e.path };
            Ok(Plan::leaf(rows, adapter.leaf(0, (Cell::ready(op), p.input.lower()))))
        })
    }
}
