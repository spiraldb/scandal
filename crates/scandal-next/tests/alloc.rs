use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use scandal_next::plan::*;
use smallvec::smallvec;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

struct Counter;
static CALLS: AtomicUsize = AtomicUsize::new(0);
#[global_allocator]
static ALLOC: Counter = Counter;
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        CALLS.fetch_add(1, Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) { unsafe { System.dealloc(ptr, layout) } }
}
struct Pages;
impl Codec for Pages {
    fn open(&self, _: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        Ok(Step::Ready(Arc::new((inputs.bytes(0).clone(), inputs.value::<usize>(1))), 8))
    }
    fn decode(&self, _: &[Piece], _: &mut ExecutionCtx) -> VortexResult<ArrayRef> { unreachable!() }
}

#[test]
fn shared_pages() {
    let codec: Arc<dyn Codec> = Arc::new(Pages);
    let dictionary = Cell::ready(5usize);
    let inputs = [Input::Bytes(ByteBuffer::zeroed(8)), Input::Value(Arc::new(5usize))];
    let mut build = 0;
    let mut open = 0;
    for part in 0..10000 {
        let before = CALLS.load(Relaxed);
        let span = Span { object: 0, offset: u64::from(part) * 8, len: 8 };
        let leaf = Leaf { part, inputs: smallvec![Need::Bytes(span), Need::Value(dictionary.erase())], likely: smallvec![], codec: codec.clone() };
        let page = std::hint::black_box(Arc::new(Plan::leaf(1, DType::Primitive(PType::I64, Nullability::NonNullable), leaf)));
        let mid = CALLS.load(Relaxed);
        let Some(Shape::Leaf(leaf)) = &page.shape else { unreachable!() };
        std::hint::black_box(leaf.codec.open(part, &Inputs(&inputs)).unwrap());
        build += mid - before;
        open += CALLS.load(Relaxed) - mid;
    }
    eprintln!("build {build}, open {open}, leaf size {}", size_of::<Leaf>());
    assert_eq!((build, open), (10000, 10000));
}
