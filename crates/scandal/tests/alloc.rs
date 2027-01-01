use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell as Count;
use std::sync::Arc;

use scandal::plan::*;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

struct Counter;
// The test harness allocates on its own thread while a test runs.
thread_local! { static CALLS: Count<usize> = const { Count::new(0) }; }
#[global_allocator]
static ALLOC: Counter = Counter;
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        CALLS.set(CALLS.get() + 1);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}
struct Pages;
impl Codec for Pages {
    type Inputs = (Span, Cell<usize>);
    type Opened = (ByteBuffer, Arc<usize>);
    fn dtype(&self) -> DType {
        DType::Primitive(PType::I64, Nullability::NonNullable)
    }
    fn open(&self, _: u32, (bytes, dict): Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        Ok(Step::Ready((bytes.clone(), dict), 8))
    }
    fn decode(&self, _: Run<'_, Self::Opened>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        unreachable!()
    }
}

#[test]
fn shared_pages() {
    let codec = Arc::new(Pages);
    let dictionary = Cell::ready(5usize);
    let inputs = [
        Input::Bytes(ByteBuffer::zeroed(8)),
        Input::Value(Arc::new(5usize)),
    ];
    let mut build = 0;
    let mut open = 0;
    for part in 0..10000 {
        let before = CALLS.get();
        let span = Span {
            object: 0,
            offset: u64::from(part) * 8,
            len: 8,
        };
        let leaf = codec.leaf(part, (span, dictionary.clone()));
        let page = std::hint::black_box(Arc::new(ColumnPlan::leaf(1, leaf)));
        let mid = CALLS.get();
        let Shape::Leaf(leaf) = page.shape() else {
            unreachable!()
        };
        std::hint::black_box(leaf.open(&Inputs(&inputs)).unwrap());
        build += mid - before;
        open += CALLS.get() - mid;
    }
    eprintln!(
        "build {build}, open {open}, leaf size {}",
        size_of::<Leaf>()
    );
    assert_eq!((build, open), (10000, 10000));
}
