use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use scandal_next::plan::*;
use scandal_next::seam::Placed;
use vortex_array::dtype::StructFields;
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
    type Inputs = (Span, Cell<usize>);
    type Opened = (ByteBuffer, Arc<usize>);
    fn dtype(&self) -> DType { DType::Primitive(PType::I64, Nullability::NonNullable) }
    fn open(&self, _: u32, (bytes, dict): Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        Ok(Step::Ready((bytes.clone(), dict), 8))
    }
    fn decode(&self, _: Run<'_, Self::Opened>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> { unreachable!() }
}

#[test]
fn shared_pages() {
    let codec = Arc::new(Pages);
    let dictionary = Cell::ready(5usize);
    let inputs = [Input::Bytes(ByteBuffer::zeroed(8)), Input::Value(Arc::new(5usize))];
    let mut build = 0;
    let mut open = 0;
    for part in 0..10000 {
        let before = CALLS.load(Relaxed);
        let span = Span { object: 0, offset: u64::from(part) * 8, len: 8 };
        let leaf = codec.leaf(part, (span, dictionary.clone()));
        let page = std::hint::black_box(Arc::new(ColumnPlan::leaf(1, leaf)));
        let mid = CALLS.load(Relaxed);
        let Shape::Leaf(leaf) = page.shape() else { unreachable!() };
        std::hint::black_box(leaf.open(&Inputs(&inputs)).unwrap());
        build += mid - before;
        open += CALLS.load(Relaxed) - mid;
    }
    eprintln!("build {build}, open {open}, leaf size {}", size_of::<Leaf>());
    assert_eq!((build, open), (10000, 10000));

    // Placing an already described byte leaf needs only the two shared
    // owners (node and frame), irrespective of its number of byte needs.
    let span = Span { object:0,offset:0,len:8 };
    let dtype = codec.dtype();
    let page = Arc::new(ColumnPlan::array(1,dtype.clone(),(span,span),|_| unreachable!()));
    let pages = Arc::new(ColumnPlan::concat(dtype.clone(),vec![page;128]).unwrap());
    let root = DType::Struct(StructFields::new(["a"].into_iter().collect(),vec![dtype]),Nullability::NonNullable);
    let plan = Plan::group(128,root,Children::resident(vec![pages])).unwrap();
    let col = Placed::root(b"pages",Arc::new(plan),&[]).field(0).unwrap();
    let before = CALLS.load(Relaxed);
    for i in 0..128 { std::hint::black_box(col.piece(i).unwrap()); }
    assert!(CALLS.load(Relaxed)-before <= 2*128,"temporary allocation on each page");
}
