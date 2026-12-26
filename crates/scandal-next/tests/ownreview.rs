//! The same frontier can give Serial and Scan the same wrong answer.
//! Run both owner witnesses through the merged planner.
use std::sync::{Arc, Mutex};
use std::task::Poll;

use scandal::kernel::RowSet;
use scandal::plan::FieldOrdinal;
use scandal_next::fields::Path;
use scandal_next::plan::{Cell, Children, ColumnPlan, Plan, Span, Step};
use scandal_next::scan::{Query, Wanted};
use scandal_next::seam::{Bytes, Lattice, Object};
use scandal_next_core::{Bank, Config, Scan, Turned, Worker};
use vortex_array::arrays::{ConstantArray, PrimitiveArray};
use vortex_array::dtype::{DType, Nullability, PType, StructFields};
use vortex_array::IntoArray;
use vortex_buffer::ByteBuffer;

fn group() -> Arc<Plan> {
    let int = DType::Primitive(PType::I32, Nullability::NonNullable);
    let dtype = DType::Struct(StructFields::new(["a"].into_iter().collect(), vec![int]), Nullability::NonNullable);
    let column = ColumnPlan::resident(PrimitiveArray::from_iter([10_i32, 20]).into_array());
    Arc::new(Plan::group(2, dtype, Children::resident(vec![column])).unwrap())
}

fn run(plan: Arc<Plan>, rows: Option<RowSet>) -> (Vec<std::ops::Range<u64>>, usize) {
    let query = Query {
        rows, filter: None, emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
        ordered: true, wanted: Wanted::All,
    };
    let file = Object { name: b"file".to_vec(), revision: vec![1] };
    let mut f = Lattice::new(b"table", plan, query, scandal::session::new_scan_session()).unwrap();
    f.sources.push(file);
    let (tx,rx) = std::sync::mpsc::channel();
    let bank = Bank::new(1024,1,move |reads| tx.send(reads).unwrap());
    let s = Scan::open(f, Arc::new(Mutex::new(bank)), Config::default());
    let mut worker = Worker::new(0);
    let mut got = vec![];
    let mut reads = 0;
    for _ in 0..32 {
        match s.next(1) {
            Poll::Ready(None) => return (got, reads),
            Poll::Ready(Some(item)) => got.extend(item.unwrap().rows.as_set().to_runs_vec()),
            Poll::Pending => match s.turn(&mut worker, &|| 0) {
                Turned::Did => for r in rx.try_iter().flatten() {
                    assert_eq!(r.span().bytes, 0..1);
                    reads += 1;
                    r.take(0).complete(Ok(Bytes(ByteBuffer::from(vec![0_u8]))), 1);
                    assert!(rx.try_recv().is_err());
                },
                _ => panic!("no progress"),
            }
        }
    }
    panic!("turn bound")
}

// Row 0 was excluded by the host before evaluation. No filter may add it.
#[test]
fn projection_obeys_root_positions() {
    let (runs, _) = run(group(), Some(RowSet::from_range(1..2)));
    assert_eq!(runs, [1..2]);
}

// One flag page covers both groups. The first take cannot retire the page
// while the second group still needs its opening, even with a single worker.
#[test]
fn one_opening_for_a_delete_plan_over_two_groups() {
    let file = Plan::concat(group().dtype().clone(), vec![group(), group()]).unwrap();
    let flags = Cell::read(Span { object: 0, offset: 0, len: 1 }, |b| {
        let bits = ConstantArray::new(b[0] != 0, 4).into_array();
        Ok(Step::Ready(ColumnPlan::resident(bits), 0))
    });
    let deleted = ColumnPlan::packed(4, DType::Bool(Nullability::NonNullable), flags);
    let plan = Plan::deletes(Arc::new(file), Arc::new(deleted)).unwrap();
    let (runs, reads) = run(Arc::new(plan), None);
    assert_eq!(runs, [0..2, 2..4]);
    assert_eq!(reads, 1);
}
