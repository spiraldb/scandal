//! Layout and dispatch are separate experiments. Build and drop a scope per
//! region from one immutable description. Dispatch isolates input assembly.
use std::cell::Cell;
use std::hint::black_box;
use std::ops::Range;
use std::sync::{Arc, Barrier};
use std::thread;

use scandal_next_core::seam::{Decl, Input, Node, Recipe, Source, Step, Value};

use super::{K, allocations, clock};

thread_local! {
    static WRITES: Cell<usize> = const { Cell::new(0) };
}

// The source outlives all the layouts, so each shared counter gets one
// increment and one decrement. Neither is the final release.
fn share<T: Clone>(value: &T, counters: usize) -> T {
    if cfg!(feature="counts") { WRITES.set(WRITES.get()+2*counters); }
    value.clone()
}

struct Description {
    declarations: Vec<Decl>,
    ids: Vec<Id>,
    revision: Id,
    source: Source,
    recipe: Recipe<K>,
}

impl Description {
    fn new(n: usize) -> Self {
        let node = Node::root(*b"file").child(0);
        Self {
            declarations: (0..n).map(|_| node.declare()).collect(),
            ids: (0..n).map(|i| (0,i as u32)).collect(),
            revision: (0,0),
            source: Source::new(*b"file",*b"rev"),
            recipe: Arc::new(|_| Ok(Step::Ready(Value::new(1u64),0))),
        }
    }
}

// Locally model the seam alternatives without changing the seam. One open,
// decode and evaluation per column. One span per open, one edge per other slot.
type Id = (u32,u32);

struct Slot<D, R, E, S> {
    declaration: D,
    rows: Range<u64>,
    recipe: R,
    inputs: E,
    spans: S,
}

fn edge(i: usize) -> Input {
    Input { scope: 0,slot: (i-1) as u32,required: true }
}

fn nested<D,S,R>(n: usize, row: u64, decl: impl Fn(usize)->D, source: impl Fn()->S, recipe: impl Fn()->R) {
    let slots: Vec<_> = (0..n).map(|i| {
        let (inputs,spans) = if i%3 == 0 {
            (vec![],vec![(source(),row..row+1)])
        } else {
            (vec![edge(i)],vec![])
        };
        Slot { declaration: decl(i),rows: row..row+1,recipe: recipe(),inputs,spans }
    }).collect();
    if cfg!(feature="counts") {
        assert_eq!(slots.len(),n);
        for (i,slot) in slots.iter().enumerate() {
            assert_eq!(slot.rows,row..row+1);
            assert_eq!(slot.inputs.len(),usize::from(i%3 != 0));
            assert_eq!(slot.spans.len(),usize::from(i%3 == 0));
            black_box((&slot.recipe,&slot.declaration));
        }
    }
    black_box(slots);
}

fn flat(d: &Description, row: u64) {
    let n = d.ids.len();
    let mut inputs = Vec::with_capacity(2*n/3);
    let mut spans = Vec::with_capacity(n/3);
    let mut slots = Vec::with_capacity(n);
    for i in 0..n {
        let (e,s) = (inputs.len(),spans.len());
        if i%3 == 0 {
            spans.push((d.revision,row..row+1));
        } else {
            inputs.push(edge(i));
        }
        slots.push(Slot {
            declaration: d.ids[i],rows: row..row+1,recipe: (),
            inputs: e..inputs.len(),spans: s..spans.len(),
        });
    }
    if cfg!(feature="counts") {
        assert_eq!(slots.len(),n);
        for (i,slot) in slots.iter().enumerate() {
            assert_eq!(slot.declaration,d.ids[i]);
            assert_eq!(slot.rows,row..row+1);
            if i%3 == 0 {
                assert_eq!(spans[slot.spans.clone()],[(d.revision,row..row+1)]);
                assert!(slot.inputs.is_empty());
            } else {
                assert_eq!(inputs[slot.inputs.clone()],[edge(i)]);
                assert!(slot.spans.is_empty());
            }
        }
    }
    black_box((slots,inputs,spans));
}

#[derive(Clone, Copy, Debug)]
enum Case { Original, CopyDecl, CopySource, Lookup, Flat, Owned, Borrowed }

impl Case {
    // Strong increments and decrements of shared Arcs. Dispatch buffers and
    // values belong to the worker. No reference to the description is cloned.
    fn writes(self,n: usize) -> usize {
        match self {
            Self::Original => 4*n + 4*(n/3) + 2*n,
            Self::CopyDecl => 4*(n/3) + 2*n,
            Self::CopySource => 2*n,
            _ => 0,
        }
    }

    fn run(self,d: &Description, row: u64, value: &Value, buffer: &Arc<[u8]>) {
        let n = d.declarations.len();
        let decl = |i: usize| d.ids[i];
        let source = || share(&d.source,2);
        let recipe = || share(&d.recipe,1);
        match self {
            Self::Original => nested(n,row,|i| share(&d.declarations[i],2),source,recipe),
            Self::CopyDecl => nested(n,row,decl,source,recipe),
            Self::CopySource => nested(n,row,decl,|| d.revision,recipe),
            Self::Lookup => nested(n,row,decl,|| d.revision,|| ()),
            Self::Flat => flat(d,row),
            Self::Owned | Self::Borrowed => {
                let mut sum = 0;
                for i in 0..n {
                    let (values,bytes): (&[_],&[_]) = if i%3 == 0 {
                        (&[],std::slice::from_ref(buffer))
                    } else {
                        (&[Some(value)],&[])
                    };
                    sum += if matches!(self,Self::Owned) {
                        let args = black_box((values.to_vec(),bytes.to_vec()));
                        consume(&args.0,&args.1)
                    } else {
                        let args = black_box((values,bytes));
                        consume(args.0,args.1)
                    };
                }
                assert_eq!(sum,n);
            }
        }
    }

    fn measure(self, d: &Description, workers: usize, repeats: usize) -> (u64,u64) {
        let barrier = &Barrier::new(workers);
        thread::scope(|s| {
            let tasks = (0..workers).map(|id| s.spawn(move || {
                let value = Value::new(1u64);
                let buffer = Arc::from([1u8]);
                self.run(d,0,&value,&buffer);
                if cfg!(feature="counts") { WRITES.set(0); }
                barrier.wait();
                let (a,start) = (allocations(),clock());
                for i in (id..repeats).step_by(workers) {
                    self.run(d,i as u64,&value,&buffer);
                }
                let elapsed = clock()-start;
                if cfg!(feature="counts") {
                    let calls = (id..repeats).step_by(workers).count();
                    assert_eq!(WRITES.get(),calls*self.writes(d.ids.len()));
                }
                (elapsed,allocations()-a)
            })).collect::<Vec<_>>();
            let (cpu,alloc) = tasks.into_iter().map(|t| t.join().unwrap())
                .fold((0,0),|(a,b),(x,y)| (a+x,b+y));
            (cpu/repeats as u64,alloc/repeats as u64)
        })
    }
}

#[inline(never)]
fn consume(values: &[Option<&Value>], bytes: &[Arc<[u8]>]) -> usize {
    values.first().map_or_else(|| bytes[0][0] as usize,
        |v| *v.unwrap().downcast_ref::<u64>().unwrap() as usize)
}

pub(super) fn compare() {
    let count = cfg!(feature="counts");
    for n in [9,318] {
        let desc = Description::new(n);
        let cases = [Case::Original,Case::CopyDecl,Case::CopySource,Case::Lookup,Case::Flat,
            Case::Owned,Case::Borrowed];
        for r in 0..if count { 1 } else { 3 } {
            for workers in if r%2 == 0 { [1,32] } else { [32,1] } {
                for j in 0..cases.len() {
                    let case = cases[(j+3*r)%cases.len()];
                    let repeats = if count { 320 } else if case.writes(n) > 0 {
                        640_000/n
                    } else {
                        16_000_000/n
                    };
                    let (ns,a) = case.measure(&desc,workers,repeats);
                    if count {
                        println!("{case:?}-{n} {workers} workers {a} allocations {} shared writes",case.writes(n));
                    } else {
                        println!("{case:?}-{n} {workers} {ns}");
                    }
                }
            }
        }
    }
}
