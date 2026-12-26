//! Build the actual flat layout from a shared, read-only description.
use std::hint::black_box;
use std::thread;
use scandal_next_core::seam::{Input, Layout, Node, Source, Span, Value, Work};
use super::{Page, allocations, clock};

pub fn compare() {
    let node = Node::root(b"file");
    let decls: Vec<_> = (0..106).map(|_| node.declare()).collect();
    let source = Source::new(b"file",b"rev");
    let count = cfg!(feature="counts");
    for round in 0..if count { 1 } else { 3 } {
        for w in if round%2 == 0 { [1,32] } else { [32,1] } {
            for n in [3,106] {
                let runs = if count { 64 } else { 32768 / w };
                let (ns,alloc) = thread::scope(|s| {
                    let threads: Vec<_> = (0..w).map(|_| s.spawn(|| {
                        let a = allocations();
                        let t = clock();
                        for _ in 0..runs {
                            let mut l = Layout::new(0,node.id(),0..100);
                            for (i,&d) in decls[..n].iter().enumerate() {
                                let edge = |slot| Input { scope: 0,slot,required: true };
                                let start = i as u64 * 10;
                                let open = l.slot(Work::Open(d),0..100,&[],&[Span::new(source,start..start+10)]);
                                l.slot(Work::Decode(d),0..100,&[edge(open)],&[]);
                                l.slot(Work::Narrow(d),0..100,&[edge(open+1)],&[]);
                            }
                            assert_eq!(l.len(),n*3);
                            black_box(l.with(Box::new(Page(Value::new(0)))));
                        }
                        (clock()-t,allocations()-a)
                    })).collect();
                    threads.into_iter().map(|t| t.join().unwrap()).fold((0,0),|(a,b),(x,y)| (a+x,b+y))
                });
                let total = (runs*w) as u64;
                println!("workers {w} slots {} allocations {} thread ns {}",n*3,alloc/total,ns/total);
            }
        }
    }
}
