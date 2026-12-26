mod device;
mod toy;
use std::ops::Range;
use std::sync::Arc;
use std::task::Poll;
use scandal_next_core::{Scan,Worker,Config};
use scandal_next_core::seam::{Ask,Failure,Frontier,Made,Node,Region,Selection,Span,Standings,Step,Value,Work};
use toy::{Build,FILE,Rows,Toy};

struct Values {
    count: u32,
    bank: scandal_next_core::Budget<Toy>,
    exit: &'static str,
}

impl Frontier<Toy> for Values {
    type Facts = u8;
    fn open(&self) -> (Range<u64>,u8) { (0..1,0) }
    fn split(&self,_:&Region,_:u8,_:u64) -> (u8,u8) { unreachable!() }
    fn next(&self,_:&Region,n:&mut u8,m:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
        *n += 1;
        let rows = Rows::all(0..1);
        match *n {
            1 => {
                let node = Node::root(b"credit");
                let mut b = Build::new(0,node.id(),0..1);
                b.0.seal();
                for i in 0..self.count {
                    let bank = self.bank.clone();
                    b = b.slot(Work::Cell(node.declare()),0..1,&[],&[],move |_| {
                        let draw = bank.lock().unwrap().drawn();
                        assert!(draw >= 2*105 && draw <= 4096,"no grant at {i}: {draw}");
                        Ok(Step::Ready(Value::new(i),2))
                    });
                }
                let exit = self.exit;
                b.slot(Work::Emit,0..1,&[],&[],move |inputs| {
                    match exit {
                        "panic" => panic!("injected"),
                        "fail" => Err("failed".into()),
                        "wait" if inputs.bytes.is_empty() => Ok(Step::More(vec![Span::new(FILE.source(),0..3)])),
                        _ => Ok(Step::Ready(Value::new(1),5)),
                    }
                }).enter()
            }
            2 => Ask::Slots((0..=self.count).map(|i| (0,i,rows.clone())).collect()),
            _ if m.iter().any(|done| done.slot == self.count) => Ask::Close(rows,Some((0,self.count))),
            _ => Ask::Wait,
        }
    }
}

#[test]
fn step_credit_survives_more_failure_and_unwind() {
    for exit in ["close","wait","fail","panic"] {
        for count in [1,105] {
            let (bank,device) = device::bank(4096,1);
            let s = Scan::open(Values {count,bank:bank.clone(),exit},bank.clone(),Config::default());
            let mut w = Worker::new(0);
            let before = scandal_next_core::lock_count();
            s.turn(&mut w,&||0);
            let locks = scandal_next_core::lock_count()-before;
            assert!(locks <= 6,"{count} items, {locks} locks on {exit}");
            if exit == "wait" {
                assert_eq!(bank.lock().unwrap().drawn(),count as usize*2);
                s.turn(&mut w,&||1);
                let read = device.take().pop().unwrap();
                assert_eq!(bank.lock().unwrap().drawn(),count as usize*2+3);
                s.cancel(Failure::Lost(0..1));
                assert_eq!(bank.lock().unwrap().drawn(),3);
                read.complete(Ok(Arc::from([1,2,3])),2);
            } else {
                assert_eq!(bank.lock().unwrap().drawn(),if exit=="close" { 5 } else { 0 });
                match (exit,s.next(0)) {
                    ("close",Poll::Ready(Some(Ok(_)))) | ("panic",Poll::Ready(Some(Err(Failure::Lost(_))))) |
                    ("fail",Poll::Ready(Some(Err(Failure::Format(_))))) => {}
                    _ => panic!("wrong exit for {exit}"),
                }
            }
            assert_eq!(bank.lock().unwrap().drawn(),0);
        }
    }
}
