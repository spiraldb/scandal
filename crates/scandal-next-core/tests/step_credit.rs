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
    fn open(&self) -> (Range<u64>,u8) { (0..if self.exit == "grow" { 2 } else { 1 },0) }
    fn split(&self,_:&Region,_:u8,_:u64) -> (u8,u8) { (0,0) }
    fn next(&self,r:&Region,n:&mut u8,m:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
        if r.rows.end == 2 && r.rows.start == 0 { return Ask::Cut(1) }
        let count = if self.exit == "grow" && r.rows.start == 0 { 1 } else { self.count };
        *n += 1;
        let rows = Rows::all(r.rows.clone());
        match *n {
            1 => {
                let node = Node::root(b"credit");
                let mut b = Build::new(0,node.id(),r.rows.clone());
                b.0.seal();
                for i in 0..count {
                    let bank = self.bank.clone();
                    b = b.slot(Work::Cell(node.declare()),r.rows.clone(),&[],&[],move |_| {
                        let draw = bank.lock().unwrap().drawn();
                        assert!(draw >= 2*105 && draw <= 4096,"no grant at {i}: {draw}");
                        Ok(Step::Ready(Value::new(i),2))
                    });
                }
                let exit = self.exit;
                b.slot(Work::Emit,r.rows.clone(),&[],&[],move |inputs| {
                    match exit {
                        "panic" => panic!("injected"),
                        "fail" => Err("failed".into()),
                        "wait" if inputs.bytes.is_empty() => Ok(Step::More(vec![Span::new(FILE.source(),0..3)])),
                        _ => Ok(Step::Ready(Value::new(1),5)),
                    }
                }).enter()
            }
            2 => Ask::Slots((0..=count).map(|i| (0,i,rows.clone())).collect()),
            _ if m.iter().any(|done| done.slot == count) => Ask::Close(rows,Some((0,count))),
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
                read.take(0).complete(Ok(Arc::from([1,2,3])),2);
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

#[test]
fn a_tiny_first_region_does_not_force_per_value_draws_in_the_next() {
    let (bank,_) = device::bank(4096,1);
    let scan = Scan::open(Values {count:105,bank:bank.clone(),exit:"grow"},bank.clone(),Config::default());
    let mut worker = Worker::new(0);
    for _ in 0..2 {
        let before = scandal_next_core::lock_count();
        scan.turn(&mut worker,&||0);
        assert!(scandal_next_core::lock_count()-before <= 6);
        assert!(matches!(scan.next(0),Poll::Ready(Some(Ok(_)))));
        assert_eq!(bank.lock().unwrap().drawn(),0);
    }
}

#[cfg(feature="counts")]
#[test]
fn debt_is_reconciled_without_reentering_the_scan() {
    // 106 two-byte values exhaust the 210-byte grant before emit.
    let (bank,_) = device::bank(210,1);
    let scan = Scan::open(Values {count:106,bank:bank.clone(),exit:"close"},bank.clone(),Config::default());
    let before = scandal_next_core::lock_count();
    scan.turn(&mut Worker::new(0),&||0);
    assert_eq!(scandal_next_core::lock_count()-before,4,"dispatch, grant, renewal, close");
    assert_eq!(bank.lock().unwrap().drawn(),5);
    assert!(matches!(scan.next(0),Poll::Ready(Some(Ok(_)))));
    assert_eq!(bank.lock().unwrap().drawn(),0);
}
