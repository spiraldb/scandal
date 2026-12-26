//! Exercise the devices with real pulls. Record answers in declaration order.
use super::*;
use scandal_next_core::seam::{Ask, Frontier, Inputs, Layout, Made, Name, Node, Recipes, Region,
    Standings, Step, Value, Work};

type Answers = Arc<Mutex<Vec<Result<Data,Failure<Test>>>>>;

pub(super) struct Walk(Vec<Span>,Answers);

impl Recipes<Test> for Test {
    fn run(&self,_:u32,i:Inputs<Test>) -> Result<Step,Error> {
        Ok(Step::Ready(Value::new(i.bytes[0].clone()),0))
    }
}

impl Frontier<Test> for Walk {
    type Facts = usize;
    fn open(&self) -> (Range<u64>,usize) { (0..1,0) }
    fn split(&self,_:&Region,_:usize,_:u64) -> (usize,usize) { unreachable!() }
    fn next(&self,_:&Region,n:&mut usize,made:&[Made<Test>],_:&dyn Standings) -> Ask<Test> {
        match *n {
            0 => {
                *n = 1;
                let node = Node::root(b"test");
                let mut layout = Layout::new(0,node.id(),0..1);
                layout.seal();
                for r in 0..=2 { layout.source(Name { object: &[1], revision: &[r] }); }
                for (i,span) in self.0.iter().enumerate() {
                    layout.slot(Work::Cell(node.child(i as u32).declare()),0..1,&[],std::slice::from_ref(span));
                }
                Ask::Enter(layout.with(Box::new(Test)))
            }
            1 => {
                *n = 2;
                Ask::Slots((0..self.0.len() as u32).map(|i| (0,i,Test)).collect())
            }
            _ => {
                for m in made {
                    let answer = m.value.map(|v| v.downcast_ref::<Data>().unwrap().clone()).map_err(Clone::clone);
                    self.1.lock().unwrap().push(answer);
                }
                *n += made.len();
                if *n == 2+self.0.len() { Ask::Close(Test,None) } else { Ask::Wait }
            }
        }
    }
}

pub(super) struct Core {
    pub bank: Arc<Mutex<Bank<Test>>>,
    pub scans: Vec<Scan<Test,Walk>>,
    queue: mpsc::Receiver<Vec<Read>>,
    answers: Answers,
}

pub(super) fn core() -> Core {
    let (tx,queue) = mpsc::channel();
    let bank = Bank::new(usize::MAX,128,move |reads| tx.send(reads).unwrap());
    Core { bank: Arc::new(Mutex::new(bank)), queue, scans: vec![], answers: Arc::default() }
}

impl Core {
    pub fn issue(&mut self, asks: impl IntoIterator<Item=(Span,Test)>) -> Vec<Read> {
        let spans: Vec<_> = asks.into_iter().map(|a| a.0).collect();
        let scan = Scan::open(Walk(spans.clone(),self.answers.clone()),self.bank.clone(),Default::default());
        let mut worker = Worker::new(0);
        assert!(matches!(scan.turn(&mut worker,&||0),Turned::Did));
        self.scans.push(scan);
        assert!(matches!(self.scans.last().unwrap().turn(&mut worker,&||0),Turned::Did));
        let mut reads = self.queue.try_recv().unwrap();
        reads.sort_by_key(|r| spans.iter().position(|s| s == r.span()).unwrap());
        reads
    }

    pub fn ready(&mut self) -> std::vec::IntoIter<Result<Data,Failure<Test>>> {
        for scan in &self.scans {
            let mut worker = Worker::new(0);
            while matches!(scan.turn(&mut worker,&||1),Turned::Did) {}
        }
        std::mem::take(&mut *self.answers.lock().unwrap()).into_iter()
    }
}

#[test]
fn local_refills_a_sleeping_peer_after_the_first_scan_is_gone() {
    let mut file = NamedTempFile::new().unwrap();
    file.write_all(b"ab").unwrap();
    let (tx,rx) = mpsc::channel();
    let dev = Local::new(1,[(source(1),file.reopen().unwrap())],Instant::now(),
        move |packet: Packet<Read>| tx.send(packet).unwrap()).unwrap();
    let bank = Arc::new(Mutex::new(Bank::new(1,1,move |reads| dev.submit_reads(reads))));
    let answers = Answers::default();
    let open = |bytes| Scan::open(Walk(vec![Span::new(source(1),bytes)],answers.clone()),
        bank.clone(),Default::default());
    let first = open(0..1);
    let second = open(1..2);
    for scan in [&first,&second] {
        let mut worker = Worker::new(0);
        while matches!(scan.turn(&mut worker,&||0),Turned::Did) {}
    }
    drop(first);
    rx.recv_timeout(Duration::from_secs(5)).unwrap().complete();
    assert_eq!(second.take_wakes(),0);
    rx.recv_timeout(Duration::from_secs(5)).unwrap().complete();
    assert_eq!(second.take_wakes(),1);
    second.turn(&mut Worker::new(0),&||1);
    assert_eq!(answers.lock().unwrap()[0].as_ref().unwrap().as_ref(),b"b");
    assert!(second.released());
    let b = bank.lock().unwrap();
    assert_eq!((b.drawn(),b.taken()),(0,0));
}
