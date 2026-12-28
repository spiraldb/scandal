//! A single-thread host. Consume the latch *before* entering the engine,
//! including on a pull that may return None. Nothing polls on a timer.
use super::*;
use std::collections::VecDeque;
use vortex_session::VortexSession;

const READER: usize = 1 << 16;

struct Dice(u64);
impl Dice {
    fn pick(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1);
        (self.0 >> 32) as usize % n
    }
}

struct Host {
    ready: Arc<AtomicUsize>,
    seats: usize,
    depth: usize,
    flying: Vec<scan::Read>,
    scan: Option<scan::Scan>,
    workers: Vec<Option<scan::Worker>>,
    mark: Arc<AtomicI64>,
    cancelled: bool,
}

#[derive(Debug, Clone, Copy)]
#[allow(dead_code)]
enum Event {
    Idle(usize),
    Again(usize),
    Output(usize),
    Done(usize),
    Leave(usize),
    Pull(Option<u64>),
    Land(u64),
    Return(u64),
    Bound(i64),
    Cancel,
    Drop,
}

impl Host {
    fn new(r: &mut Dice, bank: Arc<scan::Memory>, session: &VortexSession) -> Self {
        let n = 1 + r.pick(4);
        let seats = (1 << n) - 1;
        let depth = 1 + r.pick(4);
        let ready = Arc::new(AtomicUsize::new(seats | READER));
        let ring = ready.clone();
        let reader = ready.clone();
        let config = Config {
            workers: n,
            reads: depth,
            bank: Some(bank),
            ring: Some(Arc::new(move |i| { ring.fetch_or(1 << i, Relaxed); })),
            reader: Arc::new(move || { reader.fetch_or(READER, Relaxed); }),
            ..Config::new(session.clone())
        };
        let files = 1 + r.pick(3);
        let groups = (0..files).map(|f| {
            let offset = f as u64 * 1_000_000;
            let mut col = |base| {
                let mut ends = vec![];
                let stride = 1 + r.pick(5) as u64;
                ends.extend((stride..6).step_by(stride as usize));
                ends.push(6);
                ints(0..6, &ends, offset + base)
            };
            table(vec![col(0), col(100000)])
        }).collect::<Vec<_>>();
        let plan = Arc::new(Plan::concat(groups[0].dtype().clone(), groups).unwrap());
        let root = plan.dtype();
        let mark = Arc::new(AtomicI64::new(6));
        let wanted = match r.pick(4) {
            0 => Wanted::First(1 + r.pick(6) as u64),
            1 => top(root, "a", true, 1 + r.pick(4) as u64),
            2 => {
                let bound = mark.clone();
                let expr = dynamic(
                    CompareOperator::Lt,
                    move || Some(bound.load(Relaxed).into()),
                    DType::Primitive(PType::I64, NonNullable),
                    true,
                    vortex_expr::col("a"),
                );
                Wanted::Candidates(vec![Advice::new(expr.bind(root).unwrap()).unwrap()])
            }
            _ => Wanted::All,
        };
        let query = Query {
            rows: None,
            filter: (r.pick(2) == 0).then(|| {
                vortex_expr::gt(vortex_expr::col("a"), vortex_expr::lit(1i64)).bind(root).unwrap()
            }),
            ordered: r.pick(2) == 0,
            wanted,
            emit: Path::project(root, vec![FieldOrdinal(1).into()]).unwrap(),
        };
        let scan = scan::Scan::open(plan, query, config).unwrap();
        let mut workers = (0..n).map(|_| None).collect::<Vec<_>>();
        for _ in 0..n {
            let mut worker = scan.worker();
            let seat = worker.seat().unwrap();
            workers[seat] = Some(worker);
        }
        Self { ready, seats, depth, flying: vec![], scan: Some(scan), workers, mark, cancelled: false }
    }

    fn runnable(&self) -> usize {
        let pull = self.seats != 0 && !self.cancelled && self.flying.len() < self.depth;
        self.ready.load(Relaxed) & (self.seats | if pull { READER } else { 0 })
    }

    fn turn(&mut self, r: &mut Dice, now: u64) -> Event {
        let mut ready = self.runnable();
        let choice = r.pick(ready.count_ones() as usize + self.flying.len());
        if choice < self.flying.len() {
            let read = self.flying.swap_remove(choice);
            let span = read.span();
            if r.pick(12) == 0 {
                return Event::Return(span.offset);
            }
            read.complete(now, Ok(vec![0; span.len as usize].into()));
            return Event::Land(span.offset);
        }
        if !self.cancelled && r.pick(256) == 0 {
            self.cancelled = true;
            if r.pick(2) == 0 {
                self.scan.take();
                return Event::Drop;
            }
            self.scan.as_ref().unwrap().cancel(VortexError::external("stop"));
            return Event::Cancel;
        }
        if r.pick(32) == 0 && self.mark.load(Relaxed) > 0 {
            return Event::Bound(self.mark.fetch_sub(1, Relaxed) - 1);
        }
        for _ in self.flying.len()..choice {
            ready &= ready - 1;
        }
        let i = ready.trailing_zeros() as usize;
        let bit = 1 << i;
        self.ready.fetch_and(!bit, Relaxed);
        if bit == READER {
            let read = self.scan.as_ref().unwrap().next_read(now);
            let offset = read.as_ref().map(|q| q.span().offset);
            if let Some(read) = read {
                self.flying.push(read);
                self.ready.fetch_or(READER, Relaxed);
            }
            return Event::Pull(offset);
        }
        if self.seats != bit && r.pick(24) == 0 {
            self.workers[i].take();
            self.seats ^= bit;
            return Event::Leave(i);
        }
        let step = self.workers[i].as_mut().unwrap().step(|| now);
        match step {
            Err(_) if self.cancelled => (),
            Ok(Progress::Done) => (),
            Ok(Progress::Idle) => return Event::Idle(i),
            Ok(p) => {
                self.ready.fetch_or(bit, Relaxed);
                return if matches!(p, Progress::Continue) { Event::Again(i) } else { Event::Output(i) };
            }
            Err(e) => panic!("{e}"),
        }
        self.workers[i].take();
        self.seats ^= bit;
        Event::Done(i)
    }
}

fn simulate(seed: u64, session: &VortexSession) {
    let mut r = Dice(seed + 1);
    let bank = scan::Memory::new([1, 4, 32, 256, 65536][r.pick(5)]);
    let mut hosts = (0..1 + r.pick(2)).map(|_| Host::new(&mut r, bank.clone(), session)).collect::<Vec<_>>();
    let mut log = VecDeque::with_capacity(50);
    let mut now = 0;
    for _ in 0..10000 {
        let first = r.pick(hosts.len());
        let Some(i) = [first, 0, hosts.len()-1].into_iter().find(|&i| {
            hosts[i].runnable() != 0 || !hosts[i].flying.is_empty()
        }) else {
            if hosts.iter().all(|h| h.seats == 0) { return }
            break;
        };
        now += 1 + r.pick(100000) as u64;
        let h = &mut hosts[i];
        let event = h.turn(&mut r, now);
        if log.len() == 50 { log.pop_front(); }
        log.push_back((i, event, h.seats, h.runnable(), bank.drawn()));
    }
    panic!("seed {seed}, bank {}, last turns (host, event, seats, runnable, drawn) {log:?}", bank.capacity());
}

#[test]
fn generated_parking() {
    let first = std::env::var("SCANDAL_SEED").map_or(0, |s| s.parse().unwrap());
    let cases = std::env::var("SCANDAL_CASE_COUNT").map_or(2000, |s| s.parse().unwrap());
    let session = scandal::session::new_scan_session();
    for seed in first..first + cases {
        simulate(seed, &session);
    }
}
