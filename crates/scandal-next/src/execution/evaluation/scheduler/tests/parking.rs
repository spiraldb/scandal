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

#[derive(Clone, Copy)]
enum Input {
    Scan,
    Group,
    Crossing,
    Directory,
    Load,
    #[cfg(feature = "gather")]
    Gather,
}

enum Job {
    Scan(Option<scan::Scan>, Vec<Option<scan::Worker>>),
    #[cfg(feature = "gather")]
    Gather(Arc<crate::gather::Gather>),
    Load(Box<crate::seam::Load<()>>),
    Finished,
}

struct Host {
    ready: Arc<AtomicUsize>,
    seats: usize,
    depth: usize,
    flying: Vec<scan::Read>,
    job: Job,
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
    fn new(r: &mut Dice, bank: Arc<scan::Memory>, session: &VortexSession, kind: Input) -> Self {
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
            ring: Some(Arc::new(move |i| {
                ring.fetch_or(1 << i, Relaxed);
            })),
            reader: Arc::new(move || {
                reader.fetch_or(READER, Relaxed);
            }),
            ..Config::new(session.clone())
        };
        let mark = Arc::new(AtomicI64::new(6));
        if matches!(kind, Input::Load) {
            let spans = (0..3)
                .map(|i| Span {
                    object: 0,
                    offset: i * 100,
                    len: 4,
                })
                .collect::<Vec<_>>();
            let cell = Cell::read(spans, |_| Ok(Step::Ready((), 0)));
            let bell = ready.clone();
            ready.store(1, Relaxed);
            let load = crate::seam::Load::with_bank(
                &cell,
                session,
                &[],
                config.bank.unwrap(),
                move || {
                    bell.fetch_or(READER, Relaxed);
                },
            );
            return Self {
                ready,
                seats: 1,
                depth,
                flying: vec![],
                job: Job::Load(Box::new(load)),
                mark,
                cancelled: false,
            };
        }
        let files = if matches!(kind, Input::Scan | Input::Directory) {
            1 + r.pick(3)
        } else {
            1
        };
        let groups = (0..files)
            .map(|f| {
                let offset = f as u64 * 1_000_000;
                let mut col = |base| {
                    let mut ends = vec![];
                    let stride = 1 + r.pick(5) as u64;
                    ends.extend((stride..6).step_by(stride as usize));
                    ends.push(6);
                    ints(0..6, &ends, offset + base)
                };
                table(vec![col(0), col(100000)])
            })
            .collect::<Vec<_>>();
        let dtype = groups[0].dtype().clone();
        let plan = match kind {
            Input::Directory => {
                let cells = groups
                    .into_iter()
                    .enumerate()
                    .map(|(i, file)| {
                        let span = Span {
                            object: 0,
                            offset: 500_000 + i as u64,
                            len: 1,
                        };
                        Cell::read(span, move |_| Ok(Step::Ready(file.clone(), 0)))
                    })
                    .collect();
                Arc::new(crate::plan::Directory::plan(dtype, cells))
            }
            Input::Scan => Arc::new(Plan::concat(dtype, groups).unwrap()),
            _ => groups.into_iter().next().unwrap(),
        };
        let root = plan.dtype();
        #[cfg(feature = "gather")]
        if matches!(kind, Input::Gather) {
            let g = crate::gather::Gather::open(plan.clone(), vec![0, 1], config).unwrap();
            for id in 0..3 {
                let rows = (0..3)
                    .map(|_| r.pick(plan.rows() as usize) as u64)
                    .collect::<Vec<_>>();
                g.announce(id, rows.into()).unwrap();
            }
            g.end();
            return Self {
                ready,
                seats,
                depth,
                flying: vec![],
                job: Job::Gather(g),
                mark,
                cancelled: false,
            };
        }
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
                vortex_expr::gt(vortex_expr::col("a"), vortex_expr::lit(1i64))
                    .bind(root)
                    .unwrap()
            }),
            ordered: r.pick(2) == 0,
            wanted,
            emit: Path::project(root, vec![FieldOrdinal(1).into()]).unwrap(),
        };
        let (plan, query) = if matches!(kind, Input::Crossing) {
            crossing(2 + r.pick(4) as u64, mark.clone()).unwrap()
        } else {
            (plan, query)
        };
        let scan = scan::Scan::open(plan, query, config).unwrap();
        let mut workers = (0..n).map(|_| None).collect::<Vec<_>>();
        for _ in 0..n {
            let mut worker = scan.worker();
            let seat = worker.seat().unwrap();
            workers[seat] = Some(worker);
        }
        Self {
            ready,
            seats,
            depth,
            flying: vec![],
            job: Job::Scan(Some(scan), workers),
            mark,
            cancelled: false,
        }
    }

    fn runnable(&self) -> usize {
        let pull = self.seats != 0 && !self.cancelled && self.flying.len() < self.depth;
        self.ready.load(Relaxed) & (self.seats | if pull { READER } else { 0 })
    }

    fn turn(&mut self, r: &mut Dice, clock: &std::cell::Cell<u64>, tick: u64) -> Event {
        let now = clock.get();
        let mut ready = self.runnable();
        let choice = r.pick(ready.count_ones() as usize + self.flying.len());
        if choice < self.flying.len() {
            let read = self.flying.swap_remove(choice);
            let span = read.span();
            // Load has no worker bell. Its caller owns the continuation
            // on completion or return, and the bank bell on refusal.
            if matches!(self.job, Job::Load(_)) {
                self.ready.fetch_or(1, Relaxed);
            }
            if r.pick(12) == 0 {
                return Event::Return(span.offset);
            }
            read.complete(now, Ok(vec![0; span.len as usize].into()));
            return Event::Land(span.offset);
        }
        if !self.cancelled && r.pick(256) == 0 {
            #[cfg(feature = "gather")]
            if let Job::Gather(g) = &self.job {
                g.cancel(r.pick(3) as u64);
                return Event::Cancel;
            }
            let Job::Scan(scan, _) = &mut self.job else {
                self.seats = 0;
                self.job = Job::Finished;
                return Event::Drop;
            };
            self.cancelled = true;
            if r.pick(2) == 0 {
                scan.take();
                return Event::Drop;
            }
            scan.as_ref().unwrap().cancel(VortexError::external("stop"));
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
            let read = match &mut self.job {
                Job::Scan(s, _) => s.as_ref().unwrap().next_read(now),
                Job::Load(l) => l.next_read(),
                #[cfg(feature = "gather")]
                Job::Gather(g) => g.next_read(now),
                Job::Finished => unreachable!(),
            };
            let offset = read.as_ref().map(|q| q.span().offset);
            if let Some(read) = read {
                self.flying.push(read);
                self.ready.fetch_or(READER, Relaxed);
            }
            return Event::Pull(offset);
        }
        if self.seats != bit && r.pick(24) == 0 {
            if let Job::Scan(_, workers) = &mut self.job {
                workers[i].take();
            }
            self.seats ^= bit;
            return Event::Leave(i);
        }
        let step = match &mut self.job {
            Job::Scan(_, workers) => workers[i].as_mut().unwrap().step(|| {
                clock.set(clock.get() + tick);
                clock.get()
            }),
            Job::Load(l) => {
                if l.step().unwrap().is_none() {
                    self.ready.fetch_or(READER, Relaxed);
                    return Event::Idle(i);
                }
                Ok(Progress::Done)
            }
            #[cfg(feature = "gather")]
            Job::Gather(g) => match g.pop().unwrap() {
                Poll::Ready(None) => Ok(Progress::Done),
                Poll::Ready(Some(_)) => Ok(Progress::Continue),
                Poll::Pending if g.turn().unwrap() => Ok(Progress::Continue),
                Poll::Pending => Ok(Progress::Idle),
            },
            Job::Finished => unreachable!(),
        };
        match step {
            Err(_) if self.cancelled => (),
            Ok(Progress::Done) => (),
            Ok(Progress::Idle) => return Event::Idle(i),
            Ok(p) => {
                self.ready.fetch_or(bit, Relaxed);
                return if matches!(p, Progress::Continue) {
                    Event::Again(i)
                } else {
                    Event::Output(i)
                };
            }
            Err(e) => panic!("{e}"),
        }
        if let Job::Scan(_, workers) = &mut self.job {
            workers[i].take();
        }
        self.seats ^= bit;
        if self.seats == 0 {
            self.job = Job::Finished;
        }
        Event::Done(i)
    }
}

fn simulate(seed: u64, session: &VortexSession, inputs: [Input; 2], tick: u64, pause: bool) {
    let mut r = Dice(seed + 1);
    let bank = scan::Memory::new([1, 4, 32, 256, 65536][r.pick(5)]);
    let count = if pause { 2 } else { 1 + r.pick(2) };
    let mut hosts = (0..count)
        .map(|i| Host::new(&mut r, bank.clone(), session, inputs[i]))
        .collect::<Vec<_>>();
    let mut log = VecDeque::with_capacity(50);
    let clock = std::cell::Cell::new(0);
    // Keep every handle, worker and outstanding read of the stopped client alive.
    let stop = pause.then(|| (r.pick(2), r.pick(32)));
    for turn in 0..10000 {
        let paused = stop.filter(|&(_, at)| turn >= at).map(|(i, _)| i);
        let first = r.pick(hosts.len());
        let Some(i) = [first, 0, hosts.len() - 1]
            .into_iter()
            .filter(|&i| Some(i) != paused)
            .find(|&i| hosts[i].runnable() != 0 || !hosts[i].flying.is_empty())
        else {
            if hosts
                .iter()
                .enumerate()
                .all(|(i, h)| Some(i) == paused || h.seats == 0)
            {
                return;
            }
            break;
        };
        clock.set(clock.get() + 1 + r.pick(100_000) as u64);
        let h = &mut hosts[i];
        let event = h.turn(&mut r, &clock, tick);
        if log.len() == 50 {
            log.pop_front();
        }
        log.push_back((i, event, h.seats, h.runnable(), bank.drawn()));
    }
    panic!(
        "seed {seed}, bank {}, last turns (host, event, seats, runnable, drawn) {log:?}",
        bank.capacity()
    );
}

#[test]
fn generated_parking() {
    generated(false)
}

#[test]
fn generated_paused_client() {
    generated(true)
}

fn generated(pause: bool) {
    let first = std::env::var("SCANDAL_SEED").map_or(0, |s| s.parse().unwrap());
    let cases = std::env::var("SCANDAL_CASE_COUNT").map_or(2000, |s| s.parse().unwrap());
    let session = scandal::session::new_scan_session();
    for seed in first..first + cases {
        let primary = match seed % 8 {
            0 => Input::Scan,
            1 => Input::Directory,
            2 => Input::Crossing,
            _ => Input::Group,
        };
        let peer = match seed / 8 % 4 {
            0 => Input::Scan,
            1 => Input::Load,
            #[cfg(feature = "gather")]
            2 => Input::Gather,
            _ => Input::Group,
        };
        let tick = [0, 100, 100_000][(seed % 3) as usize];
        simulate(seed, &session, [primary, peer], tick, pause);
    }
}

#[test]
fn last_pull_and_top_n_retirement() {
    let session = scandal::session::new_scan_session();
    // Dead queue entry, refused pull, ranker leaving with one peer parked.
    for seed in [6, 11, 49228] {
        simulate(seed, &session, [Input::Scan; 2], 0, false);
    }
}
