use super::*;
use scandal_next_core::Estimate;
use super::super::{policy, selection::File};

impl Trial {
    pub(super) fn extended(self, seed: u64) -> Log {
        match self {
            Positions => positions(File::new(seed)),
            Remake(true) => release(seed),
            Rate(bytes_first) => {
                let (latency, bandwidth) = policy::link(seed);
                let link = Link::new(Estimate { latency_ns: latency * 1000, bytes_per_s: bandwidth * 1_000_000 });
                let mut now = 0;
                let mut log = Log::default();
                for (bytes, micros) in policy::samples(bytes_first) {
                    link.land(bytes, now, now + micros * 1000);
                    now += micros * 1000;
                    log.prices.push(link.estimate().bytes_per_s);
                }
                log.end = Some(Ok(()));
                log
            }
            RoundTrip => {
                let (latency, bandwidth) = policy::link(seed);
                let prior = Estimate { latency_ns: latency * 1000, bytes_per_s: bandwidth * 1_000_000 };
                let mut log = Log::default();
                for drain in [bandwidth / 4, bandwidth * 4] {
                    let plan = Plan::batch(1, Cell::new([], |_| ready(1)));
                    let bank = Arc::new(Mutex::new(Bank::new(0,0)));
                    let scan = Scan::configured(plan, bank, None, true, Config { link: Arc::new(Link::new(prior)), ..Config::default() });
                    let mut worker = Worker::new(0);
                    let mut now = 0;
                    while scan.turn(&mut worker, now, &mut Disk::default()) == Turned::Did {
                        now += 1_000_000_000 / drain;
                    }
                    log.prices.push(scan.trip_bytes());
                }
                log.end = Some(Ok(()));
                log
            }
            _ => unreachable!(),
        }
    }
}

fn positions(file: File) -> Log {
    let trace = Trace::default();
    let width = file.width;
    let mask = Selection::new(file.wanted.iter().copied().filter(|&i|
        i != file.deleted && i != file.rejected).map(|i| i..i+1));
    let plan = (0..5).map(|page| {
        let start = page*width;
        let end = start+width;
        let calls = trace.clone();
        let open = Cell::new([Bytes(Span::new(1, start, end))], move |args| {
            calls.lock().unwrap().decoded.push(page);
            Ok(Step::Ready(Arc::new(args.bytes[0].to_vec()), 0))
        });
        let decode = Cell::new([Required(open.clone())], move |args| {
            let data = args.values[0].unwrap().downcast_ref::<Vec<u8>>().unwrap();
            let values: Vec<u64> = args.selection.runs().iter().cloned().flatten()
                .map(|row| 17 * u64::from(data[(row-start) as usize]) + 5).collect();
            Ok(Step::Ready(Arc::new(values),0))
        }).under(mask.clone());
        if (start..end).contains(&file.split) {
            Plan::pair(Plan::batch(file.split,decode.clone()), Plan::batch(end,decode)).holding(open)
        } else { Plan::batch(end,decode) }
    }).reduce(Plan::pair).unwrap();
    let mut run = Run::new(plan, trace);
    run.scan.tighten(Selection::new(file.wanted.into_iter().map(|i| i..i+1)));
    loop {
        let did = run.turn(0);
        while let Some(batch) = run.scan.next() {
            let b = batch.unwrap();
            let rows = b.rows.runs().iter().cloned().flatten().collect();
            run.trace.lock().unwrap().batches.push((rows, b.value.downcast_ref::<Vec<u64>>().unwrap().clone()));
        }
        if !did {
            let Some(read) = run.disk.air.pop() else { break };
            let span = read.span();
            run.scan.land(read, Ok((span.start..span.end).map(|i| i as u8).collect()), 0);
        }
    }
    run.log()
}

fn release(seed: u64) -> Log {
    let trace = Trace::default();
    let (n, cut) = shape(seed);
    let pieces = [n,cut].into_iter().enumerate().map(|(key,input)| {
        let calls = trace.clone();
        Required(Cell::new([], move |args| {
            calls.lock().unwrap().rebuilt.push((args.rows.start,key));
            Ok(Step::Ready(Arc::new(input*3+7),8))
        }))
    });
    let calls = trace.clone();
    let cell = Cell::new(pieces, move |args| {
        let pins = args.values.iter().flatten().map(|v| (*v).clone()).collect::<Vec<_>>();
        collect(&calls,args)?;
        Ok(Step::Ready(Arc::new(pins),0))
    });
    let bank = Arc::new(Mutex::new(Bank::new(16,0)));
    let mut run = Run::budget(Plan::pair(Plan::batch(1,cell.clone()), Plan::batch(2,cell)), trace, bank.clone(), None);
    let mut last = None;
    while run.turn(0) {
        if let Some(batch) = run.scan.next() {
            let b = batch.unwrap();
            run.trace.lock().unwrap().rows.push((b.at,b.rows.count()));
            if b.at == 0 { drop(b); } else { last = Some(b); }
            run.trace.lock().unwrap().memory.push(bank.lock().unwrap().drawn());
        }
    }
    drop(last);
    run.log()
}
