use super::*;

impl Trial {
    pub(super) fn events(self, seed: u64) -> Log {
        let (n, _) = shape(seed);
        let mut log = Log::default();
        let head = Job::batch(1, 0..1);
        let tail = Job::batch(2, 1..2);
        let mut w = match self {
            Failure(at) => {
                let mut w = match at {
                    ErrorAt::Required => world(vec![
                        head.wants([Want::must(value(3)), need(1)]),
                        Job::make(3, 3).wants([need(2)]),
                    ]),
                    ErrorAt::Optional => world(vec![
                        head.wants([news(2)]).then(Act::On {
                            place: 0, ok: vec![Act::Nothing], missing: vec![Act::Fail(vec![], 99)],
                            failed: vec![more([need(1)])],
                        }),
                    ]),
                    ErrorAt::BeyondLimit => World::new(
                        Config { limit: Some(1), ..Config::default() }, 4096, 2, 2,
                        vec![head.wants([need(1)]), tail.wants([need(2)])],
                    ),
                };
                w.fail(span(2), 42);
                w.drain_workers();
                w.arrive(span(2));
                if matches!(at, ErrorAt::Required) {
                    w.drain_workers();
                    return log.finish(&w); // intentionally withhold the unrelated landing
                }
                w
            }
            Retry(on) => {
                let needed = Want::must(value(3));
                let mut jobs = vec![Job::make(3, 3).wants([need(1)])];
                match on {
                    RetryOn::Memory => jobs.push(head.wants([needed])),
                    RetryOn::Head => jobs.extend([head.then(Act::Nothing), tail.wants([needed])]),
                    RetryOn::NewAsker => jobs.extend([
                        head.then(more([needed])), tail.wants([needed]).then(Act::Nothing),
                    ]),
                }
                let mut w = World::new(Config { packet: 1, ..Config::default() }, 0, 1, 2, jobs);
                if !matches!(on, RetryOn::Memory) {
                    w.ask(0, 1);
                }
                log.refused = matches!(w.step(1), Saw::NeedMemory(_));
                match on {
                    RetryOn::Memory => w.raise_memory(8),
                    _ => {
                        w.work(0);
                        w.apply(Event::Head(0));
                    }
                }
                w
            }
            Last(empty) => {
                let done = if empty { Act::Nothing } else { Act::Rows(1) };
                let mut w = world(vec![head.wants([need(1), Want::spec(bytes(2, 0, n))]).then(done)]);
                w.drain_workers();
                log.ended_before_landing = w.first_end.is_some();
                w.arrive(span(1));
                w.drain_workers();
                for (_, had) in &w.seen {
                    if matches!(had[0], Some(Ok(What::Bytes(_)))) {
                        log.made_at.push(w.successful.len());
                    }
                }
                return log.finish(&w); // the abandoned speculative read stays in flight
            }
            Close(early) => {
                let mut w = world(vec![
                    head.wants([news(1), Want::spec(value(2))]).then(Act::Nothing),
                    tail.wants([need(3)]), Job::make(3, 2).wants([need(2)]),
                ]);
                w.issue_events = Some(vec![]);
                w.reads = 1;
                w.read(0, span(1));
                if early {
                    w.launch(3);
                }
                w.arrive(span(1));
                w.reads = 0;
                w.ask(1, 1);
                w.reads = 1;
                let close = w.trace.len() + 1;
                w.work(1);
                w.random_finish(seed);
                // A read issued in the same turn follows the callback.
                log.issued_before_close = w.issue_events.as_ref().unwrap().partition_point(|&at| at < close);
                // The evidence callback closes the empty prefix. The next row closes
                // visibly at delivery. No internal completion counter is available.
                log.closed.extend(w.seen.iter().filter(|(tag, _)| *tag == 1).map(|_| 0));
                log.closed.extend(w.delivered.iter().map(|d| d.at));
                return log.finish(&w);
            }
            Leave(false) => {
                // The first row's scope ends at delivery. No other row names its value.
                let mut w = world(vec![
                    head.wants([Want::must(value(3))]), Job::make(3, 3).room(8),
                    tail.wants([need(2)]).then(Act::Nothing),
                ]);
                w.reads = 0;
                w.ask(0, 3);
                w.work(0);
                log.memory.push(w.bank.drawn());
                w.work(0);
                log.memory.push(w.bank.drawn());
                w.reads = 1;
                w.random_finish(seed);
                log.memory.push(w.bank.drawn());
                return log.finish(&w);
            }
            Leave(true) => {
                let config = Config { limit: Some(1), ..Config::default() };
                let mut w = World::new(config, 8, 1, 2, vec![
                    head, tail.wants([Want::must(value(3))]), Job::make(3, 3).room(8),
                ]);
                w.ask(0, 3);
                w.work(0);
                w.ask(1, 2);
                log.memory.push(w.bank.drawn());
                w.work(0); // the limit closes the scan while the tail runs
                log.memory.push(w.bank.drawn());
                w.work(1);
                log.memory.push(w.bank.drawn());
                w
            }
            Pressure => {
                let mut w = World::new(Config { packet: 1, ..Config::default() }, 12, 1, 1, vec![
                    head.wants([Want::must(value(3))]).then(Act::Nothing),
                    tail.wants([Want::must(value(4)), Want::must(bytes(1, 0, 4))]),
                    Job::make(3, 3).room(4), Job::make(4, 4).room(8).then(Act::Made(n)),
                ]);
                w.reads = 0;
                w.step(0);
                w.work(0);
                w.work(0);
                log.memory.push(w.bank.drawn());
                w.reads = 1;
                w.work(0);
                w.drain_workers();
                log.memory.push(w.bank.drawn() - w.air.iter().map(|s| s.drawn).sum::<usize>());
                if !w.air.is_empty() {
                    w.random_finish(seed);
                }
                log.memory.push(w.bank.drawn());
                for (tag, had) in &w.seen {
                    if *tag == 2 && let Some(Ok(What::Made(v))) = had[0] {
                        log.given.push(v);
                    }
                }
                return log.finish(&w);
            }
            Divide(workers) => {
                // There is no way to publish the legal cut as a hint today. Leave the
                // piece whole, and count how many format calls can run concurrently.
                let size = n << 18;
                let job = Job::batch(1, 0..size).cost(20_000_000).then(Act::Rows(size));
                let mut w = World::new(Config::default(), 4096, 1, workers, vec![job]);
                for i in 0..workers {
                    w.step(i);
                }
                for (doing, _) in &w.workers {
                    if let Doing::Holding(tasks) = doing {
                        for task in tasks {
                            let r = &task.job.rows;
                            log.parts.push((r.start, r.end - r.start));
                        }
                    }
                }
                w
            }
            _ => unreachable!(),
        };
        w.random_finish(seed);
        log.finish(&w)
    }
}
