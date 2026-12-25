use super::*;

fn ask(name: u64) -> Want {
    Want::must(value(name))
}

fn recipe(name: u64, result: u64) -> Job {
    Job::make(10, name).then(Act::Made(result))
}

impl Trial {
    pub(super) fn values(self, seed: u64) -> Log {
        let mut w = self.script(seed);
        w.random_finish(seed);
        observe(&w)
    }

    pub(in super::super) fn all_orders(self, seed: u64) {
        every_order(|| self.script(seed), |w| {
            assert_eq!(self.check(seed, &observe(w)), Ok(()), "{self:?} {:?}", w.trace);
        });
    }

    fn script(self, seed: u64) -> World {
        let (n, cut) = shape(seed);
        let batch = Job::batch(1, 0..1);
        match self {
            Collision => world(vec![
                batch.wants([ask(1), ask(1)]), recipe(1, n), recipe(1, n + 1),
            ]),
            Repeat(late) => {
                let job = if late {
                    // Release the first ask before the second is even described.
                    batch.wants([ask(1)]).then(more([])).then(Act::Lacks {
                        wants: vec![ask(1)], news: vec![recipe(1, n)], rows: None,
                    })
                } else {
                    batch.wants([ask(1), ask(1)])
                };
                world(vec![job, recipe(1, n), recipe(1, n)])
            }
            Shrink(cause) => {
                // The script supplies selection identity today. The two decodes cover the
                // very same extent, even when the mask has an interior hole.
                let large = (1 << n) - 1;
                let small = mask(cause, n, cut);
                let update = Act::Lacks {
                    wants: vec![ask(small)], news: vec![recipe(small, small)], rows: None,
                };
                let mut job = Job::batch(1, 0..n).wants([ask(large)]);
                job = match cause {
                    Cause::Evidence => job.then(more([news(3)])).then(update),
                    Cause::Deletes => job.then(more([need(3)])).then(update),
                    Cause::Bound => job.rechecks().then(more([need(3)])).then(Act::Bounds {
                        at_least: 1, then: vec![update], older: vec![Act::Fail(vec![], 99)],
                    }),
                };
                let mut w = world(vec![job.then(Act::Rows(small.count_ones().into())), recipe(large, large)]);
                if matches!(cause, Cause::Bound) {
                    w.ask(0, 10);
                    w.work(0);
                    w.work(0);
                    w.tighten();
                }
                w
            }
            Page(when) => {
                let mut root = Job::explore(0, 0..n);
                let mut jobs = vec![];
                match when {
                    When::Before => {}
                    When::During => {
                        root = root.wants([Want::spec(value(1))]);
                        jobs.push(recipe(1, n));
                    }
                    When::After => {
                        root = root.wants([ask(1)]);
                        jobs.push(recipe(1, n));
                    }
                }
                jobs.push(root.then(Act::Explored(vec![
                    Job::batch(1, 0..cut).wants([ask(1)]).then(Act::Rows(cut)),
                    Job::batch(2, cut..n).wants([ask(1)]).then(Act::Rows(n - cut)),
                    recipe(1, n), recipe(1, n),
                ])));
                let mut w = world(jobs);
                if matches!(when, When::During) {
                    w.ask(0, 10);
                    w.ask(1, 0);
                    w.work(1);
                }
                w
            }
            Abandon => {
                // Evidence retires the first user. A different parser later asks for the
                // same bytes in the same file after the device has delivered them.
                let mut w = world(vec![
                    batch.wants([need(1), Want::spec(value(1))]).then(Act::Nothing),
                    Job::batch(2, 1..2).wants([need(3)]).then(Act::Lacks {
                        wants: vec![ask(2)], news: vec![recipe(2, n).wants([need(2)])], rows: None,
                    }),
                    recipe(1, 0).wants([need(2)]),
                ]);
                w.issue_events = Some(vec![]);
                w.launch(3);
                w.arrive(span(1));
                w.drain_workers();
                w.arrive(span(2));
                w.drain_workers();
                w.arrive(span(3));
                w
            }
            _ => unreachable!(),
        }
    }
}

fn observe(w: &World) -> Log {
    let mut log = Log::default();
    for (tag, had) in &w.seen {
        if *tag == 10 {
            log.made_at.push(0);
        } else if *tag != 0 {
            for item in had {
                if let Some(Ok(What::Made(v))) = item {
                    log.given.push(*v);
                }
            }
        }
    }
    log.finish(w)
}

pub(super) fn overlap(when: When, seed: u64) -> Log {
    let asks = ranges(seed);
    // The object number is the revision handle in this API.
    let wants = asks.clone().map(|(v, r)| Want::must(bytes(v, r.start, r.end)));
    let first = Job::batch(1, 0..1).wants([wants[0]]);
    let second = Job::batch(2, 1..2);
    let second = match when {
        When::Before => second.wants([wants[1], wants[2]]),
        When::During | When::After => second.wants([need(9)]).then(more([wants[1], wants[2]])),
    };
    let mut w = world(vec![first, second]);
    w.issue_events = Some(vec![]);
    if !matches!(when, When::Before) {
        w.launch(2);
        if matches!(when, When::After) {
            let (v, r) = &asks[0];
            w.arrive(Span::new(*v, r.start, r.end));
            w.drain_workers();
        }
        w.arrive(span(9));
    }
    w.drain_workers();
    let mut pending: Vec<_> = w.air.iter().map(|read| read.span).collect();
    shuffle(&mut pending, seed);
    for s in pending {
        w.arrive(s);
        w.drain_workers();
    }
    let mut log = Log::default();
    // The current contract returns backing allocations. Clip each at its own offset,
    // as a format binding would. A short or foreign backing must fail the judge.
    for (index, (_, r)) in asks.into_iter().enumerate() {
        let tag = if index == 0 { 1 } else { 2 };
        if let Some(input) = w.seen.iter().rev().find(|(job, _)| *job == tag)
            .and_then(|(_, had)| had.get(index.saturating_sub(1))) {
            if let Some(Ok(What::Bytes(s))) = input {
                let data: Vec<_> = (s.start..s.end).map(|i| byte(s.object, i)).collect();
                if s.start <= r.start && s.end >= r.end {
                    log.slices.push(data[(r.start - s.start) as usize..(r.end - s.start) as usize].to_vec());
                }
            }
        }
    }
    log.finish(&w)
}
