//! Scan-specific subscriptions and priority for the shared read queue.
use super::*;
pub(super) use crate::reads::bytes;
pub(super) type Arg = scope::Arg<Resume<Op>>;
pub(super) type Args = scope::Args<Resume<Op>>;

pub(super) fn fetch(
    d: &Scheduler,
    from: u64,
    after: &scandal_next_core::work::Await<'_, Op, Seat, ScanTypes>,
    wants: &mut Args,
    op: Option<Op>,
    i: usize,
    args: &Args,
) {
    if from >= d.until.load(Acquire) {
        return;
    }
    after.after(op, i, from, args, wants);
    // Rank may have passed while we joined an existing maker.
    let end = d.until.load(Acquire);
    if from >= end {
        let mut cancelled = vec![];
        for (_, slot) in args {
            slot.prune(end, true, &mut cancelled);
        }
    }
}

impl Scheduler {
    pub(super) fn cut(&self, end: u64, cancelled: &mut Vec<Resume>) {
        self.io.retain(
            || self.until.store(end, Release),
            |s, flying| s.prune(end, flying, cancelled),
        )
    }

    // Only passive subscriptions here. Count all makers from this and
    // concurrent turns under the same queue lock that admits the slots.
    pub(super) fn ride(&self, companions: Vec<(u64, Args)>) {
        self.add(true, |queued| {
            let mut makers = vec![];
            // Concurrent turns can have priced against the same slack.
            let mut left = self
                .io
                .link
                .estimate()
                .round_trip_bytes()
                .saturating_sub(self.outstanding());
            for (from, args) in &companions {
                if *from >= self.until.load(Acquire) {
                    continue;
                }
                for (addr, slot) in args {
                    if spare(self.reads, self.io.link.flying(), queued, makers.len()) == 0 {
                        break;
                    }
                    let bytes = u64::from(addr.span.len);
                    if bytes > left {
                        continue;
                    }
                    let before = makers.len();
                    slot.require(
                        Resume::hint(*from),
                        &mut makers,
                        &(addr.clone(), Arc::downgrade(slot)),
                        drop,
                    );
                    if makers.len() > before {
                        left -= bytes;
                    }
                }
            }
            makers.into_iter()
        });
        self.changed();
    }

    pub(super) fn offer(&self, args: Args) {
        // Joining an existing maker can make its read urgent. Recheck
        // once after the whole turn. New wants already do this in add.
        if args.is_empty() {
            if self.io.count.load(Acquire) > 0 {
                self.promoted()
            }
            return;
        }
        if let Some((addr, ..)) = args
            .iter()
            .find(|(s, ..)| matches!(s.source, scope::Source::Missing(_)))
        {
            self.scan.fail(Failure::Format(vortex_err!(
                "object {} is listed by no node",
                addr.span.object
            )));
            return;
        }
        self.subscribe(args)
    }

    // Independent transfers can cover a wait until they land.
    pub(super) fn outstanding(&self) -> u64 {
        self.io.bytes.load(Relaxed) + self.io.traffic.flying.load(Relaxed) as u64
    }

    // Only the queue left after one trip can hide a dependent wave.
    pub(super) fn after_wave(outstanding: u64, link: scandal_next_core::Estimate) -> u64 {
        outstanding.saturating_sub(link.round_trip_bytes())
    }

    pub(super) fn gap(&self) -> u64 {
        self.io
            .link
            .gap()
            .max((self.movement.load(Relaxed) as f64 * self.io.link.drain() as f64 / 1e9) as u64)
    }
}

impl Driver for Scheduler {
    type User = Resume<Op>;
    fn reads(&self) -> &Reads<Self::User> {
        &self.io
    }
    fn landed(user: Self::User) {
        user.landed()
    }
    fn scattered(&self) -> bool {
        self.program.query.rows.is_some()
    }
    fn transfer_limit(&self) -> u64 {
        if self.scattered() || self.workers == 1 || self.scan.stock() >= self.workers {
            return u64::MAX;
        }
        // Keep an extent together while its transfer fits behind the work
        // of a turn or the observed duration of a wave of independent requests.
        let mut link = self.io.link.capacity();
        link.latency_ns = self
            .io
            .link
            .mean_ns()
            .saturating_mul(self.workers as u64)
            .max(self.cover().0);
        link.round_trip_bytes()
    }
    fn demand(&self) -> usize {
        if self.scan.ended() {
            return 0;
        }
        // Independent requests share the wait, but transfer at the
        // aggregate rate. Pulling queued work never creates more room.
        if self.io.landed.load(Relaxed) == 0 {
            let flying = self.io.link.flying();
            let bytes = self.io.traffic.flying.load(Relaxed) as u64;
            if flying > 0 && bytes >= self.io.link.estimate().round_trip_bytes() {
                return 0;
            }
        }
        if self.scattered() && self.program.query.conditions.is_empty() && !self.speculative {
            let flying = self.io.link.flying();
            if flying != 0 && self.io.traffic.flying.load(Relaxed) >= self.io.memory.available() {
                return 0;
            }
            return self.reads.saturating_sub(flying);
        }
        // Before CPU per landing is known, independent inputs of
        // turns already planned can travel together.
        if self.io.landed.load(Relaxed) == 0 && self.scan.stock() < self.workers {
            return self.reads.saturating_sub(self.io.link.flying());
        }
        self.need()
    }
    fn gap_limit(&self) -> impl Fn(&scope::Address) -> u64 {
        let scatter = self.scattered();
        let gap = if scatter {
            let growth = self.grown.iter().fold((0, 0), |(read, made), c| {
                (read + c[0].load(Relaxed), made + c[1].load(Relaxed))
            });
            self.io.scatter_gap(growth)
        } else {
            self.gap()
        };
        let record = self.io.pull_gap();
        move |a| {
            if a.record {
                record
            } else if scatter {
                gap
            } else {
                gap.min(a.span.len.into())
            }
        }
    }
    fn priority(&self) -> impl Fn(&Self::User) -> bool {
        let path = self.history.lock();
        move |u| {
            u.waiting()
                .is_some_and(|&(op, i)| self.urgent(&path, op, i))
        }
    }
    const CONTINUATION: Option<fn(&Self::User) -> bool> = Some(|user| user.waiting().is_some());
    fn constrained(&self) -> bool {
        self.heap()
    }
    fn track(&self) -> bool {
        self.prefix && self.until.load(Acquire) == u64::MAX
    }
    fn wanted(
        &self,
        piece: &std::sync::Weak<Slot<VortexResult<Bytes>, Self::User>>,
        cancelled: &mut Vec<Resume>,
    ) -> bool {
        let end = self.until.load(Acquire);
        end == u64::MAX
            || piece
                .upgrade()
                .is_some_and(|s| s.prune(end, false, cancelled))
    }
    fn settled(&self) {
        // CPU turns, reader pulls, landings and bank refunds all
        // change admission. Never sample the window to suppress a wake.
        if !self.front.is_empty() {
            self.scan.nudge()
        }
    }
}

pub(super) fn spare(limit: usize, flying: usize, queued: usize, pending: usize) -> usize {
    limit.saturating_sub(flying + queued + pending)
}
