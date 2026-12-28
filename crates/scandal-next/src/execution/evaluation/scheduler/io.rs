//! Scan-specific subscriptions and admission for the shared read queue.
use super::*;
pub(super) use crate::reads::bytes;
pub(super) type Arg = scope::Arg<Resume<Op>>;
pub(super) type Args = scope::Args<Resume<Op>>;

pub(super) fn fetch(
    d: &Scheduler,
    from: u64,
    after: &scandal_next_core::work::Await<'_, Op, Seat, vortex_error::VortexError>,
    wants: &mut Args,
    op: Op,
    i: usize,
    args: &Args,
) {
    if from >= d.until.load(Acquire) {
        return;
    }
    after.after(Some(op), i, from, args, wants);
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

    pub(super) fn offer(&self, args: Args) {
        // Joining an existing maker can make its read urgent. Recheck
        // once after the whole turn. New wants already do this in add.
        if args.is_empty() {
            if self.io.blocked.load(Acquire) || self.io.count.load(Acquire) > 0 {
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
    fn hint(at: u64) -> Option<Self::User> {
        Some(Resume::hint(at))
    }
    fn unopened(&self) -> usize {
        if self.until.load(Acquire) < u64::MAX {
            return 0;
        }
        self.groups.len() - self.layouts.load(Acquire)
    }
    fn visit(&self, piece: &std::sync::Weak<Slot<VortexResult<Bytes>, Self::User>>) -> (u64, f64) {
        let mut at = u64::MAX;
        if let Some(slot) = piece.upgrade() {
            slot.any_waiter(|r| {
                at = at.min(r.position());
                false
            });
        }
        if self.prefix || self.top.is_some() {
            let first = self.history.lock().first_key_value().map_or(at, |(&f, end)| {
                if at < end.load(Acquire) { at } else { f }
            });
            let rows = at.saturating_sub(first);
            let left = self.needed.load(Acquire);
            if self.prefix && left > 0 && rows >= left {
                let p = 1. - rows as f64 * self.survival() / left as f64;
                return (at, p.clamp(f64::EPSILON, 1. - f64::EPSILON));
            }
            if let Some(top) = &self.program.query.top
                && rows >= top.request.limit.max(1)
            {
                let n = top.request.limit.max(1) as f64;
                return (at, n / (n + rows as f64));
            }
        }
        (at, 1.)
    }
    fn more(&self) -> usize {
        let count = self.io.available();
        if count == 0 || self.scan.ended() {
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
            return count.min(self.reads.saturating_sub(flying));
        }
        // Before CPU per landing is known, independent inputs of
        // turns already planned can travel together.
        if self.io.count.load(Acquire) == 0
            || self.io.landed.load(Relaxed) == 0 && self.scan.stock() < self.workers
        {
            return count.min(self.reads.saturating_sub(self.io.link.flying()));
        }
        count.min(self.need())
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
    fn borrower(&self) -> impl Fn(&Self::User) -> bool {
        let path = self.history.lock();
        move |u| {
            u.waiting()
                .is_some_and(|&((op, _), i)| self.urgent(&path, op, i))
        }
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
