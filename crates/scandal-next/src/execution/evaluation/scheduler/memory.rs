//! The admission window can expose many strips. Only the first live
//! delivery and the operations on its path can borrow.
use super::*;
use crate::decode::backing::retain;

impl Scheduler {
    pub(super) fn output_credit(
        &self,
        op: (usize, Goal),
        array: &ArrayRef,
        inputs: &[Backing],
        park: impl FnOnce() -> Resume,
    ) -> Option<Vec<Backing>> {
        retain::<Resume<Op>>(self.io.memory.empty(), array, inputs, &[], |bytes| {
            self.decode(op, 0, bytes, park)
        })
        .map(|(_, credit)| credit)
    }

    pub(in super::super) fn retry(&self) {
        let reads = self.io.blocked.swap(false, AcqRel);
        let parked = !self.retry.is_empty();
        for _ in 0..self.retry.len() {
            if let Some(gate) = self.retry.pop() {
                gate.landed()
            }
        }
        if parked || reads {
            (self.notify)()
        }
        if reads {
            self.changed();
        }
        self.settled();
    }

    // Serialize promotion with the decision to sleep. A release in
    // another scan is serialized with registration by the bank.
    pub(in super::super) fn promoted(&self) {
        drop(self.history.lock());
        self.retry()
    }

    pub(in super::super) fn retired(&self, at: u64) {
        let mut path = self.history.lock();
        let head = path
            .first_key_value()
            .is_some_and(|(&first, _)| first == at);
        assert!(path.remove(&at).is_some());
        self.open_spans.store(path.len(), Relaxed);
        if !head {
            return;
        }
        drop(path);
        self.io.memory.handoff(&self.io.wake);
        self.retry();
    }

    pub(in super::super) fn urgent(&self, path: &Path, (g, goal): (usize, Goal), i: usize) -> bool {
        if self.top.as_ref().is_some_and(|t| t.left.load(Acquire) == 0) {
            return true;
        }
        let Some((&at, mark)) = path.first_key_value() else {
            return matches!(goal, Goal::Describe) && self.planning.load(Acquire) == g;
        };
        if matches!(goal, Goal::Describe) {
            return false;
        }
        let end = mark.load(Acquire).max(at.saturating_add(1));
        let Some(file) = self.active[g].load_full() else {
            return false;
        };
        if let Goal::Reduce(strip, _) = goal {
            // The work index is a piece within this strip.
            return file.position(strip) == at;
        }
        // A projected page serves the head directly or supplies the
        // advice holding one of its payloads. The end in the planning
        // window is only an upper bound on which decisions those need.
        let serves = |col: usize, page: &Page| {
            file.users(page).any(|j| {
                if file.position(j) == at {
                    return true;
                }
                self.advice[col]
                    && file.strip(j).deferred.lock().iter().any(|(c, run)| {
                        run.clone().any(|p| {
                            file.users(&file.cols[*c].2[p])
                                .any(|k| file.position(k) == at)
                        })
                    })
            })
        };
        let decision = |k| {
            let pos = file.position(k);
            if pos == at {
                return true;
            }
            if !(at..end).contains(&pos) {
                return false;
            }
            file.cols[..file.known.len()]
                .iter()
                .enumerate()
                .any(|(col, c)| covering(c, &file.strips[k].0).any(|p| serves(col, &c.2[p])))
        };
        let (Goal::Open(col) | Goal::Field(col)) = goal else {
            return decision(i);
        };
        let page = &file.cols[col].2[i];
        page.any_waiter(|&(test, k, _)| {
            if test.is_some() {
                decision(k)
            } else {
                serves(col, page)
            }
        })
    }

    pub(super) fn decode(
        &self,
        op: (usize, Goal),
        i: usize,
        bytes: usize,
        park: impl FnOnce() -> Resume,
    ) -> Option<Charge> {
        let mut credit = self.io.memory.empty();
        if credit.extend(bytes) {
            return Some(credit);
        }
        let path = self.history.lock();
        let head = self.urgent(&path, op, i);
        let result = self.io.memory.take(bytes, head, &self.io.wake);
        drop(path);
        match result {
            Ok(credit) => Some(credit),
            Err(waiter) => {
                self.retry.push(park());
                waiter.park();
                // A promotion can race publication independently of a refund.
                if !head && self.urgent(&self.history.lock(), op, i) {
                    self.retry();
                }
                None
            }
        }
    }
}
