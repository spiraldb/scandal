//! The admission window can expose many strips. Only the first live
//! delivery and the operations on its path can borrow.
use super::*;
use smallvec::SmallVec;

/// A view and its share of the page maker's credit. A view of a read
/// already carries its charge inside the ByteBuffer, through host export.
#[derive(Clone)]
pub(in crate::execution::evaluation) struct Backing {
    view: Range<usize>,
    credit: Option<Arc<Charge>>,
}

fn extent(b: &ByteBuffer) -> Range<usize> {
    let start = b.as_ptr() as usize;
    start..start + b.len()
}

/// A codec or projection can return a view of one of its arguments.
/// Vortex exposes the visible slice, not the allocation's owner. Check
/// only direct inputs, while the maker still owns them. No bank index.
pub(in super::super) fn retain(
    mut estimate: Charge,
    array: &ArrayRef,
    inputs: &[Backing],
    reads: &[(Address, Input<VortexResult<Bytes>, Op>)],
    short: impl FnOnce(usize) -> Option<Charge>,
) -> Option<(usize, Vec<Backing>)> {
    let mut fresh = SmallVec::<[(_, _); 2]>::new();
    let mut made = 0;
    let mut held: Vec<Backing> = vec![];
    for part in array.depth_first_traversal() {
        for b in part.buffers() {
            let capacity = b.backing_capacity();
            if capacity == 0 {
                continue;
            }
            let view = extent(&b);
            let covers = |r: &Range<usize>| r.start <= view.start && view.end <= r.end;
            if held.iter().any(|h| covers(&h.view)) {
                continue;
            }
            let credit = if let Some(parent) = inputs.iter().find(|h| covers(&h.view)) {
                parent.credit.clone()
            } else if reads.iter().any(|(_, s)| {
                s.get()
                    .and_then(|b| b.as_ref().ok())
                    .is_some_and(|bytes| covers(&extent(&bytes.0)))
            }) {
                None
            } else {
                made += capacity;
                fresh.push((held.len(), capacity));
                None
            };
            held.push(Backing { view, credit });
        }
    }
    // Admit the whole result before sharing any part. Return the guess
    // before parking so its own refund cannot wake this operation.
    if !estimate.cover(made) {
        drop(estimate);
        estimate = short(made)?;
    }
    for (i, bytes) in fresh {
        held[i].credit = Some(Arc::new(estimate.split(bytes).unwrap()));
    }
    Some((made, held))
}

impl Scheduler {
    pub(super) fn output_credit(
        &self,
        op: Op,
        array: &ArrayRef,
        inputs: &[Backing],
        park: impl FnOnce() -> Resume,
    ) -> Option<Vec<Backing>> {
        retain(self.memory.empty(), array, inputs, &[], |bytes| {
            self.decode(op, 0, bytes, park)
        })
        .map(|(_, credit)| credit)
    }

    pub(in super::super) fn retry(&self) {
        let reads = self.blocked.swap(false, AcqRel);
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
            self.scan.nudge();
        }
    }

    // Serialize promotion with the decision to sleep. A release in
    // another scan is serialized with registration by the bank.
    pub(in super::super) fn promoted(&self) {
        drop(self.history.lock());
        self.retry()
    }

    pub(super) fn retired(&self, at: u64) {
        let mut path = self.history.lock();
        let head = path
            .first_key_value()
            .is_some_and(|(&first, _)| first == at);
        assert!(path.remove(&at).is_some());
        if !head {
            return;
        }
        drop(path);
        self.memory.handoff(&self.wake);
        self.retry();
    }

    pub(in super::super) fn urgent(&self, path: &Path, (g, goal): Op, i: usize) -> bool {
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
                self.advice[col].is_some()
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
        page.any_waiter(|&(test, k)| {
            if test.is_some() {
                decision(k)
            } else {
                serves(col, page)
            }
        })
    }

    pub(super) fn decode(
        &self,
        op: Op,
        i: usize,
        bytes: usize,
        park: impl FnOnce() -> Resume,
    ) -> Option<Charge> {
        let mut credit = self.memory.empty();
        if credit.extend(bytes) {
            return Some(credit);
        }
        let path = self.history.lock();
        let head = self.urgent(&path, op, i);
        let result = self.memory.take(bytes, head, &self.wake);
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
