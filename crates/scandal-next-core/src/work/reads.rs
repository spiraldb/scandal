#![expect(
    clippy::unwrap_used,
    reason = "Never resume a poisoned subscriber list or seat."
)]
//! Byte slots hold their subscribers through the gap between two CPU turns.
//! A landing has the slots themselves.
use super::{AtomicUsize, Cursor, DONE, Slot};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering::{AcqRel, Acquire};

pub struct Resume<T = ()> {
    waiting: Option<(T, usize)>,
    from: u64,
    action: Option<Box<dyn FnOnce(bool) + Send>>,
}

impl<T> Resume<T> {
    /// Passive byte subscription with no continuation.
    pub fn hint(from: u64) -> Self {
        Self {
            waiting: None,
            from,
            action: None,
        }
    }

    /// Visit that still needs the bytes, in the same coordinates as pruning.
    pub fn position(&self) -> u64 {
        self.from
    }

    pub fn waiting(&self) -> Option<&(T, usize)> {
        self.action.as_ref()?;
        self.waiting.as_ref()
    }
    pub fn landed(mut self) {
        if let Some(f) = self.action.take() {
            f(true)
        }
    }
}

impl<T> Drop for Resume<T> {
    fn drop(&mut self) {
        if let Some(f) = self.action.take() {
            f(false)
        }
    }
}

// A cancelled maker already in flight keeps its place until completion or return.
// A new, earlier subscriber can still use that flight.
impl<B, T> Slot<B, Resume<T>> {
    /// Drop the detached actions only after releasing the queue and any
    /// other locks the caller needs to change the demand.
    pub fn prune(&self, end: u64, flying: bool, cancelled: &mut Vec<Resume>) -> bool {
        let mut users = self.users.lock().unwrap();
        let mut live = false;
        for user in users.iter_mut() {
            if user.from < end {
                live = true
            } else if let Some(cancel) = user.action.take() {
                user.waiting.take();
                cancelled.push(Resume {
                    action: Some(cancel),
                    waiting: None,
                    from: 0,
                })
            }
        }
        if !live && !flying {
            users.clear()
        }
        live
    }
}
pub type Input<B, T> = Arc<Slot<B, Resume<T>>>;

/// Only a running take can create a continuation.
pub struct Await<'a, T, S, E>(&'a Arc<Cursor<T, S, E>>);

impl<T: Clone + Send + Sync + 'static, S: Send + 'static, E: Clone + Send + Sync + 'static>
    Await<'_, T, S, E>
{
    /// Called inside a take. Count the blocked continuation before subscribing
    /// even one input. A synchronous hit can be the last arrival.
    pub fn after<M: Clone, B>(
        &self,
        op: Option<T>,
        index: usize,
        from: u64,
        inputs: &[(M, Input<B, T>)],
        makers: &mut Vec<(M, Input<B, T>)>,
    ) {
        if inputs.is_empty() {
            if let Some(op) = op {
                self.0.publish(op, index..index + 1);
            }
            return;
        }
        let Some(op) = op else {
            for input in inputs {
                input
                    .1
                    .require(Resume::hint(from), makers, input, Resume::landed);
            }
            return;
        };
        self.0.live.fetch_add(1, AcqRel);
        let waiting = Arc::new((op, AtomicUsize::new(inputs.len())));
        for input in inputs {
            let scan = Arc::clone(self.0);
            let waiting = Arc::clone(&waiting);
            input.1.require(
                Resume {
                    waiting: Some((waiting.0.clone(), index)),
                    from,
                    action: Some(Box::new(move |landed| {
                        if !landed {
                            if waiting.1.swap(0, AcqRel) != 0 {
                                scan.retire()
                            }
                        } else if waiting.1.try_update(AcqRel, Acquire, |n| n.checked_sub(1))
                            == Ok(1)
                        {
                            scan.publish(waiting.0.clone(), index..index + 1);
                            scan.retire();
                        }
                    })),
                },
                makers,
                input,
                Resume::landed,
            );
        }
    }

    /// A delayed operation has exactly one owner and needs no shared slot.
    pub fn delay(&self, op: T, index: usize) -> Resume {
        let scan = Arc::clone(self.0);
        scan.live.fetch_add(1, AcqRel);
        Resume {
            waiting: None,
            from: 0,
            action: Some(Box::new(move |landed| {
                if landed {
                    scan.publish(op, index..index + 1)
                }
                scan.retire();
            })),
        }
    }
}

impl<T, S, E> Cursor<T, S, E> {
    /// Any remaining caller can collect the partials of departed seats.
    pub fn drain(&self, seat: usize) -> S
    where
        S: Default,
    {
        assert_eq!(self.end.load(Acquire), DONE);
        self.seats[seat].lock().unwrap().take().unwrap_or_default()
    }
}

impl<T: Clone + Send + Sync + 'static, S: Send + 'static, E: Clone + Send + Sync + 'static>
    crate::Worker<T, S, E>
{
    /// Only a live take may subscribe. Neither the publication right nor
    /// the obligation to finish is ever handed to the device or host.
    pub fn run_io(
        &mut self,
        take: impl FnOnce(
            &T,
            Range<usize>,
            &mut S,
            &super::Push<'_, T>,
            &Await<'_, T, S, E>,
        ) -> Result<(), E>,
    ) -> std::task::Poll<Result<bool, crate::seam::Failure<E>>> {
        let (id, scan) = (self.id, &self.scan);
        let result = scan.run(id, |op, r, s, push| take(op, r, s, push, &Await(scan)));
        self.parked = result.is_pending();
        result
    }
}

#[cfg(all(test, not(loom)))]
#[test]
fn cancellation_can_inspect_subscribers() {
    let slot = Arc::new(Slot::<(), Resume>::new(0..1));
    let inspect = slot.clone();
    slot.users.lock().unwrap().push(Resume {
        waiting: None,
        from: 1,
        action: Some(Box::new(move |ok| {
            assert!(!ok);
            assert!(inspect.users.try_lock().is_ok());
        })),
    });
    let mut cancelled = vec![];
    assert!(!slot.prune(1, true, &mut cancelled));
    assert!(!slot.prune(1, true, &mut cancelled));
    assert_eq!(cancelled.len(), 1);
    drop(cancelled);
    // A flight must still prevent a second maker.
    let mut makers = vec![];
    slot.require(
        Resume {
            waiting: None,
            from: 0,
            action: None,
        },
        &mut makers,
        &(),
        Resume::landed,
    );
    assert!(makers.is_empty());
}
