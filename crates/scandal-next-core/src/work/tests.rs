use super::*;

#[derive(Clone, Copy, Debug)]
struct Toy;
impl Kinds for Toy {
    type Error = String;
    type Bytes = Arc<[u8]>;
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn sleeping_seats_and_successors() {
    for workers in [1, 2, 8, 32] {
        let threads: Arc<Vec<OnceLock<std::thread::Thread>>> =
            Arc::new((0..workers).map(|_| OnceLock::new()).collect());
        let wake = threads.clone();
        let scan = Arc::new(Cursor::<_, _, Toy>::new(
            vec![vec![]; workers],
            move |i| wake[i].get().unwrap().unpark(),
            0,
            0..8191,
            1,
            0,
        ));
        assert_eq!(scan.stock(), 8191);
        std::thread::scope(|scope| {
            for seat in 0..workers {
                let mut worker = scan.seat().unwrap();
                let thread = &threads[seat];
                scope.spawn(move || {
                    thread.set(std::thread::current()).unwrap();
                    let mut seed = seat + 1;
                    loop {
                        match worker.run_io(
                            |op, r, s, _, _| {
                                seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
                                if seed % 3 == 0 {
                                    std::thread::yield_now()
                                }
                                s.extend(r.map(|i| i + op * 8191));
                                Ok(())
                            },
                            |op, push| {
                                if *op == 0 {
                                    push(1, 0..257, 3)
                                }
                            },
                        ) {
                            Poll::Pending => std::thread::park(),
                            Poll::Ready(Ok(true)) if seat == 1 => break,
                            Poll::Ready(Ok(true)) => (),
                            Poll::Ready(Ok(false)) => break,
                            _ => panic!(),
                        }
                    }
                });
            }
        });
        let mut all: Vec<_> = (0..workers).flat_map(|i| scan.drain(i)).collect();
        all.sort_unstable();
        assert_eq!(all, (0..8448).collect::<Vec<_>>());
    }
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn panic_ends_before_last() {
    let scan = Cursor::<_, _, Toy>::new(vec![()], |_| {}, (), 0..1, 1, 0);
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _ = scan.run(0, |_, _, _, _| panic!(), |_, _| unreachable!());
        }))
        .is_err()
    );
    assert_eq!(scan.end.load(Acquire), CANCELLED);
    assert_eq!(scan.live.load(Acquire), 0);
}

#[cfg(all(loom, feature = "loom"))]
mod models {
    use super::*;
    use loom::thread;
    use std::sync::atomic::AtomicUsize as Count;

    fn check(f: impl Fn() + Send + Sync + 'static) {
        let count = Arc::new(Count::new(0));
        let n = count.clone();
        loom::model(move || {
            n.fetch_add(1, Relaxed);
            f()
        });
        eprintln!("{} schedules", count.load(Relaxed));
        assert!(count.load(Relaxed) > 1);
    }

    fn park(result: Result<Charge, Waiter>) -> Option<Charge> {
        match result {
            Ok(charge) => Some(charge),
            Err(waiter) => {
                thread::yield_now();
                waiter.park();
                None
            }
        }
    }

    #[test]
    fn loom_a_refund_racing_the_other_heads_request() {
        check(|| {
            let bank = Memory::new(1);
            let first: Arc<dyn Fn() + Send + Sync> = Arc::new(|| {});
            let charge = bank.take(2, true, &first).unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            let called = calls.clone();
            let second: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
                called.fetch_add(1, Relaxed);
            });
            let t = thread::spawn(move || drop(charge));
            let got = park(bank.take(2, true, &second));
            t.join().unwrap();
            assert_eq!(usize::from(got.is_some()) + calls.load(Relaxed), 1);
            assert_eq!(bank.peak(), 2);
        })
    }

    #[test]
    fn loom_partial_repayment_leaves_the_waiter_armed_for_handoff() {
        check(|| {
            let bank = Memory::new(1);
            let first: Arc<dyn Fn() + Send + Sync> = Arc::new(|| {});
            let mut charge = bank.take(3, true, &first).unwrap();
            let refund = charge.split(1);
            let calls = Arc::new(AtomicUsize::new(0));
            let called = calls.clone();
            let second: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
                called.fetch_add(1, Relaxed);
            });
            let t = thread::spawn(move || drop(refund));
            assert!(park(bank.take(1, true, &second)).is_none());
            t.join().unwrap();
            assert_eq!(calls.load(Relaxed), 0);
            bank.handoff(&first);
            assert_eq!(calls.load(Relaxed), 1);
            assert!(park(bank.take(1, true, &second)).is_some());
        })
    }

    #[test]
    fn loom_an_ordinary_refund_cannot_miss_a_new_waiter() {
        check(|| {
            let bank = Memory::new(1);
            let calls = Arc::new(AtomicUsize::new(0));
            let called = calls.clone();
            let owner: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
                called.fetch_add(1, Relaxed);
            });
            let charge = bank.take(1, false, &owner).unwrap();
            let t = thread::spawn(move || drop(charge));
            let got = park(bank.take(1, false, &owner));
            t.join().unwrap();
            assert_eq!(usize::from(got.is_some()) + calls.load(Relaxed), 1);
            assert_eq!(bank.peak(), 1);
        })
    }

    #[test]
    fn loom_a_refund_reopens_admission() {
        check(|| {
            let bank = Memory::new(1);
            let calls = Arc::new(AtomicUsize::new(0));
            let called = calls.clone();
            let owner: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
                called.fetch_add(1, Relaxed);
            });
            let charge = bank.take(1, false, &owner).unwrap();
            let t = thread::spawn(move || drop(charge));
            let got = bank.available_or_wait(&owner);
            t.join().unwrap();
            assert_eq!(usize::from(got) + calls.load(Relaxed), 1);
            assert_eq!(bank.peak(), 1);
        })
    }

    #[test]
    fn loom_a_second_taker_cannot_hide_a_parking_waiter() {
        check(|| {
            let bank = Memory::new(3);
            let holder: Arc<dyn Fn() + Send + Sync> = Arc::new(|| {});
            let mut large = bank.take(3, false, &holder).unwrap();
            let small = large.split(1).unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            let called = calls.clone();
            let owner: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
                called.fetch_add(1, Relaxed);
            });
            let other = bank.clone();
            let taker = thread::spawn(move || {
                drop(park(other.take(1, false, &holder)));
            });
            drop(small);
            let other = bank.clone();
            let waiting = owner.clone();
            let waiter = thread::spawn(move || park(other.take(3, false, &waiting)));
            taker.join().unwrap();
            let got = waiter.join().unwrap();
            drop(large);
            assert_eq!(usize::from(got.is_some()) + calls.load(Relaxed), 1);
        })
    }

    #[test]
    fn loom_last_cover() {
        check(|| {
            let pages: Arc<[_]> = Arc::from([Arc::from([Slot::<()>::new(5..12)])]);
            let part = Partition::new(12);
            part.split(0..5).finish();
            let left = part.stretch(5..9, pages.clone());
            let right = part.stretch(9..12, pages);
            let done = Arc::new(AtomicUsize::new(0));
            let d = done.clone();
            let t = thread::spawn(move || {
                left.settle((), |_, r| {
                    d.fetch_add(r.len(), Relaxed);
                })
            });
            right.settle((), |_, r| {
                done.fetch_add(r.len(), Relaxed);
            });
            t.join().unwrap();
            assert_eq!(done.load(Acquire), 1);
        });
    }

    #[test]
    fn loom_landing_holds_end() {
        check(|| {
            let scan = Arc::new(Cursor::<_, _, Toy>::new(vec![()], |_| {}, 0, 0..1, 1, 1));
            let mut worker = scan.seat().unwrap();
            let input: Input<Arc<[u8]>, i32> = Arc::new(Slot::new(0..1));
            let target = input.clone();
            let n = Arc::new(AtomicUsize::new(0));
            let seen = n.clone();
            let t = thread::spawn(move || {
                seen.store(1, Relaxed);
                target.land(Arc::from([1]), Resume::landed);
            });
            let first = worker.run_io(
                |_, _, _, _, after| {
                    after.after(Some(1), 0, 0, &[((), input)], &mut vec![]);
                    Ok(())
                },
                |_, _| {},
            );
            assert!(matches!(first, Poll::Ready(Ok(true))));
            let mut run = || {
                worker.run_io(
                    |op, _, _, _, _| {
                        assert_eq!(*op, 1);
                        assert_eq!(n.load(Acquire), 1);
                        let strip = scan.partition().stretch::<(), (), ()>(0..1, Arc::default());
                        strip.settle((), |_, _| unreachable!());
                        strip.deliver();
                        Ok(())
                    },
                    |_, _| {},
                )
            };
            let second = run();
            assert!(!matches!(
                second,
                Poll::Ready(Ok(false)) | Poll::Ready(Err(_))
            ));
            t.join().unwrap();
            if second.is_pending() {
                assert!(matches!(run(), Poll::Ready(Ok(true))))
            }
            assert!(matches!(run(), Poll::Ready(Ok(false))));
        });
    }

    #[test]
    fn loom_cancel_finish() {
        check(|| {
            let scan = Arc::new(Cursor::<_, _, Toy>::new(vec![()], |_| {}, (), 0..1, 1, 0));
            let s = scan.clone();
            let t = thread::spawn(move || s.cancel());
            let _ = scan.run(0, |_, _, _, _| Ok(()), |_, _| {});
            t.join().unwrap();
            let end = scan.end.load(Acquire);
            assert!(matches!(end, DONE | CANCELLED));
            scan.fail(Failure::Format("late".into()));
            assert_eq!(scan.end.load(Acquire), end);
            assert_eq!(scan.failure().is_some(), end == CANCELLED);
        });
    }

    #[test]
    fn loom_two_takers() {
        check(|| {
            let scan = Arc::new(Cursor::<_, _, Toy>::new(vec![0, 0], |_| {}, (), 0..2, 1, 0));
            let seen = Arc::new(AtomicUsize::new(0));
            let run = |s: Arc<Cursor<(), i32, Toy>>, bits: Arc<AtomicUsize>, seat| {
                let _ = s.run(
                    seat,
                    |_, r, _, _| {
                        assert_eq!(bits.fetch_or(1 << r.start, Relaxed) & (1 << r.start), 0);
                        Ok(())
                    },
                    |_, _| assert_eq!(bits.swap(7, Relaxed), 3),
                );
            };
            let (s, b) = (scan.clone(), seen.clone());
            let t = thread::spawn(move || run(s, b, 1));
            run(scan.clone(), seen.clone(), 0);
            t.join().unwrap();
            if scan.end.load(Acquire) == 0 {
                run(scan.clone(), seen.clone(), 0)
            }
            assert_eq!(seen.load(Acquire), 7);
        });
    }

    #[test]
    fn loom_leaving_seat_passes_its_ring_on() {
        check(|| {
            let rung = Arc::new(AtomicUsize::new(0));
            let bells = rung.clone();
            let scan = Arc::new(Cursor::<_, _, Toy>::new(
                vec![(), ()],
                move |seat| {
                    bells.fetch_or(1 << seat, Relaxed);
                },
                (),
                0..1,
                1,
                0,
            ));
            let mut leaver = scan.seat().unwrap();
            let mut stayer = scan.seat().unwrap();
            let parent = scan.pop().unwrap();
            for w in [&mut leaver, &mut stayer] {
                assert!(w.run_io(|_, _, _, _, _| Ok(()), |_, _| {}).is_pending())
            }
            let s = scan.clone();
            let t = thread::spawn(move || s.finish(&parent, 1, |_, push| push((), 0..1, 1)));
            drop(leaver);
            t.join().unwrap();
            assert!(scan.available());
            assert_ne!(rung.load(Acquire) & 2, 0);
        });
    }

    /// A host learns how many reads it could have. What is wanted grows before, while or after it
    /// looks, and then it was told so or it is called.
    #[test]
    fn loom_ask_hears_of_every_rise() {
        check(|| {
            let wanted = Arc::new(AtomicUsize::new(0));
            let called = Arc::new(AtomicUsize::new(0));
            let bell = called.clone();
            let ask = Arc::new(Ask::new(move || {
                bell.fetch_add(1, Relaxed);
            }));
            assert_eq!(ask.arm(|| 0), 0);
            let threads: Vec<_> = (0..2)
                .map(|_| {
                    let (ask, wanted) = (ask.clone(), wanted.clone());
                    thread::spawn(move || {
                        wanted.fetch_add(1, Relaxed);
                        ask.changed(|| wanted.load(Relaxed));
                    })
                })
                .collect();
            let seen = called.load(Relaxed);
            let told = ask.arm(|| wanted.load(Relaxed));
            for t in threads {
                t.join().unwrap()
            }
            assert!(
                told == 2 || called.load(Relaxed) > seen,
                "told {told} of 2 and never called"
            );
        });
    }

    // The last subscription of a turn makes a queued read urgent. A
    // concurrent pull either sees it under history or registers refusal
    // before the single end-of-turn promotion crosses the same lock.
    #[test]
    fn loom_subscription_before_retry() {
        check(|| {
            let history = Arc::new(loom::sync::Mutex::new(()));
            let urgent = Arc::new(AtomicUsize::new(0));
            let blocked = Arc::new(AtomicUsize::new(0));
            let calls = Arc::new(AtomicUsize::new(0));
            let bell = calls.clone();
            let ask = Arc::new(Ask::new(move || {
                bell.fetch_add(1, Relaxed);
            }));
            let pull = {
                let (h, u, b, a) = (
                    history.clone(),
                    urgent.clone(),
                    blocked.clone(),
                    ask.clone(),
                );
                thread::spawn(move || {
                    {
                        let _lock = h.lock().unwrap();
                        if u.load(Acquire) == 1 {
                            return true;
                        }
                        b.store(1, std::sync::atomic::Ordering::Release);
                    }
                    a.arm(|| 1 - b.load(Acquire)) > 0
                })
            };
            urgent.store(1, std::sync::atomic::Ordering::Release);
            drop(history.lock().unwrap());
            if blocked.swap(0, AcqRel) == 1 {
                ask.changed(|| 1 - blocked.load(Acquire))
            }
            assert!(pull.join().unwrap() || calls.load(Acquire) > 0);
        });
    }

    // Both polls have armed. One is still inside its final admission
    // check while a reader consumes the last want without a flight.
    // A nudge can hit that same seat. Its owner may leave after the poll.
    #[test]
    fn loom_last_pull_during_a_departing_poll() {
        check(|| {
            let rings = Arc::new(AtomicUsize::new(0));
            let seen = rings.clone();
            let scan = Arc::new(Cursor::<_, _, Toy>::new(
                vec![(), ()],
                move |i| {
                    seen.fetch_or(1 << i, Relaxed);
                },
                (),
                0..1,
                1,
                0,
            ));
            let _parent = scan.pop().unwrap();
            let mut leaver = scan.seat().unwrap();
            let mut waiter = scan.seat().unwrap();
            for seat in [&mut leaver, &mut waiter] {
                assert!(seat.run_io(|_, _, _, _, _| Ok(()), |_, _| {}).is_pending());
            }
            let gate = Arc::new(loom::sync::Mutex::new(true));
            let eligible = Arc::new(AtomicUsize::new(0));
            let reader = {
                let (g, e, s) = (gate.clone(), eligible.clone(), scan.clone());
                thread::spawn(move || {
                    e.store(1, std::sync::atomic::Ordering::Release);
                    if *g.lock().unwrap() {
                        s.nudge();
                    }
                })
            };
            *gate.lock().unwrap() = false;
            let took = eligible.load(Acquire) != 0;
            if !took {
                *gate.lock().unwrap() = true;
                if eligible.load(Acquire) != 0 {
                    scan.nudge();
                }
            }
            drop(leaver);
            reader.join().unwrap();
            assert!(took || rings.load(Acquire) & (1 << waiter.id()) != 0);
        });
    }

    /// A previous count is stale. Between finding no read and going to sleep
    /// we must either see the new want or have a wake pending.
    #[test]
    fn loom_none_subscribes_before_the_last_look() {
        check(|| {
            let wanted = Arc::new(AtomicUsize::new(0));
            let called = Arc::new(AtomicUsize::new(0));
            let bell = called.clone();
            let ask = Arc::new(Ask::new(move || bell.store(1, Relaxed)));
            assert_eq!(ask.arm(|| 1), 1);
            let (writer, queue) = (ask.clone(), wanted.clone());
            let t = thread::spawn(move || {
                queue.store(1, Relaxed);
                writer.changed(|| queue.load(Relaxed));
            });
            let none = ask.arm(|| wanted.load(Relaxed)) == 0;
            t.join().unwrap();
            if none {
                assert_eq!(called.load(Relaxed), 1)
            }
        });
    }

    /// Two askers were told of one read. One of them takes it, and it comes back unread.
    #[test]
    fn loom_a_read_that_comes_back_calls_who_was_told_none() {
        check(|| {
            let wanted = Arc::new(AtomicUsize::new(1));
            let called = Arc::new(AtomicUsize::new(0));
            let bell = called.clone();
            let ask = Arc::new(Ask::new(move || {
                bell.fetch_add(1, Relaxed);
            }));
            let (a, w) = (ask.clone(), wanted.clone());
            let t = thread::spawn(move || {
                if w.fetch_update(AcqRel, Acquire, |n| n.checked_sub(1))
                    .is_err()
                {
                    return false;
                }
                w.fetch_add(1, Relaxed);
                a.changed(|| w.load(Relaxed));
                true
            });
            let told = ask.arm(|| wanted.load(Relaxed));
            t.join().unwrap();
            assert!(told == 1 || called.load(Relaxed) == 1);
        });
    }

    // The only awake driver can take the first prefix and never come back.
    // A peer either gets the suffix or hears the ring for it.
    #[test]
    fn loom_suffix_handoff() {
        check(|| {
            let heard = Arc::new(AtomicUsize::new(0));
            let bell = heard.clone();
            let scan = Arc::new(Cursor::<_, _, Toy>::new(
                vec![(), ()],
                move |i| {
                    bell.fetch_or(1 << i, Relaxed);
                },
                (),
                0..2,
                1,
                0,
            ));
            let peer = scan.clone();
            let t = thread::spawn(move || peer.run(1, |_, _, _, _| Ok(()), |_, _| {}).is_pending());
            let _ = scan.run(0, |_, _, _, _| Ok(()), |_, _| {});
            if t.join().unwrap() {
                assert!(scan.available());
                assert_ne!(heard.load(Acquire) & 2, 0);
            }
        });
    }

    // A host with a shared bell may keep the first sleeper forever. A
    // second seat taking work must not clear that sleeper's registration.
    #[test]
    fn loom_shared_bell_survives_another_take() {
        check(|| {
            let heard = Arc::new(AtomicUsize::new(0));
            let bell = heard.clone();
            let scan = Arc::new(
                Cursor::<_, _, Toy>::new(
                    vec![(), ()],
                    move |_| {
                        bell.fetch_add(1, Relaxed);
                    },
                    (),
                    0..1,
                    1,
                    0,
                )
                .shared_bell(),
            );
            let run = scan.pop().unwrap();
            let peer = scan.clone();
            let t = thread::spawn(move || peer.run(1, |_, _, _, _| Ok(()), |_, _| {}).is_pending());
            scan.finish(&run, 1, |_, push| push((), 0..1, 1));
            let _ = scan.run(0, |_, _, _, _| Ok(()), |_, push| push((), 0..1, 1));
            if t.join().unwrap() {
                assert!(heard.load(Acquire) > 0);
            }
        });
    }

    // Delivery and admission can become possible without a FIFO push.
    // A producer leaving after a nudge must either reach the armed
    // peer or publish the change to its final check before sleeping.
    #[test]
    fn loom_nudge_without_a_run() {
        for shared in [false, true] {
            check(move || {
                let bell = Arc::new(AtomicUsize::new(0));
                let b = bell.clone();
                let scan = Cursor::<_, _, Toy>::new(
                    vec![(), ()],
                    move |_| {
                        b.store(1, Relaxed);
                    },
                    (),
                    0..1,
                    1,
                    0,
                );
                let scan = Arc::new(if shared { scan.shared_bell() } else { scan });
                let _parent = scan.pop().unwrap();
                let ready = Arc::new(AtomicUsize::new(0));
                let (producer, output) = (scan.clone(), ready.clone());
                let t = thread::spawn(move || {
                    output.store(1, std::sync::atomic::Ordering::Release);
                    producer.nudge();
                });
                let sleep = ready.load(Acquire) == 0
                    && scan.run(1, |_, _, _, _| Ok(()), |_, _| {}).is_pending()
                    && ready.load(Acquire) == 0;
                t.join().unwrap();
                assert!(!sleep || bell.load(Acquire) == 1);
            });
        }
    }

    #[test]
    fn loom_sleep_publish() {
        check(|| {
            let bell = Arc::new(AtomicUsize::new(0));
            let b = bell.clone();
            let scan = Arc::new(Cursor::<_, _, Toy>::new(
                vec![()],
                move |_| {
                    b.store(1, Relaxed);
                },
                (),
                0..1,
                1,
                0,
            ));
            let parent = scan.pop().unwrap();
            let s = scan.clone();
            let t = thread::spawn(move || s.finish(&parent, 1, |_, push| push((), 0..1, 1)));
            let poll = scan.run(0, |_, _, _, _| Ok(()), |_, _| {});
            t.join().unwrap();
            assert!(poll.is_ready() || bell.load(Acquire) == 1);
        });
    }
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn missing_rows_and_failed_take_are_terminal() {
    for fail in [false, true] {
        let scan = Arc::new(Cursor::<_, _, Toy>::new(
            vec![(); 129],
            |_| {},
            (),
            0..1,
            1,
            43,
        ));
        let mut workers: Vec<_> = (0..129).map(|_| scan.seat().unwrap()).collect();
        assert!(scan.seat().is_none());
        let _ = workers[128].run_io(
            |_, _, _, _, _| if fail { Err("bad page".into()) } else { Ok(()) },
            |_, _| {},
        );
        for w in &mut workers {
            match w.run_io(|_, _, _, _, _| unreachable!(), |_, _| {}) {
                Poll::Ready(Err(Failure::Lost(r))) if !fail => assert_eq!(r, 0..43),
                Poll::Ready(Err(Failure::Format(s))) if fail => assert_eq!(s, "bad page"),
                _ => panic!("lost terminal cause"),
            }
        }
    }
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn abandoned_delivery_refunds_the_memory() {
    let bank = Memory::new(100);
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let _refund = bank
            .take(
                100,
                false,
                &(Arc::new(|| {}) as Arc<dyn Fn() + Send + Sync>),
            )
            .unwrap();
        assert_eq!(bank.drawn(), 100);
        panic!("failed handoff")
    }));
    assert_eq!(bank.drawn(), 0);
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn a_prefetch_cannot_swallow_the_only_maker() {
    let scan = Arc::new(Cursor::<_, _, Toy>::new(vec![()], |_| {}, 0, 0..1, 1, 0));
    let mut worker = scan.seat().unwrap();
    let input = Arc::new(Slot::new(0..1));
    let mut makers = vec![];
    let result = worker.run_io(
        |_, _, _, _, after| {
            let args = [((), input.clone())];
            after.after(None, 0, 0, &args, &mut makers);
            after.after(Some(1), 0, 0, &args, &mut makers);
            Ok(())
        },
        |_, _| {},
    );
    assert!(matches!(result, Poll::Ready(Ok(true))));
    assert_eq!(makers.len(), 1);
    makers
        .pop()
        .unwrap()
        .1
        .land(Arc::<[u8]>::from([7]), Resume::landed);
    let resumed = worker.run_io(
        |op, _, _, _, _| {
            assert_eq!(*op, 1);
            Ok(())
        },
        |_, _| {},
    );
    assert!(matches!(resumed, Poll::Ready(Ok(true))));
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn sampling_a_joinable_batch_cannot_consume_a_miss_wake() {
    let rings = Arc::new(AtomicUsize::new(0));
    let seen = rings.clone();
    let ask = Ask::new(move || {
        seen.fetch_add(1, Relaxed);
    });
    assert_eq!(ask.arm(|| 0), 0);
    // A second host samples adjacent spans between their insertion and notification.
    // It has neither taken a read nor promised to start any calls.
    assert_eq!(ask.arm(|| 65), 65);
    ask.changed(|| 65);
    assert_eq!(rings.load(Relaxed), 1);
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn replaying_the_first_half_cannot_credit_the_second() {
    let scan = Arc::new(Cursor::<_, _, Toy>::new(vec![()], |_| {}, 0, 0..1, 1, 8));
    let mut worker = scan.seat().unwrap();
    let pages: Arc<[_]> = Arc::from([Arc::from([Slot::<()>::new(0..8)])]);
    let turn = worker.run_io(
        |_, _, _, _, _| {
            let first = scan.partition().stretch(0..4, pages.clone());
            first.settle((), |_, _| panic!("page still has four uncovered rows"));
            first.deliver();
            assert!(
                catch_unwind(AssertUnwindSafe(|| scan
                    .partition()
                    .stretch::<(), _, _>(0..4, pages)))
                .is_err()
            );
            Ok(())
        },
        |_, _| {},
    );
    assert!(matches!(turn,Poll::Ready(Err(Failure::Lost(rows))) if rows==(0..4)));
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn one_landing_followed_by_one_successor() {
    for seats in [1, 8, 32, 64, 128] {
        let calls = Arc::new(AtomicUsize::new(0));
        let bells = calls.clone();
        let scan = Arc::new(Cursor::<_, _, Toy>::new(
            vec![(); seats],
            move |_| {
                bells.fetch_add(1, Relaxed);
            },
            0,
            0..1,
            1,
            0,
        ));
        let mut workers: Vec<_> = (0..seats).map(|_| scan.seat().unwrap()).collect();
        let input = Arc::new(Slot::new(0..1));
        assert!(
            workers[0]
                .run_io(
                    |_, _, _, _, after| {
                        after.after(Some(1), 0, 0, &[((), input.clone())], &mut vec![]);
                        Ok(())
                    },
                    |_, _| {}
                )
                .is_ready()
        );
        for worker in &mut workers {
            assert!(
                worker
                    .run_io(|_, _, _, _, _| unreachable!(), |_, _| {})
                    .is_pending()
            );
        }
        input.land(Arc::<[u8]>::from([0]), Resume::landed);
        assert_eq!(calls.swap(0, Relaxed), 1);
        assert!(
            workers[0]
                .run_io(|_, _, _, _, _| Ok(()), |_, push| push(2, 0..1, 1))
                .is_ready()
        );
        assert_eq!(calls.load(Relaxed), usize::from(seats > 1));
    }
}
