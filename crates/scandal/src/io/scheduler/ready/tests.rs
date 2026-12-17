//! Compare the incremental index to a full scan and sort after every edit.
use super::{Eligibility, ObjectId, PREFIX, Pass, ReadyStripes};

#[test]
fn order_tracks_parking_promotion_and_independent_passes() {
    const N: usize = 41;
    let ready_stripes = ReadyStripes::default();
    let mut positions = [None; N];
    let mut model = [None; N];
    let mut clock = 0;
    let mut rng = 173_u64;
    for _ in 0..4096 {
        rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
        let i = ((rng >> 32) as usize) % N;
        let next = match rng % 5 {
            0 => None,
            1 => Some(Eligibility::Parked),
            2 => Some(Eligibility::Pioneer),
            _ => Some(Eligibility::Ordinary),
        };
        let mut age = [clock; 2];
        let mut attempted = None;
        if let Some((class, previous)) = model[i] {
            age = previous;
            attempted = match class {
                Eligibility::Pioneer if rng & 8 != 0 => Some(Pass::Pioneer),
                Eligibility::Ordinary | Eligibility::Pioneer if rng & 16 != 0 => {
                    Some(Pass::Ordinary)
                }
                _ => None,
            };
            if let Some(pass) = attempted {
                clock += 1;
                age[pass as usize] = clock;
            }
        }
        let stripe_key = |slot: usize| (ObjectId((slot / 4) as u32), slot % 4);
        ready_stripes.update(stripe_key(i), &mut positions[i], next, attempted);
        model[i] = next.map(|class| (class, age));

        let mut ranked = Vec::new();
        let mut count = 0;
        for (slot, state) in model.iter().enumerate() {
            if let Some((class, [p, o])) = *state {
                if class == Eligibility::Pioneer {
                    ranked.push((Pass::Pioneer, p, stripe_key(slot)));
                }
                if class != Eligibility::Parked {
                    count += 1;
                    ranked.push((Pass::Ordinary, o, stripe_key(slot)));
                }
            }
        }
        ranked.sort_unstable();
        assert_eq!(ready_stripes.len(), count);
        assert_eq!(
            ready_stripes.schedule.lock().seeded,
            model.iter().flatten().count()
        );
        assert!(
            ready_stripes.candidates().map(|(p, k, _)| (p, k)).eq(ranked
                .into_iter()
                .map(|(pass, _, stripe_key)| (pass, stripe_key)))
        );
    }
}

#[test]
fn a_competing_session_cannot_hide_a_sibling_or_extend_a_drain_indefinitely() {
    let ready_stripes = ReadyStripes::default();
    let mut positions = [None; PREFIX * 3];
    let stripe_key = |i: usize| (ObjectId(i as u32), 0);
    for (i, position) in positions.iter_mut().enumerate() {
        ready_stripes.update(stripe_key(i), position, Some(Eligibility::Ordinary), None);
    }
    let mut drain = ready_stripes.candidates().map(|(p, k, _)| (p, k));
    // A peer prices and restores both an already visited stripe and one
    // outside the initial snapshot. Each must still be visited exactly once.
    let mut seen = vec![drain.next().unwrap()];
    for i in [0, PREFIX + 1] {
        ready_stripes.update(
            stripe_key(i),
            &mut positions[i],
            Some(Eligibility::Ordinary),
            Some(Pass::Ordinary),
        );
    }
    for (pass, stripe) in drain {
        seen.push((pass, stripe));
        assert!(seen.len() <= positions.len());
        ready_stripes.update(
            stripe,
            &mut positions[stripe.0.0 as usize],
            Some(Eligibility::Ordinary),
            Some(pass),
        );
    }
    seen.sort_unstable();
    assert!(
        seen.into_iter()
            .eq((0..positions.len()).map(|i| (Pass::Ordinary, stripe_key(i))))
    );
}

#[test]
fn arrivals_and_new_pioneers_wait_for_the_next_turn() {
    let ready_stripes = ReadyStripes::default();
    for size in [PREFIX, PREFIX + 1, PREFIX * 3] {
        let stripe_key = |i: usize| (ObjectId(i as u32), 0);
        let mut positions = vec![None; size + 1];
        for (i, position) in positions[..size].iter_mut().enumerate() {
            ready_stripes.update(stripe_key(i), position, Some(Eligibility::Ordinary), None);
        }
        let mut drain = ready_stripes.candidates();
        let (pass, stripe, _) = drain.next().unwrap();
        assert_eq!((pass, stripe), (Pass::Ordinary, stripe_key(0)));
        ready_stripes.update(
            stripe_key(size),
            &mut positions[size],
            Some(Eligibility::Pioneer),
            None,
        );
        ready_stripes.update(
            stripe_key(size - 1),
            &mut positions[size - 1],
            Some(Eligibility::Pioneer),
            None,
        );
        for i in [1, PREFIX].into_iter().filter(|&i| i + 1 < size) {
            ready_stripes.update(stripe_key(i), &mut positions[i], None, None);
            ready_stripes.update(
                stripe_key(i),
                &mut positions[i],
                Some(Eligibility::Ordinary),
                None,
            );
        }
        let claimed = drain.filter_map(|(pass, stripe, id)| {
            positions[stripe.0.0 as usize]
                .filter(|p| p.contains(pass, id))
                .map(|_| (pass, stripe))
        });
        assert!(
            claimed.eq((1..size)
                .filter(|&i| i != 1 && (i != PREFIX || size == PREFIX + 1))
                .map(|i| (Pass::Ordinary, stripe_key(i))))
        );
        assert_eq!(
            ready_stripes
                .candidates()
                .filter(|(p, _, _)| *p == Pass::Pioneer)
                .count(),
            2
        );
        for (i, position) in positions.iter_mut().enumerate() {
            ready_stripes.update(stripe_key(i), position, None, None);
        }
    }
}

#[test]
fn interactive_priority_dispatches_ahead_of_background_and_upgrades() {
    use crate::io::QueryPriority;
    let ready_stripes = ReadyStripes::default();
    let mut pos_bg = None;
    let mut pos_interactive = None;

    ready_stripes.update_with_priority(
        (ObjectId(1), 1),
        &mut pos_bg,
        Some(Eligibility::Ordinary),
        None,
        QueryPriority::Background,
    );
    ready_stripes.update_with_priority(
        (ObjectId(1), 2),
        &mut pos_interactive,
        Some(Eligibility::Ordinary),
        None,
        QueryPriority::Interactive,
    );

    let order: Vec<_> = ready_stripes.candidates().map(|(_, k, _)| k.1).collect();
    assert_eq!(order, vec![2, 1]);

    // Upgrading stripe 1 from Background to Interactive updates its priority.
    ready_stripes.update_with_priority(
        (ObjectId(1), 1),
        &mut pos_bg,
        Some(Eligibility::Ordinary),
        None,
        QueryPriority::Interactive,
    );
    assert_eq!(
        pos_bg.map(|p| p.priority[Pass::Ordinary as usize]),
        Some(QueryPriority::Interactive)
    );
}

#[test]
fn adaptive_concurrency_observe_throttle_reduces_limit() {
    let scheduler = crate::io::IoScheduler::new(crate::io::IoLimits::new(0, 16), None)
        .with_adaptive_concurrency(2);
    assert_eq!(scheduler.effective_concurrency(), 8);
    scheduler.observe_throttle_ns(ObjectId(1), 100_000_000);
    assert_eq!(scheduler.effective_concurrency(), 4);
}
