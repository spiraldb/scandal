//! Compare the incremental index to a full scan and sort after every edit.
use super::{Eligibility, ObjectId, PREFIX, Pass, Ready};

#[test]
fn order_tracks_parking_promotion_and_independent_passes() {
    const N: usize = 41;
    let ready = Ready::default();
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
        let key = |slot: usize| (ObjectId((slot / 4) as u32), slot % 4);
        ready.update(key(i), &mut positions[i], next, attempted);
        model[i] = next.map(|class| (class, age));

        let mut ranked = Vec::new();
        let mut count = 0;
        for (slot, state) in model.iter().enumerate() {
            if let Some((class, [p, o])) = *state {
                if class == Eligibility::Pioneer {
                    ranked.push((Pass::Pioneer, p, key(slot)));
                }
                if class != Eligibility::Parked {
                    count += 1;
                    ranked.push((Pass::Ordinary, o, key(slot)));
                }
            }
        }
        ranked.sort_unstable();
        assert_eq!(ready.len(), count);
        assert_eq!(
            ready.directory.lock().seeded,
            model.iter().flatten().count()
        );
        assert!(
            ready
                .candidates()
                .map(|(p, k, _)| (p, k))
                .eq(ranked.into_iter().map(|(pass, _, key)| (pass, key)))
        );
    }
}

#[test]
fn a_competing_session_cannot_hide_a_sibling_or_extend_a_drain_indefinitely() {
    let ready = Ready::default();
    let mut positions = [None; PREFIX * 3];
    let key = |i: usize| (ObjectId(i as u32), 0);
    for (i, position) in positions.iter_mut().enumerate() {
        ready.update(key(i), position, Some(Eligibility::Ordinary), None);
    }
    let mut drain = ready.candidates().map(|(p, k, _)| (p, k));
    // A peer prices and restores both an already visited stripe and one
    // outside the initial snapshot. Each must still be visited exactly once.
    let mut seen = vec![drain.next().unwrap()];
    for i in [0, PREFIX + 1] {
        ready.update(
            key(i),
            &mut positions[i],
            Some(Eligibility::Ordinary),
            Some(Pass::Ordinary),
        );
    }
    for (pass, stripe) in drain {
        seen.push((pass, stripe));
        assert!(seen.len() <= positions.len());
        ready.update(
            stripe,
            &mut positions[stripe.0.0 as usize],
            Some(Eligibility::Ordinary),
            Some(pass),
        );
    }
    seen.sort_unstable();
    assert!(
        seen.into_iter()
            .eq((0..positions.len()).map(|i| (Pass::Ordinary, key(i))))
    );
}

#[test]
fn arrivals_and_new_pioneers_wait_for_the_next_turn() {
    let ready = Ready::default();
    for size in [PREFIX, PREFIX + 1, PREFIX * 3] {
        let key = |i: usize| (ObjectId(i as u32), 0);
        let mut positions = vec![None; size + 1];
        for (i, position) in positions[..size].iter_mut().enumerate() {
            ready.update(key(i), position, Some(Eligibility::Ordinary), None);
        }
        let mut drain = ready.candidates();
        let (pass, stripe, _) = drain.next().unwrap();
        assert_eq!((pass, stripe), (Pass::Ordinary, key(0)));
        ready.update(
            key(size),
            &mut positions[size],
            Some(Eligibility::Pioneer),
            None,
        );
        ready.update(
            key(size - 1),
            &mut positions[size - 1],
            Some(Eligibility::Pioneer),
            None,
        );
        for i in [1, PREFIX].into_iter().filter(|&i| i + 1 < size) {
            ready.update(key(i), &mut positions[i], None, None);
            ready.update(key(i), &mut positions[i], Some(Eligibility::Ordinary), None);
        }
        let claimed = drain.filter_map(|(pass, stripe, id)| {
            positions[stripe.0.0 as usize]
                .filter(|p| p.contains(pass, id))
                .map(|_| (pass, stripe))
        });
        assert!(
            claimed.eq((1..size)
                .filter(|&i| i != 1 && (i != PREFIX || size == PREFIX + 1))
                .map(|i| (Pass::Ordinary, key(i))))
        );
        assert_eq!(
            ready
                .candidates()
                .filter(|(p, _, _)| *p == Pass::Pioneer)
                .count(),
            2
        );
        for (i, position) in positions.iter_mut().enumerate() {
            ready.update(key(i), position, None, None);
        }
    }
}
