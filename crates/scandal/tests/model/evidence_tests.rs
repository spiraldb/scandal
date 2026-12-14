//! Fixed witnesses that force interactions the random schedules may skip.
use super::host::Action;
use super::{Direction, Kind, Lookup, Materialization, Predicate, Row, generate};
use crate::{checked, witness};

#[test]
fn index_answers_cross_resident_cuts_shared_payloads_and_deletes() {
    let mut c = witness();
    c.rows = (0..24)
        .map(|i| Row {
            score: (i % 7 != 0).then_some(i % 6),
            payload: (i % 5 != 0).then_some(i - 10),
        })
        .collect();
    c.predicate = Predicate::And(
        Box::new(Predicate::Less(4)),
        Box::new(Predicate::PayloadLess(10)),
    );
    c.deletes = vec![2, 9, 15];
    c.layout.partitions = vec![10];
    c.layout.zones = vec![1, 4, 8, 11, 16, 19, 21];
    c.layout.scores = vec![3, 6, 13, 19];
    c.layout.payloads = vec![2, 7, 15, 22];
    c.layout.evidence = true;
    c.workers = 2;
    c.reads = 2;
    c.schedule.newest_first = true;
    c.schedule.offload = true;
    for lookup in [
        Lookup::Absent,
        Lookup::Decline,
        Lookup::Candidates,
        Lookup::Exact,
    ] {
        c.layout.lookup = lookup;
        let r = checked(&c);
        r.strict().expect("scope replay");
        let probes = r.events.iter().flat_map(|e| &e.probes).collect::<Vec<_>>();
        if lookup == Lookup::Absent {
            assert!(probes.is_empty());
            continue;
        }
        assert!(probes.iter().all(|p| p.answer == lookup));
        assert!(
            probes.iter().any(|p| p.partition.start == 10),
            "{lookup:?}: {probes:?}"
        );
        let mut altered = r;
        altered
            .events
            .iter_mut()
            .find(|e| !e.probes.is_empty())
            .expect("probed")
            .probes
            .clear();
        assert_eq!(
            altered.strict().expect_err("missing proof").kind,
            Kind::Divergence
        );
    }
}

#[test]
fn suspended_generation_change_precedes_output_across_worker_replacement() {
    for dictionary in [true, false] {
        for direction in [Direction::Forward, Direction::Reverse, Direction::Unordered] {
            let mut c = witness();
            c.layout.dictionary = dictionary;
            for row in c.rows.iter_mut().step_by(2) {
                row.score = Some(8);
            }
            c.layout.materialization = Materialization::Late;
            c.layout.partitions = vec![3];
            c.layout.evidence = true;
            c.layout.zones = vec![2, 5];
            c.layout.lookup = Lookup::Candidates;
            c.deletes = vec![2];
            c.schedule.tighten = Some(4);
            c.schedule.offload = true;
            c.schedule.handoff = true;
            c.limit = Some(2);
            c.direction = direction;
            let mut r = checked(&c);
            let seen = r.interactions();
            assert!(
                seen.tightened_during_read && seen.replaced && seen.probed,
                "{seen:?}"
            );
            r.strict().expect("dynamic replay");
            let update = r
                .events
                .iter_mut()
                .find(|e| matches!(e.action, Action::Tighten(_)))
                .expect("update");
            update.action = Action::Tighten(3);
            assert_eq!(
                r.strict().expect_err("wrong generation").kind,
                Kind::Divergence
            );
        }
    }
}

#[test]
fn generated_index_and_full_decode_share_scalar_truth() {
    for seed in 0..16 {
        let mut c = generate::case(seed);
        c.predicate = Predicate::And(
            Box::new(Predicate::Less(4)),
            Box::new(Predicate::PayloadLess(1)),
        );
        let mut plain = c.clone();
        plain.layout = Default::default();
        checked(&plain);
        for lookup in [
            Lookup::Absent,
            Lookup::Decline,
            Lookup::Candidates,
            Lookup::Exact,
        ] {
            c.layout.lookup = lookup;
            checked(&c);
        }
    }
}

#[test]
fn strict_replay_compares_the_actual_unordered_subset() {
    let mut case = witness();
    case.direction = Direction::Unordered;
    case.limit = Some(1);
    let mut record = checked(&case);
    let row = record
        .events
        .iter_mut()
        .flat_map(|e| &mut e.published)
        .next()
        .expect("output");
    // Another eligible ordinal would pass the unordered answer contract.
    row.ordinal = Some((row.ordinal.expect("ordinal") + 1) % 8);
    assert_eq!(
        record.strict().expect_err("different valid subset").kind,
        Kind::Divergence
    );
}
