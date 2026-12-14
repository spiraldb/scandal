//! Fixed witnesses that force interactions the random schedules may skip.
use super::host::Action;
use super::{Column, Direction, Kind, Lookup, Materialization, Node, Op, Predicate, Type, Value};
use crate::{checked, named::witness};

#[test]
fn index_answers_cross_resident_cuts_shared_payloads_and_deletes() {
    let mut c = witness();
    c.columns = vec![
        Column {
            ty: Type::I32,
            values: (0..24)
                .map(|i| (i % 7 != 0).then_some(Value::I32(i % 6)))
                .collect(),
        },
        Column {
            ty: Type::I32,
            values: (0..24)
                .map(|i| (i % 5 != 0).then_some(Value::I32(i - 10)))
                .collect(),
        },
    ];
    c.predicate = Predicate::And(
        Box::new(Predicate::Cmp(0, Op::Lt, Value::I32(4))),
        Box::new(Predicate::Cmp(1, Op::Lt, Value::I32(10))),
    );
    let partition = |rows, zones, scores, payloads| Node::Zoned {
        zones,
        child: Box::new(Node::Columns {
            rows,
            cuts: vec![vec![], scores, payloads],
            dict: vec![],
        }),
    };
    c.plan = Node::Deleted {
        rows: vec![2, 9, 15],
        child: Box::new(Node::Partitions(vec![
            partition(10, vec![1, 4, 8], vec![3, 6], vec![2, 7]),
            partition(14, vec![1, 6, 9, 11], vec![3, 9], vec![5, 12]),
        ])),
    };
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
        c.lookup = lookup;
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
            for score in c.columns[0].values.iter_mut().step_by(2) {
                *score = Some(Value::I32(8));
            }
            c.materialization = Materialization::Late;
            let partition = |rows| Node::Zoned {
                zones: vec![2],
                child: Box::new(Node::Columns {
                    rows,
                    cuts: vec![],
                    dict: vec![false, dictionary],
                }),
            };
            c.plan = Node::Deleted {
                rows: vec![2],
                child: Box::new(Node::Partitions(vec![partition(3), partition(5)])),
            };
            c.lookup = Lookup::Candidates;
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
        let mut c = witness();
        c.columns[0].values = (0..8)
            .map(|i| Some(Value::I32((i * seed + 3) % 9)))
            .collect();
        c.columns[1].values = (0..8).map(|i| Some(Value::I32((i + seed) % 3))).collect();
        c.predicate = Predicate::And(
            Box::new(Predicate::Cmp(0, Op::Lt, Value::I32(4))),
            Box::new(Predicate::Cmp(1, Op::Lt, Value::I32(1))),
        );
        checked(&c);
        c.plan = Node::Partitions(vec![Node::leaf(3), Node::leaf(5)]);
        for lookup in [
            Lookup::Absent,
            Lookup::Decline,
            Lookup::Candidates,
            Lookup::Exact,
        ] {
            c.lookup = lookup;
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
