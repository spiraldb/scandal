use super::*;

const RESOURCES: Resources = Resources {
    share: 1 << 21,
    headroom: 1 << 21,
    file_slots: 4,
};
const QUERY: RegionDemand = RegionDemand {
    prefix: false,
    limited: false,
    feedback: Feedback::None,
    ordered_reduction: false,
};

fn pending(bytes: usize) -> Pipeline {
    Pipeline {
        work: DequeSummary {
            pending_count: 1,
            pending_bytes: bytes,
            ..Default::default()
        },
        ..Default::default()
    }
}

#[test]
fn first_ready_can_progress_under_memory_pressure_without_another_open() {
    let mut scheduler = RunScheduler::default();
    let opening = Pipeline {
        opening: 1,
        metadata: 1,
        ..pending(MIN_PENDING_BYTES)
    };
    let turn = scheduler.begin(opening);
    let choice = scheduler
        .choose(
            &turn,
            opening,
            QUERY,
            Resources {
                share: 0,
                headroom: 0,
                file_slots: 1,
            },
            || panic!("priced payload during footer"),
        )
        .unwrap();
    assert!(!choice.allow_file);
    assert_eq!(choice.purpose(ReadyRegion), Ok(FirstReady));
    scheduler.coalesce_bytes = Some(1 << 21);
    let choice = scheduler
        .choose(&turn, pending(1 << 16), QUERY, RESOURCES, || false)
        .unwrap();
    assert_eq!(choice.purpose(Partition), Ok(Overlap));
}

#[test]
fn feedback_only_holds_work_it_can_eliminate() {
    for (feedback, partition, discovery) in [
        (Feedback::None, Ok(Overlap), Overlap),
        (Feedback::Predicate, Ok(Overlap), Metadata),
        (
            Feedback::Revisit,
            Err(AdmissionStop::AwaitFeedback),
            Metadata,
        ),
    ] {
        let mut scheduler = RunScheduler {
            coalesce_bytes: Some(1 << 20),
            ..Default::default()
        };
        for bytes in [(1 << 14) - 1, 1 << 14, 1 << 16] {
            let pipeline = pending(bytes);
            let turn = scheduler.begin(pipeline);
            let admission = scheduler
                .choose(
                    &turn,
                    pipeline,
                    RegionDemand { feedback, ..QUERY },
                    RESOURCES,
                    || false,
                )
                .unwrap();
            assert_eq!(
                admission
                    .admits(RegionStep::Rows)
                    .and_then(|()| admission.purpose(Partition)),
                partition
            );
            assert_eq!(
                admission.admits(RegionStep::Recheck).is_ok(),
                feedback == Feedback::None
            );
            assert_eq!(admission.purpose(Discovery), Ok(discovery));
        }
    }
}

#[test]
fn repolling_cannot_reset_fair_share() {
    let mut scheduler = RunScheduler::default();
    let mut pipeline = pending(4096);
    pipeline.work.pending_count = 2;
    for _ in 0..4 {
        let turn = scheduler.begin(pipeline);
        assert!(turn.local_share_used(100, 2, true));
        assert!(!turn.local_share_used(100, 2, false));
    }
}

#[test]
fn a_footer_claim_can_reorder_contributions_even_before_payload_admission() {
    let mut scheduler = RunScheduler::default();
    let demand = RegionDemand {
        ordered_reduction: true,
        ..QUERY
    };
    for pipeline in [
        pending(4096),
        Pipeline {
            opening: 1,
            metadata: 1,
            ..pending(4096)
        },
    ] {
        let turn = scheduler.begin(pipeline);
        assert!(matches!(
            scheduler.choose(&turn, pipeline, demand, RESOURCES, || false),
            Err(AdmissionStop::ReductionOrder)
        ));
    }
}
