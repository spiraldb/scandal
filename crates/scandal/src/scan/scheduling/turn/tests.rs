use super::*;

const RESOURCES: Resources = Resources {
    share: 1 << 21,
    headroom: 1 << 21,
    file_slots: 4,
};
const QUERY: TraversalConstraints = TraversalConstraints {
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
    assert_eq!(choice.purpose(ReadySubtree), Ok(FirstReady));
    scheduler.saw_payload = true;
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
            saw_payload: true,
            ..Default::default()
        };
        for bytes in [(1 << 14) - 1, 1 << 14, 1 << 16] {
            let pipeline = pending(bytes);
            let turn = scheduler.begin(pipeline);
            let admission = scheduler
                .choose(
                    &turn,
                    pipeline,
                    TraversalConstraints { feedback, ..QUERY },
                    RESOURCES,
                    || false,
                )
                .unwrap();
            assert_eq!(
                admission
                    .admits(SubtreeStep::Rows)
                    .and_then(|()| admission.purpose(Partition)),
                partition
            );
            assert_eq!(
                admission.admits(SubtreeStep::Recheck).is_ok(),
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
    let demand = TraversalConstraints {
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

#[test]
fn pending_morsels_spend_the_task_window_while_opens_keep_their_own_allowance() {
    let scheduler = RunScheduler {
        saw_payload: true,
        ..Default::default()
    };
    let mut pipeline = pending(2 * MIN_PENDING_BYTES);
    pipeline.work.pending_count = 2;
    pipeline.opening = 1;
    pipeline.metadata = 1;
    let full = Err(AdmissionStop::Window);
    assert_eq!(
        scheduler.payload_window(pipeline, false, || true),
        Ok(Overlap)
    );
    pipeline.work.pending_count += 1;
    assert_eq!(scheduler.payload_window(pipeline, false, || true), full);
    assert_eq!(
        scheduler.payload_window(pipeline, true, || panic!("limited")),
        full
    );

    pipeline.work.pending_count = MAX_PIPELINED_TASKS;
    assert_eq!(
        scheduler.payload_window(pipeline, false, || false),
        Ok(Overlap)
    );
    // Replace the pending open with a private morsel continuation.
    pipeline.opening = 0;
    pipeline.metadata = 0;
    assert_eq!(scheduler.payload_window(pipeline, false, || false), full);
    // A completion changes readiness without retiring the task.
    pipeline.work.pending_count -= 1;
    pipeline.work.ready_count += 1;
    assert_eq!(scheduler.payload_window(pipeline, false, || false), full);
}
