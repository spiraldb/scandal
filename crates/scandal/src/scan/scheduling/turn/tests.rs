use super::*;

const CAPACITY: WorkerCapacity = WorkerCapacity {
    fair_share_bytes: 1 << 21,
    headroom_bytes: 1 << 21,
    expansion_slots: 4,
};
const QUERY: TraversalConstraints = TraversalConstraints {
    prefix: false,
    limited: false,
    feedback: Feedback::None,
    ordered_reduction: false,
};

fn pending(bytes: usize) -> PipelineOccupancy {
    PipelineOccupancy {
        tasks: DequeSummary {
            pending_count: 1,
            pending_bytes: bytes,
            ..Default::default()
        },
        ..Default::default()
    }
}

#[test]
fn first_ready_can_progress_under_memory_pressure_without_another_open() {
    let mut scheduler = WorkerScheduler::default();
    let pending_expansions = PipelineOccupancy {
        pending_expansions: 1,
        pending_metadata_loads: 1,
        ..pending(MIN_PENDING_BYTES)
    };
    let turn = scheduler.begin(pending_expansions);
    let choice = scheduler
        .choose(
            &turn,
            pending_expansions,
            QUERY,
            || WorkerCapacity {
                fair_share_bytes: 0,
                headroom_bytes: 0,
                expansion_slots: 1,
            },
            || panic!("priced payload during footer"),
        )
        .unwrap();
    assert_eq!(
        choice.expansion,
        Err(SchedulingStopReason::ExpansionCapacity)
    );
    let limited = scheduler
        .choose(
            &turn,
            pending_expansions,
            QUERY,
            || WorkerCapacity {
                fair_share_bytes: 0,
                headroom_bytes: 0,
                expansion_slots: 2,
            },
            || panic!("priced payload during footer"),
        )
        .unwrap();
    assert_eq!(limited.expansion, Err(SchedulingStopReason::Memory));
    assert_eq!(limited.purpose(ReadySubtree), Ok(FirstReady));
    assert_eq!(choice.purpose(ReadySubtree), Ok(FirstReady));
    scheduler.saw_payload = true;
    let choice = scheduler
        .choose(&turn, pending(1 << 16), QUERY, || CAPACITY, || false)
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
            Err(SchedulingStopReason::AwaitFeedback),
            Metadata,
        ),
    ] {
        let mut scheduler = WorkerScheduler {
            saw_payload: true,
            ..Default::default()
        };
        for bytes in [(1 << 14) - 1, 1 << 14, 1 << 16] {
            let pipeline = pending(bytes);
            let turn = scheduler.begin(pipeline);
            let decision = scheduler
                .choose(
                    &turn,
                    pipeline,
                    TraversalConstraints { feedback, ..QUERY },
                    || CAPACITY,
                    || false,
                )
                .unwrap();
            assert_eq!(
                decision
                    .admits(SubtreeStep::Rows)
                    .and_then(|()| decision.purpose(Partition)),
                partition
            );
            assert_eq!(
                decision.admits(SubtreeStep::Recheck).is_ok(),
                feedback == Feedback::None
            );
            assert_eq!(decision.purpose(Discovery), Ok(discovery));
        }
    }
}

#[test]
fn repolling_cannot_reset_fair_share() {
    let mut scheduler = WorkerScheduler::default();
    let mut pipeline = pending(4096);
    pipeline.tasks.pending_count = 2;
    for _ in 0..4 {
        let turn = scheduler.begin(pipeline);
        assert!(turn.local_share_used(100, 2, true));
        assert!(!turn.local_share_used(100, 2, false));
    }
}

#[test]
fn a_footer_claim_can_reorder_contributions_even_before_payload_admission() {
    let mut scheduler = WorkerScheduler::default();
    let demand = TraversalConstraints {
        ordered_reduction: true,
        ..QUERY
    };
    for pipeline in [
        pending(4096),
        PipelineOccupancy {
            pending_expansions: 1,
            pending_metadata_loads: 1,
            ..pending(4096)
        },
    ] {
        let turn = scheduler.begin(pipeline);
        assert!(matches!(
            scheduler.choose(&turn, pipeline, demand, || CAPACITY, || false),
            Err(SchedulingStopReason::ReductionOrder)
        ));
    }
}

#[test]
fn pending_morsels_spend_the_task_window_while_opens_keep_their_own_allowance() {
    let scheduler = WorkerScheduler {
        saw_payload: true,
        ..Default::default()
    };
    let mut pipeline = pending(2 * MIN_PENDING_BYTES);
    pipeline.tasks.pending_count = 2;
    pipeline.pending_expansions = 1;
    pipeline.pending_metadata_loads = 1;
    let full = Err(SchedulingStopReason::Window);
    assert_eq!(
        scheduler.payload_window(pipeline, false, || true),
        Ok(Overlap)
    );
    pipeline.tasks.pending_count += 1;
    assert_eq!(scheduler.payload_window(pipeline, false, || true), full);
    assert_eq!(
        scheduler.payload_window(pipeline, true, || panic!("limited")),
        full
    );

    pipeline.tasks.pending_count = MAX_PIPELINED_TASKS;
    assert_eq!(
        scheduler.payload_window(pipeline, false, || false),
        Ok(Overlap)
    );
    // Replace the pending open with a private morsel continuation.
    pipeline.pending_expansions = 0;
    pipeline.pending_metadata_loads = 0;
    assert_eq!(scheduler.payload_window(pipeline, false, || false), full);
    // A completion changes readiness without retiring the task.
    pipeline.tasks.pending_count -= 1;
    pipeline.tasks.ready_count += 1;
    assert_eq!(scheduler.payload_window(pipeline, false, || false), full);
}
