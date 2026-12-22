use super::*;

const CAPACITY: WorkerCapacity = WorkerCapacity {
    fair_share_bytes: 1 << 21,
    headroom_bytes: 1 << 21,
    expansion_slots: 4,
    max_decoded_lookahead_bytes: None,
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
                max_decoded_lookahead_bytes: None,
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
                max_decoded_lookahead_bytes: None,
            },
            || panic!("priced payload during footer"),
        )
        .unwrap();
    assert_eq!(limited.expansion, Err(SchedulingStopReason::Memory));
    assert_eq!(limited.purpose(ReadySubtree), Ok(FirstReady));
    assert_eq!(choice.purpose(ReadySubtree), Ok(FirstReady));
    assert_eq!(choice.admits_ready(SubtreeStep::RecheckRows, false), Ok(()));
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
        (Feedback::BoundPredicate, Ok(Overlap), Metadata),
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
        scheduler.payload_window(pipeline, QUERY, || true),
        Ok(Overlap)
    );
    pipeline.tasks.pending_count += 1;
    assert_eq!(scheduler.payload_window(pipeline, QUERY, || true), full);
    assert_eq!(
        scheduler.payload_window(
            pipeline,
            TraversalConstraints {
                limited: true,
                ..QUERY
            },
            || panic!("limited")
        ),
        full
    );

    pipeline.tasks.pending_count = MAX_PIPELINED_TASKS;
    assert_eq!(
        scheduler.payload_window(pipeline, QUERY, || false),
        Ok(Overlap)
    );
    // Replace the pending open with a private morsel continuation.
    pipeline.pending_expansions = 0;
    pipeline.pending_metadata_loads = 0;
    assert_eq!(scheduler.payload_window(pipeline, QUERY, || false), full);
    // A completion changes readiness without retiring the task.
    pipeline.tasks.pending_count -= 1;
    pipeline.tasks.ready_count += 1;
    assert_eq!(scheduler.payload_window(pipeline, QUERY, || false), full);
}

#[test]
fn remote_chunk_overlap_waits_for_a_bound_except_for_tiny_reads() {
    let remote = ObjectLatencyProfile::HIGH_LATENCY_RTT_NS;
    for (feedback, prefix, rtt_ns, bytes, overlap) in [
        (
            Feedback::AwaitingInitialBound,
            false,
            remote,
            MIN_PENDING_BYTES,
            true,
        ),
        (
            Feedback::AwaitingInitialBound,
            false,
            remote,
            MIN_PENDING_BYTES + 1,
            false,
        ),
        (
            Feedback::InitialFilter,
            false,
            remote,
            MIN_PENDING_BYTES + 1,
            false,
        ),
        (Feedback::BoundPredicate, false, remote, 64 * 1024, true),
        (
            Feedback::InitialFilter,
            false,
            remote,
            MIN_PENDING_BYTES,
            true,
        ),
        (
            Feedback::BoundPredicate,
            true,
            remote,
            MIN_PENDING_BYTES,
            false,
        ),
        (Feedback::Revisit, false, remote, MIN_PENDING_BYTES, false),
        (
            Feedback::BoundPredicate,
            false,
            remote - 1,
            MIN_PENDING_BYTES,
            true,
        ),
        (
            Feedback::InitialFilter,
            false,
            remote - 1,
            MIN_PENDING_BYTES,
            false,
        ),
    ] {
        let mut scheduler = WorkerScheduler {
            saw_payload: true,
            rtt_ns,
            ..Default::default()
        };
        let pipeline = pending(bytes);
        let demand = TraversalConstraints {
            feedback,
            prefix,
            ..QUERY
        };
        let turn = scheduler.begin(pipeline);
        let decision = scheduler
            .choose(&turn, pipeline, demand, || CAPACITY, || false)
            .unwrap();
        assert_eq!(decision.admits(SubtreeStep::Chunk).is_ok(), overlap);
        assert_eq!(
            decision
                .admits_ready(SubtreeStep::RecheckRows, true)
                .is_ok(),
            overlap && feedback == Feedback::BoundPredicate,
        );
        assert_eq!(
            decision.admits_ready(SubtreeStep::RecheckRows, false),
            Err(SchedulingStopReason::AwaitFeedback),
        );
        for step in [
            SubtreeStep::RecheckRows,
            SubtreeStep::Recheck,
            SubtreeStep::RetryOpen,
            SubtreeStep::Expand,
        ] {
            assert_eq!(
                decision.admits(step),
                Err(SchedulingStopReason::AwaitFeedback)
            );
        }
        let idle = PipelineOccupancy::default();
        let required = scheduler
            .choose(&turn, idle, demand, || CAPACITY, || false)
            .unwrap();
        assert_eq!(required.admits(SubtreeStep::Chunk), Ok(()));
    }
}

#[test]
fn a_bound_does_not_override_limits_or_byte_admission() {
    let mut scheduler = WorkerScheduler {
        saw_payload: true,
        rtt_ns: ObjectLatencyProfile::HIGH_LATENCY_RTT_NS,
        ..Default::default()
    };
    for (limited, bytes, reason) in [
        (true, 64 * 1024, SchedulingStopReason::Window),
        (
            false,
            CAPACITY.fair_share_bytes,
            SchedulingStopReason::Memory,
        ),
    ] {
        let pipeline = pending(bytes);
        let turn = scheduler.begin(pipeline);
        let demand = TraversalConstraints {
            limited,
            feedback: Feedback::BoundPredicate,
            ..QUERY
        };
        let choice = scheduler.choose(&turn, pipeline, demand, || CAPACITY, || false);
        assert_eq!(
            choice.and_then(|decision| decision.admits(SubtreeStep::Chunk)),
            Err(reason)
        );
        assert_eq!(
            choice.and_then(|decision| decision.admits_ready(SubtreeStep::RecheckRows, true)),
            Err(reason)
        );
    }
}

#[test]
fn initial_filter_limits_local_payloads_but_leaves_metadata_and_demand_open() {
    let remote = ObjectLatencyProfile::HIGH_LATENCY_RTT_NS;
    for (feedback, rtt_ns, count, held) in [
        (Feedback::InitialFilter, remote - 1, 3, false),
        (Feedback::InitialFilter, remote - 1, 4, true),
        (Feedback::InitialFilter, 0, 4, false),
        (Feedback::InitialFilter, remote, 4, false),
        (Feedback::BoundPredicate, remote - 1, 4, false),
    ] {
        let mut scheduler = WorkerScheduler {
            saw_payload: true,
            rtt_ns,
            ..Default::default()
        };
        let mut pipeline = pending(MIN_PENDING_BYTES * (count + 1));
        pipeline.tasks.pending_count = count + 1;
        pipeline.pending_expansions = 1;
        let demand = TraversalConstraints { feedback, ..QUERY };
        let turn = scheduler.begin(pipeline);
        let decision = scheduler
            .choose(&turn, pipeline, demand, || CAPACITY, || false)
            .unwrap();
        assert_eq!(decision.purpose(Discovery), Ok(Metadata));
        assert_eq!(decision.purpose(Partition).is_err(), held);
        let required = scheduler
            .choose(
                &turn,
                PipelineOccupancy::default(),
                demand,
                || CAPACITY,
                || false,
            )
            .unwrap();
        assert_eq!(required.purpose(Partition), Ok(Demand));
    }
}

#[test]
fn tiny_remote_estimates_cannot_exhaust_the_normal_task_window() {
    let mut scheduler = WorkerScheduler {
        saw_payload: true,
        rtt_ns: ObjectLatencyProfile::HIGH_LATENCY_RTT_NS,
        ..Default::default()
    };
    let demand = TraversalConstraints {
        feedback: Feedback::BoundPredicate,
        ..QUERY
    };
    for count in [
        REMOTE_CHUNK_WINDOW - 1,
        REMOTE_CHUNK_WINDOW,
        MAX_PIPELINED_TASKS - 1,
    ] {
        let mut pipeline = pending(MIN_PENDING_BYTES * count);
        pipeline.tasks.pending_count = count;
        let turn = scheduler.begin(pipeline);
        let decision = scheduler
            .choose(&turn, pipeline, demand, || CAPACITY, || false)
            .unwrap();
        assert_eq!(
            decision.admits(SubtreeStep::Chunk).is_ok(),
            count < REMOTE_CHUNK_WINDOW
        );
        assert_eq!(decision.admits(SubtreeStep::Rows), Ok(()));
    }
}

#[test]
fn effective_pending_bytes_throttles_overlap_but_never_demand_or_pioneer() {
    let mut scheduler = WorkerScheduler {
        saw_payload: true,
        ..Default::default()
    };

    // 1. Idle pipeline always admits Demand even when max_decoded_lookahead_bytes is 0.
    let idle = PipelineOccupancy::default();
    let turn_idle = scheduler.begin(idle);
    let cap_zero = WorkerCapacity {
        max_decoded_lookahead_bytes: Some(0),
        ..CAPACITY
    };
    assert_eq!(
        scheduler
            .choose(&turn_idle, idle, QUERY, || cap_zero, || false)
            .map(|d| d.payload),
        Ok(Ok(Demand))
    );

    // 2. Non-idle pipeline with effective_pending_bytes >= cap throttles Overlap.
    let mut occupied = pending(MIN_PENDING_BYTES);
    scheduler.observe_payload(0, || panic!("resident output has no storage ratio"));
    scheduler.observe_payload(4096, || 5 * 4096);
    occupied.decoded_overhead = scheduler.decoded_overhead(occupied.tasks.pending_bytes);
    let turn_occ = scheduler.begin(occupied);
    let cap_expanded = WorkerCapacity {
        max_decoded_lookahead_bytes: Some(MIN_PENDING_BYTES * 2),
        ..CAPACITY
    };
    assert!(matches!(
        scheduler.choose(&turn_occ, occupied, QUERY, || cap_expanded, || false),
        Err(SchedulingStopReason::Memory)
    ));

    // 3. FirstReady (Pioneer) still progresses when waiting only on metadata/load.
    occupied.pending_expansions = 1;
    occupied.pending_metadata_loads = 1;
    occupied.tasks.pending_count = 1;
    occupied.tasks.ready_count = 0;
    let turn_pioneer = scheduler.begin(occupied);
    assert_eq!(
        scheduler
            .choose(&turn_pioneer, occupied, QUERY, || cap_expanded, || false)
            .map(|d| d.payload),
        Ok(Ok(FirstReady))
    );
}
