use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use crate::io::IoLimits;
use crate::session::ScanSessionExt;
use vortex_array::ExecutionCtx;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_expr::bound::and;
use vortex_session::VortexSession;

use super::fields::{FieldDemand, Projection};
use super::metadata_aggregates::ResidualAggregateRows;
use super::{EvidenceScope, Planner};
use crate::compile::{EvidenceEvaluator, ScanProgram};
use crate::operator::scan::ScanRequest;
use crate::plan::{
    AggRequest, CompareOperator, ConjunctSatisfaction, Emit, EvidenceCost, FieldPath,
    IndexEvidence, PredicateId, RowSet, SubtreeOutput, UnnestSpec, col, dynamic, is_null, lit, lt,
    root,
};
use crate::scan::scheduling::EvidenceCostInputs;
use crate::scan::scheduling::{EvidenceAction, EvidenceSkip};

fn schema() -> DType {
    DType::Struct(
        StructFields::new(
            FieldNames::from(["k"]),
            vec![DType::Primitive(PType::I64, Nullability::Nullable)],
        ),
        Nullability::NonNullable,
    )
}

#[test]
fn path_proofs_respect_parent_validity_and_null_matches() -> VortexResult<()> {
    let dtype = schema().as_nullable();
    let program = ScanProgram::project_all(&dtype, Some(lt(col("k"), lit(7_i64)).bind(&dtype)?));
    let conjunct = &program.conjuncts[0];
    let path = |nullable_parent| EvidenceScope::Path {
        conjunct: 0,
        nullable_parent,
    };
    let rows = RowSet::from_range(3..8);
    for scope in [EvidenceScope::Root, path(false)] {
        let plan = scope.bind(0, conjunct, None, &[]).unwrap();
        let exact = IndexEvidence::Exact(rows.clone());
        assert_eq!(plan.strength.restrict(exact.clone()), exact);
        assert!(
            scope
                .bind(0, conjunct, None, &[ConjunctSatisfaction::All])
                .is_none()
        );
    }

    let plan = path(true).bind(0, conjunct, None, &[]).unwrap();
    assert!(plan.falsify.is_some());
    assert!(plan.satisfy.is_none());
    assert_eq!(
        plan.strength.restrict(IndexEvidence::Exact(rows.clone())),
        IndexEvidence::Candidates(rows)
    );

    let accepts_null = ScanProgram::project_all(&dtype, Some(is_null(col("k")).bind(&dtype)?));
    let conjunct = &accepts_null.conjuncts[0];
    assert!(path(false).bind(0, conjunct, None, &[]).is_some());
    assert!(path(true).bind(0, conjunct, None, &[]).is_none());
    Ok(())
}

#[test]
fn tightening_rebinds_a_previously_satisfied_conjunct() -> VortexResult<()> {
    let dtype = schema();
    let cutoff = Arc::new(AtomicI64::new(20));
    let current = Arc::clone(&cutoff);
    let filter = dynamic(
        CompareOperator::Lt,
        move || Scalar::from(current.load(Ordering::Relaxed)).into_value(),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        col("k"),
    )
    .bind(&dtype)?;
    let program = Arc::new(ScanProgram::compile_aggregates(
        Some(filter),
        vec![AggRequest::row_count()],
    ));
    let conjunct = &program.conjuncts[0];
    let session = EvidenceEvaluator::default_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut planner = Planner::new(
        Arc::new(ScanRequest::from_program(Arc::clone(&program)).for_execution(session)),
        session,
        &mut ctx,
    );
    // Partial proofs use the original row ordinals even when all rows
    // survive. Compaction would apply them to unrelated rows.
    let partial = [ConjunctSatisfaction::Partial(RowSet::from_range(3..6))];
    let positioned =
        planner.subtree_request(&dtype, &partial, false, &ResidualAggregateRows::default());
    assert!(!positioned.compaction_allowed());
    assert!(
        !planner
            .subtree_request(&dtype, &partial, false, &ResidualAggregateRows::default())
            .into_expansion_request()
            .allows_open_pruning()
    );
    let before = planner.proofs[0].clone().expect("dynamic comparison");
    let sat = [ConjunctSatisfaction::AllAtGen(before.dyn_gen)];
    assert!(
        EvidenceScope::Root
            .bind(0, conjunct, Some(&before), &sat)
            .is_none()
    );
    let satisfied = planner.subtree_request(&dtype, &sat, false, &ResidualAggregateRows::default());
    assert!(satisfied.row_predicates().is_empty());
    let child = satisfied.into_expansion_request();
    assert!(child.open_conjuncts().is_empty());
    assert!(!child.has_open_dynamic_conjuncts());

    assert_eq!(
        FieldDemand::choose(&program, &dtype, planner.residuals(&sat)).projection,
        Projection::RowsOnly
    );
    assert!(
        planner
            .request
            .summary_requests(planner.residuals(&sat), false)
            .is_some()
    );

    // Tighten while a child is waiting on its footer. Replaying the old proof
    // must leave the new filter in the child, even before refreshing indexes.
    cutoff.store(5, Ordering::Relaxed);
    assert!(
        planner.expired(0, &sat[0]),
        "required dynamic conjunct proof must expire when dyn_gen advances"
    );
    let fallback = FieldDemand::choose(&program, &dtype, planner.residuals(&sat));
    assert_eq!(fallback.projection, Projection::Decode);
    assert!(!fallback.columns.is_empty());
    assert!(
        planner
            .request
            .summary_requests(planner.residuals(&sat), false)
            .is_none()
    );
    let rebound = planner
        .subtree_request(&dtype, &sat, false, &ResidualAggregateRows::default())
        .into_demand();
    let mut changes = Vec::new();
    planner.refresh(session, &mut ctx, |idx, generation| {
        changes.push((idx, generation))
    });
    let after = planner.proofs[0].clone().expect("updated comparison");
    assert_eq!(changes, [(0, after.dyn_gen)]);
    assert_eq!(rebound.row_predicates()[0].expression, after.snap_eval);
    let key =
        rebound.narrow_struct_field("k", &DType::Primitive(PType::I64, Nullability::Nullable));
    assert_eq!(
        key.output(),
        &SubtreeOutput::Inputs,
        "a live cutoff still needs original values"
    );
    assert_ne!(before.snap_eval, after.snap_eval);
    let child = planner
        .subtree_request(&dtype, &sat, false, &ResidualAggregateRows::default())
        .into_expansion_request();
    assert_eq!(child.open_conjuncts()[0].eval, after.snap_eval);
    assert!(child.open_conjuncts()[0].satisfy_proof.is_none());
    assert!(child.static_conjuncts().next().is_none());
    assert!(child.has_open_dynamic_conjuncts());
    let plan = EvidenceScope::Root
        .bind(0, conjunct, Some(&after), &sat)
        .unwrap();
    assert_eq!(plan.predicate, after.snap_eval);
    assert!(plan.satisfy.is_none());
    let rows = RowSet::from_range(1..3);
    assert_eq!(
        plan.strength.restrict(IndexEvidence::Exact(rows.clone())),
        IndexEvidence::Candidates(rows)
    );
    Ok(())
}

#[test]
fn io_probes_require_both_sufficient_savings_and_remote_read_size() {
    let choose = |estimated_bytes, leaf, remote| {
        EvidenceAction::choose(Some(EvidenceCost::RequiresIo { estimated_bytes }), || {
            EvidenceCostInputs::test(leaf, remote)
        })
    };
    assert_eq!(
        choose(21, 100, false),
        EvidenceAction::Skip(EvidenceSkip::TooManyBytes)
    );
    assert_eq!(
        choose(20, 100, false),
        EvidenceAction::Defer {
            estimated_bytes: 20
        }
    );
    // A remote lookup must avoid one fifth of the 30 ms × 100 MiB/s budget.
    let threshold = 3 * 1024 * 1024 / 5;
    assert_eq!(
        choose(20, threshold - 1, true),
        EvidenceAction::Skip(EvidenceSkip::ExtraRoundTrip)
    );
    assert_eq!(
        choose(20, threshold, true),
        EvidenceAction::Defer {
            estimated_bytes: 20
        }
    );
}

#[test]
fn equal_length_residuals_retain_their_compiled_slots_across_updates() -> VortexResult<()> {
    let dtype = schema();
    let cutoff = Arc::new(AtomicI64::new(20));
    let current = Arc::clone(&cutoff);
    let live = dynamic(
        CompareOperator::Lt,
        move || Scalar::from(current.load(Ordering::Relaxed)).into_value(),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        col("k"),
    )
    .bind(&dtype)?;
    let fixed = lt(col("k"), lit(42_i64)).bind(&dtype)?;
    let program = Arc::new(ScanProgram::project_all(
        &dtype,
        Some(and(live, fixed.clone())),
    ));
    let session = EvidenceEvaluator::default_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut planner = Planner::new(
        Arc::new(ScanRequest::from_program(Arc::clone(&program)).for_execution(session)),
        session,
        &mut ctx,
    );
    let slot = program
        .dyn_updates()
        .iter()
        .position(Option::is_some)
        .unwrap();
    let generation = planner.current_dyn_gens_vec()[slot].unwrap();
    let mut static_only = [ConjunctSatisfaction::None, ConjunctSatisfaction::None];
    static_only[slot] = ConjunctSatisfaction::AllAtGen(generation);
    let mut live_only = [ConjunctSatisfaction::None, ConjunctSatisfaction::None];
    live_only[1 - slot] = ConjunctSatisfaction::All;
    let a = planner.subtree_request(
        &dtype,
        &static_only,
        false,
        &ResidualAggregateRows::default(),
    );
    let b = planner.subtree_request(&dtype, &live_only, true, &ResidualAggregateRows::default());
    assert_eq!(a.row_predicates()[0].expression, fixed);
    assert_eq!(a.row_predicates()[0].id, PredicateId::Filter(1 - slot));
    assert_eq!(b.row_predicates()[0].id, PredicateId::Filter(slot));
    let previous = b.row_predicates()[0].expression.clone();
    assert_ne!(previous, fixed);
    // A cache lookup can delay expansion past the next dynamic update.
    cutoff.store(8, Ordering::Relaxed);
    let refreshed = planner.subtree_request(
        &dtype,
        &static_only,
        false,
        &ResidualAggregateRows::default(),
    );
    assert_eq!(refreshed.row_predicates().len(), 2);
    assert_ne!(refreshed.row_predicates()[slot].expression, previous);
    let a = a.into_expansion_request();
    let b = b.into_expansion_request();
    assert_eq!(a.static_conjuncts().next().unwrap().eval, fixed);
    assert!(!a.has_open_dynamic_conjuncts());
    assert!(b.static_conjuncts().next().is_none());
    assert!(!b.allows_open_pruning());
    assert_eq!(b.open_conjuncts()[0].eval, previous);
    assert_eq!(
        b.demand_for(&dtype).row_predicates()[0].expression,
        previous
    );
    assert!(b.open_conjuncts()[0].satisfy_proof.is_none());
    Ok(())
}

#[test]
fn standalone_and_planner_capture_unnest_hints_at_different_boundaries() -> VortexResult<()> {
    let elem = DType::Primitive(PType::I64, Nullability::NonNullable);
    let list = DType::List(Arc::new(elem.clone()), Nullability::NonNullable);
    let table = DType::Struct(
        StructFields::new(FieldNames::from(["items"]), vec![list.clone()]),
        Nullability::NonNullable,
    );
    let cutoff = Arc::new(AtomicI64::new(20));
    let current = Arc::clone(&cutoff);
    let filter = dynamic(
        CompareOperator::Lt,
        move || Scalar::from(current.load(Ordering::Relaxed)).into_value(),
        elem.clone(),
        true,
        root(),
    )
    .bind(&elem)?;
    let path = FieldPath::from_name("items");
    let virtual_row =
        UnnestSpec::virtual_row_dtype(&table, &path, crate::plan::UnnestNullHandling::Drop)?;
    let unnest =
        UnnestSpec::new(path, col("items").bind(&virtual_row)?).with_element_filter(filter);
    let request = ScanRequest::new(None, Emit::unnest(unnest));
    let limits = IoLimits::new(1024, 2);
    let session = VortexSession::empty().with_scan_io_limits(limits);
    let standalone = request.for_expansion(&session);
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut planner = Planner::new(
        Arc::new(request.clone().for_execution(&session)),
        &session,
        &mut ctx,
    );
    let mut next = || {
        planner
            .subtree_request(&table, &[], false, &ResidualAggregateRows::default())
            .into_expansion_request()
    };
    let hints = |expansion: &crate::format::ExpansionRequest| {
        let child = expansion.for_file(&table, false);
        assert_eq!(child.session().scan_io_limits(), Some(limits));
        let root = child.demand_for(&table);
        assert!(root.emit().is_none());
        assert!(!root.field_masks().is_empty());
        let demand = root
            .narrow_struct_field("items", &list)
            .narrow_list_elements(&elem);
        assert!(demand.row_predicates().is_empty());
        assert!(!demand.compaction_allowed());
        assert_eq!(demand.element_hints()[0].id, PredicateId::Unnest(0));
        demand.element_hints()[0].expression.clone()
    };
    let first = next();
    let before = hints(&first);
    cutoff.store(5, Ordering::Relaxed);
    // Derive standalone demand for the first time only after the update.
    assert_eq!(hints(&standalone), before);
    assert_eq!(hints(&first), before);
    let after = hints(&next());
    assert_ne!(after, before);
    assert_eq!(hints(&request.for_expansion(&session)), after);
    assert_eq!(hints(&standalone), before);
    Ok(())
}

#[test]
fn advisory_dynamic_all_at_gen_does_not_expire_on_dyn_gen_bump() {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["s"]),
            vec![DType::Utf8(Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let cutoff = Arc::new(AtomicI64::new(0));
    let cutoff_r = Arc::clone(&cutoff);
    let pred = dynamic(
        CompareOperator::Lt,
        move || {
            let v = cutoff_r.load(Ordering::Relaxed);
            Scalar::from(format!("cutoff_{v}")).into_value()
        },
        DType::Utf8(Nullability::NonNullable),
        true,
        col("s"),
    )
    .bind(&dtype)
    .unwrap();
    let session = EvidenceEvaluator::default_session();
    let request = ScanRequest::new_with_advisory_filter(
        None,
        Some(pred),
        Emit::project_all(&dtype),
        session,
    );
    let mut ctx = ExecutionCtx::new(session.clone());
    let planner = Planner::new(Arc::new(request.for_execution(session)), session, &mut ctx);
    assert!(planner.request.program().conjuncts[0].is_advisory());
    let initial_gen = planner.proofs[0].as_ref().unwrap().dyn_gen;
    let sat = ConjunctSatisfaction::AllAtGen(initial_gen);
    assert!(!planner.expired(0, &sat));

    // Advance dynamic generation; an already-evaluated advisory pass must NOT expire.
    cutoff.store(1, Ordering::Relaxed);
    assert!(!planner.expired(0, &sat));
}
