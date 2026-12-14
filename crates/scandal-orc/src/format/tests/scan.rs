//! Planning and scanning through the API return exactly the written rows a filter keeps, and
//! open-time pruning drops the strides its statistics refute.

use std::sync::Arc;

use scandal::compile::Blueprint;
use scandal::format::{Directory, ScanNeeds, ScanSpec, ZoneGrain};
use scandal::plan::LazyNode;
use scandal::plan::{
    AggregateFnVTableExt, ColMask, CompareOperator, FieldId, MetadataRequest,
    NumericalAggregateOpts, bound, col, dynamic,
};
use vortex_array::ArrayRef;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};

use crate::OrcFormat;

use super::{Fixture, Nulls, ROWS, columns, exec_ctx, value};

/// A blueprint projecting every column, filtered to `id >= min_id` when given.
fn blueprint(file: &dyn LazyNode, min_id: Option<i64>) -> VortexResult<Arc<Blueprint>> {
    let dtype = file.dtype();
    let filter = min_id.map(|v| bound::gt_eq(bound::col("id", dtype.clone()), bound::lit(v)));
    let all = (0..6).map(FieldId).collect();
    Ok(Arc::new(Blueprint::compile(
        dtype,
        filter,
        ColMask::from_indices(all),
    )?))
}

/// The scanned rows, each rendered field by field against the brute-force rows of `fixture` that
/// `keep` selects.
fn assert_rows(
    fixture: &Fixture,
    batches: &[ArrayRef],
    keep: impl Fn(usize) -> bool,
) -> VortexResult<()> {
    let mut ctx = exec_ctx();
    let mut expected = (0..ROWS).filter(|&r| keep(r));
    let mut scanned = 0;
    for batch in batches {
        let batch = batch.clone().execute::<StructArray>(&mut ctx)?;
        for i in 0..batch.len() {
            let row = expected.next().unwrap_or(usize::MAX);
            for (f, column) in fixture.columns.iter().enumerate() {
                let field = batch.unmasked_field(f);
                let actual = field.execute_scalar(i, &mut ctx)?;
                let want = match value(&column.values, row) {
                    Some(v) => v.cast(field.dtype())?,
                    None => Scalar::null(field.dtype().clone()),
                };
                assert_eq!(
                    format!("{actual:?}"),
                    format!("{want:?}"),
                    "row {row} column {}",
                    column.name
                );
            }
            scanned += 1;
        }
    }
    assert_eq!(expected.next(), None, "scan stopped after {scanned} rows");
    Ok(())
}

#[test]
fn unfiltered_plan_scans_every_written_row() -> VortexResult<()> {
    for nulls in [Nulls::None, Nulls::SecondStride] {
        let fixture = Fixture::new(columns(nulls))?;
        let file = fixture.open()?;
        assert_eq!(file.row_count(), ROWS as u64);
        let bp = blueprint(file.as_ref(), None)?;
        let plan = fixture.plan(
            file.as_ref(),
            &ScanSpec::new(Arc::clone(&bp))
                .into_request(scandal::compile::EvidenceEvaluator::default_session()),
        )?;
        assert_eq!(plan.plan.row_count(), ROWS as u64);
        assert_rows(&fixture, &fixture.scan(&plan, &bp)?, |_| true)?;
    }
    Ok(())
}

/// `id` is sorted, so `id >= 15_000` refutes the first stride from its statistics, keeps the
/// second (which straddles the bound) and the third, and the scan filters the rest.
#[test]
fn filtered_plan_prunes_refuted_strides_and_keeps_matching_rows() -> VortexResult<()> {
    let fixture = Fixture::new(columns(Nulls::Half))?;
    let file = fixture.open()?;
    let bp = blueprint(file.as_ref(), Some(15_000))?;
    let plan = fixture.plan(
        file.as_ref(),
        &ScanSpec::new(Arc::clone(&bp))
            .into_request(scandal::compile::EvidenceEvaluator::default_session()),
    )?;
    assert_eq!(plan.plan.row_count(), (ROWS - 10_000) as u64);
    assert_eq!(plan.dynamic_zones_pruned, 0);
    assert_rows(&fixture, &fixture.scan(&plan, &bp)?, |r| r >= 15_000)?;
    Ok(())
}

#[test]
fn expanded_zones_cover_retained_strides_in_both_open_modes() -> VortexResult<()> {
    let fixture = Fixture::new(columns(Nulls::Half))?;
    let file = fixture.open()?;
    let dtype = file.dtype();
    let minimum = MetadataRequest::top_field(
        dtype,
        FieldId(0),
        Min.bind(NumericalAggregateOpts::default()),
    )?;
    let opened = Directory::new(dtype.clone())
        .opened(Arc::clone(&file))
        .into_layout()?;
    let deferred = Directory::new(dtype.clone())
        .unopened(fixture.spec()?, Arc::new(OrcFormat))
        .into_layout()?;
    for (lower, first) in [(15_000, 1_usize), (20_000, 2), (0, 0), (30_000, 3)] {
        let request = ScanSpec::new(blueprint(file.as_ref(), Some(lower))?)
            .with_needs(ScanNeeds {
                finest_zones: vec![FieldId(0)],
                ..ScanNeeds::default()
            })
            .into_request(scandal::compile::EvidenceEvaluator::default_session());
        for layout in [&opened, &deferred] {
            let plan = fixture
                .with_io(|io| fixture.block_on(layout.root().expand_files(&request, io, 1)))?;
            let expected = &[10_000_u64, 10_000, 5_003][first..];
            assert_eq!(plan.row_count(), expected.iter().sum::<u64>());
            for grain in [ZoneGrain::Finest, ZoneGrain::Reorderable] {
                let table = plan.zone_aggregates(std::slice::from_ref(&minimum), grain);
                if expected.is_empty() {
                    assert!(table.is_none());
                    continue;
                }
                let table =
                    table.ok_or_else(|| vortex_err!("missing retained stride statistics"))?;
                assert_eq!(table.rows.as_slice(), expected);
                for zone in 0..expected.len() {
                    let min = table.column(0)?.execute_scalar(zone, &mut exec_ctx())?;
                    assert_eq!(
                        min.as_primitive().typed_value::<i64>(),
                        Some(((first + zone) * 10_000) as i64)
                    );
                }
            }
        }
    }
    Ok(())
}

#[test]
fn plan_refuting_every_stride_scans_nothing() -> VortexResult<()> {
    let fixture = Fixture::new(columns(Nulls::None))?;
    let file = fixture.open()?;
    let bp = blueprint(file.as_ref(), Some(1_000_000))?;
    let plan = fixture.plan(
        file.as_ref(),
        &ScanSpec::new(Arc::clone(&bp))
            .into_request(scandal::compile::EvidenceEvaluator::default_session()),
    )?;
    assert_eq!(plan.plan.row_count(), 0);
    assert_rows(&fixture, &fixture.scan(&plan, &bp)?, |_| false)?;
    Ok(())
}

/// Strides refuted only by the open-time snapshot of dynamic conjuncts count as dynamically
/// pruned; row addresses must cover the file, so they disable pruning.
#[test]
fn dynamic_pruning_is_counted_and_row_addresses_disable_pruning() -> VortexResult<()> {
    let fixture = Fixture::new(columns(Nulls::None))?;
    let file = fixture.open()?;
    let filter = dynamic(
        CompareOperator::Gte,
        || Scalar::from(15_000_i64).into_value(),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        col("id"),
    )
    .bind(file.dtype())?;
    let bp = Arc::new(Blueprint::project_all(file.dtype(), Some(filter)));
    let spec = ScanSpec::new(Arc::clone(&bp));
    let request = spec
        .clone()
        .into_request(scandal::compile::EvidenceEvaluator::default_session());
    let plan = fixture.plan(file.as_ref(), &request)?;
    assert_eq!(plan.plan.row_count(), (ROWS - 10_000) as u64);
    assert_eq!(plan.dynamic_zones_pruned, 1);

    let addressed = spec
        .with_needs(ScanNeeds {
            row_address: true,
            ..ScanNeeds::default()
        })
        .into_request(scandal::compile::EvidenceEvaluator::default_session());
    let plan = fixture.plan(file.as_ref(), &addressed)?;
    assert_eq!(plan.plan.row_count(), ROWS as u64);
    assert_rows(&fixture, &fixture.scan(&plan, &bp)?, |r| r >= 15_000)?;
    Ok(())
}
