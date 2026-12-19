use std::sync::Arc;

use vortex_array::ArrayContext;
use vortex_array::dtype::{DType, FieldPath, Nullability, PType};
use vortex_buffer::Alignment;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::{col, get_item, pack, var};
use vortex_file::SegmentSpec;
use vortex_functions::expr::list_length;
use vortex_layout::layouts::chunked::ChunkedLayout;
use vortex_layout::layouts::flat::FlatLayout;
use vortex_layout::layouts::list::ListLayout;
use vortex_layout::layouts::struct_::StructLayout;
use vortex_layout::segments::SegmentId;
use vortex_layout::{LayoutRef, layout_children};
use vortex_session::registry::ReadContext;

use scandal::io::{IoLimits, IoScheduler, ObjectSpec};
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, ColumnSelection, Emit, Field, FieldMask, FieldOrdinal,
    IntegerSum, Lambda, PartitionSequence, Plan, RowSet, SumWidth, list_transform,
};

use crate::WindowSelection;
use crate::query_plan::global_next_share_id;
use crate::splits::{SplitDemand, compute_split_windows};
use crate::{
    DEFAULT_MAX_MORSEL_ROWS, DEFAULT_MIN_MORSEL_ROWS, DEFAULT_VORTEX_MORSEL_ROWS, VortexLowerCx,
    VortexLowererRegistry, VortexPlanBuilder, VortexSharedState, natural_chunk_boundaries,
    natural_chunk_boundaries_with_masks,
};
use scandal::operator::scan::ScanRequest;

use super::make_vortex_session;

fn make_synthetic_col_layout(col_dtype: &DType, chunk_lens: &[u64]) -> LayoutRef {
    let read_ctx = ReadContext::new(ArrayContext::empty().to_ids());
    if chunk_lens.len() == 1 {
        return FlatLayout::new(
            chunk_lens[0],
            col_dtype.clone(),
            SegmentId::from(0u32),
            read_ctx,
        )
        .into_layout();
    }
    let total: u64 = chunk_lens.iter().sum();
    let children: Vec<LayoutRef> = chunk_lens
        .iter()
        .enumerate()
        .map(|(idx, &len)| {
            FlatLayout::new(
                len,
                col_dtype.clone(),
                SegmentId::from(u32::try_from(idx).unwrap_or(0)),
                read_ctx.clone(),
            )
            .into_layout()
        })
        .collect();
    ChunkedLayout::new(total, col_dtype.clone(), layout_children(children)).into_layout()
}

fn make_synthetic_struct_layout(col_chunks: &[&[u64]]) -> LayoutRef {
    let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let total: u64 = col_chunks.first().map_or(0, |lens| lens.iter().sum());
    let mut fields = Vec::with_capacity(col_chunks.len());
    let mut children = Vec::with_capacity(col_chunks.len());
    for (i, lens) in col_chunks.iter().enumerate() {
        fields.push((format!("c{i}"), i64_dt.clone()));
        children.push(make_synthetic_col_layout(&i64_dt, lens));
    }
    let struct_dt = DType::struct_(fields, Nullability::NonNullable);
    StructLayout::new(total, struct_dt, children).into_layout()
}

#[test]
fn natural_splits_subdivide_131k_tpch_and_merge_soft_slivers() -> VortexResult<()> {
    let cap_100k = || VortexSharedState::new().with_max_morsel_rows(Some(DEFAULT_MAX_MORSEL_ROWS));

    // 1. Single 131,072-row chunk with explicit 100K cap -> subdivided into 2 x 65,536.
    let one_128k = make_synthetic_struct_layout(&[&[131_072]]);
    let bounds_128k = natural_chunk_boundaries(&one_128k, None, &cap_100k())?;
    assert_eq!(bounds_128k.as_ref(), &[0, 65_536, 131_072]);

    let session = make_vortex_session();
    let scheduler = IoScheduler::new(IoLimits::unlimited(), None);
    let obj_id = scheduler.register(ObjectSpec::nvme("vx-split-test", None));
    let registry = VortexLowererRegistry::with_builtins();
    let cx = VortexLowerCx::new(
        &registry,
        Arc::from([]),
        &session,
        obj_id,
        global_next_share_id(),
    )
    .with_target_morsel_rows(None)
    .with_window_and_state(None, Arc::new(cap_100k()));
    let plan_128k = registry.lower(&one_128k, &cx)?;
    match plan_128k.as_ref() {
        Plan::Concat(PartitionSequence::OnDemand(seq)) => {
            assert_eq!(seq.partition_count(), 2);
            assert_eq!(
                seq.row_index()
                    .ok_or_else(|| vortex_err!("expected exact physical positions"))?
                    .partition_row_range(0),
                0..65_536
            );
            assert_eq!(
                seq.row_index()
                    .ok_or_else(|| vortex_err!("expected exact physical positions"))?
                    .partition_row_range(1),
                65_536..131_072
            );
        }
        other => vortex_bail!("expected Plan::Concat, got {other:?}"),
    }

    // 2. Default `VortexSharedState::new()` (`None`) preserves exact 7 layout chunks on
    //    `partsupp` (`800,000` rows = 6 x 131,072 + 13,568) without sub-chunk cache churn,
    //    while `Some(100_000)` -> 13 windows and `Some(22_222)` -> >= 36 windows.
    let mut partsupp_chunks = vec![131_072_u64; 6];
    partsupp_chunks.push(13_568);
    let partsupp = make_synthetic_struct_layout(&[&partsupp_chunks]);
    let default_bounds = natural_chunk_boundaries(&partsupp, None, &VortexSharedState::new())?;
    assert_eq!(default_bounds.len() - 1, 7);

    let partsupp_bounds = natural_chunk_boundaries(&partsupp, None, &cap_100k())?;
    assert_eq!(partsupp_bounds.len() - 1, 13);
    assert_eq!(partsupp_bounds.last().copied(), Some(800_000));

    let worker_scaled = VortexSharedState::new().with_max_morsel_rows(Some(22_222));
    let scaled_bounds = natural_chunk_boundaries(&partsupp, None, &worker_scaled)?;
    assert!(scaled_bounds.len() - 1 >= 36);
    assert!(scaled_bounds.windows(2).all(|w| w[1] - w[0] <= 22_222));

    // 3. TPC-H `orders` (`1,500,000` = 11 x 131,072 + 58,208) -> 23 windows, and
    //    TPC-H `lineitem` (`6,001,215` = 45 x 131,072 + 102,975) -> 92 zone-aligned windows.
    let mut orders_chunks = vec![131_072_u64; 11];
    orders_chunks.push(58_208);
    let orders = make_synthetic_struct_layout(&[&orders_chunks]);
    let orders_bounds = natural_chunk_boundaries(&orders, None, &cap_100k())?;
    assert_eq!(orders_bounds.len() - 1, 23);

    let mut lineitem_chunks = vec![131_072_u64; 45];
    lineitem_chunks.push(102_975);
    let lineitem = make_synthetic_struct_layout(&[&lineitem_chunks]);
    let lineitem_bounds = natural_chunk_boundaries(&lineitem, None, &cap_100k())?;
    assert_eq!(lineitem_bounds.len() - 1, 92);
    assert_eq!(lineitem_bounds.last().copied(), Some(6_001_215));
    assert!(
        lineitem_bounds
            .windows(2)
            .all(|w| w[1] - w[0] <= DEFAULT_MAX_MORSEL_ROWS)
    );
    for &b in &lineitem_bounds[1..lineitem_bounds.len() - 1] {
        assert_eq!(
            b % DEFAULT_MIN_MORSEL_ROWS,
            0,
            "interior lineitem split {b} must align to 8,192-row zone boundary"
        );
    }

    // 4. Physical chunk boundaries across siblings are preserved (matching V1's
    //    `SplitBy::LayoutSubSplitting`), even when unshared and narrower than 8,192 rows:
    let staggered = make_synthetic_struct_layout(&[&[65_536, 65_536], &[65_000, 63_000, 3_072]]);
    let staggered_bounds = natural_chunk_boundaries(&staggered, None, &VortexSharedState::new())?;
    assert_eq!(
        staggered_bounds.as_ref(),
        &[0, 65_000, 65_536, 128_000, 131_072]
    );

    let unanimous_small = make_synthetic_struct_layout(&[&[4_096, 4_096], &[4_096, 4_096]]);
    let unanimous_bounds =
        natural_chunk_boundaries(&unanimous_small, None, &VortexSharedState::new())?;
    assert_eq!(unanimous_bounds.as_ref(), &[0, 4_096, 8_192]);

    Ok(())
}

#[test]
fn nested_list_splits_ignore_unreferenced_element_fields_and_chunked_list_uses_real_fanout()
-> VortexResult<()> {
    let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let i32_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let u32_dt = DType::Primitive(PType::U32, Nullability::NonNullable);
    let utf8_dt = DType::Utf8(Nullability::NonNullable);

    // Build `lineitem_data: List<Struct<l_commitdate: i32, l_receiptdate: i32, l_comment: utf8>>`
    // over 262,144 rows (1:1 fanout), where `l_comment` has 8 x 32,768-row chunks while
    // `l_commitdate` and `l_receiptdate` are single 262,144-row chunks and `l_orderkey` has
    // 2 x 131,072-row chunks.
    let elem_dt = DType::struct_(
        [
            ("l_commitdate", i32_dt.clone()),
            ("l_receiptdate", i32_dt.clone()),
            ("l_comment", utf8_dt.clone()),
        ],
        Nullability::NonNullable,
    );
    let elems_layout = StructLayout::new(
        262_144,
        elem_dt.clone(),
        vec![
            make_synthetic_col_layout(&i32_dt, &[262_144]),
            make_synthetic_col_layout(&i32_dt, &[262_144]),
            make_synthetic_col_layout(&utf8_dt, &[32_768; 8]),
        ],
    )
    .into_layout();
    let offsets_layout = make_synthetic_col_layout(&u32_dt, &[262_145]);
    let list_dt = DType::List(Arc::new(elem_dt.clone()), Nullability::NonNullable);
    let list_layout =
        ListLayout::new(list_dt.clone(), elems_layout, offsets_layout, None).into_layout();

    let root_dt = DType::struct_(
        [
            ("l_orderkey", i64_dt.clone()),
            ("l_suppkey", i64_dt.clone()),
            ("lineitem_data", list_dt.clone()),
        ],
        Nullability::NonNullable,
    );
    let root = StructLayout::new(
        262_144,
        root_dt.clone(),
        vec![
            make_synthetic_col_layout(&i64_dt, &[131_072, 131_072]),
            make_synthetic_col_layout(&i64_dt, &[262_144]),
            list_layout,
        ],
    )
    .into_layout();

    // Without FieldMask narrowing, `l_comment` fragments into 8 x 32,768-row windows.
    let all_bounds = natural_chunk_boundaries(&root, None, &VortexSharedState::new())?;
    assert_eq!(all_bounds.len() - 1, 8);

    // Projecting only `l_orderkey`, `l_suppkey`, and `lineitem_data.[].{l_commitdate, l_receiptdate}`
    // ignores `l_comment` and preserves the clean 2 x 131,072-row boundaries!
    let masks = vec![
        FieldMask::Exact(FieldPath::from_name("l_orderkey")),
        FieldMask::Exact(FieldPath::from_name("l_suppkey")),
        FieldMask::Exact(
            FieldPath::from_name("lineitem_data")
                .push(Field::ElementType)
                .push("l_commitdate"),
        ),
        FieldMask::Exact(
            FieldPath::from_name("lineitem_data")
                .push(Field::ElementType)
                .push("l_receiptdate"),
        ),
    ];
    let narrowed_bounds = natural_chunk_boundaries_with_masks(
        &root,
        Some(&[FieldOrdinal(0), FieldOrdinal(1), FieldOrdinal(2)]),
        Some(&masks),
        &VortexSharedState::new(),
    )?;
    assert_eq!(narrowed_bounds.as_ref(), &[0, 131_072, 262_144]);

    // Verify `ExpansionRequest` -> `StructLowerer` produces the same 2-window `Plan::Concat`.
    let lambda = Lambda::new(
        ["x"],
        pack(
            [
                ("l_commitdate", get_item("l_commitdate", var("x"))),
                ("l_receiptdate", get_item("l_receiptdate", var("x"))),
            ],
            Nullability::NonNullable,
        ),
    )?;
    let proj = pack(
        [
            ("l_orderkey", col("l_orderkey")),
            ("l_suppkey", col("l_suppkey")),
            (
                "lineitem_data",
                list_transform(col("lineitem_data"), lambda),
            ),
        ],
        Nullability::NonNullable,
    )
    .bind(&root_dt)?;
    let qplan = ScanRequest::new(None, scandal::plan::Emit::Project(proj))
        .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
    let session = make_vortex_session();
    let scheduler = IoScheduler::new(IoLimits::unlimited(), None);
    let obj_id = scheduler.register(ObjectSpec::nvme("vx-nested-split-test", None));
    let registry = VortexLowererRegistry::with_builtins();
    let lowered = VortexLowerCx::new(
        &registry,
        Arc::from([]),
        &session,
        obj_id,
        global_next_share_id(),
    )
    .with_target_morsel_rows(qplan.hints().target_morsel_rows)
    .lower_selected(
        &root,
        qplan.demand_for(&root_dt),
        None,
        WindowSelection::All,
        Arc::new(VortexSharedState::new()),
    )?;
    match lowered.as_ref() {
        Plan::Concat(PartitionSequence::OnDemand(seq)) => {
            assert_eq!(seq.partition_count(), 2);
            assert_eq!(
                seq.row_index()
                    .ok_or_else(|| vortex_err!("expected exact physical positions"))?
                    .partition_row_range(0),
                0..131_072
            );
            assert_eq!(
                seq.row_index()
                    .ok_or_else(|| vortex_err!("expected exact physical positions"))?
                    .partition_row_range(1),
                131_072..262_144
            );
        }
        other => vortex_bail!("expected 2-window Plan::Concat, got {other:?}"),
    }

    // A fine-grained target can be smaller than the normal list split floor.
    let list_dt = DType::List(Arc::new(i32_dt.clone()), Nullability::NonNullable);
    let list = ListLayout::new(
        list_dt.clone(),
        make_synthetic_col_layout(&i32_dt, &[512]),
        make_synthetic_col_layout(&u32_dt, &[129]),
        None,
    )
    .into_layout();
    let root = StructLayout::new(
        128,
        DType::struct_([("vals", list_dt)], Nullability::NonNullable),
        vec![list],
    )
    .into_layout();
    let cuts = compute_split_windows(
        &root,
        Some(64),
        None,
        &Default::default(),
        &VortexSharedState::new(),
    )?;
    assert_eq!(
        cuts.into_iter().flatten().collect::<Vec<_>>(),
        (0..128).collect::<Vec<_>>()
    );

    // Also verify `Chunked<List>` with 1:1 fanout preserves 131,072-row chunks instead of
    // forcing `max_fanout = 64` (2,048-row sub-splits).
    let make_128k_list = || {
        ListLayout::new(
            DType::List(Arc::new(i32_dt.clone()), Nullability::NonNullable),
            make_synthetic_col_layout(&i32_dt, &[131_072]),
            make_synthetic_col_layout(&u32_dt, &[131_073]),
            None,
        )
        .into_layout()
    };
    let chunked_list_dt = DType::List(Arc::new(i32_dt.clone()), Nullability::NonNullable);
    let chunked_list = ChunkedLayout::new(
        262_144,
        chunked_list_dt.clone(),
        layout_children(vec![make_128k_list(), make_128k_list()]),
    )
    .into_layout();
    let chunked_root = StructLayout::new(
        262_144,
        DType::struct_([("vals", chunked_list_dt)], Nullability::NonNullable),
        vec![chunked_list],
    )
    .into_layout();
    let chunked_bounds = natural_chunk_boundaries(&chunked_root, None, &VortexSharedState::new())?;
    assert_eq!(chunked_bounds.as_ref(), &[0, 131_072, 262_144]);

    Ok(())
}

#[test]
fn flat_list_windows_distinguish_length_sum_from_raw_values() -> VortexResult<()> {
    let elem = DType::Primitive(PType::I32, Nullability::NonNullable);
    let list = DType::List(Arc::new(elem), Nullability::NonNullable);
    let dtype = DType::struct_([("xs", list.clone())], Nullability::NonNullable);
    let root = StructLayout::new(
        5_000,
        dtype.clone(),
        vec![make_synthetic_col_layout(&list, &[5_000])],
    )
    .into_layout();
    let session = make_vortex_session();
    let demand = |emit| {
        ScanRequest::new(None, emit)
            .for_expansion(&session)
            .demand_for(&dtype)
    };
    let raw = demand(Emit::Project(col("xs").bind(&dtype)?));
    let lengths = demand(Emit::scalar_aggregate(vec![
        AggRequest::expr(
            list_length(col("xs")).bind(&dtype)?,
            IntegerSum.bind(SumWidth::Wide),
        ),
        AggRequest::row_count(),
    ]));
    assert_eq!(raw.field_masks(), lengths.field_masks());

    let registry = VortexLowererRegistry::with_builtins();
    let cx = VortexLowerCx::new(
        &registry,
        Arc::from([SegmentSpec {
            offset: 0,
            length: 1024,
            alignment: Alignment::none(),
        }]),
        &session,
        scandal::io::ObjectId(1),
        global_next_share_id(),
    );
    let lower = |demand, state| {
        cx.clone().with_target_morsel_rows(None).lower_selected(
            &root,
            demand,
            None,
            WindowSelection::All,
            state,
        )
    };
    let shared = Arc::new(VortexSharedState::new());
    for _ in 0..2 {
        let values = lower(raw.clone(), shared.clone())?;
        let Plan::Concat(PartitionSequence::OnDemand(seq)) = values.as_ref() else {
            vortex_bail!("expected split list values, got {values:?}");
        };
        assert!(seq.partition_count() > 1);
        let counts = lower(lengths.clone(), shared.clone())?;
        let Plan::Struct { fields, row_count } = counts.as_ref() else {
            vortex_bail!("expected one length window");
        };
        assert_eq!(*row_count, 5_000);
        assert!(
            fields
                .split_advice(lengths.field_masks())
                .is_some_and(|advice| advice.preferred_cuts.is_empty())
        );
        let plans = fields.field_plans(lengths.field_masks())?;
        let Plan::Leaf(leaf) = plans[0].1.as_ref() else {
            vortex_bail!("expected flat list");
        };
        let mut reads = Vec::new();
        leaf.reads(&RowSet::from_range(0..5_000), &mut reads);
        assert_eq!(reads.len(), 1);
        assert!(!reads[0].scope_retain());
        reads.clear();
        leaf.reads(&RowSet::from_range(400..420), &mut reads);
        assert!(
            !reads[0].scope_retain(),
            "a selective filter does not split a physical leaf"
        );
        reads.clear();
        leaf.slice_window(400..420)
            .unwrap()
            .reads(&RowSet::from_range(0..20), &mut reads);
        assert!(
            reads[0].scope_retain(),
            "sibling windows can reuse the physical segment"
        );
    }

    let capped = Arc::new(VortexSharedState::new().with_max_morsel_rows(Some(1_000)));
    let plan = lower(lengths, capped)?;
    let Plan::Concat(PartitionSequence::OnDemand(seq)) = plan.as_ref() else {
        vortex_bail!("expected capped windows, got {plan:?}");
    };
    let index = seq
        .row_index()
        .ok_or_else(|| vortex_err!("missing row index"))?;
    assert_eq!(index.row_count(), 5_000);
    for i in 0..seq.partition_count() {
        let rows = index.partition_row_range(i);
        assert!(rows.end - rows.start <= 1_000);
    }
    Ok(())
}

#[test]
fn a_flat_length_input_keeps_short_sibling_boundaries_soft() -> VortexResult<()> {
    let list = DType::List(
        Arc::new(DType::Primitive(PType::I32, Nullability::NonNullable)),
        Nullability::NonNullable,
    );
    let dtype = DType::struct_(
        [("xs", list.clone()), ("ys", list.clone())],
        Nullability::NonNullable,
    );
    let root = StructLayout::new(
        2_000,
        dtype.clone(),
        vec![
            make_synthetic_col_layout(&list, &[2_000]),
            make_synthetic_col_layout(&list, &[1_500, 500]),
        ],
    )
    .into_layout();
    let sum = |name| -> VortexResult<_> {
        Ok(AggRequest::expr(
            list_length(col(name)).bind(&dtype)?,
            IntegerSum.bind(SumWidth::Wide),
        ))
    };
    let demand = ScanRequest::new(None, Emit::scalar_aggregate(vec![sum("xs")?, sum("ys")?]))
        .for_expansion(&make_vortex_session())
        .demand_for(&dtype);
    let splits = SplitDemand::new(Some(&demand), &dtype);
    let bounds = splits.boundaries(&root, None, &VortexSharedState::new())?;
    assert_eq!(bounds.as_ref(), &[0, 1_500, 2_000]);
    Ok(())
}

#[test]
fn sub_2m_tables_preserve_natural_chunks_and_narrow_active_columns() -> VortexResult<()> {
    // 1. Small table (<= 131,072 rows across 2 natural chunks):
    //    must preserve exact 2 natural chunks even when `target_morsel_rows = Some(16_384)`.
    let small = make_synthetic_struct_layout(&[&[65_536, 34_464], &[65_536, 34_464]]);
    let nat_small = VortexPlanBuilder::natural_chunk_windows(&small)?;
    assert_eq!(
        nat_small.as_deref(),
        Some(&[0..65_536, 65_536..100_000][..])
    );

    let session = make_vortex_session();
    let scheduler = IoScheduler::new(IoLimits::unlimited(), None);
    let obj_id = scheduler.register(ObjectSpec::nvme("vx-sub2m-test", None));
    let builder = VortexPlanBuilder::new(session, obj_id)
        .with_target_morsel_rows(Some(DEFAULT_VORTEX_MORSEL_ROWS));
    let lowered_small = builder.build(&small, Arc::from([]))?;
    match lowered_small.as_ref() {
        Plan::Concat(PartitionSequence::OnDemand(seq)) => {
            assert_eq!(seq.partition_count(), 2);
            assert_eq!(
                seq.row_index()
                    .ok_or_else(|| vortex_err!("expected exact physical positions"))?
                    .partition_row_range(0),
                0..65_536
            );
            assert_eq!(
                seq.row_index()
                    .ok_or_else(|| vortex_err!("expected exact physical positions"))?
                    .partition_row_range(1),
                65_536..100_000
            );
        }
        other => vortex_bail!("expected 2-chunk Plan::Concat for small table, got {other:?}"),
    }

    // 2. Column-selective `natural_chunk_windows_for_cols`: unprojected `c2` (e.g. `l_comment`
    //    split every 24,576 rows) must not fragment fixed-width `c0, c1` (32 x 65,536-row chunks).
    let chunks_64k = [65_536_u64; 32];
    let mut chunks_24k = vec![24_576_u64; 85];
    chunks_24k.push(32 * 65_536 - 85 * 24_576);
    let mixed = make_synthetic_struct_layout(&[&chunks_64k, &chunks_64k, &chunks_24k]);
    let all_cols = VortexPlanBuilder::natural_chunk_windows(&mixed)?;
    assert!(
        all_cols.as_ref().is_some_and(|w| w.len() > 32),
        "sampling all columns unions jagged c2 boundaries"
    );

    let projected_only = ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]);
    let narrowed =
        VortexPlanBuilder::natural_chunk_windows_for_cols(&mixed, Some(&projected_only))?;
    assert_eq!(narrowed.as_ref().map(Vec::len), Some(32));
    assert_eq!(
        narrowed.as_deref().and_then(|w| w.first()),
        Some(&(0..65_536))
    );

    // 3. Medium table with < 32 chunks (`orders`-like 23 x 65,536 = 1.5M rows) smoothly preserves
    //    its 23 natural chunk boundaries instead of falling off a cliff to synthetic slicing.
    let orders_like = make_synthetic_struct_layout(&[&[65_536_u64; 23], &[65_536_u64; 23]]);
    let orders_windows = VortexPlanBuilder::natural_chunk_windows(&orders_like)?;
    assert_eq!(orders_windows.as_ref().map(Vec::len), Some(23));

    Ok(())
}

/// A pruned slice must share the file split index and translate between file and local
/// ordinals, including when both ends cut through a chunk.
#[test]
fn pruned_struct_reuses_splits_and_clips_only_boundary_chunks() -> VortexResult<()> {
    let layout = make_synthetic_struct_layout(&[&[8192; 1024]]);
    let session = make_vortex_session();
    let scheduler = IoScheduler::new(IoLimits::unlimited(), None);
    let registry = VortexLowererRegistry::with_builtins();
    let cx = VortexLowerCx::new(
        &registry,
        Arc::from([]),
        &session,
        scheduler.register(ObjectSpec::nvme("vx-clipped", None)),
        global_next_share_id(),
    );
    let start = 1000 * 8192;
    for target in [None, Some(8192)] {
        let view = cx
            .with_row_window(Some(start + 5..start + 2 * 8192 + 7))
            .with_target_morsel_rows(target);
        let plan = view.lower(&layout)?;
        let Plan::Concat(PartitionSequence::OnDemand(seq)) = plan.as_ref() else {
            vortex_bail!("expected a sequence, got {plan:?}");
        };
        let index = cx.shared_state().get_or_try_morsel_windows(
            &layout,
            None,
            &Default::default(),
            target,
            || vortex_bail!("split index was not cached"),
        )?;
        // Cache, sequence and this local handle all reference the same file index.
        assert_eq!(Arc::strong_count(&index), 3);
        assert_eq!(seq.partition_count(), 3);
        assert_eq!(
            seq.row_index()
                .ok_or_else(|| vortex_err!("expected exact physical positions"))?
                .row_count(),
            16_386
        );
        for (idx, expected) in [0..8187, 8187..16_379, 16_379..16_386]
            .into_iter()
            .enumerate()
        {
            assert_eq!(
                seq.row_index()
                    .ok_or_else(|| vortex_err!("expected exact physical positions"))?
                    .partition_row_range(idx),
                expected
            );
            assert_eq!(
                seq.partition_plan(idx, None)?.row_domain().estimated_rows(),
                expected.end - expected.start
            );
        }
        assert!(seq.partition_plan(3, None).is_err());
        let single = view
            .with_row_window(Some(start..start + 8192))
            .lower(&layout)?;
        assert!(matches!(
            single.as_ref(),
            Plan::Struct {
                row_count: 8192,
                ..
            }
        ));
        let empty = view
            .with_row_window(Some(start + 1..start + 1))
            .lower(&layout)?;
        assert_eq!(empty.row_domain().estimated_rows(), 0);
    }
    // A larger target changes the partition even with the same layout and shared state.
    let large = cx
        .with_target_morsel_rows(Some(layout.row_count()))
        .lower(&layout)?;
    assert!(matches!(large.as_ref(), Plan::Struct { .. }));
    Ok(())
}

#[test]
fn subdivided_natural_windows_stay_8192_aligned() -> VortexResult<()> {
    let i32_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    // 2 natural chunks of 262,144 rows each (524,288 total): fewer than min_windows so
    // `compute_split_windows` / `natural_chunk_windows_for_cols_with_workers` must subdivide them,
    // and every interior boundary must stay 8,192-aligned (`ZoneWindow::aligned()`).
    let col = make_synthetic_col_layout(&i32_dt, &[262_144, 262_144]);
    let root = StructLayout::new(
        524_288,
        DType::struct_([("a", i32_dt.clone())], Nullability::NonNullable),
        vec![col],
    )
    .into_layout();
    let windows = VortexPlanBuilder::natural_chunk_windows_for_cols_with_workers(&root, None, 16)?
        .expect("expected subdivided windows");
    assert!(windows.len() >= 4);
    for w in &windows {
        assert_eq!(w.start % 8_192, 0, "window start {w:?} not 8192-aligned");
        if w.end < 524_288 {
            assert_eq!(w.end % 8_192, 0, "window end {w:?} not 8192-aligned");
        }
    }

    // Non-power-of-2 row count (1,000,000 rows) with workers = 8 and 16 must also keep
    // every interior boundary 8,192-aligned.
    let col_1m = make_synthetic_col_layout(&i32_dt, &[1_000_000]);
    let root_1m = StructLayout::new(
        1_000_000,
        DType::struct_([("a", i32_dt.clone())], Nullability::NonNullable),
        vec![col_1m],
    )
    .into_layout();
    for workers in [8, 16] {
        let state = VortexSharedState::new().with_expected_workers(workers);
        let cuts = compute_split_windows(&root_1m, None, None, &Default::default(), &state)?;
        assert!(cuts.len() > 1);
        for w in &cuts {
            assert_eq!(
                w.start % 8_192,
                0,
                "workers={workers} start {w:?} not 8192-aligned"
            );
            if w.end < 1_000_000 {
                assert_eq!(
                    w.end % 8_192,
                    0,
                    "workers={workers} end {w:?} not 8192-aligned"
                );
            }
        }
    }
    Ok(())
}

#[test]
fn partitioned_struct_lowerer_does_not_double_split() -> VortexResult<()> {
    let i32_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let col = make_synthetic_col_layout(&i32_dt, &[131_072, 131_072]);
    let root = StructLayout::new(
        262_144,
        DType::struct_([("a", i32_dt.clone())], Nullability::NonNullable),
        vec![col],
    )
    .into_layout();
    let session = make_vortex_session();
    let registry = VortexLowererRegistry::with_builtins();
    let cx = VortexLowerCx::new(
        &registry,
        Arc::from([]),
        &session,
        scandal::io::ObjectId(1),
        Arc::new(std::sync::atomic::AtomicU64::new(1)),
    )
    .with_target_morsel_rows(Some(65_536));

    // Lowering a pre-split morsel window with `with_partitioned_struct()` must produce
    // `Plan::Struct` directly without re-splitting into a nested `Plan::Partitioned`.
    let lowered = cx
        .with_row_window(Some(0..131_072))
        .with_partitioned_struct()
        .lower(&root)?;
    assert!(matches!(
        lowered.as_ref(),
        Plan::Struct {
            row_count: 131_072,
            ..
        }
    ));
    Ok(())
}

#[test]
fn projections_differing_after_sixteen_fields_keep_independent_split_indexes() -> VortexResult<()> {
    let layout = make_synthetic_struct_layout(&[&[8192_u64; 3][..]; 18]);
    let state = VortexSharedState::new();
    let mut columns: Vec<_> = (0..17).map(FieldOrdinal).collect();
    let first = state
        .get_or_try_natural_windows(&layout, Some(&columns), || Ok(vec![0..8192, 8192..24576]))?;
    columns[16] = FieldOrdinal(17);
    state
        .get_or_try_natural_windows(&layout, Some(&columns), || Ok(vec![0..16384, 16384..24576]))?;
    columns[16] = FieldOrdinal(16);
    let hit = state.get_or_try_natural_windows(&layout, Some(&columns), || {
        vortex_bail!("unrelated projection evicted the first index")
    })?;
    assert!(Arc::ptr_eq(&hit, &first));
    Ok(())
}
