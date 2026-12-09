use std::sync::Arc;

use vortex_array::ArrayContext;
use vortex_array::dtype::{DType, FieldPath, Nullability, PType};
use vortex_error::{VortexResult, vortex_bail};
use vortex_expr::{col, get_item, pack, var};
use vortex_layout::layouts::chunked::ChunkedLayout;
use vortex_layout::layouts::flat::FlatLayout;
use vortex_layout::layouts::list::ListLayout;
use vortex_layout::layouts::struct_::StructLayout;
use vortex_layout::segments::SegmentId;
use vortex_layout::{LayoutRef, layout_children};
use vortex_session::registry::ReadContext;

use scandal::io::{IoLimits, IoScheduler, ObjectSpec};
use scandal::plan::{ColMask, Field, FieldId, FieldMask, Lambda, Plan, list_transform};

use crate::query_plan::global_next_share_id;
use crate::{
    DEFAULT_MAX_MORSEL_ROWS, DEFAULT_MIN_MORSEL_ROWS, DEFAULT_VORTEX_MORSEL_ROWS,
    UnreachableSegmentSource, VortexLowerCx, VortexLowererRegistry, VortexPlanBuilder,
    VortexQueryPlan, VortexSharedState, natural_chunk_boundaries,
    natural_chunk_boundaries_with_masks,
};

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
        Arc::new(UnreachableSegmentSource),
        Arc::from([]),
        &session,
        obj_id,
        global_next_share_id(),
    )
    .with_target_morsel_rows(None)
    .with_window_and_state(None, Arc::new(cap_100k()));
    let plan_128k = registry.lower(&one_128k, &cx)?;
    match plan_128k.as_ref() {
        Plan::Sequence(seq) => {
            assert_eq!(seq.len(), 2);
            assert_eq!(seq.child_row_range(0), 0..65_536);
            assert_eq!(seq.child_row_range(1), 65_536..131_072);
        }
        other => vortex_bail!("expected Plan::Sequence, got {other:?}"),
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

    // 4. Soft-sliver (< 8,192 rows) merging works by default (`max_morsel_rows = None`),
    //    while unanimous hard (< 8,192 rows) boundaries are preserved:
    let staggered = make_synthetic_struct_layout(&[&[65_536, 65_536], &[65_000, 63_000, 3_072]]);
    let staggered_bounds = natural_chunk_boundaries(&staggered, None, &VortexSharedState::new())?;
    assert_eq!(staggered_bounds.as_ref(), &[0, 65_000, 131_072]);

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
        Some(&[FieldId(0), FieldId(1), FieldId(2)]),
        Some(&masks),
        &VortexSharedState::new(),
    )?;
    assert_eq!(narrowed_bounds.as_ref(), &[0, 131_072, 262_144]);

    // Verify `VortexQueryPlan` -> `StructLowerer` produces the same 2-window `Plan::Sequence`.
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
    let qplan = VortexQueryPlan::compile_project(None, proj, &root_dt);
    let session = make_vortex_session();
    let scheduler = IoScheduler::new(IoLimits::unlimited(), None);
    let obj_id = scheduler.register(ObjectSpec::nvme("vx-nested-split-test", None));
    let registry = VortexLowererRegistry::with_builtins();
    let cx = qplan
        .configure_lower_cx(VortexLowerCx::new(
            &registry,
            Arc::new(UnreachableSegmentSource),
            Arc::from([]),
            &session,
            obj_id,
            global_next_share_id(),
        ))
        .with_window_and_state(None, Arc::new(VortexSharedState::new()));
    let lowered = registry.lower(&root, &cx)?;
    match lowered.as_ref() {
        Plan::Sequence(seq) => {
            assert_eq!(seq.len(), 2);
            assert_eq!(seq.child_row_range(0), 0..131_072);
            assert_eq!(seq.child_row_range(1), 131_072..262_144);
        }
        other => vortex_bail!("expected 2-window Plan::Sequence, got {other:?}"),
    }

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
fn sub_2m_tables_preserve_natural_chunks_and_narrow_active_columns() -> VortexResult<()> {
    // 1. `customer`-sized layout (150,000 rows = 131,072 + 18,928 -> 2 natural chunks <= 131,072):
    //    must preserve exact 2 natural chunks even when `target_morsel_rows = Some(16_384)`!
    let customer = make_synthetic_struct_layout(&[&[131_072, 18_928], &[131_072, 18_928]]);
    let nat_customer = VortexPlanBuilder::natural_chunk_windows(&customer)?;
    assert_eq!(
        nat_customer.as_deref(),
        Some(&[0..131_072, 131_072..150_000][..])
    );

    let session = make_vortex_session();
    let scheduler = IoScheduler::new(IoLimits::unlimited(), None);
    let obj_id = scheduler.register(ObjectSpec::nvme("vx-sub2m-test", None));
    let builder = VortexPlanBuilder::new(session, obj_id)
        .with_target_morsel_rows(Some(DEFAULT_VORTEX_MORSEL_ROWS));
    let lowered_customer =
        builder.build(&customer, Arc::new(UnreachableSegmentSource), Arc::from([]))?;
    match lowered_customer.as_ref() {
        Plan::Sequence(seq) => {
            assert_eq!(seq.len(), 2);
            assert_eq!(seq.child_row_range(0), 0..131_072);
            assert_eq!(seq.child_row_range(1), 131_072..150_000);
        }
        other => vortex_bail!("expected 2-chunk Plan::Sequence for customer, got {other:?}"),
    }

    // 2. Column-selective `natural_chunk_windows_for_cols`: unprojected `c2` (e.g. `o_comment`
    //    split every 24,576 rows) must not fragment fixed-width `c0, c1` (65,536-row chunks)!
    let mixed = make_synthetic_struct_layout(&[
        &[65_536, 65_536, 65_536, 65_536],
        &[65_536, 65_536, 65_536, 65_536],
        &[
            24_576, 24_576, 24_576, 24_576, 24_576, 24_576, 24_576, 24_576, 24_576, 24_576, 16_384,
        ],
    ]);
    let all_cols = VortexPlanBuilder::natural_chunk_windows(&mixed)?;
    assert!(
        all_cols.as_ref().is_some_and(|w| w.len() > 4),
        "sampling all columns unions jagged c2 boundaries"
    );

    let projected_only = ColMask::from_indices(vec![FieldId(0), FieldId(1)]);
    let narrowed =
        VortexPlanBuilder::natural_chunk_windows_for_cols(&mixed, Some(&projected_only))?;
    assert_eq!(
        narrowed.as_deref(),
        Some(
            &[
                0..65_536,
                65_536..131_072,
                131_072..196_608,
                196_608..262_144
            ][..]
        )
    );

    // 3. Oversized 2-chunk file (2 x 500,000 rows > 131,072 with < 16 chunks) still sub-splits
    //    so multi-worker parallelism isn't starved on giant monolithic segments.
    let giant_two_chunk = make_synthetic_struct_layout(&[&[500_000, 500_000]]);
    assert!(VortexPlanBuilder::natural_chunk_windows(&giant_two_chunk)?.is_none());

    Ok(())
}
