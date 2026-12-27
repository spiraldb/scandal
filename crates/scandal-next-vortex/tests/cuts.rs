#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::clone_on_ref_ptr,
        clippy::expect_used,
        clippy::panic,
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
#[path = "../../scandal-next/tests/support/image.rs"]
mod image;

use std::sync::Arc;

use scandal::FieldOrdinal;
use scandal_next::fields::Path;
use scandal_next::plan::{Children, ColumnPlan, Cuts, Input, Inputs, Need, Plan, Shape, Step};
use scandal_next::scan::{Query, Wanted};
use scandal_next_vortex::open;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{DictArray, PrimitiveArray, StructArray};
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_buffer::ByteBufferMut;
use vortex_error::VortexResult;
use vortex_file::WriteOptionsSessionExt;
use vortex_io::runtime::single::block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex_layout::layouts::table::TableStrategy;
use vortex_pco::Pco;
use vortex_zstd::Zstd;

#[test]
fn compressed_pages() -> VortexResult<()> {
    let session = scandal::session::new_scan_session().with::<RuntimeSession>();
    vortex_layout::initialize(&session);
    vortex_file::register_default_encodings(&session);
    vortex_zstd::initialize(&session);
    let mut ctx = ExecutionCtx::new(session.clone());
    let values = PrimitiveArray::from_iter(0..524288i64);
    let zstd = Zstd::from_primitive(&values, 1, 131072, &mut ctx)?;
    let pco = Pco::from_primitive(values.as_view(), 1, 131072, &mut ctx)?;
    let whole = Zstd::from_primitive(&values, 1, 524288, &mut ctx)?;
    let codes = PrimitiveArray::from_iter(0..524288u32);
    let framed = Zstd::from_primitive(&codes, 1, 131072, &mut ctx)?;
    let dict = DictArray::try_new(codes.into_array(), whole.clone().into_array())?;
    let framed = DictArray::try_new(framed.into_array(), values.clone().into_array())?;
    let table = StructArray::from_fields(&[
        ("z", zstd.into_array()),
        ("p", pco.into_array()),
        ("i", values.into_array()),
        ("w", whole.into_array()),
        ("d", dict.into_array()),
        ("f", framed.into_array()),
    ])?;
    let bytes = block_on(|handle| async {
        let session = session.clone().with_handle(handle);
        let flat = Arc::new(FlatLayoutStrategy::default());
        let options = session
            .write_options()
            .disable_editions()
            .with_strategy(Arc::new(TableStrategy::new(flat.clone(), flat)));
        let mut out = ByteBufferMut::empty();
        options
            .write(&mut out, table.into_array().to_array_stream())
            .await
            .unwrap();
        out.freeze()
    });
    let get = |s: scandal_next::plan::Span| {
        bytes.slice_unaligned(s.offset as usize..s.offset as usize + s.len as usize)
    };
    let plan = scandal_next::seam::load(&open(0, bytes.len() as u64, &session), &session, |s| {
        Ok(get(s))
    })?;
    let inline = std::env::var("FLAT_LAYOUT_INLINE_ARRAY_NODE").is_ok_and(|v| v == "1");
    for i in 0..6 {
        let field = plan.field(i)?;
        let Shape::Leaf(leaf) = field.shape() else {
            panic!("expected flat column")
        };
        let [Need::Bytes(s)] = leaf.inputs() else {
            panic!()
        };
        let Step::Ready(opened, _) = leaf.open(&Inputs(&[Input::Bytes(get(*s))]))? else {
            panic!()
        };
        let expected = if i == 2 {
            Cuts::Anywhere
        } else if i == 3 || i == 4 {
            Cuts::Whole
        } else {
            Cuts::At(Arc::from([131072, 262144, 393216]))
        };
        assert_eq!(
            &leaf.cuts(None),
            if inline { &expected } else { &Cuts::Unknown }
        );
        let cuts = leaf.cuts(Some(&opened));
        assert_eq!(cuts, expected, "field {i}");
        if let Cuts::At(ends) = cuts {
            let Cuts::At(again) = leaf.cuts(Some(&opened)) else {
                panic!()
            };
            assert!(
                Arc::ptr_eq(&ends, &again),
                "rebuilt frame index for field {i}"
            );
        }
    }
    for (batch, width, chunked, last) in [
        (0, 3, false, 2),
        (131072, 4, false, 3),
        (131072, 4, false, 4),
        (131072, 3, false, 2),
        (131072, 3, true, 2),
    ] {
        let plan = if chunked {
            let parts = [0..262144i64, 262144..524288]
                .map(|r| ColumnPlan::resident(PrimitiveArray::from_iter(r).into_array()));
            let values = Arc::new(ColumnPlan::concat(parts[0].dtype().clone(), parts.into())?);
            let columns = Children::resident(vec![
                plan.field(0)?,
                plan.field(1)?,
                values,
                plan.field(3)?,
                plan.field(4)?,
                plan.field(5)?,
            ]);
            Arc::new(Plan::group(plan.rows(), plan.dtype().clone(), columns)?)
        } else {
            (*plan).clone()
        };
        let emit = Path::project(
            plan.dtype(),
            (0..width - 1)
                .chain([last])
                .map(|i| FieldOrdinal(i).into())
                .collect(),
        )?;
        let query = Query {
            rows: None,
            filter: None,
            emit,
            ordered: true,
            wanted: Wanted::All,
        };
        let setup = image::Setup {
            sources: image::one(b"file"),
            batch,
            ..Default::default()
        };
        let out = image::scan(plan, query, &session, setup, |_, s| {
            Ok(bytes.slice_unaligned(s.start as usize..s.end as usize))
        })?;
        let mut start = 0;
        let mut frames = 0;
        for batch in out.batches {
            let array = batch.array.execute::<StructArray>(&mut ctx)?;
            let end = start + array.len();
            for i in 0..width {
                let col = array
                    .unmasked_field(i)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?;
                assert!(
                    col.to_buffer::<i64>()
                        .iter()
                        .copied()
                        .eq(start as i64..end as i64)
                );
                // Both decompressors visit precisely the intersected units.
                let unit = match i {
                    0 | 1 => 131072,
                    3 => 524288,
                    _ => continue,
                };
                if i != 3 || start == 0 {
                    frames += end.div_ceil(unit) - start / unit;
                }
            }
            start = end;
        }
        assert_eq!(start, 524288);
        // Each compressed frame is taken apart once, and each page read and opened once.
        assert_eq!(frames, 8 + usize::from(width == 4));
        assert!(out.reads <= (width - usize::from(chunked)) as u64);
        eprintln!("batch={batch} width={width} frames={frames}");
    }
    Ok(())
}
