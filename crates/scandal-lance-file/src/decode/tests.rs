use std::sync::Arc;

use arrow58::datatypes::{DataType, Field as ArrowField};
use futures::FutureExt;
use lance_core::{cache::LanceCache, datatypes::Field};
use lance_encoding::{
    BufferScheduler,
    decoder::{ColumnInfo, FilterExpression, PageEncoding, PageInfo, SchedulerContext},
    format::{
        metadata::{ConstantLayout, PageLayout, RepDefLayer, page_layout::Layout},
        pb23,
    },
};
use vortex_error::{VortexResult, vortex_err};

use super::Columns;
use crate::external;

#[test]
fn only_selected_indexed_pages_are_rejected_before_initialization() -> VortexResult<()> {
    let nulls = PageLayout {
        layout: Some(Layout::ConstantLayout(ConstantLayout {
            layers: vec![RepDefLayer::RepdefNullableItem as i32],
            ..Default::default()
        })),
    };
    // Deliberately omit all buffers. Entering the dictionary loader would
    // produce a malformed-page error or try to launch a Tokio task.
    let indexed = pb23::PlanarLayout {
        structure: Some(pb23::StructuralPlane {
            codec: Some(pb23::structural_plane::Codec::Sparse(Default::default())),
        }),
        values: Some(pb23::ValuePlane {
            codec: Some(pb23::value_plane::Codec::Indexed(Default::default())),
        }),
    };
    let pages = [
        nulls.clone().into(),
        PageEncoding::Planar(indexed),
        nulls.into(),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, encoding)| PageInfo {
        encoding,
        num_rows: 4,
        priority: 4 * i as u64,
        buffer_offsets_and_sizes: Arc::from([]),
    })
    .collect();
    let column = ColumnInfo::new(0, pages, Vec::new(), Default::default());
    let field = Field::try_from(&ArrowField::new("s", DataType::Utf8, true)).map_err(external)?;
    let mut scheduler = Columns::project(&[field], vec![Arc::new(column)])?
        .pop()
        .ok_or_else(|| vortex_err!("missing field scheduler"))?;
    let context = SchedulerContext::new(
        Arc::new(BufferScheduler::new(Default::default())),
        Arc::new(LanceCache::no_cache()),
    );
    let filter = FilterExpression::no_filter();
    scheduler
        .initialize(Some(&[2..4, 8..10]), &filter, &context)
        .now_or_never()
        .ok_or_else(|| vortex_err!("unexpected wait for constant pages"))?
        .map_err(external)?;
    let result = scheduler
        .initialize(Some(&[2..5, 8..10]), &filter, &context)
        .now_or_never()
        .ok_or_else(|| vortex_err!("unexpected wait for indexed page"))?;
    assert!(result.is_err_and(|e| e.to_string().contains("indexed sparse dictionaries")));
    Ok(())
}
