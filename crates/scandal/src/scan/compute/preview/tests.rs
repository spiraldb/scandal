use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use vortex_array::ArrayRef;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::format::SubtreeDemand;
use crate::io::{ByteRead, FetchPriority, IoIntent, IoRequest, ObjectId, ReadTarget};
use crate::plan::{
    DecodeContext, FieldMask, LeafNode, ListMapping, PartitionRowIndex, PartitionSource, Plan,
    ReadBuffers, RowSet,
};

use super::{MAX_NODES, MAX_REQUESTS, preview_elements};

static UINT: DType = DType::Primitive(PType::U32, Nullability::NonNullable);

fn request(object: u32, row: u64) -> IoRequest {
    IoRequest::new(
        ReadTarget::new(ObjectId(object), ByteRead::range(row * 4, 4)),
        IoIntent::Fetch(FetchPriority::Normal),
    )
}

#[derive(Debug)]
struct Pages {
    object: u32,
    count: u64,
}

impl Pages {
    fn plan(object: u32, count: u64) -> Arc<Plan> {
        Arc::new(Plan::Leaf(Arc::new(Self { object, count })))
    }
}

impl LeafNode for Pages {
    fn dtype(&self) -> &DType {
        &UINT
    }

    fn row_count(&self) -> u64 {
        self.count
    }

    fn reads(
        &self,
        rows: &RowSet,
        _: &crate::plan::ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        if let Some(range) = rows.bounds() {
            assert!(range.end <= self.count);
            out.extend(range.map(|row| request(self.object, row)));
        }
        Ok(crate::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        _: &RowSet,
        _: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        vortex_bail!("preview attempted to decode")
    }
}

#[derive(Debug, Default)]
struct Virtual {
    opened: AtomicUsize,
    poison: Option<usize>,
}

impl PartitionSource for Virtual {
    fn dtype(&self) -> &DType {
        &UINT
    }

    fn partition_count(&self) -> usize {
        1_000_000
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn partition_plan(&self, idx: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        assert!(self.opened.fetch_add(1, Ordering::Relaxed) < MAX_NODES);
        if self.poison == Some(idx) {
            vortex_bail!("cannot lower partition {idx}")
        }
        if self.poison.is_some() {
            let object = u32::try_from(idx).map_err(|_| vortex_err!("invalid index {idx}"))?;
            return Ok(Pages::plan(object, 1));
        }
        Ok(Arc::new(Plan::Empty {
            dtype: UINT.clone(),
        }))
    }
}

impl PartitionRowIndex for Virtual {
    fn row_count(&self) -> u64 {
        self.partition_count() as u64
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        idx as u64..idx as u64 + 1
    }
}

#[test]
fn virtual_preview_bounds_work_even_if_every_child_is_pruned() {
    let source = Arc::new(Virtual::default());
    let plan = Plan::from_partition_source(Arc::<Virtual>::clone(&source));
    let all = RowSet::from_range(0..source.row_count());
    assert!(preview_elements(&plan, &all, &[FieldMask::All]).is_none());
    assert_eq!(source.opened.load(Ordering::Relaxed), 0);

    let partial = RowSet::from_range(1..source.row_count());
    assert!(preview_elements(&plan, &partial, &[FieldMask::All]).is_none());
    assert!(source.opened.load(Ordering::Relaxed) < MAX_NODES);
}

#[test]
fn sparse_preview_seeks_over_poison_and_discards_the_whole_offer_on_error() {
    let source = Arc::new(Virtual {
        poison: Some(500_000),
        ..Virtual::default()
    });
    let plan = Plan::from_partition_source(Arc::<Virtual>::clone(&source));
    let preview = |rows| {
        preview_elements(
            &plan,
            &RowSet::from_indices(rows).unwrap(),
            &[FieldMask::All],
        )
    };
    assert_eq!(
        preview(vec![4, 999_999]),
        Some((false, vec![request(4, 0), request(999_999, 0)]))
    );
    assert_eq!(source.opened.load(Ordering::Relaxed), 2);
    assert!(preview(vec![4, 500_000, 999_999]).is_none());
    assert_eq!(source.opened.load(Ordering::Relaxed), 4);
}

#[test]
fn oversized_leaf_is_not_partially_offered() {
    let count = MAX_REQUESTS as u64 + 1;
    let rows = RowSet::from_range(0..count);
    assert!(preview_elements(&Pages::plan(1, count), &rows, &[FieldMask::All]).is_none());
}

#[test]
fn split_offsets_still_include_inner_view_sizes_and_all_element_pages() {
    let inner = Arc::new(Plan::List {
        dtype: DType::List(Arc::new(UINT.clone()), Nullability::NonNullable),
        row_count: 1,
        mapping: ListMapping::Views {
            offsets: Pages::plan(2, 1),
            sizes: Pages::plan(3, 1),
        },
        elements: Pages::plan(4, 2),
        validity: None,
    });
    let outer = Plan::List {
        dtype: DType::List(Arc::new(inner.dtype().clone()), Nullability::NonNullable),
        row_count: 3,
        mapping: ListMapping::Offsets(Pages::plan(1, 4)),
        elements: inner,
        validity: None,
    };
    let rows = RowSet::from_range(2..3);
    let expected = vec![
        request(1, 2),
        request(1, 3),
        request(2, 0),
        request(3, 0),
        request(4, 0),
        request(4, 1),
    ];
    assert_eq!(
        preview_elements(&outer, &rows, &[FieldMask::All]),
        Some((false, expected))
    );
}
