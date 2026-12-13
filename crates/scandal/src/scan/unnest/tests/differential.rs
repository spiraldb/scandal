//! Parent selection and element selection use different coordinates.

use std::sync::Arc;

use vortex_array::dtype::{DType, FieldNames, FieldPath, Nullability, StructFields};
use vortex_error::VortexResult;

use crate::compile::Blueprint;
use crate::format::ScanSpec;
use crate::plan::{
    Chunking, Emit, ListMapping, Plan, RowIdLeaf, RowSet, UnnestNullHandling, UnnestSpec, col, eq,
    list_contains, lit, root,
};
use crate::scan::{OrderMode, Scan};
use crate::split::ResolvedDeleteSource;

use super::{ViewFields, collect_rows, metadata};

#[derive(Clone, Copy, Debug)]
enum Selection {
    All,
    Contains,
    MatchingElements(u64),
}

impl Selection {
    fn expected(self, parents: &[Option<Vec<u64>>]) -> Vec<(u64, Option<u64>)> {
        let mut rows = Vec::new();
        for (id, items) in parents.iter().enumerate() {
            if id == 1 {
                continue;
            }
            let items = items.as_deref().unwrap_or_default();
            if !matches!(self, Self::All) && !items.contains(&1) {
                continue;
            }
            if items.is_empty() {
                rows.push((id as u64, None));
            }
            for &item in items {
                if !matches!(self, Self::MatchingElements(value) if value != item) {
                    rows.push((id as u64, Some(item)));
                }
            }
        }
        rows
    }

    fn compile(self, dtype: &DType) -> VortexResult<(ScanSpec, DType)> {
        let path = FieldPath::from_name("items");
        let mode = UnnestNullHandling::PreserveNullsAndEmpty;
        let output = UnnestSpec::virtual_row_dtype(dtype, &path, mode)?;
        let mut spec =
            UnnestSpec::new(path.clone(), root().bind(&output)?).with_null_handling(mode);
        let filter = match self {
            Self::All => None,
            _ => Some(list_contains(col("items"), lit(1_u64)).bind(dtype)?),
        };
        if let Self::MatchingElements(value) = self {
            let elem = UnnestSpec::elem_dtype(dtype, &path)?;
            spec = spec.with_element_filter(eq(root(), lit(value)).bind(&elem)?);
        }
        let bp = Blueprint::compile_emit(filter, Emit::unnest(spec));
        Ok((ScanSpec::new(Arc::new(bp)), output))
    }
}

fn input(mapping: ListMapping, elements: Arc<Plan>) -> Arc<Plan> {
    let parents = RowIdLeaf::new(0, 6).into_plan();
    let items = Arc::new(Plan::List {
        row_count: 6,
        dtype: DType::List(Arc::new(elements.dtype().clone()), Nullability::Nullable),
        mapping,
        elements,
        validity: Some(metadata([true, true, true, true, false, true])),
    });
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["items", "id"]),
            vec![items.dtype().clone(), parents.dtype().clone()],
        ),
        Nullability::NonNullable,
    );
    let data = Arc::new(Plan::Struct {
        row_count: 6,
        fields: Arc::new(ViewFields {
            validity: None,
            dtype,
            columns: [items, parents],
        }),
    });
    Arc::new(Plan::Deleted {
        data,
        deletes: Arc::new(ResolvedDeleteSource::new(RowSet::from_range(1..2))),
    })
}

#[test]
fn parent_contains_preserves_siblings_across_layouts_and_limits() -> VortexResult<()> {
    let parents = vec![
        Some(vec![4, 2]),
        Some(vec![0, 1]),
        Some(vec![0, 1]),
        Some(vec![1, 1, 2]),
        None,
        Some(vec![]),
    ];
    // Parent zero matches element 2 but fails contains(1).
    // The deleted parent shares a span with a live parent. The null parent
    // hides a physical match, and a repeated match must be replayed twice.
    let views = input(
        ListMapping::Views {
            offsets: metadata([4_u32, 0, 0, 1, 1, 0]),
            sizes: metadata([2_u32, 2, 2, 3, 3, 0]),
        },
        metadata([0_u64, 1, 1, 2, 4, 2]),
    );
    let offsets = input(
        ListMapping::Offsets(metadata([0_u32, 2, 4, 6, 9, 9, 9])),
        metadata([4_u64, 2, 0, 1, 0, 1, 1, 1, 2]),
    );
    let selected = Arc::new(Plan::Selected {
        data: Arc::clone(&views),
        restriction: crate::RowRestriction::Exclude(RowSet::from_range(2..3)),
    });
    for (layout, plan, excluded) in [
        ("views", views, None),
        ("offsets", offsets, None),
        ("selected views", selected, Some(2)),
    ] {
        for selection in [
            Selection::All,
            Selection::Contains,
            Selection::MatchingElements(1),
            Selection::MatchingElements(2),
        ] {
            let (spec, output) = selection.compile(plan.dtype())?;
            for order in [OrderMode::RowOrdered, OrderMode::Reverse] {
                let mut expected = selection.expected(&parents);
                expected.retain(|(id, _)| Some(*id) != excluded);
                if order == OrderMode::Reverse {
                    expected.reverse();
                }
                for (max_rows, limit) in [(1, None), (3, Some(2)), (4, None)] {
                    let builder = Scan::builder(Arc::clone(&plan), spec.clone(), order)?
                        .with_chunking(Chunking::Aligned { max_rows });
                    let scan = match limit {
                        Some(n) => builder.with_row_limit(n).start(),
                        None => builder.start(),
                    };
                    let actual = collect_rows(&scan, &output, max_rows)?;
                    let end = limit.map_or(expected.len(), |n| expected.len().min(n as usize));
                    assert_eq!(
                        actual,
                        expected[..end],
                        "{layout} {selection:?} {order:?} page={max_rows} limit={limit:?}"
                    );
                }
            }
        }
    }
    Ok(())
}
