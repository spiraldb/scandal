//! Opening a footer fixes physical coordinates. Expansion binds a fresh query.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_error::VortexResult;

use super::{CountKept, int};
use crate::format::{Directory, ExpansionRequest, FileFormat, LayoutRequirements};
use crate::io::{IoLimits, IoScheduler, ObjectSpec};
use crate::operator::scan::ScanRequest;
use crate::plan::{FieldId, LazyLayout, LazyNode, NodeIo, Plan, RowSet, col, eq, lit};
use crate::split::ResolvedDeleteSource;

#[derive(Debug)]
struct Format(Arc<Footer>);

impl FileFormat for Format {
    fn name(&self) -> &'static str {
        "reordered"
    }

    fn extension(&self) -> &'static str {
        "reordered"
    }

    fn open<'a>(
        &'a self,
        _: &'a ObjectSpec,
        _: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        Box::pin(async move { Ok(self.0.clone() as Arc<dyn LazyNode>) })
    }
}

#[derive(Debug)]
struct Footer {
    dtype: DType,
    expansions: AtomicUsize,
}

impl LazyNode for Footer {
    fn layout(&self) -> LazyLayout<'_> {
        LazyLayout::Opaque
    }

    fn is_reusable_metadata(&self) -> bool {
        true
    }

    fn estimated_physical_rows(&self) -> u64 {
        17
    }

    fn has_exact_physical_rows(&self) -> bool {
        true
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        _: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let view = self.expansions.fetch_add(1, Ordering::Relaxed);
        assert_eq!(request.requirements().dynamic_zone_cols, [FieldId(1)]);
        assert_eq!(request.deletes().is_some(), view == 1);
        assert_eq!(
            request.demand_for(&self.dtype).compaction_allowed(),
            view == 0
        );
        assert_eq!(request.open_conjuncts().len(), usize::from(view != 2));
        Box::pin(async move {
            Ok(Arc::new(Plan::Empty {
                dtype: self.dtype.clone(),
            }))
        })
    }
}

#[test]
fn opened_metadata_rebinds_table_ordinals_and_preserves_physical_extent() -> VortexResult<()> {
    let schema = |names: [&str; 2]| {
        DType::Struct(
            StructFields::new(
                FieldNames::from(names),
                vec![int(Nullability::NonNullable); 2],
            ),
            Nullability::NonNullable,
        )
    };
    let table = schema(["a", "b"]);
    let footer = Arc::new(Footer {
        dtype: schema(["b", "a"]),
        expansions: AtomicUsize::new(0),
    });
    let layout = Directory::resolving(table.clone())
        .with_unopened_rows(99)
        .unopened(
            ObjectSpec::nvme("f", None),
            Arc::new(Format(footer.clone())),
        )
        .into_layout()?;
    let Plan::Lazy(node) = layout.root().as_ref() else {
        unreachable!("single file")
    };
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = NodeIo::new(&scope, &mut session);
    let kept = Arc::new(CountKept::default());
    let crate::plan::LazyLayout::Descriptor(descriptor) = node.layout() else {
        panic!("deferred file")
    };
    let opened = descriptor
        .open(Some(kept.as_ref()), &mut io)
        .now_or_never()
        .expect("resident footer")?;
    assert_eq!(footer.expansions.load(Ordering::Relaxed), 0);
    assert!(matches!(opened.layout(), crate::plan::LazyLayout::Opaque));
    assert_eq!(opened.dtype(), &table);
    let filter = eq(col("a"), lit(8_i64)).bind(&table)?;
    let request = ScanRequest::new(Some(filter), crate::plan::Emit::project_all(&table))
        .with_requirements(LayoutRequirements {
            dynamic_zone_cols: vec![FieldId(0)],
            ..Default::default()
        });
    let deleted = request
        .clone()
        .with_deletes(Arc::new(ResolvedDeleteSource::new(RowSet::from_range(
            2..5,
        ))));
    let deleted = deleted.for_expansion(crate::compile::EvidenceEvaluator::default_session());
    let request = request.for_expansion(crate::compile::EvidenceEvaluator::default_session());
    let restricted = deleted.for_file(&table, true);
    for view in [&request, &deleted, &restricted] {
        let parts = opened
            .expand_parts(view, &mut io)
            .now_or_never()
            .expect("resident file")?;
        assert_eq!(parts[0].parent_row_range, 0..17);
        assert_eq!(parts[0].plan.dtype(), &table);
    }
    assert_eq!(footer.expansions.load(Ordering::Relaxed), 3);
    assert_eq!(kept.0.load(Ordering::Relaxed), 1);
    Ok(())
}
