//! Opening a footer fixes physical coordinates. Expansion binds a fresh request.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_error::VortexResult;

use super::{CountKept, int};
use crate::format::{Directory, ExpansionRequest, FileFormat, FileMetadataSink, ScanRequirements};
use crate::io::{IoLimits, IoScheduler, ObjectSpec};
use crate::operator::scan::ScanRequest;
use crate::plan::{FieldOrdinal, IoContext, LazyNode, Plan, RowSet, col, eq, lit};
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
        _: &'a mut IoContext<'_>,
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
    fn accepts_root_deletes(&self) -> bool {
        true
    }

    fn is_reusable_metadata(&self) -> bool {
        true
    }

    fn row_domain(&self) -> crate::RowDomain {
        crate::RowDomain::Exact(17)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let view = self.expansions.fetch_add(1, Ordering::Relaxed);
        assert_eq!(request.requirements().dynamic_zone_cols, [FieldOrdinal(1)]);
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
    let snapshot = Directory::resolving(table.clone())
        .with_unopened_rows(99)
        .unopened(
            ObjectSpec::nvme("f", None),
            Arc::new(Format(footer.clone())),
        )
        .into_snapshot()?;
    let Plan::Lazy(node) = snapshot.root().as_ref() else {
        unreachable!("single file")
    };
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let kept = Arc::new(CountKept::default());
    let Some(descriptor) = node.metadata_source() else {
        panic!("deferred file")
    };
    let sink: Arc<dyn FileMetadataSink> = kept.clone();
    let opened = descriptor
        .load(&mut io.for_metadata(Some(&sink)))
        .now_or_never()
        .expect("resident footer")?;
    assert_eq!(footer.expansions.load(Ordering::Relaxed), 0);
    assert!(opened.metadata_source().is_none());
    assert_eq!(opened.dtype(), &table);
    let filter = eq(col("a"), lit(8_i64)).bind(&table)?;
    let request = ScanRequest::new(Some(filter), crate::plan::Emit::project_all(&table))
        .with_requirements(ScanRequirements {
            dynamic_zone_cols: vec![FieldOrdinal(0)],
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
    let opened = Arc::new(Plan::Lazy(opened));
    for view in [&request, &deleted, &restricted] {
        let parts = opened
            .expand_parts(view, &mut io, 1)
            .now_or_never()
            .expect("resident file")?;
        assert_eq!(parts[0].parent_row_range, 0..17);
        assert_eq!(parts[0].plan.dtype(), &table);
    }
    assert_eq!(footer.expansions.load(Ordering::Relaxed), 3);
    assert_eq!(kept.0.load(Ordering::Relaxed), 1);
    Ok(())
}
