//! A non-file source refines a reusable descriptor into independent inputs.
use super::*;
use crate::plan::{ExpansionScope, MetadataSource};
use crate::split::ResolvedDeleteSource;

#[derive(Clone, Copy, Debug)]
enum Stage {
    Descriptor,
    Container,
    Values,
}

#[derive(Debug)]
pub(crate) struct Source {
    dtype: DType,
    stage: Stage,
    after_load: Stage,
    loads: Arc<AtomicUsize>,
}

impl Source {
    pub(crate) fn as_metadata_source(&self) -> Option<&dyn MetadataSource> {
        matches!(self.stage, Stage::Descriptor).then_some(self)
    }

    fn root(after_load: Stage) -> (Arc<Plan>, Arc<AtomicUsize>) {
        let loads = Arc::new(AtomicUsize::new(0));
        let source = Self {
            dtype: leaf(&[1]).dtype().clone(),
            stage: Stage::Descriptor,
            after_load,
            loads: loads.clone(),
        };
        (Arc::new(Plan::Lazy(Arc::new(source))), loads)
    }

    fn at(&self, stage: Stage) -> Arc<dyn LazyNode> {
        Arc::new(Self {
            dtype: self.dtype.clone(),
            stage,
            after_load: self.after_load,
            loads: self.loads.clone(),
        })
    }
}

impl MetadataSource for Source {
    fn load<'a>(
        &'a self,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        self.loads.fetch_add(1, Ordering::Relaxed);
        ready(Ok(self.at(self.after_load))).boxed()
    }
}

impl LazyNode for Source {
    fn is_reusable_metadata(&self) -> bool {
        true
    }
    fn dtype(&self) -> &DType {
        &self.dtype
    }
    fn row_domain(&self) -> crate::plan::RowDomain {
        crate::plan::RowDomain::Estimated(0)
    }
    fn expansion_scope(&self) -> ExpansionScope {
        match self.stage {
            Stage::Descriptor | Stage::Container => ExpansionScope::Container,
            Stage::Values => ExpansionScope::Independent,
        }
    }
    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let plan = match self.stage {
            Stage::Descriptor => panic!("must discover first"),
            Stage::Container => Arc::new(Plan::Lazy(self.at(Stage::Values))),
            Stage::Values => leaf(&[11, 12]),
        };
        ready(Ok(plan)).boxed()
    }
}

#[test]
fn metadata_container_restarts_at_capacity_one() -> VortexResult<()> {
    let (root, loads) = Source::root(Stage::Container);
    let unbound = request(&root).with_deletes(Arc::new(ResolvedDeleteSource::new(
        RowSet::from_range(1..2),
    )));
    assert!(root.prepare(unbound, ScanOrder::Unordered).is_err());
    let transient =
        Plan::try_from_partitions(root.dtype().clone(), vec![root.clone(), leaf(&[3])])?;
    assert!(
        transient
            .prepare(request(&transient), ScanOrder::Unordered)
            .is_err()
    );
    let prepared = root.prepare(request(&root), ScanOrder::Unordered)?;
    for idx in 1..=2 {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scan = prepared
            .builder(scheduler)
            .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
            .start();
        assert_eq!(values(&scan)?, [11, 12]);
        assert_eq!(loads.load(Ordering::Relaxed), idx);
        let resources = scan.resource_snapshot();
        assert_eq!(resources.peak_expansion_permits, 1);
        assert_eq!(resources.active_expansion_permits, 0);
    }
    Ok(())
}

#[test]
fn metadata_cannot_repeat_or_change_capacity_ownership() -> VortexResult<()> {
    for stage in [Stage::Descriptor, Stage::Values] {
        let (root, loads) = Source::root(stage);
        let scan = Scan::builder(root.clone(), request(&root), ScanOrder::Unordered)?
            .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
            .start();
        let error = values(&scan).unwrap_err();
        assert!(
            error.to_string().contains("same expansion scope"),
            "{error}"
        );
        assert_eq!(loads.load(Ordering::Relaxed), 1);
        assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
    }
    Ok(())
}

#[test]
fn understated_capacity_hint_still_charges_discovered_children() -> VortexResult<()> {
    let (child, loads) = Source::root(Stage::Container);
    let root =
        Plan::from_partition_source(Arc::new(Deferred::new(vec![child.clone(), child], false)));
    let scan = Scan::builder(root.clone(), request(&root), ScanOrder::Unordered)?
        .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
        .start();
    assert_eq!(values(&scan)?, [11, 11, 12, 12]);
    assert_eq!(loads.load(Ordering::Relaxed), 2);
    let resources = scan.resource_snapshot();
    assert_eq!(resources.peak_expansion_permits, 1);
    assert_eq!(resources.active_expansion_permits, 0);
    Ok(())
}
