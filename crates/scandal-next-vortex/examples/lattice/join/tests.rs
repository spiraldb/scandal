use super::*;
use scandal_next::plan::{Children, ColumnPlan, Plan};
use vortex_array::IntoArray;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, StructFields};

#[test]
fn workers_drain_every_prefix_once_and_reuse_the_pool() -> VortexResult<()> {
    let mut groups = Vec::new();
    for i in 0..64i64 {
        let col = ColumnPlan::resident(PrimitiveArray::from_iter([i]).into_array());
        let fields = StructFields::new(["value"].into_iter().collect(), vec![col.dtype().clone()]);
        let dtype = DType::Struct(fields, Nullability::NonNullable);
        groups.push(Arc::new(Plan::group(1, dtype, Children::resident(vec![col]))?));
    }
    let file = File {
        session: scandal::session::new_scan_session(),
        bytes: Vec::<u8>::new().into(),
        plan: Arc::new(Plan::concat(groups[0].dtype().clone(),groups)?),
    };
    for width in [1, 8] {
        let host = Host::new(&[],width)?;
        let mut expected = host.measure(&file,"full",false,"join-counts")?;
        let mut actual = host.measure(&file,"full",true,"join-counts")?;
        assert_eq!(file.check("full",expected.arrays(),actual.arrays())?,64);
        assert_eq!(actual.batches,64);
        assert!(actual.spans.is_empty());
        // The discard sink has no sequence lock. It must consume just
        // as many batches and leave no arrays on the collecting thread.
        let discarded = host.measure(&file,"full",true,"join-time")?;
        assert_eq!((discarded.total,discarded.batches),(64,actual.batches));
        assert!(discarded.rows.is_empty());
    }
    Ok(())
}
