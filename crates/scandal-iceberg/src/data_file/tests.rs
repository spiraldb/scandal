use std::sync::{Arc, OnceLock};
use std::task::{Context, Waker};

use futures::future::BoxFuture;
use scandal::compile::ZoneStats;
use scandal::format::FileFormat;
use scandal::io::{IoLimits, IoScheduler, ObjectSpec};
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, DeleteSource, FieldOrdinal, IoContext, LazyNode,
    NumericalAggregateOpts, RowSet, bound,
};
use vortex_array::aggregate_fn::EmptyOptions;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{IcebergDataFile, IcebergDeletes, IcebergManifestEntry, PuffinDvLocation};
use crate::IcebergTable;

#[derive(Debug)]
struct UnopenedFormat;

impl FileFormat for UnopenedFormat {
    fn name(&self) -> &'static str {
        "unopened"
    }

    fn open<'a>(
        &'a self,
        _object: &'a ObjectSpec,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        Box::pin(async { vortex_bail!("data file must not be opened for manifest aggregates") })
    }
}

#[derive(Debug)]
struct ReusableFlagDeletes(bool);

impl DeleteSource for ReusableFlagDeletes {
    fn is_reusable_metadata(&self) -> bool {
        self.0
    }

    fn fetch_deleted<'a>(
        &'a self,
        _surviving: &'a RowSet,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(async { Ok(RowSet::empty()) })
    }
}

#[test]
fn cancelling_a_puffin_read_releases_its_only_slot_on_acknowledgement() {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::new(64, 1), None));
    let source = IcebergDeletes::PuffinDv(PuffinDvLocation {
        object: ObjectSpec::nvme("deletes.puffin", Some(64)),
        offset: 0,
        length: 64,
    })
    .source(&Arc::new(OnceLock::new()), 100, None);
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    {
        let mut io = IoContext::new(&scope, &mut session);
        let rows = scandal::plan::RowSet::from_range(0..100);
        let mut future = source.fetch_deleted(&rows, &mut io);
        assert!(
            future
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(scheduler.take_reads(1, &mut reads), 1);
        assert!(!scheduler.retire_if_unused(reads[0].id));
    }
    drop(scope);
    let id = reads[0].id;
    assert!(scheduler.retire_if_unused(id));
    assert_eq!(scheduler.in_flight_reads(), 1);
    scheduler.complete(id, Err(Arc::new(vortex_err!("cancelled"))));
    assert_eq!(scheduler.in_flight_reads(), 0);
}

#[test]
fn manifest_exact_summary_answers_count_null_count_and_nan_count_without_deletes()
-> VortexResult<()> {
    let dtype = DType::struct_(
        [("val", DType::Primitive(PType::F64, Nullability::Nullable))],
        Nullability::NonNullable,
    );
    let col = bound::get_item(
        FieldNames::from(["val"])[0].clone(),
        bound::root(dtype.clone()),
    );
    let entry_clean = IcebergManifestEntry::new(100).with_column_bounds(
        FieldOrdinal(0),
        ZoneStats::from_raw_bounds(None, None, Some(15), Some(5), false, col.dtype()),
    );
    let entry_deleted = entry_clean
        .clone()
        .with_deletes(IcebergDeletes::Positional(Arc::new(ReusableFlagDeletes(
            true,
        ))));

    let f_clean = Arc::new(IcebergDataFile::new(
        ObjectSpec::nvme("clean.parquet", Some(10)),
        entry_clean,
        dtype.clone(),
        Arc::new(UnopenedFormat),
    ));
    let f_deleted = Arc::new(IcebergDataFile::new(
        ObjectSpec::nvme("deleted.parquet", Some(10)),
        entry_deleted,
        dtype.clone(),
        Arc::new(UnopenedFormat),
    ));

    let count_all = AggRequest::top_field(
        &dtype,
        FieldOrdinal(0),
        Count.bind(NumericalAggregateOpts { skip_nans: false }),
    )?;
    let count_no_nan = AggRequest::top_field(
        &dtype,
        FieldOrdinal(0),
        Count.bind(NumericalAggregateOpts { skip_nans: true }),
    )?;
    let null_count = AggRequest::top_field(&dtype, FieldOrdinal(0), NullCount.bind(EmptyOptions))?;
    let nan_count = AggRequest::top_field(&dtype, FieldOrdinal(0), NanCount.bind(EmptyOptions))?;

    assert_eq!(
        f_clean.exact_summary(&count_all),
        Some(Scalar::from(85_u64))
    );
    assert_eq!(
        f_clean.exact_summary(&count_no_nan),
        Some(Scalar::from(80_u64))
    );
    assert_eq!(
        f_clean.exact_summary(&null_count),
        Some(Scalar::from(15_u64))
    );
    assert_eq!(f_clean.exact_summary(&nan_count), Some(Scalar::from(5_u64)));

    // Files with deletes must decline exact manifest summaries.
    assert!(f_deleted.exact_summary(&count_all).is_none());
    assert!(f_deleted.exact_summary(&null_count).is_none());
    assert!(f_deleted.exact_summary(&nan_count).is_none());

    // IcebergTable combines clean files' manifest counts without opening any files.
    let table = IcebergTable::try_new(dtype, vec![Arc::clone(&f_clean), Arc::clone(&f_clean)])?;
    assert_eq!(table.exact_summary(&count_all), Some(Scalar::from(170_u64)));
    assert_eq!(
        table.exact_summary(&count_no_nan),
        Some(Scalar::from(160_u64))
    );
    assert_eq!(table.exact_summary(&null_count), Some(Scalar::from(30_u64)));
    assert_eq!(table.exact_summary(&nan_count), Some(Scalar::from(10_u64)));
    Ok(())
}

#[test]
fn data_file_reusable_metadata_forwards_positional_delete_contract() {
    let dtype = DType::struct_(
        [("id", DType::Primitive(PType::I64, Nullability::NonNullable))],
        Nullability::NonNullable,
    );
    let make = |reusable: bool| {
        IcebergDataFile::new(
            ObjectSpec::nvme("f.parquet", Some(10)),
            IcebergManifestEntry::new(10).with_deletes(IcebergDeletes::Positional(Arc::new(
                ReusableFlagDeletes(reusable),
            ))),
            dtype.clone(),
            Arc::new(UnopenedFormat),
        )
    };
    assert!(make(true).is_reusable_metadata());
    assert!(!make(false).is_reusable_metadata());
}
