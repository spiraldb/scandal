use std::sync::Arc;

use bytes::Bytes;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, Struct};
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

use super::partitions::{DTYPE, leaf};
use super::{TwoColTable, drive_probe};
use crate::host::MemoryObjectDriver;
use crate::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler, ObjectIdentity,
    ObjectSpec, ReadTarget,
};
use crate::kernel::{CompositeKeySpec, SortKeyColumn, SortOrder};
use crate::plan::{
    ColumnSelection, DecodeContext, FieldMask, FieldOrdinal, FieldSource, LeafNode, Plan,
    ReadBuffers, RowSet,
};
use crate::probe::sorted::{MatchMode, SortedProbe, SortedProbeOrderMode};
use crate::scan::worker::WORKER_SESSION;

#[derive(Debug)]
struct ParentValidity(ReadTarget);

impl LeafNode for ParentValidity {
    fn row_count(&self) -> u64 {
        2
    }

    fn dtype(&self) -> &DType {
        &DType::Bool(Nullability::NonNullable)
    }

    fn reads(
        &self,
        rows: &RowSet,
        _: &crate::plan::ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        if !rows.is_empty() {
            out.push(IoRequest::new(
                self.0,
                IoIntent::Fetch(FetchPriority::Normal),
            ));
        }
        Ok(crate::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let bytes = bufs
            .get(&self.0)
            .expect("missing parent validity")
            .as_host();
        let ids = rows.to_runs_vec().into_iter().flatten();
        Ok(BoolArray::from_iter(ids.map(|id| bytes.as_slice()[id as usize] != 0)).into_array())
    }
}

#[derive(Debug)]
struct NullablePair {
    columns: TwoColTable,
    validity: Arc<Plan>,
}

impl FieldSource for NullablePair {
    fn dtype(&self) -> &DType {
        self.columns.dtype()
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        self.columns.field_plans(masks)
    }

    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        Ok(Some(Arc::clone(&self.validity)))
    }
}

#[derive(Clone, Copy, Debug)]
enum Lookup {
    ScalarSql,
    PairSql,
    PairNullSafe,
}

fn parent_validity(scheduler: &IoScheduler, driver: &MemoryObjectDriver) -> Arc<Plan> {
    let obj = scheduler.register(ObjectSpec::new(
        ObjectIdentity::named("mem://parent-validity"),
        64,
        None,
        Some(64),
    ));
    let mut bytes = vec![0u8; 64];
    bytes[0] = 1;
    driver.insert(obj, Bytes::from(bytes));
    let validity = ParentValidity(ReadTarget::new(obj, ByteRead::range(0, 64)));
    Arc::new(Plan::Leaf(Arc::new(validity)))
}

fn nullable_run(validity: Arc<Plan>, keys: [i64; 2]) -> Arc<Plan> {
    Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(NullablePair {
            columns: TwoColTable {
                dtype: DType::Struct(
                    StructFields::new(FieldNames::from(["k", "v"]), vec![DTYPE.clone(); 2]),
                    Nullability::Nullable,
                ),
                key: leaf(&keys),
                payload: leaf(&[5, 9]),
            },
            validity,
        }),
    })
}

#[test]
fn ordered_anti_merge_sorts_null_parents_after_visible_keys() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let driver = MemoryObjectDriver::new();
    let validity = parent_validity(&scheduler, &driver);
    // The hidden zero would sort first if the merge ignored parent validity.
    let runs = [2, 1].map(|key| (nullable_run(Arc::clone(&validity), [key, 0]), None));
    let mut probe = SortedProbe::<i64>::builder_runs(
        runs.into(),
        FieldOrdinal(0),
        ColumnSelection::all(),
        SortOrder::ascending_sql(),
        SortedProbeOrderMode::KeyOrdered,
        Arc::clone(&scheduler),
    )
    .with_match_mode(MatchMode::Exclude)
    .start()?;
    probe.finish_input();
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let mut result = Vec::new();
    for batch in drive_probe(&mut probe, &scheduler, &driver)? {
        let st = batch.as_opt::<Struct>().expect("struct output");
        for i in 0..batch.len() {
            result.push(if batch.is_valid(i, &mut ctx)? {
                Some(st.unmasked_field(0).execute_scalar(i, &mut ctx)?)
            } else {
                None
            });
        }
    }
    assert_eq!(
        result,
        [
            Some(Scalar::from(1_i64)),
            Some(Scalar::from(2_i64)),
            None,
            None
        ]
    );
    Ok(())
}

fn probe_validity(lookup: Lookup, mode: MatchMode) -> VortexResult<Vec<bool>> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let driver = MemoryObjectDriver::new();
    let plan = nullable_run(parent_validity(&scheduler, &driver), [3, 7]);
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let batches = match lookup {
        Lookup::ScalarSql => {
            let mut probe = SortedProbe::<i64>::builder(
                plan,
                FieldOrdinal(0),
                ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
                SortOrder::ascending_sql(),
                SortedProbeOrderMode::Unordered,
                Arc::clone(&scheduler),
            )
            .with_match_mode(mode)
            .start()?;
            probe.push_input(&[7])?;
            probe.finish_input();
            drive_probe(&mut probe, &scheduler, &driver)?
        }
        Lookup::PairSql | Lookup::PairNullSafe => {
            let null_safe = matches!(lookup, Lookup::PairNullSafe);
            let spec = CompositeKeySpec::try_new([FieldOrdinal(0), FieldOrdinal(1)].map(|id| {
                let mut column = SortKeyColumn::ascending(id);
                column.order.null_eq = null_safe;
                column
            }))?;
            let target = if null_safe {
                let null = Scalar::null(DTYPE.as_nullable());
                [null.clone(), null]
            } else {
                [Scalar::from(7_i64), Scalar::from(9_i64)]
            };
            let key = spec.encode_scalars(&target, &mut ctx)?;
            let mut probe = SortedProbe::builder_composite(
                plan,
                spec.clone(),
                spec.column_selection(),
                SortedProbeOrderMode::Unordered,
                Arc::clone(&scheduler),
            )
            .with_match_mode(mode)
            .start()?;
            probe.push_input(&[key])?;
            probe.finish_input();
            drive_probe(&mut probe, &scheduler, &driver)?
        }
    };
    let mut result = Vec::new();
    for batch in batches {
        for row in 0..batch.len() {
            result.push(batch.is_valid(row, &mut ctx)?);
        }
    }
    Ok(result)
}

#[test]
fn sql_probes_ignore_keys_hidden_by_null_parent() -> VortexResult<()> {
    for lookup in [Lookup::ScalarSql, Lookup::PairSql] {
        assert!(
            probe_validity(lookup, MatchMode::Include)?.is_empty(),
            "{lookup:?}"
        );
        assert_eq!(
            probe_validity(lookup, MatchMode::Exclude)?,
            [true, false],
            "{lookup:?}"
        );
    }
    Ok(())
}

#[test]
fn null_safe_pair_matches_only_the_null_parent() -> VortexResult<()> {
    assert_eq!(
        probe_validity(Lookup::PairNullSafe, MatchMode::Include)?,
        [false]
    );
    assert_eq!(
        probe_validity(Lookup::PairNullSafe, MatchMode::Exclude)?,
        [true]
    );
    Ok(())
}
