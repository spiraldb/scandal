//! Projection compatibility is checked independently of key lookup and wave contents.

use std::sync::Arc;

use vortex_array::IntoArray;
use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, FieldPath, Nullability, PType};
use vortex_error::VortexResult;

use super::{Split, layouts, leaf};
use crate::io::IoScheduler;
use crate::kernel::SortOrder;
use crate::plan::{ColumnSelection, FieldMask, FieldOrdinal, FieldSource, Plan};
use crate::probe::{
    ProbeCache, RandomProbe, RandomProbeProgress, RandomProbeWave, SortedProbe,
    SortedProbeOrderMode, SortedProbeProgress,
};

fn random(plans: &[Arc<Plan>], columns: ColumnSelection) -> VortexResult<RandomProbe> {
    let scheduler = Arc::new(IoScheduler::default());
    RandomProbe::open_files_with_cache(
        plans.to_vec(),
        columns,
        None,
        Arc::clone(&scheduler),
        ProbeCache::for_scheduler(&scheduler),
    )
}

fn sorted(
    plans: &[Arc<Plan>],
    key: usize,
    columns: ColumnSelection,
) -> VortexResult<SortedProbe<i64>> {
    SortedProbe::open_runs(
        plans.iter().map(|p| (Arc::clone(p), None)).collect(),
        FieldOrdinal(key),
        columns,
        SortOrder::ascending_sql(),
        SortedProbeOrderMode::KeyOrdered,
        Arc::new(IoScheduler::default()),
    )
}

#[test]
fn bind_checks_projected_names_and_types_but_allows_unrelated_schema_changes() -> VortexResult<()> {
    let ints = layouts(PrimitiveArray::from_iter([1_i32, 2]).into_array(), None)?;
    let strings = layouts(
        VarBinViewArray::from_iter_nullable_str([Some("a"), Some("b")]).into_array(),
        None,
    )?;
    let nn = Nullability::NonNullable;
    let id = DType::Primitive(PType::I64, nn);
    let renamed = Arc::new(Plan::Empty {
        dtype: DType::struct_(
            [
                ("id", id.clone()),
                ("other", DType::Primitive(PType::I32, nn)),
            ],
            nn,
        ),
    });
    let files = [Arc::clone(&ints[0]), Arc::clone(&strings[1])];
    let payload = ColumnSelection::from_indices(vec![FieldOrdinal(1)]);
    let nullable = layouts(
        PrimitiveArray::from_option_iter([Some(1_i32), None]).into_array(),
        None,
    )?;
    for second in [Arc::clone(&files[1]), renamed, Arc::clone(&nullable[0])] {
        let incompatible = [Arc::clone(&files[0]), second];
        assert!(random(&incompatible, payload.clone()).is_err());
        assert!(sorted(&incompatible, 0, payload.clone()).is_err());
    }

    let ids = ColumnSelection::from_paths([FieldPath::from_name("id")]);
    // The second field no longer affects the payload, but UTF-8 still cannot
    // service an integer seek when it is the requested hidden sort key.
    assert!(sorted(&files, 1, ids.clone()).is_err());
    let expected = DType::struct_([("id", id)], nn);
    let mut points = random(&files, ids.clone())?;
    for rows in [vec![3], vec![0, 3], vec![42]] {
        points.push_input(RandomProbeWave::from_global_row_ids(rows))?;
        let RandomProbeProgress::Batch(batch) = points.step_inline()? else {
            panic!("expected a resident point batch");
        };
        assert_eq!(batch.batch.dtype(), &expected);
    }
    let mut seek = sorted(&files, 0, ids)?;
    seek.push_input(&[10, 20])?;
    seek.finish_input();
    let SortedProbeProgress::Batch(batch) = seek.step_inline()? else {
        panic!("expected both runs in one ordered batch");
    };
    assert_eq!(batch.len(), 4);
    assert_eq!(batch.dtype(), &expected);
    Ok(())
}

#[test]
fn exact_root_includes_every_field_on_hits_and_misses() -> VortexResult<()> {
    for plan in layouts(PrimitiveArray::from_iter([1_i32, 2]).into_array(), None)? {
        let files = [Arc::clone(&plan)];
        for columns in [
            ColumnSelection::from_paths([FieldPath::root()]),
            ColumnSelection::from_paths([FieldPath::root(), FieldPath::from_name("id")]),
        ] {
            let mut points = random(&files, columns.clone())?;
            for row in [1, 99] {
                points.push_input(RandomProbeWave::from_global_row_ids([row]))?;
                let RandomProbeProgress::Batch(batch) = points.step_inline()? else {
                    panic!("expected a resident point batch");
                };
                assert_eq!(batch.batch.len(), usize::from(row == 1));
                assert_eq!(batch.batch.dtype(), plan.dtype());
            }
            let mut seek = sorted(&files, 0, columns)?;
            seek.push_input(&[10])?;
            seek.finish_input();
            let SortedProbeProgress::Batch(batch) = seek.step_inline()? else {
                panic!("expected a sorted hit");
            };
            assert_eq!(batch.dtype(), plan.dtype());
        }
    }
    Ok(())
}

/// A format that can serve the seek column but silently drops the payload.
#[derive(Debug)]
struct MissingPayload(DType);

impl FieldSource for MissingPayload {
    fn dtype(&self) -> &DType {
        &self.0
    }

    fn field_plans(&self, _: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        Ok(vec![(
            0,
            leaf(PrimitiveArray::from_iter([10_i64, 20]).into_array()),
        )])
    }
}

#[test]
fn a_format_cannot_omit_a_bound_payload_before_publication() -> VortexResult<()> {
    let nn = Nullability::NonNullable;
    let dtype = DType::struct_(
        [
            ("id", DType::Primitive(PType::I64, nn)),
            ("payload", DType::Utf8(Nullability::Nullable)),
        ],
        nn,
    );
    let files = [Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(MissingPayload(dtype)),
    })];
    let mut points = random(&files, ColumnSelection::all())?;
    points.push_input(RandomProbeWave::from_global_row_ids([1]))?;
    let mut seek = sorted(&files, 0, ColumnSelection::all())?;
    seek.push_input(&[10])?;
    seek.finish_input();
    for error in [
        points
            .step_inline()
            .expect_err("point lookup omitted payload"),
        seek.step_inline()
            .expect_err("sorted lookup omitted payload"),
    ] {
        assert!(
            error.to_string().contains("decoded probe projection"),
            "{error}"
        );
    }
    Ok(())
}

#[test]
fn a_hidden_signed_key_cannot_match_unsigned_bytes() -> VortexResult<()> {
    let nn = Nullability::NonNullable;
    let ty = DType::Primitive(PType::I64, nn);
    let dtype = DType::struct_([("id", ty.clone()), ("payload", ty)], nn);
    for validity in [
        None,
        Some(leaf(
            vortex_array::arrays::BoolArray::from_iter([true, true]).into_array(),
        )),
    ] {
        let fields = Split {
            dtype: if validity.is_some() {
                dtype.as_nullable()
            } else {
                dtype.clone()
            },
            children: [
                leaf(PrimitiveArray::from_iter([0_u64, u64::MAX]).into_array()),
                leaf(PrimitiveArray::from_iter([1_i64, 2]).into_array()),
            ],
            validity,
        };
        let plan = Arc::new(Plan::Struct {
            row_count: 2,
            fields: Arc::new(fields),
        });
        let mut seek = sorted(
            &[plan],
            0,
            ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?;
        seek.push_input(&[-1])?;
        seek.finish_input();
        let err = seek
            .step_inline()
            .expect_err("key bytes were interpreted with a different signedness");
        assert!(err.to_string().contains("declared type"), "{err}");
    }
    Ok(())
}
