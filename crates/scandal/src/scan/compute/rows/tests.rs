use std::sync::Arc;

use vortex_array::dtype::{DType, FieldNames, FieldPath, Nullability, StructFields};

use vortex_error::VortexResult;

use crate::plan::{FieldMask, FieldOrdinal, FieldSource, Plan};

use super::{resolve_path_in_plan, resolve_path_in_struct_ref};

#[derive(Debug)]
struct UnorderedFields {
    dtype: DType,
    children: Vec<(usize, Arc<Plan>)>,
}

impl FieldSource for UnorderedFields {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, _: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        Ok(self.children.clone())
    }
}

#[test]
fn path_proofs_require_a_unique_matching_ordinal() -> VortexResult<()> {
    let dtype = DType::Bool(Nullability::NonNullable);
    let other = Arc::new(Plan::Empty {
        dtype: dtype.clone(),
    });
    let target = Arc::new(Plan::Empty {
        dtype: dtype.clone(),
    });
    let schema = DType::Struct(
        StructFields::new(
            FieldNames::from(["other", "target"]),
            vec![dtype.clone(), dtype],
        ),
        Nullability::NonNullable,
    );
    let root = |row_count, children| {
        Arc::new(Plan::Struct {
            row_count,
            fields: Arc::new(UnorderedFields {
                dtype: schema.clone(),
                children,
            }),
        })
    };
    let path = FieldPath::from_name("target");
    let siblings = root(0, vec![(0, Arc::clone(&other)), (1, Arc::clone(&target))]);
    let resolved = resolve_path_in_plan(&siblings, &path)?.expect("target is present");
    assert_eq!(resolved.top_field_ordinal, FieldOrdinal(1));
    assert!(Arc::ptr_eq(&resolved.leaf_plan, &target));
    let (element, _) = resolve_path_in_struct_ref(&siblings, &path)?.expect("target is present");
    assert!(Arc::ptr_eq(&element, &target));

    for invalid in [
        root(0, vec![(0, Arc::clone(&other))]),
        root(
            0,
            vec![(
                1,
                Arc::new(Plan::Empty {
                    dtype: DType::Bool(Nullability::Nullable),
                }),
            )],
        ),
        root(1, vec![(1, Arc::clone(&target))]),
        root(0, vec![(1, other), (1, target)]),
    ] {
        assert!(resolve_path_in_plan(&invalid, &path)?.is_none());
        assert!(resolve_path_in_struct_ref(&invalid, &path)?.is_none());
    }
    Ok(())
}
