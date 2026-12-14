use std::sync::Arc;

use vortex_array::dtype::{DType, FieldNames, FieldPath, Nullability, StructFields};
use vortex_buffer::BitBuffer;
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::plan::{FieldId, FieldMask, FieldSource, Plan};

use super::{intersect_by_rank_fast, resolve_path_in_plan, resolve_path_in_struct_ref};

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
    assert_eq!(resolved.top_field_id, FieldId(1));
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

fn make_mask(len: usize, ppm: u32, offset: usize) -> Mask {
    let bits: Vec<bool> = (0..len + offset)
        .map(|i| ((i as u64 * 2654435761) % 1_000_000) < u64::from(ppm))
        .collect();
    let buf = BitBuffer::from_iter(bits).slice(offset..offset + len);
    Mask::from_buffer(buf)
}

#[test]
fn intersect_by_rank_fast_matches_oracle_across_selectivities() {
    let selectivities = [0u32, 1_000, 50_000, 500_000, 999_000, 1_000_000];
    for &prev_offset in &[0usize, 3, 17] {
        for &mask_offset in &[0usize, 5, 13] {
            for &prev_ppm in &selectivities {
                let prev = make_mask(517, prev_ppm, prev_offset);
                let rank_len = prev.true_count();
                for &mask_ppm in &selectivities {
                    let mask = make_mask(rank_len, mask_ppm, mask_offset);
                    let expected = prev.intersect_by_rank(&mask);
                    let got = intersect_by_rank_fast(&prev, &mask);
                    assert_eq!(got.len(), expected.len());
                    assert_eq!(got.true_count(), expected.true_count());
                    for i in 0..expected.len() {
                        assert_eq!(
                            got.value(i),
                            expected.value(i),
                            "mismatch at {i} (prev_ppm={prev_ppm}, mask_ppm={mask_ppm}, prev_off={prev_offset}, mask_off={mask_offset})"
                        );
                    }
                }
            }
        }
    }
}
