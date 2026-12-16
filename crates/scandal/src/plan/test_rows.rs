//! One physical partition per row keeps equal keys distinct across probe and merge boundaries.

use std::sync::Arc;

use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;

use super::{ConstantLeaf, FieldMask, FieldMaskOps, FieldSource, Plan, RowSet};
use crate::split::ResolvedDeleteSource;

#[derive(Debug)]
pub(crate) struct TestRow {
    pub(crate) dtype: DType,
    pub(crate) values: Vec<Scalar>,
    pub(crate) valid: Option<bool>,
}

impl FieldSource for TestRow {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        Ok(self
            .valid
            .map(|valid| ConstantLeaf::new(Scalar::from(valid), 1).into_plan()))
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        Ok(FieldMaskOps::resolve_struct_indices(&self.dtype, masks)
            .into_iter()
            .map(|idx| {
                (
                    idx,
                    ConstantLeaf::new(self.values[idx].clone(), 1).into_plan(),
                )
            })
            .collect())
    }
}

pub(crate) fn tagged_run(rows: &[(i64, Option<i64>)], deleted: Vec<u64>) -> Arc<Plan> {
    let tag_type = DType::Primitive(PType::I64, Nullability::Nullable);
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["key", "tag"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                tag_type.clone(),
            ],
        ),
        Nullability::NonNullable,
    );
    let children = rows
        .iter()
        .map(|&(key, tag)| {
            let payload = tag.map_or_else(
                || Scalar::null(tag_type.clone()),
                |value| Scalar::from(value).into_nullable(),
            );
            Arc::new(Plan::Struct {
                row_count: 1,
                fields: Arc::new(TestRow {
                    dtype: dtype.clone(),
                    values: vec![Scalar::from(key), payload],
                    valid: None,
                }),
            })
        })
        .collect();
    let data = Plan::from_partitions(dtype, children);
    if deleted.is_empty() {
        return data;
    }
    Arc::new(Plan::Deleted {
        data,
        deletes: Arc::new(ResolvedDeleteSource::new(
            RowSet::from_indices(deleted).unwrap(),
        )),
    })
}

pub(crate) fn read_tags(
    batch: ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<(i64, Option<i64>)>> {
    let len = batch.len();
    assert_eq!(batch.validity()?.execute_mask(len, ctx)?.true_count(), len);
    let rows = batch.execute::<StructArray>(ctx)?;
    let keys = rows.unmasked_field(0);
    assert!(keys.validity()?.execute_mask(len, ctx)?.all_true());
    let keys = keys.clone().execute::<PrimitiveArray>(ctx)?;
    let payload = rows.unmasked_field(1);
    let valid = payload.validity()?.execute_mask(len, ctx)?;
    let tags = payload.clone().execute::<PrimitiveArray>(ctx)?;
    Ok((0..len)
        .map(|i| {
            (
                keys.as_slice::<i64>()[i],
                valid.value(i).then_some(tags.as_slice::<i64>()[i]),
            )
        })
        .collect())
}
