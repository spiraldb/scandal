//! Explicit host output requests must resolve completely. Physical demand
//! is allowed to mention columns outside the current subtree.

use super::{ColumnSelection, FieldOrdinal};
use vortex_array::dtype::{DType, Field, FieldMask};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

impl ColumnSelection {
    /// Check all explicit paths, including paths hidden by a wider selection.
    pub(crate) fn bind(&self, schema: &DType) -> VortexResult<()> {
        super::check_names(schema)?;
        let masks = match self {
            Self::Masks(masks) => masks,
            Self::Indices(ids) => {
                if let Some(&FieldOrdinal(last)) = ids.last() {
                    let count = schema
                        .as_struct_fields_opt()
                        .map_or(1, |fields| fields.nfields());
                    if last >= count {
                        vortex_bail!("projection ordinal {last} out of bounds for {count} fields");
                    }
                }
                return Ok(());
            }
        };
        for mask in masks {
            let (FieldMask::Exact(path) | FieldMask::Prefix(path)) = mask else {
                continue;
            };
            let mut dtype = schema.clone();
            for (depth, field) in path.parts().iter().enumerate() {
                if depth != 0 {
                    super::check_names(&dtype)?;
                }
                dtype = match (&dtype, field) {
                    (DType::Struct(fields, _), Field::Name(name)) => fields
                        .find(name)
                        .and_then(|i| fields.field_by_index(i))
                        .ok_or_else(|| {
                            vortex_err!("missing projection field {name} in path {path}")
                        })?,
                    (
                        DType::List(element, _) | DType::FixedSizeList(element, _, _),
                        Field::ElementType,
                    ) => element.as_ref().clone(),
                    // Variant has no declared child schema. Its path describes
                    // demand to the decoder (including shredded physical fields).
                    (DType::Variant(_), _) => break,
                    _ => vortex_bail!("invalid projection path {path} at {dtype}"),
                };
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::{BoundExpression, BoundFieldExt};
    use vortex_array::dtype::{FieldPath, Nullability};

    #[test]
    fn a_whole_struct_cannot_use_its_first_columns_evidence() -> VortexResult<()> {
        let nn = Nullability::NonNullable;
        let scalar = DType::Bool(nn);
        let schema = DType::struct_([("flag", scalar.clone())], nn);
        assert_eq!(
            BoundExpression::new_root(schema.clone()).top_field_ordinal(),
            None
        );
        assert_eq!(
            FieldOrdinal(0).bind_input(&schema)?.top_field_ordinal(),
            Some(FieldOrdinal(0))
        );
        assert_eq!(
            BoundExpression::new_root(scalar).top_field_ordinal(),
            Some(FieldOrdinal(0))
        );
        Ok(())
    }

    #[test]
    fn a_wider_demand_cannot_hide_an_invalid_path() {
        let nn = Nullability::NonNullable;
        let scalar = DType::Bool(nn);
        let item = DType::struct_([("price", scalar.clone())], nn);
        let schema = DType::struct_([("items", DType::List(item.into(), nn))], nn);
        let element = FieldPath::from_name("items").push(Field::ElementType);
        for path in [
            FieldPath::from_name("typo"),
            element.clone().push("prcie"),
            FieldPath::from_name("items").push("price"),
        ] {
            let cols = ColumnSelection::from_masks(vec![FieldMask::All, FieldMask::Exact(path)]);
            assert!(cols.bind(&schema).is_err());
        }
        assert!(
            ColumnSelection::from_paths([element.push("price")])
                .bind(&schema)
                .is_ok()
        );
        let dup = DType::struct_([("x", scalar.clone()), ("x", scalar.clone())], nn);
        let second = ColumnSelection::from_indices(vec![FieldOrdinal(1)]);
        assert!(second.bind(&dup).is_err());
        assert!(second.bind(&scalar).is_err());
    }
}
