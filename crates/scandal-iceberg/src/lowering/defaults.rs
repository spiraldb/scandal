//! Iceberg defaults for newly added top-level containers.
use arrow_schema::{DataType, Field as ArrowField};
use serde_json::Value;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use super::spatial;
use crate::metadata::Field;

impl Field {
    pub(super) fn forbids_default(&self) -> bool {
        self.field_type
            .as_str()
            .is_some_and(|name| matches!(name, "variant" | "unknown") || spatial(name))
    }

    pub(super) fn complex_default(
        &self,
        value: &Value,
        field: &ArrowField,
        session: &VortexSession,
    ) -> VortexResult<Scalar> {
        let invalid = || vortex_err!("invalid Iceberg container default for {}", self.name);
        let dtype = session.arrow().from_arrow_field(field)?;
        let empty = |v: &Value| v.as_array().is_some_and(Vec::is_empty);
        match (field.data_type(), &dtype) {
            (DataType::List(_), DType::List(element, n)) if empty(value) => {
                Ok(Scalar::list_empty(std::sync::Arc::clone(element), *n))
            }
            (DataType::Map(..), _)
                if value.as_object().is_some_and(|map| {
                    map.len() == 2 && empty(&value["keys"]) && empty(&value["values"])
                }) =>
            {
                Scalar::try_map(dtype, [])
            }
            (DataType::Struct(children), DType::Struct(..))
                if value.as_object().is_some_and(|object| object.is_empty()) =>
            {
                let fields: Vec<Field> = serde_json::from_value(self.field_type["fields"].clone())
                    .map_err(|_| invalid())?;
                let mut defaults = Vec::with_capacity(fields.len());
                for (child, arrow) in fields.iter().zip(children) {
                    let dtype = session.arrow().from_arrow_field(arrow)?;
                    let scalar = match child.initial_default.as_ref() {
                        Some(value) if !value.is_null() => {
                            child.default_scalar(value, arrow, session)?
                        }
                        _ if !child.required => Scalar::null(dtype.clone()),
                        _ => return Err(invalid()),
                    };
                    if scalar.dtype() != &dtype {
                        return Err(invalid());
                    }
                    defaults.push(scalar);
                }
                Ok(Scalar::struct_(dtype, defaults))
            }
            _ => Err(invalid()),
        }
    }
}
