//! Choose between a flat projection and an independently addressable
//! dictionary once Parquet lowering has established that both plans are legal.
use scandal::compile::{CompiledConjunct, DictPushdownEligibility};
use scandal::format::ExpansionRequest;
use scandal::plan::{ColumnSelection, FieldOrdinal};
use vortex_array::dtype::DType;

/// Physical facts for a dictionary and its codes in one storage unit.
#[derive(Clone, Copy, Debug)]
pub struct DictionaryLayout {
    /// Rows sharing this dictionary, including nulls.
    pub rows: u64,
    /// Uncompressed bytes covering both codes and dictionary.
    pub uncompressed_bytes: Option<u64>,
    /// Bytes per materialized code.
    pub code_width: usize,
    /// Codes can be read without fetching the dictionary a second time.
    pub independent_codes: bool,
    /// The format guarantees no nulls in this storage unit.
    pub null_free: bool,
}

/// Which eligible dictionaries to retain when lowering a field.
#[derive(Clone, Debug)]
pub enum DictionaryPolicy {
    /// Explicit selection, with no automatic additions.
    Only(ColumnSelection),
    /// Retain hinted columns and consider others based on physical cost.
    Projection {
        hints: ColumnSelection,
        random_access: bool,
    },
}

impl DictionaryPolicy {
    /// Combine an [`ExpansionRequest`]'s dictionary predicates with its scan hints.
    #[must_use]
    pub fn from_request(request: &ExpansionRequest) -> Self {
        Self::Projection {
            hints: dict_pushdown_cols(request.open_conjuncts(), &request.hints().dict_cols),
            random_access: request.hints().random_access,
        }
    }

    /// Call only for a legal dictionary plan. Explicit hints may justify
    /// duplicating a dictionary read or retaining nullable codes.
    #[must_use]
    pub fn retain(&self, field: FieldOrdinal, dtype: &DType, layout: DictionaryLayout) -> bool {
        let random_access = match self {
            Self::Only(mask) => return mask.may_contain(field),
            Self::Projection { hints, .. } if hints.may_contain(field) => return true,
            Self::Projection { random_access, .. } => *random_access,
        };
        if !layout.independent_codes || !layout.null_free {
            return false;
        }
        // For strings the code width is the only known per-row cost.
        let width = if dtype.is_utf8() {
            layout.code_width
        } else {
            dtype.element_size().unwrap_or(0)
        };
        // Sparse primitive lookups can reuse values across many indexed pages.
        let share_values = random_access && matches!(dtype, DType::Primitive(..));
        width >= layout.code_width
            && layout.uncompressed_bytes.is_some_and(|size| {
                size > 0 && (share_values || size <= layout.rows.saturating_mul(width as u64))
            })
    }
}

/// Columns whose conjuncts can be evaluated on dictionary values, plus `extra`.
#[must_use]
pub fn dict_pushdown_cols(
    conjuncts: &[CompiledConjunct],
    extra: &[FieldOrdinal],
) -> ColumnSelection {
    let filters = conjuncts.iter().filter_map(|c| match c.dict_pushdown() {
        DictPushdownEligibility::Eligible(col) => Some(col),
        DictPushdownEligibility::Ineligible(_) => None,
    });
    ColumnSelection::from_indices(filters.chain(extra.iter().copied()).collect())
}

#[cfg(test)]
mod tests {
    use super::{ColumnSelection, DictionaryLayout, DictionaryPolicy, FieldOrdinal};
    use vortex_array::dtype::{DType, Nullability, PType};

    #[test]
    fn dictionary_hints_and_masks_take_precedence_over_projection_cost() {
        let selected = FieldOrdinal(1);
        let other = FieldOrdinal(0);
        let fields = ColumnSelection::from_indices(vec![selected]);
        let policy = |random_access| DictionaryPolicy::Projection {
            hints: fields.clone(),
            random_access,
        };
        let only = DictionaryPolicy::Only(fields.clone());
        let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
        let cheap = DictionaryLayout {
            rows: 100,
            uncompressed_bytes: Some(800),
            code_width: 4,
            independent_codes: true,
            null_free: true,
        };
        let expensive = DictionaryLayout {
            uncompressed_bytes: Some(801),
            ..cheap
        };
        assert!(policy(false).retain(other, &dtype, cheap));
        assert!(!only.retain(other, &dtype, cheap));
        assert!(!policy(false).retain(other, &dtype, expensive));
        assert!(policy(true).retain(other, &dtype, expensive));
        for layout in [
            DictionaryLayout {
                independent_codes: false,
                ..cheap
            },
            DictionaryLayout {
                null_free: false,
                ..cheap
            },
            DictionaryLayout {
                uncompressed_bytes: None,
                ..cheap
            },
        ] {
            assert!(!policy(true).retain(other, &dtype, layout));
            assert!(policy(false).retain(selected, &dtype, layout));
            assert!(only.retain(selected, &dtype, layout));
        }
    }
}
