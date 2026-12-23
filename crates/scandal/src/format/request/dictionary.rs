//! Choose between a flat projection and an independently addressable
//! dictionary once the format has established that both plans are legal.
use vortex_array::dtype::DType;

use super::ExpansionRequest;
use crate::compile::{CompiledConjunct, DictPushdownEligibility};
use crate::plan::{ColumnSelection, FieldOrdinal};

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

impl ExpansionRequest {
    /// Combine this subtree's dictionary predicates with the scan hints.
    #[must_use]
    pub fn dictionary_policy(&self) -> DictionaryPolicy {
        DictionaryPolicy::Projection {
            hints: dict_pushdown_cols(self.open_conjuncts(), &self.hints().dict_cols),
            random_access: self.hints().random_access,
        }
    }
}

/// Preferences among physically legal dictionary representations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DictionaryPreference {
    /// Build a separate values plan and codes plan when possible.
    pub split_plan: bool,
    /// Preserve dictionary arrays when decoding pages without a split plan.
    pub preserve_on_decode: bool,
}

enum FieldPolicy {
    Explicit(bool),
    Automatic { random_access: bool },
}

impl DictionaryPolicy {
    fn for_field(&self, field: FieldOrdinal) -> FieldPolicy {
        match self {
            Self::Only(mask) => FieldPolicy::Explicit(mask.may_contain(field)),
            Self::Projection { hints, .. } if hints.may_contain(field) => {
                FieldPolicy::Explicit(true)
            }
            Self::Projection { random_access, .. } => FieldPolicy::Automatic {
                random_access: *random_access,
            },
        }
    }

    /// Call only for a legal dictionary plan. Explicit hints may justify
    /// duplicating a dictionary read or retaining nullable codes.
    #[must_use]
    pub fn retain(&self, field: FieldOrdinal, dtype: &DType, layout: DictionaryLayout) -> bool {
        match self.for_field(field) {
            FieldPolicy::Explicit(selected) => selected,
            FieldPolicy::Automatic { random_access } => {
                layout.worth_retaining(dtype, random_access)
            }
        }
    }

    /// Choose a plan and a page decoder fallback in one field lookup.
    /// Even when [`Self::retain`] approves the storage cost, sequential
    /// fixed-width projections avoid materializing codes just to flatten them.
    #[must_use]
    pub fn preference(
        &self,
        field: FieldOrdinal,
        dtype: &DType,
        layout: DictionaryLayout,
    ) -> DictionaryPreference {
        match self.for_field(field) {
            FieldPolicy::Explicit(selected) => DictionaryPreference {
                split_plan: selected,
                preserve_on_decode: selected,
            },
            FieldPolicy::Automatic { random_access } => {
                let variable_width = matches!(dtype, DType::Utf8(_) | DType::Binary(_));
                DictionaryPreference {
                    split_plan: (random_access || variable_width)
                        && layout.worth_retaining(dtype, random_access),
                    preserve_on_decode: variable_width,
                }
            }
        }
    }
}

impl DictionaryLayout {
    fn worth_retaining(self, dtype: &DType, random_access: bool) -> bool {
        if !self.independent_codes || !self.null_free {
            return false;
        }
        // For strings the code width is the only known per-row cost.
        let width = if dtype.is_utf8() {
            self.code_width
        } else {
            dtype.element_size().unwrap_or(0)
        };
        // Sparse primitive lookups can reuse values across many indexed pages.
        let share_values = random_access && matches!(dtype, DType::Primitive(..));
        width >= self.code_width
            && self.uncompressed_bytes.is_some_and(|size| {
                size > 0 && (share_values || size <= self.rows.saturating_mul(width as u64))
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
mod tests;
