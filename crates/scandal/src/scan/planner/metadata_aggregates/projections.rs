//! Batch residual aggregate inputs without decoding a physical column twice.

use rustc_hash::FxHashMap;
use vortex_array::dtype::DType;

use crate::compile::ScanMasks;
use crate::plan::{AggRequest, ColumnSelection, FieldMaskOps, Plan, RowSet};

pub(super) enum ProjectionLayout {
    /// Staging or a residual filter has already fixed the batch coordinates.
    Shared,
    /// All physical inputs share one decode, but its rows are still selectable.
    Indivisible,
    /// Each field is independent unless the format declares a packed group.
    Fields(FxHashMap<usize, usize>),
}

impl ProjectionLayout {
    pub(super) fn resolve(plan: &Plan, columns: &ColumnSelection) -> Self {
        if let Plan::Zoned { data, .. }
        | Plan::Indexed { data, .. }
        | Plan::Selected { data, .. }
        | Plan::Deleted { data, .. } = plan
        {
            return Self::resolve(data, columns);
        }
        // A struct dtype alone says nothing about whether the leaf or
        // dictionary codes can be decoded separately for each field.
        let Plan::Struct { fields, .. } = plan else {
            return Self::Indivisible;
        };
        if columns.is_all() || !matches!(fields.validity(), Ok(None)) {
            return Self::Indivisible;
        }
        let Ok(groups) = fields.field_groups(&columns.to_field_masks(plan.dtype())) else {
            // Keep the combined request intact for normal decode validation.
            return Self::Indivisible;
        };
        let mut packed = FxHashMap::default();
        for group in groups {
            if let Some((&first, rest)) = group.field_indices.split_first() {
                packed.extend(rest.iter().map(|&field| (field, first)));
            }
        }
        Self::Fields(packed)
    }
}

#[derive(Debug)]
pub(in crate::scan) struct AggregateProjection {
    pub(in crate::scan) columns: ColumnSelection,
    /// Physical rows to decode. Each slot still evaluates only its own residual.
    pub(in crate::scan) rows: RowSet,
    pub(in crate::scan) slots: Vec<usize>,
}

impl AggregateProjection {
    pub(super) fn plan(
        requests: &[AggRequest],
        remaining: &[RowSet],
        dtype: &DType,
        active: &RowSet,
        layout: ProjectionLayout,
    ) -> Vec<Self> {
        assert_eq!(requests.len(), remaining.len());
        let slots: Vec<_> = (0..remaining.len())
            .filter(|&slot| !remaining[slot].is_empty())
            .collect();
        let Some(&first) = slots.first() else {
            return Vec::new();
        };
        let columns = |slots: &[usize]| {
            ScanMasks::aggregate_columns(slots.iter().map(|&slot| &requests[slot]), dtype)
        };
        let shared_batch = matches!(layout, ProjectionLayout::Shared);
        if shared_batch
            || slots
                .iter()
                .all(|&slot| remaining[slot] == remaining[first])
        {
            return vec![Self {
                columns: columns(&slots),
                rows: if shared_batch {
                    active
                } else {
                    &remaining[first]
                }
                .clone(),
                slots,
            }];
        }

        // Close over shared columns *before* combining equal selections. Otherwise
        // an expression spanning A and B could widen an unrelated read of C
        // just because C initially needed the same rows as A.
        let mut parents: Vec<_> = (0..remaining.len()).collect();
        let mut owners = FxHashMap::default();
        for &slot in &slots {
            let masks = requests[slot].referenced_field_masks();
            if masks.is_empty() {
                continue; // Literals need row coordinates only.
            }
            let mut connect = |unit| {
                let owner = *owners.entry(unit).or_insert(slot);
                if owner != slot {
                    let left = Self::root(&mut parents, owner);
                    let right = Self::root(&mut parents, slot);
                    parents[right] = left;
                }
            };
            if let ProjectionLayout::Fields(packed) = &layout {
                for field in FieldMaskOps::resolve_struct_indices(dtype, &masks) {
                    connect(packed.get(&field).copied().unwrap_or(field));
                }
            } else {
                connect(0);
            }
        }

        let mut components = vec![Vec::new(); remaining.len()];
        for slot in slots {
            components[Self::root(&mut parents, slot)].push(slot);
        }
        let mut groups: Vec<(RowSet, Vec<usize>)> = Vec::new();
        for members in components.into_iter().filter(|group| !group.is_empty()) {
            let mut rows = remaining[members[0]].clone();
            for &slot in &members[1..] {
                if rows.len() == active.len() {
                    break;
                }
                if rows != remaining[slot] {
                    rows = rows.union(&remaining[slot]);
                }
            }
            if let Some((_, slots)) = groups.iter_mut().find(|(other, _)| *other == rows) {
                slots.extend(members);
            } else {
                groups.push((rows, members));
            }
        }

        groups
            .into_iter()
            .map(|(rows, mut slots)| {
                slots.sort_unstable();
                Self {
                    columns: columns(&slots),
                    rows,
                    slots,
                }
            })
            .collect()
    }

    fn root(parents: &mut [usize], mut slot: usize) -> usize {
        while parents[slot] != slot {
            parents[slot] = parents[parents[slot]];
            slot = parents[slot];
        }
        slot
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::aggregate_fn::fns::first::First;
    use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions};
    use vortex_array::dtype::{FieldNames, Nullability, PType, StructFields};
    use vortex_error::VortexResult;
    use vortex_expr::{col, eq, get_item, lit};

    use super::*;
    use crate::plan::FieldOrdinal;

    #[test]
    fn compare_to_row_by_row_demand_with_optional_bridge() -> VortexResult<()> {
        let dtype = DType::Struct(
            StructFields::new(
                FieldNames::from(["a", "b", "c"]),
                vec![DType::Primitive(PType::I32, Nullability::NonNullable); 3],
            ),
            Nullability::NonNullable,
        );
        let requests = [col("a"), col("c"), col("b"), eq(col("a"), col("b"))]
            .into_iter()
            .map(|expr| {
                Ok(AggRequest::expr(
                    expr.bind(&dtype)?,
                    First.bind(EmptyOptions),
                ))
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let active = RowSet::from_indices(vec![2, 7, 9]).unwrap();
        // Every subset of {2, 7} for each slot. Row 9 only belongs to shared batches.
        for bits in 0..256 {
            let remaining = [0, 1, 2, 3].map(|slot| {
                let mask = (bits >> (2 * slot)) & 3;
                RowSet::from_indices(match mask {
                    0 => vec![],
                    1 => vec![2],
                    2 => vec![7],
                    _ => vec![2, 7],
                })
                .unwrap()
            });
            for (shared, packed) in [(true, false), (false, false), (false, true)] {
                let layout = if shared {
                    ProjectionLayout::Shared
                } else if packed {
                    ProjectionLayout::Fields([(1, 0)].into_iter().collect())
                } else {
                    ProjectionLayout::Fields(FxHashMap::default())
                };
                let plan =
                    AggregateProjection::plan(&requests, &remaining, &dtype, &active, layout);
                let mut seen = [false; 4];
                for (i, batch) in plan.iter().enumerate() {
                    assert!(plan[..i].iter().all(|other| other.rows != batch.rows));
                    for &slot in &batch.slots {
                        assert!(!seen[slot]);
                        seen[slot] = true;
                        let expected = (0..10)
                            .filter(|&row| {
                                if shared {
                                    active.contains(row)
                                } else if slot == 1 || (!packed && remaining[3].is_empty()) {
                                    remaining[slot].contains(row)
                                } else {
                                    [0, 2, 3].iter().any(|&s| remaining[s].contains(row))
                                }
                            })
                            .collect();
                        assert_eq!(batch.rows, RowSet::from_indices(expected).unwrap());
                    }
                    for (field, users) in [(0, &[0, 3][..]), (1, &[2, 3]), (2, &[1])] {
                        assert_eq!(
                            batch.columns.may_contain(FieldOrdinal(field)),
                            users.iter().any(|slot| batch.slots.contains(slot))
                        );
                    }
                }
                assert_eq!(seen, remaining.each_ref().map(|rows| !rows.is_empty()));
            }
        }
        Ok(())
    }

    #[test]
    fn nested_siblings_share_decode_and_literals_need_only_rows() -> VortexResult<()> {
        let inner = DType::Struct(
            StructFields::new(
                FieldNames::from(["x", "y"]),
                vec![DType::Primitive(PType::I32, Nullability::NonNullable); 2],
            ),
            Nullability::NonNullable,
        );
        let dtype = DType::Struct(
            StructFields::new(FieldNames::from(["s"]), vec![inner]),
            Nullability::NonNullable,
        );
        let requests = [get_item("x", col("s")), lit(1_i32), get_item("y", col("s"))]
            .into_iter()
            .map(|expr| {
                Ok(AggRequest::expr(
                    expr.bind(&dtype)?,
                    First.bind(EmptyOptions),
                ))
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let remaining = [0, 1, 2].map(|i| RowSet::from_range(i..i + 1));
        let active = RowSet::from_range(0..3);
        let plan = AggregateProjection::plan(
            &requests,
            &remaining,
            &dtype,
            &active,
            ProjectionLayout::Fields(FxHashMap::default()),
        );
        assert_eq!(plan.len(), 2);
        assert_eq!(plan[0].slots, [0, 2]);
        assert_eq!(plan[0].rows, RowSet::from_indices(vec![0, 2]).unwrap());
        assert_eq!(plan[0].columns.to_field_masks(&dtype).len(), 2);
        assert_eq!(plan[1].slots, [1]);
        assert!(plan[1].columns.is_empty());
        assert_eq!(plan[1].rows, remaining[1]);
        Ok(())
    }
}
