// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::fmt::Debug;

use vortex_array::Canonical;
use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, Nullability};
use vortex_error::VortexResult;

use crate::kernel::{CompressedProbe, NullsOrder, SortDirection, SortOrder, SortedNullSpan};
use crate::plan::KeySlice;

/// Values and key sets start in ascending order. Compare physical row positions
/// against SQL equality on the original values, independent of key encoding.
fn check_membership<T: Copy + Debug + PartialEq>(
    values: &[T],
    key_sets: &[&[T]],
    canonical: impl Fn(&[Option<T>]) -> Canonical,
    encode: impl Fn(T, &mut Vec<u8>),
) -> VortexResult<()> {
    for direction in [SortDirection::Ascending, SortDirection::Descending] {
        for nulls in [NullsOrder::First, NullsOrder::Last] {
            let order = SortOrder {
                direction,
                nulls,
                ..SortOrder::ascending_sql()
            };
            for (valid, null_count) in [(0, 0), (0, 3), (values.len(), 0), (values.len(), 2)] {
                let mut rows: Vec<_> = values[..valid].iter().copied().map(Some).collect();
                if direction == SortDirection::Descending {
                    rows.reverse();
                }
                rows.resize(valid + null_count, None);
                if nulls == NullsOrder::First {
                    rows.rotate_right(null_count);
                }
                let array = canonical(&rows);
                let span = SortedNullSpan {
                    row_count: rows.len(),
                    null_count,
                };
                for &keys in key_sets {
                    let mut keys = keys.to_vec();
                    if direction == SortDirection::Descending {
                        keys.reverse();
                    }
                    let mut data = Vec::new();
                    for &key in &keys {
                        encode(key, &mut data);
                    }
                    let slice = KeySlice {
                        data: &data,
                        len: keys.len(),
                    };
                    let matches = CompressedProbe::probe_canonical(&array, span, &slice, order)?;
                    let actual: Vec<_> = matches.to_runs_vec().into_iter().flatten().collect();
                    let expected: Vec<_> = rows
                        .iter()
                        .enumerate()
                        .filter(|(_, row)| row.is_some_and(|value| keys.contains(&value)))
                        .map(|(idx, _)| idx as u64)
                        .collect();
                    assert_eq!(actual, expected, "{order:?} {span:?} keys={keys:?}");
                }
            }
        }
    }
    Ok(())
}

#[test]
fn signed_zero_matches_either_sign() -> VortexResult<()> {
    check_membership(
        &[-2.5_f32, -0.0, -0.0, 0.0, 0.5, 1.0, 1.0, 10.0],
        &[
            &[],
            &[-0.0],
            &[0.0],
            &[-3.0, -1.0, 1.0, 1.0, 11.0],
            &[-2.5, -0.0, 0.0, 0.5, 1.0, 10.0],
        ],
        |rows| Canonical::Primitive(PrimitiveArray::from_option_iter(rows.iter().copied())),
        |key, out| out.extend_from_slice(&key.to_le_bytes()),
    )
}

#[test]
fn mixed_inline_and_external_strings_match_by_content() -> VortexResult<()> {
    let prefix = "abcdefghijkl";
    let a = "abcdefghijklm";
    let b = "abcdefghijklmnop";
    check_membership(
        &["", "", "a", prefix, a, a, b, "z", "é"],
        &[
            &[],
            &[""],
            &[a, a],
            &["aa", "abcdefghijkln", "zz"],
            &["", "a", prefix, a, b, b, "z", "é"],
        ],
        |rows| {
            Canonical::VarBinView(VarBinViewArray::from_iter(
                rows.iter().copied(),
                DType::Utf8(Nullability::Nullable),
            ))
        },
        |key, out| {
            out.extend_from_slice(&(key.len() as u32).to_le_bytes());
            out.extend_from_slice(key.as_bytes());
        },
    )
}
