// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::fmt::Debug;

use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{Canonical, IntoArray, VortexSessionExecute};
use vortex_buffer::BitBuffer;
use vortex_error::VortexResult;
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::kernel::{
    CompressedProbe, NullsOrder, ParsedProbeKeys, ProbeAccess, ProbeBounds, SegmentProbe,
    SortDirection, SortOrder, SortedNullSpan,
};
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
                let dict = canonical(&rows.iter().rev().copied().collect::<Vec<_>>());
                let codes = PrimitiveArray::from_iter(rows.iter().enumerate().map(|(i, value)| {
                    if value.is_none() {
                        u64::MAX
                    } else {
                        (rows.len() - 1 - i) as u64
                    }
                }));
                let n = rows.len() as u64;
                let ends = PrimitiveArray::from_iter(
                    (1..=n).map(|i| 7 + i * (i + 1) / 2 + u64::from(i == n)),
                );
                let window = 7..7 + n * (n + 1) / 2;
                let valid_runs = Mask::from_iter(rows.iter().map(Option::is_some));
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
                    let dict_matches = CompressedProbe::probe_dict_array(
                        &codes,
                        span,
                        dict.clone(),
                        &slice,
                        order,
                    )?;
                    assert_eq!(dict_matches.to_runs_vec(), matches.to_runs_vec());
                    let run_matches = CompressedProbe::probe_run_array(
                        &ends,
                        window.clone(),
                        array.clone(),
                        Some(&valid_runs),
                        &slice,
                        order,
                    )?;
                    let expanded: Vec<_> = expected
                        .into_iter()
                        .flat_map(|i| i * (i + 1) / 2..(i + 1) * (i + 2) / 2)
                        .collect();
                    assert_eq!(
                        run_matches
                            .to_runs_vec()
                            .into_iter()
                            .flatten()
                            .collect::<Vec<_>>(),
                        expanded
                    );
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

#[test]
fn compact_and_decoded_rows_match_membership_for_wide_keys() -> VortexResult<()> {
    let mut ctx = VortexSession::empty().create_execution_ctx();
    let dtype = DType::Primitive(PType::I8, Nullability::Nullable);
    for direction in [SortDirection::Ascending, SortDirection::Descending] {
        let order = SortOrder {
            direction,
            ..SortOrder::ascending_sql()
        };
        let mut keys = [i64::MIN, -3, 0, 0, 5, i64::MAX];
        keys.sort_by(|a, b| order.cmp_ord(a, b));
        let data: Vec<_> = keys.iter().flat_map(|v| v.to_le_bytes()).collect();
        let slice = KeySlice {
            data: &data,
            len: keys.len(),
        };
        let parsed = ParsedProbeKeys::parse(&dtype, &slice)?;
        assert!(slice.decode_fixed(i8::from_le_bytes).is_err());
        for per_mille in [0, 1, 500, 999, 1000] {
            let mut values: Vec<i8> = (-5..=5).flat_map(|v| std::iter::repeat_n(v, 200)).collect();
            values.sort_by(|a, b| order.cmp_ord(a, b));
            let valid = BitBuffer::from_iter((0..values.len()).map(|i| i * 617 % 1000 < per_mille));
            let rows = values
                .iter()
                .copied()
                .zip(valid.iter())
                .map(|(v, b)| b.then_some(v));
            let array = PrimitiveArray::from_option_iter(rows).into_array();
            let expected: Vec<_> = valid
                .set_indices()
                .filter(|&i| keys.contains(&i64::from(values[i])))
                .map(|i| i as u64)
                .collect();
            let decoded = parsed.probe_decoded(array, order, &mut ctx)?;
            let compact: Vec<_> = valid.set_indices().map(|i| i64::from(values[i])).collect();
            let hits = CompressedProbe::gallop_ord(0..compact.len(), |i| compact[i], &keys, order);
            let expanded = CompressedProbe::expand_present(hits, &valid, compact.len());
            for runs in [expanded, decoded] {
                assert_eq!(runs.into_iter().flatten().collect::<Vec<_>>(), expected);
            }
        }
    }
    Ok(())
}

#[test]
fn segment_probe_only_requests_validity_for_viable_shortcuts() {
    for direction in [SortDirection::Ascending, SortDirection::Descending] {
        let order = SortOrder {
            direction,
            ..SortOrder::ascending_sql()
        };
        let mut keys = vec![-3, 0, 5];
        keys.sort_by(|a, b| order.cmp_ord(a, b));
        let parsed = ParsedProbeKeys::Signed(keys);
        let disjoint = ProbeBounds::Signed(10, 20);
        let hit = ProbeBounds::Signed(0, 0);
        let miss = ProbeBounds::Signed(1, 1);
        for (access, bounds, rows, expected) in [
            (ProbeAccess::Direct, disjoint, 4096, SegmentProbe::Skip),
            (ProbeAccess::Constant, miss, 4096, SegmentProbe::Skip),
            (
                ProbeAccess::Constant,
                ProbeBounds::Unknown,
                4096,
                SegmentProbe::Decode,
            ),
            (ProbeAccess::Bulk, hit, 4096, SegmentProbe::Decode),
            (ProbeAccess::Direct, hit, 2048, SegmentProbe::Decode),
        ] {
            let strategy = parsed.segment_probe(rows, bounds, access, order, || {
                unreachable!("unnecessary validity scan for {access:?} {bounds:?}")
            });
            assert_eq!(strategy, expected);
        }
        for (access, bounds, expected) in [
            (
                ProbeAccess::Direct,
                ProbeBounds::Unknown,
                SegmentProbe::Points,
            ),
            (ProbeAccess::Constant, hit, SegmentProbe::All),
        ] {
            let strategy = |valid| parsed.segment_probe(4096, bounds, access, order, || valid);
            assert_eq!(strategy(true), expected);
            assert_eq!(strategy(false), SegmentProbe::Decode);
        }
    }
}

#[test]
fn malformed_key_batches_fail_before_probing() {
    let int = DType::Primitive(PType::I32, Nullability::NonNullable);
    let float = DType::Primitive(PType::F64, Nullability::NonNullable);
    let bytes = DType::Binary(Nullability::NonNullable);
    for dtype in [&int, &float, &bytes] {
        let empty = KeySlice { data: &[], len: 0 };
        assert!(ParsedProbeKeys::parse(dtype, &empty).is_ok());
        assert!(empty.validate_exact(dtype).is_ok());
        for len in [0, usize::MAX] {
            let keys = KeySlice { data: &[1], len };
            assert!(ParsedProbeKeys::parse(dtype, &keys).is_err());
            assert!(keys.validate_exact(dtype).is_err());
        }
    }
    for (dtype, len, data) in [
        (&int, 1, &[0u8; 3][..]),
        (&int, 2, &[0; 9]),
        (&float, 1, &[0; 2]),
        (&bytes, 1, &[0; 3]),
        (&bytes, 2, &[0; 4]),
        (&bytes, 1, &[2, 0, 0, 0, b'a']),
        (&bytes, 1, &[0, 0, 0, 0, b'a']),
        (&bytes, 1, &[255; 4]),
    ] {
        let keys = KeySlice { data, len };
        assert!(ParsedProbeKeys::parse(dtype, &keys).is_err());
        assert!(keys.validate_exact(dtype).is_err());
    }
}

#[test]
fn integer_endpoints_validate_width_before_reading_and_include_equal_bounds() -> VortexResult<()> {
    let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
    let order = SortOrder {
        direction: SortDirection::Descending,
        ..SortOrder::ascending_sql()
    };
    let malformed = KeySlice {
        data: &[0; 8],
        len: 2,
    };
    assert!(
        malformed
            .disjoint_from_integer_endpoints(&dtype, order, || unreachable!())
            .is_err()
    );
    for (targets, disjoint) in [
        ([u64::MAX, 100], true),
        ([100, 99], false),
        ([10, 0], false),
        ([9, 0], true),
    ] {
        let data: Vec<_> = targets.into_iter().flat_map(u64::to_le_bytes).collect();
        let keys = KeySlice {
            data: &data,
            len: 2,
        };
        assert_eq!(
            keys.disjoint_from_integer_endpoints(&dtype, order, || {
                Ok((Scalar::from(99_u64), Scalar::from(10_u64)))
            })?,
            disjoint
        );
    }
    Ok(())
}

#[test]
fn indexed_probes_reject_invalid_pivots_and_widened_keys() {
    let values = || Canonical::Primitive(PrimitiveArray::from_iter([1_i32]));
    let order = SortOrder::ascending_sql();
    let span = SortedNullSpan::non_null(1);
    let keys = KeySlice {
        data: &1_i32.to_le_bytes(),
        len: 1,
    };
    let wide = KeySlice {
        data: &1_i64.to_le_bytes(),
        len: 1,
    };
    for (code, batch) in [(0, &wide), (-1_i64, &keys), (1, &keys)] {
        let codes = PrimitiveArray::from_iter([code]);
        assert!(CompressedProbe::probe_dict_array(&codes, span, values(), batch, order).is_err());
    }
    for (ends, batch) in [(vec![1_u8], &wide), (vec![0], &keys), (vec![], &keys)] {
        let ends = PrimitiveArray::from_iter(ends);
        assert!(
            CompressedProbe::probe_run_array(&ends, 0..1, values(), None, batch, order).is_err()
        );
    }
}
