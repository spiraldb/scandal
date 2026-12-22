// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::fmt::Debug;

use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{Canonical, IntoArray, VortexSessionExecute};
use vortex_buffer::BitBuffer;
use vortex_error::VortexResult;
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
        assert!(ParsedProbeKeys::parse(dtype, &KeySlice { data: &[], len: 0 }).is_ok());
        for len in [0, usize::MAX] {
            assert!(ParsedProbeKeys::parse(dtype, &KeySlice { data: &[1], len }).is_err());
        }
    }
    for (dtype, len, data) in [
        (&int, 1, &[0u8; 3][..]),
        (&int, 2, &[0; 9]),
        (&float, 1, &[0; 2]),
        (&bytes, 1, &[0; 3]),
        (&bytes, 1, &[2, 0, 0, 0, b'a']),
        (&bytes, 1, &[0, 0, 0, 0, b'a']),
        (&bytes, 1, &[255; 4]),
    ] {
        assert!(ParsedProbeKeys::parse(dtype, &KeySlice { data, len }).is_err());
    }
}
