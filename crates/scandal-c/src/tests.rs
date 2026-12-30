use super::range::scandal_range;
use super::totals::{
    scandal_answer_totals, scandal_count_only, scandal_integer_sum, scandal_request_totals,
};
use super::{Event, scandal_close, scandal_complete, scandal_open, scandal_project, scandal_step};
use super::{Handle, Values};
use super::{scandal_contains, scandal_release, scandal_request_topn};
use arrow_array::ArrayRef;
use arrow_array::{BinaryArray, StringArray};
use arrow_array::{Int16Array, Int32Array, TimestampMicrosecondArray, TimestampMillisecondArray};
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use std::sync::Arc;
use vortex_array::arrays::VarBinViewArray;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_buffer::buffer;
use vortex_temporal::arrays::TemporalArray;
use vortex_temporal::datetime::TimeUnit;

#[test]
fn timestamps_must_fit_in_microseconds() {
    let mut ctx = scandal::session::new_scan_session().create_execution_ctx();
    let mut convert = |unit, value: i64| {
        let input =
            TemporalArray::new_timestamp(buffer![value].into_array(), unit, Some("UTC".into()));
        Values::export(input.into_array(), &mut ctx)
    };
    for (unit, scale) in [
        (TimeUnit::Seconds, 1_000_000),
        (TimeUnit::Milliseconds, 1_000),
    ] {
        let boundary = i64::MAX / scale;
        for sign in [-1, 1] {
            assert!(
                matches!(convert(unit, sign * boundary), Ok(Values::Int(v)) if v[0] == sign * boundary * scale)
            );
            assert!(convert(unit, sign * (boundary + 1)).is_err());
            assert!(convert(unit, sign * i64::MAX).is_err());
        }
        assert!(convert(unit, i64::MIN).is_err());
    }
    for x in [i64::MIN, -i64::MAX, i64::MAX] {
        assert!(matches!(convert(TimeUnit::Microseconds, x), Ok(Values::Int(v)) if v[0] == x));
    }
    assert!(convert(TimeUnit::Nanoseconds, 0).is_err());
}

#[test]
fn named_projection_uses_ordinals_even_with_field_ids() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("other", DataType::Int64, false).with_metadata([("PARQUET:field_id", "1")]),
        Field::new("s", DataType::Int64, false).with_metadata([("PARQUET:field_id", "5")]),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![99, 100])),
            Arc::new(Int64Array::from(vec![1, 2])),
        ],
    )
    .unwrap();
    let rows = filtered_batch(
        batch,
        |h| assert_eq!(scandal_range(h, 0, 2, 2, 0, 0), 0),
        |values, rows| {
            let Values::Int(data) = values else {
                panic!("expected integers")
            };
            rows.extend_from_slice(data);
        },
    );
    assert_eq!(rows, [2]);
}

#[test]
fn pending_read_can_fail_or_be_cancelled_by_close() {
    for fail in [false, true] {
        // SAFETY: the handle is uniquely owned until close. Null reports a failed read.
        unsafe {
            let h = &mut *scandal_open(4096);
            assert_eq!(scandal_project(h, b"s".as_ptr(), 1), 0);
            let mut event = Event::default();
            loop {
                let status = scandal_step(h, 0, &mut event);
                if status != 1 {
                    assert_eq!(status, 2);
                    break;
                }
            }
            assert!(h.pending.is_some());
            if fail {
                assert_eq!(scandal_complete(h, 0, std::ptr::null(), 0), -1);
                assert!(h.pending.is_none());
                assert_eq!(scandal_step(h, 0, &mut event), -1);
                let error = h.error.as_ref().unwrap().to_string_lossy();
                assert!(error.contains("failed or short read"));
            }
            scandal_close(h);
        }
    }
}

fn filtered_rows<T: Ord>(
    input: ArrayRef,
    configure: impl FnOnce(&mut Handle),
    collect: impl Fn(&Values, &mut Vec<T>),
) -> Vec<T> {
    let batch = RecordBatch::try_from_iter([("s", input)]).unwrap();
    filtered_batch(batch, configure, collect)
}

fn filtered_batch<T: Ord>(
    batch: RecordBatch,
    configure: impl FnOnce(&mut Handle),
    collect: impl Fn(&Values, &mut Vec<T>),
) -> Vec<T> {
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let mut rows = Vec::new();
    // SAFETY: all borrowed data is retained until the synchronous calls return.
    // No view is used across release. The local handle is uniquely owned.
    unsafe {
        let h = &mut *scandal_open(bytes.len() as u64);
        assert_eq!(scandal_project(h, b"s".as_ptr(), 1), 0);
        configure(h);
        let mut e = Event::default();
        loop {
            match scandal_step(h, 0, &mut e) {
                0 => break,
                1 => continue,
                2 => {
                    let part = &bytes[usize::try_from(e.offset).unwrap()..]
                        [..usize::try_from(e.length).unwrap()];
                    assert_eq!(scandal_complete(h, 0, part.as_ptr(), part.len()), 0);
                }
                3 => {
                    collect(&h.batch[0], &mut rows);
                    scandal_release(h);
                }
                _ => panic!("{:?}", h.error),
            }
        }
        assert_eq!(rows.len() as u64, h.stats.rows);
        scandal_close(h);
    }
    rows.sort();
    rows
}

fn matching_rows(input: ArrayRef, needles: &[&[u8]]) -> Vec<Vec<u8>> {
    filtered_rows(
        input,
        |h| {
            // SAFETY: each needle remains readable until the call returns.
            unsafe {
                for needle in needles {
                    assert_eq!(scandal_contains(h, 0, needle.as_ptr(), needle.len()), 0);
                }
            }
        },
        |values, rows| {
            let Values::Bytes(data, offsets) = values else {
                panic!("expected bytes")
            };
            for w in offsets.windows(2) {
                rows.push(data[w[0] as usize..w[1] as usize].to_vec());
            }
        },
    )
}

#[test]
fn topn_ranks_filtered_rows_and_keeps_cutoff_ties() {
    let rows = filtered_rows(
        Arc::new(Int64Array::from(vec![-8, -3, 99, -1, -3, -7])),
        |h| {
            assert_eq!(scandal_range(h, 0, i64::MIN, 0, 0, 0), 0);
            assert_eq!(scandal_request_topn(h, 0, 1, 0, 2), 1);
        },
        |values, rows| {
            let Values::Int(data) = values else {
                panic!("expected integers")
            };
            rows.extend_from_slice(data);
        },
    );
    assert_eq!(rows, [-3, -3, -1]);
}

fn range_rows(input: ArrayRef, ranges: &[(i64, i64, Option<i64>)]) -> Vec<i64> {
    filtered_rows(
        input,
        |h| {
            assert_eq!(scandal_request_totals(h), 0);
            for &(lo, hi, excluded) in ranges {
                assert_eq!(
                    scandal_range(
                        h,
                        0,
                        lo,
                        hi,
                        i32::from(excluded.is_some()),
                        excluded.unwrap_or_default()
                    ),
                    0
                );
            }
        },
        |values, rows| {
            let Values::Int(data) = values else {
                panic!("expected integers")
            };
            rows.extend_from_slice(data);
        },
    )
}

#[test]
fn timestamp_ranges_compare_in_microseconds_without_overflow() {
    let edge = i64::MAX / 1000;
    let ticks = [
        i64::MIN,
        -i64::MAX,
        -edge - 1,
        -edge,
        0,
        edge,
        edge + 1,
        i64::MAX,
    ];
    let times = Arc::new(TimestampMillisecondArray::from(ticks.to_vec()));
    for (lo, hi, excluded) in [
        (i64::MIN, -i64::MAX, None),
        (i64::MAX, i64::MAX, None),
        (i64::MIN, i64::MAX, Some(-i64::MAX)),
        (-i64::MAX, i64::MAX, Some(i64::MAX)),
        (i64::MIN, i64::MAX, Some(-edge * 1000)),
        (i64::MIN, i64::MAX, Some(edge * 1000)),
    ] {
        let expected: Vec<_> = ticks
            .iter()
            .filter_map(|x| x.checked_mul(1000))
            .filter(|x| (lo..=hi).contains(x) && Some(*x) != excluded)
            .collect();
        assert_eq!(range_rows(times.clone(), &[(lo, hi, excluded)]), expected);
    }
}

#[test]
fn ranges_intersect_storage_domains_and_reject_nulls() {
    let input = Arc::new(Int16Array::from(vec![
        None,
        Some(i16::MIN),
        Some(0),
        Some(i16::MAX),
    ]));
    for (lo, hi, excluded, expected) in [
        (i64::MIN, i64::MAX, Some(65536), vec![-32768, 0, 32767]),
        (i64::MIN, 0, Some(0), vec![-32768]),
        (32768, i64::MAX, None, vec![]),
        (i64::MIN, -32769, None, vec![]),
        (1, -1, None, vec![]),
        (0, 0, Some(0), vec![]),
    ] {
        assert_eq!(range_rows(input.clone(), &[(lo, hi, excluded)]), expected);
    }
    let ids = Arc::new(Int32Array::from(vec![61, 62, 63]));
    assert_eq!(range_rows(ids, &[(62, 62, None)]), [62]);
    let values = vec![
        Some(i64::MIN),
        None,
        Some(-1),
        Some(0),
        Some(1),
        Some(i64::MAX),
    ];
    for input in [
        Arc::new(Int64Array::from(values.clone())) as ArrayRef,
        Arc::new(TimestampMicrosecondArray::from(values).with_timezone("UTC")),
    ] {
        assert_eq!(
            range_rows(input.clone(), &[(i64::MIN, i64::MAX, Some(0))]),
            [i64::MIN, -1, 1, i64::MAX]
        );
        assert_eq!(
            range_rows(input, &[(-1, i64::MAX, None), (i64::MIN, 1, Some(0))]),
            [-1, 1]
        );
    }
    let times = Arc::new(TimestampMillisecondArray::from(vec![-2, -1, 0, 1]));
    assert_eq!(range_rows(times, &[(-1999, 999, Some(-1))]), [-1000, 0]);
}

#[test]
fn substring_is_literal_and_null_rejecting() {
    let values = Arc::new(StringArray::from(vec![
        None,
        Some("xA%_\\y"),
        Some("xa%_\\y"),
        Some("xAmmmy"),
        Some("é\nA"),
    ]));
    for needle in ["A", "%", "_", "\\", "A%_\\", "é", "absent"] {
        let mut expected: Vec<_> = values
            .iter()
            .flatten()
            .filter(|v| v.contains(needle))
            .map(|v| v.as_bytes().to_vec())
            .collect();
        expected.sort();
        assert_eq!(
            matching_rows(values.clone(), &[needle.as_bytes()]),
            expected
        );
    }
    assert_eq!(
        matching_rows(values, &[b"A", b"%", b"_"]),
        vec![b"xA%_\\y".to_vec()]
    );
    let raw = Arc::new(BinaryArray::from(vec![
        None,
        Some(&b"\xff\0%"[..]),
        Some(&b"\xff\0_"[..]),
    ]));
    assert_eq!(matching_rows(raw, &[b"\xff\0%"]), vec![b"\xff\0%".to_vec()]);
}

#[test]
fn sliced_integers_retain_or_widen_without_changing_values() {
    let mut ctx = scandal::session::new_scan_session().create_execution_ctx();
    let input = buffer![9i64, i64::MIN, i64::MAX, 8];
    let start = input[1..].as_ptr();
    let slice = input.into_array().slice(1..3).unwrap();
    let Values::Int(values) = Values::export(slice, &mut ctx).unwrap() else {
        panic!()
    };
    assert_eq!(values.as_ptr(), start);
    assert_eq!(values.as_slice(), &[i64::MIN, i64::MAX]);

    macro_rules! check {
        ($ty:ty) => {{
            let input = [0 as $ty, <$ty>::MIN, <$ty>::MAX, 0];
            let slice = vortex_buffer::Buffer::from(input.to_vec())
                .into_array()
                .slice(1..3)
                .unwrap();
            let Values::Int(values) = Values::export(slice, &mut ctx).unwrap() else {
                panic!()
            };
            assert_eq!(values.as_slice(), &input.map(i64::from)[1..3]);
        }};
    }
    check!(i8);
    check!(i16);
    check!(i32);
    check!(u8);
    check!(u16);
    check!(u32);
}

#[test]
fn sliced_binary_views_match_arrow_rows_and_reject_visible_nulls() {
    let mut ctx = scandal::session::new_scan_session().create_execution_ctx();
    let rows = [
        None,
        Some(&b""[..]),
        Some(b"\0\xff"),
        Some(b"long enough to require external storage"),
        None,
    ];
    let oracle = BinaryArray::from(rows.to_vec());
    let input = VarBinViewArray::from_iter_nullable_bin(rows).into_array();
    for start in 0..=rows.len() {
        for end in start..=rows.len() {
            let actual = Values::export(input.slice(start..end).unwrap(), &mut ctx);
            let expected = oracle.slice(start, end - start);
            if expected.iter().any(|v| v.is_none()) {
                assert!(actual.is_err());
                continue;
            }
            let Values::Bytes(data, offsets) = actual.unwrap() else {
                panic!()
            };
            assert_eq!(offsets[0], 0);
            assert_eq!(offsets.len(), end - start + 1);
            assert_eq!(offsets[end - start] as usize, data.len());
            for (i, pair) in offsets.windows(2).enumerate() {
                assert_eq!(&data[pair[0] as usize..pair[1] as usize], expected.value(i));
            }
        }
    }
}

#[test]
fn pushed_totals_are_wide_and_reject_nulls() {
    for (last, count_b) in [
        (Some(i64::MAX), false),
        (None, false),
        (Some(i64::MAX), true),
    ] {
        let input = Arc::new(Int64Array::from(vec![Some(i64::MAX), last])) as ArrayRef;
        let other = Arc::new(Int64Array::from(vec![i64::MIN, i64::MIN])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("a", input), ("b", other)]).unwrap();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        // SAFETY: the scan is uniquely owned. Inputs are live during calls
        // and output words are independent writable locals.
        unsafe {
            let h = &mut *scandal_open(bytes.len() as u64);
            for name in [b"a", b"b"] {
                assert_eq!(scandal_project(h, name.as_ptr(), 1), 0);
            }
            if count_b {
                assert_eq!(scandal_count_only(h, 1), 0);
            }
            assert_eq!(scandal_request_totals(h), 0);
            let mut event = Event::default();
            let mut sums = [0i128; 2];
            let mut offered = false;
            loop {
                match scandal_step(h, 0, &mut event) {
                    1 => continue,
                    2 => {
                        let data = &bytes[usize::try_from(event.offset).unwrap()..]
                            [..usize::try_from(event.length).unwrap()];
                        assert_eq!(scandal_complete(h, 0, data.as_ptr(), data.len()), 0);
                    }
                    4 => {
                        assert_eq!(event.length, 2);
                        assert_eq!(scandal_answer_totals(h, 1), 0);
                        offered = true;
                    }
                    5 => {
                        assert_eq!(event.length, 2);
                        for (i, sum) in sums.iter_mut().enumerate() {
                            let (mut high, mut low) = (0, 0);
                            assert_eq!(scandal_integer_sum(h, i, &mut high, &mut low), 0);
                            *sum += (i128::from(high) << 64) | i128::from(low);
                        }
                        scandal_release(h);
                    }
                    -1 => {
                        assert!(
                            last.is_none()
                                && h.error
                                    .as_ref()
                                    .unwrap()
                                    .to_string_lossy()
                                    .contains("null values"),
                            "{:?}",
                            h.error
                        );
                        break;
                    }
                    0 => {
                        assert!(last.is_some());
                        assert_eq!(
                            sums,
                            [
                                2 * i128::from(i64::MAX),
                                if count_b { 0 } else { 2 * i128::from(i64::MIN) }
                            ]
                        );
                        break;
                    }
                    _ => panic!("unexpected row export"),
                }
            }
            assert!(offered);
            assert_eq!(h.stats.rows, 0);
            scandal_close(h);
        }
    }
}

#[test]
fn opt_in_parquet_dictionary_matches_plain_export() {
    let input = Arc::new(StringArray::from_iter_values(
        ["alpha", "", "beta", "alpha"]
            .into_iter()
            .cycle()
            .take(8192),
    ));
    let plain = matching_rows(input.clone(), &[]);
    let encoded = filtered_rows(
        input,
        |h| {
            assert_eq!(
                super::export::dictionary::scandal_request_dictionaries(h),
                0
            )
        },
        |values, rows| {
            let Values::Dictionary(bytes, offsets, codes) = values else {
                panic!("expected dictionary export")
            };
            for &code in codes.iter() {
                let i = code as usize;
                rows.push(bytes[offsets[i] as usize..offsets[i + 1] as usize].to_vec());
            }
        },
    );
    assert_eq!(plain, encoded);
}
