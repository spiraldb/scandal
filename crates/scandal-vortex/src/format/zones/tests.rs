//! `zone_aggregates` answers checked against brute force over the rows each zone covers.

use std::cmp::Ordering;
use std::num::NonZeroUsize;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use scandal::format::{FileMetadata, ZoneAnswers, ZoneGrain};
use scandal::plan::{
    AggRequest, AggregateEmptyOptions, AggregateFnVTableExt, FieldId, IsSortedDescending,
    NumericalAggregateOpts,
};
use vortex_array::aggregate_fn::fns::is_sorted::{IsSorted, IsSortedOptions};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::arrays::{DecimalArray, PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DecimalDType, FieldPath};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBufferMut;
use vortex_error::{VortexResult, vortex_err};
use vortex_file::{OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::runtime::single::block_on;
use vortex_io::session::RuntimeSessionExt;
use vortex_layout::LayoutStrategy;
use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
use vortex_layout::layouts::collect::CollectStrategy;
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex_layout::layouts::zoned::writer::{ZonedLayoutOptions, ZonedStrategy};

use super::VortexFileMetadata;
use crate::tests::make_vortex_session;

/// Rows per zone of the zone map.
const ZONE_ROWS: usize = 8;

const MIN: usize = 0;
const MAX: usize = 1;
const NULLS: usize = 2;
const ASCENDING: usize = 3;
const DESCENDING: usize = 4;

/// Column `s`: non-null, ascending.
fn sorted(n: usize) -> Vec<Option<i64>> {
    (0..n)
        .map(|i| Some(i64::try_from(i * 3).unwrap_or(0) - 7))
        .collect()
}

/// Column `u`: nullable, out of order; every fifth row from the fourth is null.
fn scrambled(n: usize) -> Vec<Option<i64>> {
    (0..n)
        .map(|i| (i % 5 != 3).then(|| i64::try_from((i * 37) % 23).unwrap_or(0) - 10))
        .collect()
}

/// A file of `s` (non-null) and `u` (nullable), zoned every [`ZONE_ROWS`] rows unless `flat`,
/// opened with every zone-map segment prefetched as `VortexFileMetadata::open` does.
fn write(s: &[Option<i64>], u: &[Option<i64>], flat: bool) -> VortexResult<VortexFileMetadata> {
    let s = PrimitiveArray::from_iter(s.iter().flatten().copied()).into_array();
    let u = PrimitiveArray::from_option_iter(u.iter().copied()).into_array();
    write_columns(vec![("s", s), ("u", u)], flat)
}

/// A file of `columns`, each zoned every [`ZONE_ROWS`] rows unless `flat`.
fn write_columns(
    columns: Vec<(&'static str, ArrayRef)>,
    flat: bool,
) -> VortexResult<VortexFileMetadata> {
    block_on(|handle| async move {
        let session = make_vortex_session().with_handle(handle);
        let names: Vec<&str> = columns.iter().map(|(name, _)| *name).collect();
        let table = StructArray::from_fields(&columns)?.into_array();
        let options = session.write_options().disable_editions();
        let options = if flat {
            options.with_strategy(Arc::new(FlatLayoutStrategy::default()))
        } else {
            // The default zone maps keep no order statistic, so ask for `IsSorted` explicitly.
            let zoned = || -> Arc<dyn LayoutStrategy> {
                Arc::new(ZonedStrategy::new(
                    ChunkedLayoutStrategy::new(FlatLayoutStrategy::default()),
                    CollectStrategy::new(FlatLayoutStrategy::default()),
                    ZonedLayoutOptions {
                        block_size: NonZeroUsize::new(ZONE_ROWS).unwrap_or(NonZeroUsize::MIN),
                        aggregate_fns: Some(Arc::from([
                            Min.bind(NumericalAggregateOpts::default()),
                            Max.bind(NumericalAggregateOpts::default()),
                            NullCount.bind(AggregateEmptyOptions),
                            IsSorted.bind(IsSortedOptions { strict: false }),
                        ])),
                        concurrency: NonZeroUsize::MIN,
                    },
                ))
            };
            let builder = WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(ZONE_ROWS)
                .with_data_block_target_bytes(None);
            let builder = names.iter().fold(builder, |builder, name| {
                builder.with_field_writer(FieldPath::from_name(*name), zoned())
            });
            options.with_strategy(builder.build())
        };
        let mut out = ByteBufferMut::empty();
        options.write(&mut out, table.to_array_stream()).await?;
        let bytes = out.freeze();
        let footer = session
            .open_options()
            .open_buffer(bytes.clone())?
            .footer()
            .clone();
        let segments: FxHashMap<u32, BufferHandle> = footer
            .segment_map()
            .iter()
            .enumerate()
            .filter_map(|(id, spec)| {
                let start = usize::try_from(spec.offset).ok()?;
                let end = start + usize::try_from(spec.length).ok()?;
                let segment = bytes.slice_unaligned(start..end).aligned(spec.alignment);
                Some((u32::try_from(id).ok()?, BufferHandle::new_host(segment)))
            })
            .collect();
        Ok(VortexFileMetadata::new(footer, segments, session.clone()))
    })
}

fn ask(file: &VortexFileMetadata, col: usize) -> VortexResult<ZoneAnswers> {
    let sorted = IsSortedOptions { strict: false };
    let requests: Vec<AggRequest> = [
        Min.bind(NumericalAggregateOpts::default()),
        Max.bind(NumericalAggregateOpts::default()),
        NullCount.bind(AggregateEmptyOptions),
        IsSorted.bind(sorted.clone()),
        IsSortedDescending.bind(sorted),
    ]
    .into_iter()
    .map(|func| AggRequest::top_field(file.dtype(), FieldId(col), func))
    .collect::<VortexResult<_>>()?;
    file.zone_aggregates(&requests, ZoneGrain::Finest)
        .ok_or_else(|| vortex_err!("no zone answers for column {col}"))
}

fn int(value: Option<&Scalar>) -> Option<i64> {
    value
        .filter(|s| !s.is_null())?
        .as_primitive_opt()?
        .as_opt::<i64>()?
}

fn count(value: Option<&Scalar>) -> Option<u64> {
    value
        .filter(|s| !s.is_null())?
        .as_primitive_opt()?
        .as_opt::<u64>()?
}

fn proven(value: Option<&Scalar>) -> Option<bool> {
    value.filter(|s| !s.is_null())?.as_bool_opt()?.value()
}

/// The answers cover `column` in zones of `zone_rows` rows (the last one shorter), each with its
/// exact min, max and null count.
fn assert_matches(answers: &ZoneAnswers, column: &[Option<i64>], zone_rows: usize) {
    let chunks: Vec<&[Option<i64>]> = column.chunks(zone_rows).collect();
    assert_eq!(answers.zones.len(), chunks.len(), "zone count");
    assert!(!answers.fine);
    for (z, (answer, rows)) in answers.zones.iter().zip(chunks).enumerate() {
        let values = rows.iter().flatten();
        let at = |i: usize| answer.values.get(i).and_then(Option::as_ref);
        assert_eq!(
            answer.rows,
            u64::try_from(rows.len()).unwrap_or(0),
            "zone {z} rows"
        );
        assert_eq!(int(at(MIN)), values.clone().min().copied(), "zone {z} min");
        assert_eq!(int(at(MAX)), values.max().copied(), "zone {z} max");
        let nulls = rows.iter().filter(|v| v.is_none()).count();
        assert_eq!(
            count(at(NULLS)),
            u64::try_from(nulls).ok(),
            "zone {z} nulls"
        );
    }
}

/// 30 rows in zones of 8: the last zone holds 6.
#[test]
fn zone_map_answers_each_zone_including_a_ragged_last_one() -> VortexResult<()> {
    let (s, u) = (sorted(30), scrambled(30));
    let file = write(&s, &u, false)?;
    assert_matches(&ask(&file, 0)?, &s, ZONE_ROWS);
    assert_matches(&ask(&file, 1)?, &u, ZONE_ROWS);
    Ok(())
}

/// Zone maps written with an `IsSorted` aggregate store it as its partial, a struct of
/// `is_sorted`, `strict`, `first_value` and `last_value`; zone decoding reads the column as a
/// bool, so no zone is ever proven sorted.
#[test]
fn sorted_zones_answer_is_sorted() -> VortexResult<()> {
    let (s, u) = (sorted(30), scrambled(30));
    let file = write(&s, &u, false)?;
    for zone in &ask(&file, 0)?.zones {
        assert_eq!(proven(zone.values[ASCENDING].as_ref()), Some(true));
        assert_eq!(proven(zone.values[DESCENDING].as_ref()), None);
    }
    Ok(())
}

#[test]
fn unsorted_zones_do_not_claim_an_order() -> VortexResult<()> {
    let (s, u) = (sorted(30), scrambled(30));
    let file = write(&s, &u, false)?;
    let answers = ask(&file, 1)?;
    let mut unsorted = 0;
    for (zone, rows) in answers.zones.iter().zip(u.chunks(ZONE_ROWS)) {
        let values: Vec<i64> = rows.iter().flatten().copied().collect();
        if !values.is_sorted() {
            unsorted += 1;
            assert_eq!(proven(zone.values[ASCENDING].as_ref()), None);
        }
        if !values.iter().rev().is_sorted() {
            assert_eq!(proven(zone.values[DESCENDING].as_ref()), None);
        }
    }
    assert!(unsorted > 0);
    Ok(())
}

#[test]
fn column_without_zone_map_answers_one_zone_from_footer_stats() -> VortexResult<()> {
    let (s, u) = (sorted(30), scrambled(30));
    let file = write(&s, &u, true)?;
    assert_matches(&ask(&file, 0)?, &s, s.len());
    assert_matches(&ask(&file, 1)?, &u, u.len());
    Ok(())
}

/// Rows of every typed column below: three zones of [`ZONE_ROWS`].
const TYPED_ROWS: usize = 3 * ZONE_ROWS;

/// Distinct, scrambled, never zero: the odd numbers `-23..=23` in a fixed shuffle.
fn signed_values() -> impl Iterator<Item = i64> {
    (0..TYPED_ROWS).map(|i| i64::try_from((i * 7) % TYPED_ROWS).unwrap_or(0) * 2 - 23)
}

/// Distinct, scrambled, `1..=24`.
fn unsigned_values() -> impl Iterator<Item = u64> {
    (0..TYPED_ROWS).map(|i| u64::try_from((i * 7) % TYPED_ROWS).unwrap_or(0) + 1)
}

/// One non-null column of every type sort elimination admits (`supports_ordered_zonemap_type`)
/// that this crate can build: dates, times and timestamps are `vortex-temporal` extension types,
/// which `scandal-vortex` doesn't depend on.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    reason = "test values are small"
)]
fn admitted_columns() -> Vec<ArrayRef> {
    let s = signed_values;
    let u = unsigned_values;
    let strings = || u().map(|v| format!("s{v:02}"));
    vec![
        PrimitiveArray::from_iter(s().map(|v| v as i8)).into_array(),
        PrimitiveArray::from_iter(s().map(|v| v as i16)).into_array(),
        PrimitiveArray::from_iter(s().map(|v| v as i32)).into_array(),
        PrimitiveArray::from_iter(s()).into_array(),
        PrimitiveArray::from_iter(u().map(|v| v as u8)).into_array(),
        PrimitiveArray::from_iter(u().map(|v| v as u16)).into_array(),
        PrimitiveArray::from_iter(u().map(|v| v as u32)).into_array(),
        PrimitiveArray::from_iter(u()).into_array(),
        PrimitiveArray::from_iter(s().map(|v| v as f32 + 0.5)).into_array(),
        PrimitiveArray::from_iter(s().map(|v| v as f64 + 0.25)).into_array(),
        DecimalArray::from_iter(
            s().map(|v| i128::from(v) * 100 + 25),
            DecimalDType::new(10, 2),
        )
        .into_array(),
        DecimalArray::from_iter(
            s().map(|v| i128::from(v) * 10_000 + 1),
            DecimalDType::new(38, 4),
        )
        .into_array(),
        VarBinViewArray::from_iter_str(strings()).into_array(),
        VarBinViewArray::from_iter_bin(strings()).into_array(),
    ]
}

/// The brute-force min and max of each [`ZONE_ROWS`]-row zone of `column`, as nullable scalars.
fn expected_extrema(column: &ArrayRef) -> VortexResult<Vec<(Scalar, Scalar)>> {
    let dtype = column.dtype().as_nullable();
    let mut ctx = ExecutionCtx::new(make_vortex_session());
    (0..column.len())
        .step_by(ZONE_ROWS)
        .map(|start| {
            let values = (start..column.len().min(start + ZONE_ROWS))
                .map(|i| column.execute_scalar(i, &mut ctx))
                .collect::<VortexResult<Vec<_>>>()?;
            let pick = |ordering| {
                values
                    .iter()
                    .reduce(|a, b| {
                        if b.partial_cmp(a) == Some(ordering) {
                            b
                        } else {
                            a
                        }
                    })
                    .ok_or_else(|| vortex_err!("empty zone"))?
                    .cast(&dtype)
            };
            Ok((pick(Ordering::Less)?, pick(Ordering::Greater)?))
        })
        .collect()
}

/// Every type sort elimination admits answers `Min` and `Max` on every zone, equal to the zone's
/// brute-force extrema: if a stored bound failed to decode or cast for some type, the rule would
/// silently stop firing for it.
#[test]
fn every_admitted_type_answers_min_and_max_per_zone() -> VortexResult<()> {
    for k in admitted_columns() {
        let ty = k.dtype().clone();
        let expected = expected_extrema(&k)?;
        let file = write_columns(vec![("k", k)], false)?;
        let answers = ask(&file, 0)?;
        assert_eq!(answers.zones.len(), expected.len(), "{ty} zone count");
        for (z, (answer, (min, max))) in answers.zones.iter().zip(expected).enumerate() {
            assert_eq!(answer.values[MIN].as_ref(), Some(&min), "{ty} zone {z} min");
            assert_eq!(answer.values[MAX].as_ref(), Some(&max), "{ty} zone {z} max");
        }
    }
    Ok(())
}

/// A float zone bounded below by `0.0` doesn't answer `Min`, by design: a zero bound can't tell
/// `-0.0` from `+0.0`, so zero float bounds are never answered. Its `Max` still answers.
#[test]
fn float_zone_with_zero_min_does_not_answer_min() -> VortexResult<()> {
    let k = PrimitiveArray::from_iter(
        (0..2 * ZONE_ROWS).map(|i| f64::from(u32::try_from(i).unwrap_or(0))),
    );
    let file = write_columns(vec![("k", k.into_array())], false)?;
    let answers = ask(&file, 0)?;
    assert_eq!(answers.zones.len(), 2);
    assert_eq!(answers.zones[0].values[MIN], None);
    assert_eq!(
        answers.zones[0].values[MAX],
        Some(Scalar::from(Some(7.0_f64)))
    );
    assert_eq!(
        answers.zones[1].values[MIN],
        Some(Scalar::from(Some(8.0_f64)))
    );
    Ok(())
}
