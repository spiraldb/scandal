//! `zone_aggregates` answers checked against brute force over the rows each zone covers.

use std::cmp::Ordering;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;

use futures::poll;
use scandal::format::{ZoneAnswers, ZoneGrain};
#[cfg(feature = "probe")]
use scandal::io::ObjectId;
use scandal::io::{IoLimits, IoScheduler, ObjectSpec};
#[cfg(feature = "probe")]
use scandal::kernel::{SortOrder, ZoneKeySpan};
use scandal::plan::{
    AggregateEmptyOptions, AggregateFnRef, AggregateFnVTableExt, FieldId, IsSortedDescending,
    LazyNode, MetadataRequest, NodeIo, NumericalAggregateOpts, ValueBound,
};
use vortex_array::aggregate_fn::fns::is_sorted::{IsSorted, IsSortedOptions};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::arrays::{DecimalArray, PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::dtype::{DecimalDType, FieldPath};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBufferMut;
use vortex_error::{VortexResult, vortex_err};
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::runtime::single::block_on;
use vortex_io::session::RuntimeSessionExt;
use vortex_layout::LayoutStrategy;
use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
use vortex_layout::layouts::collect::CollectStrategy;
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex_layout::layouts::zoned::writer::{ZonedLayoutOptions, ZonedStrategy};

use super::VortexFileNode;
#[cfg(feature = "probe")]
use crate::VortexKeySpans;
use crate::tests::{ObjectStoreIoPump, make_vortex_session};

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
/// opened through the production metadata path.
fn write(s: &[Option<i64>], u: &[Option<i64>], flat: bool) -> VortexResult<VortexFileNode> {
    let s = PrimitiveArray::from_iter(s.iter().flatten().copied()).into_array();
    let u = PrimitiveArray::from_option_iter(u.iter().copied()).into_array();
    write_columns(vec![("s", s), ("u", u)], flat)
}

/// A file of `columns`, each zoned every [`ZONE_ROWS`] rows unless `flat`.
fn write_columns(
    columns: Vec<(&'static str, ArrayRef)>,
    flat: bool,
) -> VortexResult<VortexFileNode> {
    write_zoned(
        columns,
        flat,
        Some(Arc::from([
            Min.bind(NumericalAggregateOpts::default()),
            Max.bind(NumericalAggregateOpts::default()),
            NullCount.bind(AggregateEmptyOptions),
            IsSorted.bind(IsSortedOptions { strict: false }),
        ])),
    )
}

/// A file of `columns`, each zoned every [`ZONE_ROWS`] rows with `aggregate_fns` (the writer's
/// defaults when `None`) unless `flat`.
fn write_zoned(
    columns: Vec<(&'static str, ArrayRef)>,
    flat: bool,
    aggregate_fns: Option<Arc<[AggregateFnRef]>>,
) -> VortexResult<VortexFileNode> {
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
                        aggregate_fns: aggregate_fns.clone(),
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
        // These small fixtures fit in one footer read. Exercise decoding after dropping
        // the scheduler and the original bytes, with only the zone maps retained.
        let scheduler = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
        let object = ObjectSpec::object_storage("test.vortex", None);
        let scope = scheduler.scope();
        let mut io_session = scope.session();
        let mut io = NodeIo::new(&scope, &mut io_session);
        let mut open = pin!(VortexFileNode::open(&object, session, &mut io));
        assert!(poll!(&mut open).is_pending());
        assert_eq!(ObjectStoreIoPump::pump_in_memory(&scheduler, &bytes), 1);
        let Poll::Ready(result) = poll!(&mut open) else {
            return Err(vortex_err!("tail-covered zone maps required another read"));
        };
        let file = result?;
        assert!(file.zone_segments().len() <= names.len());
        Ok(file)
    })
}

fn ask(file: &VortexFileNode, col: usize) -> VortexResult<ZoneAnswers> {
    let sorted = IsSortedOptions { strict: false };
    let requests: Vec<MetadataRequest> = [
        Min.bind(NumericalAggregateOpts::default()),
        Max.bind(NumericalAggregateOpts::default()),
        NullCount.bind(AggregateEmptyOptions),
        IsSorted.bind(sorted.clone()),
        IsSortedDescending.bind(sorted),
    ]
    .into_iter()
    .map(|func| MetadataRequest::top_field(file.dtype(), FieldId(col), func))
    .collect::<VortexResult<_>>()?;
    file.zone_aggregates(&requests, ZoneGrain::Finest)
        .ok_or_else(|| vortex_err!("no zone answers for column {col}"))
}

/// Request `request`'s answer for zone `zone`, `None` where null.
fn at(answers: &ZoneAnswers, request: usize, zone: usize) -> Option<Scalar> {
    let mut ctx = ExecutionCtx::new(make_vortex_session());
    let value = answers
        .column(request)
        .and_then(|column| column.execute_scalar(zone, &mut ctx))
        .ok()?;
    (!value.is_null()).then_some(value)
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
    assert_eq!(answers.zone_count(), chunks.len(), "zone count");
    assert!(!answers.fine);
    for (z, rows) in chunks.into_iter().enumerate() {
        let values = rows.iter().flatten();
        let at = |i: usize| at(answers, i, z);
        assert_eq!(
            answers.zone_row_counts[z],
            u64::try_from(rows.len()).unwrap_or(0),
            "zone {z} rows"
        );
        assert_eq!(
            int(at(MIN).as_ref()),
            values.clone().min().copied(),
            "zone {z} min"
        );
        assert_eq!(int(at(MAX).as_ref()), values.max().copied(), "zone {z} max");
        let nulls = rows.iter().filter(|v| v.is_none()).count();
        assert_eq!(
            count(at(NULLS).as_ref()),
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
/// `is_sorted`, `strict`, `first_value` and `last_value`, whose `is_sorted` field proves each
/// zone's order.
#[test]
fn sorted_zones_answer_is_sorted() -> VortexResult<()> {
    let (s, u) = (sorted(30), scrambled(30));
    let file = write(&s, &u, false)?;
    let answers = ask(&file, 0)?;
    for z in 0..answers.zone_count() {
        assert_eq!(proven(at(&answers, ASCENDING, z).as_ref()), Some(true));
        assert_eq!(proven(at(&answers, DESCENDING, z).as_ref()), None);
    }
    Ok(())
}

#[test]
fn unsorted_zones_do_not_claim_an_order() -> VortexResult<()> {
    let (s, u) = (sorted(30), scrambled(30));
    let file = write(&s, &u, false)?;
    let answers = ask(&file, 1)?;
    let mut unsorted = 0;
    for (z, rows) in u.chunks(ZONE_ROWS).enumerate() {
        let values: Vec<i64> = rows.iter().flatten().copied().collect();
        if !values.is_sorted() {
            unsorted += 1;
            assert_eq!(proven(at(&answers, ASCENDING, z).as_ref()), None);
        }
        if !values.iter().rev().is_sorted() {
            assert_eq!(proven(at(&answers, DESCENDING, z).as_ref()), None);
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
        assert_eq!(answers.zone_count(), expected.len(), "{ty} zone count");
        for (z, (min, max)) in expected.into_iter().enumerate() {
            assert_eq!(at(&answers, MIN, z), Some(min), "{ty} zone {z} min");
            assert_eq!(at(&answers, MAX, z), Some(max), "{ty} zone {z} max");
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
    assert_eq!(answers.zone_count(), 2);
    assert_eq!(at(&answers, MIN, 0), None);
    assert_eq!(at(&answers, MAX, 0), Some(Scalar::from(Some(7.0_f64))));
    assert_eq!(at(&answers, MIN, 1), Some(Scalar::from(Some(8.0_f64))));
    Ok(())
}

/// Every question the zone table answers column-wise.
fn differential_requests(file: &VortexFileNode) -> VortexResult<Vec<MetadataRequest>> {
    let sorted = IsSortedOptions { strict: false };
    let mut requests = vec![
        MetadataRequest::Bound(ValueBound::top_field(file.dtype(), FieldId(0), false)?),
        MetadataRequest::Bound(ValueBound::top_field(file.dtype(), FieldId(0), true)?),
    ];
    for func in [
        NullCount.bind(AggregateEmptyOptions),
        NanCount.bind(AggregateEmptyOptions),
        Min.bind(NumericalAggregateOpts::default()),
        Max.bind(NumericalAggregateOpts::default()),
        Min.bind(NumericalAggregateOpts::skip_nans()),
        Max.bind(NumericalAggregateOpts::skip_nans()),
        IsSorted.bind(sorted.clone()),
        IsSortedDescending.bind(sorted),
        IsSorted.bind(IsSortedOptions { strict: true }),
        IsSortedDescending.bind(IsSortedOptions { strict: true }),
    ] {
        requests.push(MetadataRequest::top_field(file.dtype(), FieldId(0), func)?);
    }
    Ok(requests)
}

/// Rows of every differential column: four full zones and a ragged one.
const DIFF_ROWS: usize = 4 * ZONE_ROWS + 3;

/// Row `i` is null under `null_pct` percent nulls, spread over every zone.
fn is_null(i: usize, null_pct: usize) -> bool {
    (i * 37 + 11) % 100 < null_pct
}

/// The differential columns at `null_pct` percent nulls: i64, ascending i64 (so zones prove an
/// order), f64 with `NaN` and signed zeros, and strings long enough that zone maps keep
/// byte-bounded bounds.
#[expect(clippy::cast_precision_loss, reason = "test values are small")]
fn differential_columns(null_pct: usize) -> Vec<ArrayRef> {
    let ints = (0..DIFF_ROWS)
        .map(|i| (!is_null(i, null_pct)).then(|| i64::try_from((i * 7) % 19).unwrap_or(0) - 9));
    let floats = (0..DIFF_ROWS).map(|i| {
        (!is_null(i, null_pct)).then(|| match i % 11 {
            0 => f64::NAN,
            1 => 0.0,
            2 => -0.0,
            // Zone 1 holds only zeros and nulls, so its extremes are both zeros.
            _ if i / ZONE_ROWS == 1 => {
                if i % 2 == 0 {
                    0.0
                } else {
                    -0.0
                }
            }
            k => (k as f64 - 5.0) * 1.5,
        })
    });
    let strings = (0..DIFF_ROWS).map(|i| {
        (!is_null(i, null_pct)).then(|| format!("{}{:03}", "p".repeat(80), (i * 13) % 29))
    });
    let ascending =
        (0..DIFF_ROWS).map(|i| (!is_null(i, null_pct)).then(|| i64::try_from(i).unwrap_or(0) - 9));
    vec![
        PrimitiveArray::from_option_iter(ints).into_array(),
        PrimitiveArray::from_option_iter(ascending).into_array(),
        PrimitiveArray::from_option_iter(floats).into_array(),
        VarBinViewArray::from_iter_nullable_str(strings).into_array(),
    ]
}

/// A zone answer rendered so `-0.0` and `+0.0` differ.
fn render(answers: &ZoneAnswers, request: usize, zone: usize) -> String {
    format!("{:?}", at(answers, request, zone))
}

/// The zone table's column-wise answers equal the per-zone scalar answers of
/// `FileZones::answer`, for every type, null ratio and question, with and without the writer's
/// default aggregates.
#[test]
fn zone_table_answers_match_scalar_zone_answers() -> VortexResult<()> {
    for null_pct in [0, 50, 100] {
        for column in differential_columns(null_pct) {
            let ty = column.dtype().clone();
            for defaults in [false, true] {
                let file = if defaults {
                    write_zoned(vec![("k", column.clone())], false, None)?
                } else {
                    write_columns(vec![("k", column.clone())], false)?
                };
                let requests = differential_requests(&file)?;
                let dtype = file
                    .column_dtype(FieldId(0))
                    .ok_or_else(|| vortex_err!("no column"))?;
                let scalar = file
                    .column_zones(FieldId(0))
                    .ok_or_else(|| vortex_err!("no zones"))?
                    .answer(&requests, &dtype)?;
                let table = file
                    .zone_aggregates(&requests, ZoneGrain::Finest)
                    .ok_or_else(|| vortex_err!("no zone answers"))?;
                let zone_table = file
                    .prefetched_zone_table(FieldId(0))
                    .ok_or_else(|| vortex_err!("{ty} has no zone table"))?;
                let mut ctx = ExecutionCtx::new(make_vortex_session());
                for request in &requests {
                    assert!(
                        zone_table.answer(request, &mut ctx)?.is_some(),
                        "{ty} {:?} falls back to scalar zones",
                        request
                    );
                }
                assert_eq!(
                    table.zone_row_counts, scalar.zone_row_counts,
                    "{ty} {null_pct}% rows"
                );
                for (r, request) in requests.iter().enumerate() {
                    assert_eq!(
                        table.column(r)?.dtype(),
                        scalar.column(r)?.dtype(),
                        "{ty} {null_pct}% {:?} dtype",
                        request
                    );
                    for z in 0..scalar.zone_count() {
                        assert_eq!(
                            render(&table, r, z),
                            render(&scalar, r, z),
                            "{ty} {null_pct}% defaults={defaults} {:?} zone {z}",
                            request
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

/// Dropping NullCount from a nullable column's zone map leaves even a zone with
/// two numeric extremes unable to prove all its keys non-null.
#[cfg(feature = "probe")]
#[test]
fn sorted_bounds_keep_unknown_nulls_in_a_mixed_zone() -> VortexResult<()> {
    let mut keys = sorted(2 * ZONE_ROWS - 1);
    keys.push(None);
    let column = PrimitiveArray::from_option_iter(keys).into_array();
    let file = write_zoned(
        vec![("key", column)],
        false,
        Some(Arc::from([
            Min.bind(NumericalAggregateOpts::default()),
            Max.bind(NumericalAggregateOpts::default()),
        ])),
    )?;
    let spec = VortexKeySpans::resolve_spec(&file.footer, FieldId(0), ObjectId(0), &file.session)?
        .ok_or_else(|| vortex_err!("expected a zoned key"))?;
    let segment = spec.stats_layout.segment_ids()[0];
    let handle = file
        .zone_segments
        .get(&*segment)
        .ok_or_else(|| vortex_err!("missing stats segment"))?;
    let spans =
        VortexKeySpans::decode_spec::<i64>(&spec, handle.clone(), SortOrder::ascending_sql())?
            .ok_or_else(|| vortex_err!("expected numeric bounds"))?;
    assert!(matches!(
        spans.last(),
        Some((
            _,
            ZoneKeySpan::Bounded {
                has_nulls: true,
                ..
            }
        ))
    ));
    Ok(())
}
