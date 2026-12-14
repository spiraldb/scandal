//! `zone_aggregates` (per stride) and `exact_summary` (whole file) against brute force over the written
//! values, across null patterns, `NaN`s and signed zeros. Non-float columns must be answered.

use std::cmp::Ordering;

use scandal::format::ZoneGrain;
use scandal::plan::LazyNode;
use scandal::plan::{
    AggRequest, AggregateEmptyOptions, AggregateFnVTableExt, FieldId, MetadataRequest,
    NumericalAggregateOpts, ValueBound,
};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};

use super::{Fixture, Nulls, ROWS, columns, exec_ctx, value};
use crate::OrcColumnKind::{Bool, Date32, Float64, Int32, Int64, Utf8};
use crate::writer::OrcValues;

fn requests(file: &dyn LazyNode, col: FieldId) -> VortexResult<Vec<MetadataRequest>> {
    let funcs = [
        Min.bind(NumericalAggregateOpts::default()),
        Max.bind(NumericalAggregateOpts::default()),
        Min.bind(NumericalAggregateOpts::skip_nans()),
        Max.bind(NumericalAggregateOpts::skip_nans()),
        NullCount.bind(AggregateEmptyOptions),
        NanCount.bind(AggregateEmptyOptions),
    ];
    let mut out = Vec::new();
    for upper in [false, true] {
        let request = MetadataRequest::Bound(ValueBound::top_field(file.dtype(), col, upper)?);
        if request.return_dtype().is_some() {
            out.push(request);
        }
    }
    for func in funcs {
        let request = MetadataRequest::top_field(file.dtype(), col, func)?;
        if request.return_dtype().is_some() {
            out.push(request);
        }
    }
    Ok(out)
}

/// The brute-force truth about some rows of one column.
struct Truth {
    /// Non-null, non-`NaN` values.
    values: Vec<Scalar>,
    nulls: u64,
    nans: u64,
}

impl Truth {
    fn of(values: &OrcValues, rows: std::ops::Range<usize>) -> Self {
        let mut truth = Self {
            values: Vec::new(),
            nulls: 0,
            nans: 0,
        };
        for row in rows {
            match value(values, row) {
                None => truth.nulls += 1,
                Some(v) if f64::try_from(&v).is_ok_and(f64::is_nan) => truth.nans += 1,
                Some(v) => truth.values.push(v),
            }
        }
        truth
    }

    fn extremum(&self, keep: Ordering) -> Option<&Scalar> {
        self.values.iter().reduce(|best, v| {
            if v.partial_cmp(best) == Some(keep) {
                v
            } else {
                best
            }
        })
    }

    /// Checks `answer` to `request`: a null answer claims nothing in a zone table (`claims_null`
    /// false) and claims "no values" in a summary.
    fn check(
        &self,
        request: &MetadataRequest,
        answer: Option<Scalar>,
        must_answer: bool,
        claims_null: bool,
        case: &str,
    ) -> VortexResult<()> {
        let func = request;
        let answer = answer.filter(|a| claims_null || !a.is_null());
        let Some(answer) = answer else {
            // Counts are always kept; bounds of non-float values with some present must be too.
            // Float bounds survive signed zeros (widened) but not `NaN`s.
            let float_bound = matches!(func, MetadataRequest::Bound(_))
                && self.nans == 0
                && !self.values.is_empty();
            let required = func.is::<NullCount>()
                || float_bound
                || (must_answer && (!self.values.is_empty() || claims_null));
            assert!(!required, "{case}: {func:?} unanswered");
            return Ok(());
        };
        let count = |n: u64| answer.as_primitive().typed_value::<u64>() == Some(n);
        if func.is::<NullCount>() {
            assert!(
                count(self.nulls),
                "{case}: {func:?} = {answer}, want {}",
                self.nulls
            );
        } else if func.is::<NanCount>() {
            assert!(
                count(self.nans),
                "{case}: {func:?} = {answer}, want {}",
                self.nans
            );
        } else if answer.is_null() {
            assert!(
                self.values.is_empty(),
                "{case}: {func:?} is null over values"
            );
        } else {
            let (keep, exact) = if let MetadataRequest::Bound(opts) = func {
                (
                    if opts.upper {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    },
                    false,
                )
            } else {
                // Without skipping `NaN`s the extremum of a column holding one is `NaN`.
                let skips = func
                    .as_opt::<Min>()
                    .or_else(|| func.as_opt::<Max>())
                    .is_some_and(|o| o.skip_nans);
                assert!(
                    skips || self.nans == 0,
                    "{case}: {func:?} = {answer} ignores NaNs"
                );
                (
                    if func.is::<Max>() {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    },
                    true,
                )
            };
            let truth = self
                .extremum(keep)
                .ok_or_else(|| vortex_err!("{case}: {func:?} over no values"))?;
            let ord = truth.cast(answer.dtype())?.partial_cmp(&answer);
            if exact {
                assert_eq!(
                    ord,
                    Some(Ordering::Equal),
                    "{case}: {func:?} = {answer}, want {truth}"
                );
            } else {
                assert_ne!(
                    ord,
                    Some(keep),
                    "{case}: {func:?} = {answer} does not bound {truth}"
                );
                assert!(
                    ord.is_some(),
                    "{case}: {func:?} = {answer} incomparable to {truth}"
                );
            }
        }
        Ok(())
    }
}

#[test]
fn zone_aggregates_and_summaries_match_brute_force() -> VortexResult<()> {
    let mut ctx = exec_ctx();
    let strides = [0..10_000, 10_000..20_000, 20_000..ROWS];
    for nulls in Nulls::ALL {
        let fixture = Fixture::new(columns(nulls))?;
        let file = fixture.open()?;
        let rows = file.exact_summary(&AggRequest::row_count());
        assert_eq!(
            rows.and_then(|s| s.as_primitive().typed_value::<u64>()),
            Some(ROWS as u64)
        );
        for (c, column) in fixture.columns.iter().enumerate() {
            let must_answer = !matches!(column.values, OrcValues::Float64(_));
            let requests = requests(file.as_ref(), FieldId(c))?;
            for grain in [ZoneGrain::Finest, ZoneGrain::Reorderable] {
                let table = file
                    .zone_aggregates(&requests, grain)
                    .ok_or_else(|| vortex_err!("{nulls:?} {}: no zone table", column.name))?;
                assert_eq!(table.zone_row_counts.as_slice(), &[10_000, 10_000, 5_003]);
                for (r, request) in requests.iter().enumerate() {
                    let answers = table.column(r)?;
                    for (z, rows) in strides.iter().enumerate() {
                        let case = format!("{nulls:?} {} stride {z} {grain:?}", column.name);
                        let answer = answers.execute_scalar(z, &mut ctx)?;
                        Truth::of(&column.values, rows.clone()).check(
                            request,
                            Some(answer),
                            must_answer,
                            false,
                            &case,
                        )?;
                    }
                }
            }
            let whole = Truth::of(&column.values, 0..ROWS);
            for request in &requests {
                let case = format!("{nulls:?} {} summary", column.name);
                whole.check(
                    request,
                    match request {
                        MetadataRequest::Exact(req) => file.exact_summary(req),
                        MetadataRequest::Bound(req) => file.value_bound(req),
                    },
                    must_answer,
                    true,
                    &case,
                )?;
            }
        }
    }
    Ok(())
}

/// The host rebuilds its schema from the columns' kinds, which tell dates from integers.
#[test]
fn columns_describe_kinds_and_nullability() -> VortexResult<()> {
    let fixture = Fixture::new(columns(Nulls::None))?;
    let file = fixture.open_concrete()?;
    let described: Vec<_> = file
        .columns()
        .iter()
        .map(|c| (c.name.as_str(), c.kind, c.nullable))
        .collect();
    assert_eq!(
        described,
        [
            ("id", Int64, false),
            ("i", Int32, true),
            ("f", Float64, true),
            ("d", Date32, true),
            ("s", Utf8, true),
            ("b", Bool, true)
        ]
    );
    Ok(())
}
