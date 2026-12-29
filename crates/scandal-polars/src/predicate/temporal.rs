//! Calendar predicates run inside ScanDAL. Only temporary predicate arrays
//! use Arrow's date-part kernel. Polars chooses the width of each part.
use arrow_arith::temporal::{DatePart, date_part};
use serde_json::Value;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::kernel::SupportsFn;
use vortex_array::scalar_fn::{Arity, ChildName, ExecutionArgs, ScalarFnId, ScalarFnVTable};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_expr::{Expression, ScalarFnExprExt, cast};
use vortex_session::registry::CachedId;
use vortex_temporal::datetime::{Date, TemporalRounding, TimeUnit, Timestamp};
use vortex_temporal::expr::{change_time_unit, convert_time_zone, timestamp_to_date};

pub(super) fn unit(value: &Value) -> Option<TimeUnit> {
    match value.as_str()? {
        "Milliseconds" => Some(TimeUnit::Milliseconds),
        "Microseconds" => Some(TimeUnit::Microseconds),
        "Nanoseconds" => Some(TimeUnit::Nanoseconds),
        _ => None,
    }
}

fn rescale(x: Expression, from: TimeUnit, to: TimeUnit) -> Option<Expression> {
    if from == to {
        return Some(x);
    }
    // A finer resolution can overflow. Leave the cast mode to Polars.
    (from.units_per_day() > to.units_per_day())
        .then(|| change_time_unit(x, to, TemporalRounding::Floor))
}

pub(super) fn cast_to(x: Expression, ty: &DType, target: &Value) -> Option<Expression> {
    let ts = ty.as_extension_opt()?.metadata_opt::<Timestamp>()?;
    if target.as_str() == Some("Date") {
        if ts.unit.units_per_day() <= TimeUnit::Milliseconds.units_per_day() {
            return None; // The day can exceed i32. Polars owns the cast mode.
        }
        // Cast uses the UTC day. dt.date() below uses the local day.
        return Some(timestamp_to_date(if ts.tz.is_some() {
            convert_time_zone(x, "UTC")
        } else {
            x
        }));
    }
    let [to, zone] = target.get("Datetime")?.as_array()?.as_slice() else {
        return None;
    };
    if ts.tz.as_deref() != zone.get("inner").and_then(Value::as_str) {
        return None;
    }
    rescale(x, ts.unit, unit(to)?)
}

pub(super) fn lower(x: Expression, ty: &DType, function: &Value) -> Option<Expression> {
    let ext = ty.as_extension_opt()?;
    if let Some(ts) = ext.metadata_opt::<Timestamp>() {
        if function.as_str() == Some("Date") {
            return (ts.unit.units_per_day() > TimeUnit::Milliseconds.units_per_day())
                .then(|| timestamp_to_date(x));
        }
        if let Some(zone) = function.pointer("/ConvertTimeZone/inner") {
            return Some(convert_time_zone(x, zone.as_str()?.to_owned()));
        }
        if let Some(to) = function.get("CastTimeUnit") {
            return rescale(x, ts.unit, unit(to)?);
        }
    }
    let name = function.as_str()?;
    let (_, ptype) = part(name)?;
    let expr = Extract.new_expr(name.to_owned(), [x]);
    Some(if ptype == PType::I32 {
        expr
    } else {
        cast(expr, DType::Primitive(ptype, Nullability::Nullable))
    })
}

fn part(name: &str) -> Option<(DatePart, PType)> {
    Some(match name {
        "Year" => (DatePart::Year, PType::I32),
        "IsoYear" => (DatePart::YearISO, PType::I32),
        "Quarter" => (DatePart::Quarter, PType::I8),
        "Month" => (DatePart::Month, PType::I8),
        "Week" => (DatePart::WeekISO, PType::I8),
        "WeekDay" => (DatePart::DayOfWeekMonday1, PType::I8),
        "OrdinalDay" => (DatePart::DayOfYear, PType::I16),
        "Day" => (DatePart::Day, PType::I8),
        "Hour" => (DatePart::Hour, PType::I8),
        "Minute" => (DatePart::Minute, PType::I8),
        "Second" => (DatePart::Second, PType::I8),
        "Millisecond" => (DatePart::Millisecond, PType::I32),
        "Microsecond" => (DatePart::Microsecond, PType::I32),
        "Nanosecond" => (DatePart::Nanosecond, PType::I32),
        _ => return None,
    })
}

#[derive(Clone)]
struct Extract;

impl ScalarFnVTable for Extract {
    type Options = String;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.polars.date_part");
        *ID
    }

    fn arity(&self, _: &String) -> Arity {
        Arity::Exact(1)
    }

    fn child_name(&self, _: &String, _: usize) -> ChildName {
        ChildName::from("temporal")
    }

    fn return_dtype(&self, name: &String, args: &[DType]) -> VortexResult<DType> {
        let is_valid = args[0].as_extension_opt().is_some_and(|ext| {
            ext.is::<Timestamp>()
                || (ext.is::<Date>()
                    && matches!(
                        name.as_str(),
                        "Year"
                            | "IsoYear"
                            | "Quarter"
                            | "Month"
                            | "Week"
                            | "WeekDay"
                            | "OrdinalDay"
                            | "Day"
                    ))
        });
        vortex_ensure!(is_valid, "invalid input to {name}");
        Ok(DType::Primitive(PType::I32, Nullability::Nullable))
    }

    fn supports(&self, _: SupportsFn<'_>, name: &String, args: &[DType]) -> bool {
        self.return_dtype(name, args).is_ok()
    }

    fn execute(
        &self,
        name: &String,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let (part, _) = part(name).ok_or_else(|| vortex_err!("unknown date part"))?;
        let input = args.get(0)?.execute_arrow(None, ctx)?;
        let result = date_part(input.as_ref(), part).map_err(|e| vortex_err!("{e}"))?;
        ctx.session().arrow().from_arrow_array(result, true)
    }
}
