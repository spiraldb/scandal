//! What to scan: a filter and the output columns. No aggregation.

use std::sync::Arc;

use arrow_array::{
    ArrayRef as ArrowArrayRef, Date32Array, Decimal128Array, Int32Array, Int64Array, StringArray,
    TimestampMicrosecondArray,
};
use arrow_cast::cast;
use arrow_schema::{DataType, Field};
use vortex_array::VortexSessionExecute;
use vortex_array::dtype::DType;
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::{
    BoundExpression, Expression, and_collect, col, eq, gt, gt_eq, lit, lt, lt_eq, not_eq,
};
use vortex_functions::expr::like;
use vortex_session::VortexSession;

type Filter = fn(&Columns) -> VortexResult<Vec<Expression>>;

pub struct Case {
    pub name: &'static str,
    columns: &'static [&'static str],
    /// A conjunction.
    filter: Option<Filter>,
}

/// Makes literals of a column's own type.
struct Columns<'a> {
    dtype: &'a DType,
    session: &'a VortexSession,
}
type Compare = fn(Expression, Expression) -> Expression;

impl Columns<'_> {
    fn is(&self, column: &str, compare: Compare, value: ArrowArrayRef) -> VortexResult<Expression> {
        let target = self
            .dtype
            .as_struct_fields()
            .field(column)
            .ok_or_else(|| vortex_err!("no column {column}"))?;
        let field = Field::new("", value.data_type().clone(), true);
        let array = self.session.arrow().from_arrow_array(value, &field)?;
        let scalar = array
            .execute_scalar(0, &mut self.session.create_execution_ctx())?
            .cast(&target.as_nullable())?;
        Ok(compare(col(column), lit(scalar)))
    }
    fn date(&self, column: &str, compare: Compare, days: i32) -> VortexResult<Expression> {
        // The Vortex files, and some others, hold dates as days in an integer.
        if matches!(
            self.dtype.as_struct_fields().field(column),
            Some(DType::Primitive(..))
        ) {
            return self.i32(column, compare, days);
        }
        self.is(column, compare, Arc::new(Date32Array::from(vec![days])))
    }
    fn cents(&self, column: &str, compare: Compare, cents: i64) -> VortexResult<Expression> {
        let is_decimal = matches!(
            self.dtype.as_struct_fields().field(column),
            Some(DType::Decimal(..))
        );
        let value = Decimal128Array::from(vec![i128::from(cents)]).with_precision_and_scale(15, 2);
        let value: ArrowArrayRef = Arc::new(value.map_err(|e| vortex_err!("{e}"))?);
        let value = if is_decimal {
            value
        } else {
            cast(&value, &DataType::Float64).map_err(|e| vortex_err!("{e}"))?
        };
        self.is(column, compare, value)
    }
    fn i64(&self, column: &str, compare: Compare, value: i64) -> VortexResult<Expression> {
        self.is(column, compare, Arc::new(Int64Array::from(vec![value])))
    }
    fn i32(&self, column: &str, compare: Compare, value: i32) -> VortexResult<Expression> {
        self.is(column, compare, Arc::new(Int32Array::from(vec![value])))
    }
    fn day(&self, column: &str, compare: Compare, days: i64) -> VortexResult<Expression> {
        self.is(
            column,
            compare,
            Arc::new(TimestampMicrosecondArray::from(vec![days * 86_400_000_000])),
        )
    }
    fn text(&self, column: &str, compare: Compare, value: &str) -> VortexResult<Expression> {
        self.is(column, compare, Arc::new(StringArray::from(vec![value])))
    }
}

/// 1994-01-01, 1995-01-01, 1998-09-02 in days.
const Q6_FROM: i32 = 8766;
const Q6_TO: i32 = 9131;
const Q1_TO: i32 = 10471;

pub fn cases() -> Vec<Case> {
    let case = |name, columns, filter| Case {
        name,
        columns,
        filter,
    };
    vec![
        case(
            "one",
            &["l_extendedprice"],
            Some(|c| Ok(vec![c.date("l_shipdate", lt, Q6_FROM)?])),
        ),
        case(
            "q6",
            &["l_extendedprice", "l_discount"],
            Some(|c| {
                Ok(vec![
                    c.date("l_shipdate", gt_eq, Q6_FROM)?,
                    c.date("l_shipdate", lt, Q6_TO)?,
                    c.cents("l_discount", gt_eq, 5)?,
                    c.cents("l_discount", lt_eq, 7)?,
                    c.cents("l_quantity", lt, 2400)?,
                ])
            }),
        ),
        case(
            "q1",
            &[
                "l_returnflag",
                "l_linestatus",
                "l_quantity",
                "l_extendedprice",
                "l_discount",
                "l_tax",
            ],
            Some(|c| Ok(vec![c.date("l_shipdate", lt_eq, Q1_TO)?])),
        ),
        case(
            "li_full",
            &["l_orderkey", "l_extendedprice", "l_shipmode"],
            None,
        ),
        case(
            "li_point",
            &["l_partkey", "l_comment"],
            Some(|c| Ok(vec![c.i64("l_orderkey", eq, 3_000_001)?])),
        ),
        // The Vortex files have neither l_tax nor, with large chunks, l_orderkey.
        case(
            "vx_q1",
            &[
                "l_returnflag",
                "l_linestatus",
                "l_quantity",
                "l_extendedprice",
                "l_discount",
            ],
            Some(|c| Ok(vec![c.date("l_shipdate", lt_eq, Q1_TO)?])),
        ),
        case("li_price", &["l_extendedprice"], None),
        case("li_dict", &["l_returnflag", "l_linestatus"], None),
        case(
            "cb_sorted",
            &["UserID", "URL"],
            Some(|c| {
                Ok(vec![
                    c.i64("EventTime", gt_eq, 1_376_636_800)?,
                    c.i64("EventTime", lt, 1_376_686_800)?,
                ])
            }),
        ),
        case(
            "vx_full",
            &[
                "l_shipdate",
                "l_quantity",
                "l_extendedprice",
                "l_returnflag",
                "l_comment",
            ],
            None,
        ),
        // A filter on a dictionary, which no statistic decides.
        case(
            "vx_flag",
            &["l_extendedprice"],
            Some(|c| Ok(vec![c.text("l_returnflag", eq, "R")?])),
        ),
        case(
            "vx_comment",
            &["l_quantity"],
            Some(|_| Ok(vec![like(col("l_comment"), lit("%regular%"))])),
        ),
        case(
            "vx_point",
            &["l_shipdate", "l_extendedprice"],
            Some(|c| Ok(vec![c.i64("l_orderkey", eq, 1500000)?])),
        ),
        case("vx_wide", &["c_7", "c_300", "c_900"], None),
        case(
            "vx_wide_filter",
            &["c_7", "c_300"],
            Some(|c| Ok(vec![c.i32("c_900", lt, 1000)?])),
        ),
        case(
            "li_like",
            &["l_orderkey", "l_comment"],
            Some(|_| Ok(vec![like(col("l_comment"), lit("%special packages%"))])),
        ),
        // DuckDB: one of 200 columns in 2000 row groups.
        case("db_wide", &["c7"], None),
        // Bodies of 10 to 30 KB: one row, a thousandth of the rows in random places, and all.
        case(
            "db_long_one",
            &["body"],
            Some(|c| Ok(vec![c.i64("id", eq, 23_457)?])),
        ),
        case(
            "db_long_kind",
            &["id", "body"],
            Some(|c| Ok(vec![c.i32("kind", eq, 7)?])),
        ),
        case("db_long_full", &["id", "body"], None),
        // The synthetic ClickBench table: EventTime, WatchID, UserID, URL, SearchPhrase.
        case(
            "cb_range",
            &["UserID", "URL"],
            Some(|c| {
                Ok(vec![
                    c.text("SearchPhrase", eq, "google")?,
                    c.i64("EventTime", gt_eq, 1_372_636_800 + 4_000_000)?,
                    c.i64("EventTime", lt, 1_372_636_800 + 4_050_000)?,
                ])
            }),
        ),
        case(
            "cb_user",
            &["EventTime", "URL"],
            Some(|c| Ok(vec![c.i64("UserID", eq, 62)?])),
        ),
        case(
            "cb_like",
            &["UserID", "URL"],
            Some(|_| Ok(vec![like(col("URL"), lit("%search%"))])),
        ),
        case("cb_full", &["EventTime", "UserID", "SearchPhrase"], None),
        // The real ClickBench table.
        case(
            "hits_counter",
            &["URL", "UserID", "EventTime"],
            Some(|c| {
                Ok(vec![
                    c.i32("CounterID", eq, 62)?,
                    c.day("EventDate", gt_eq, 15887)?,
                    c.day("EventDate", lt_eq, 15917)?,
                    c.i32("IsRefresh", eq, 0)?,
                ])
            }),
        ),
        case(
            "hits_user",
            &["UserID", "EventTime"],
            Some(|c| Ok(vec![c.i64("UserID", eq, 1_267_383_562_303_170_908)?])),
        ),
        case(
            "hits_like",
            &["UserID", "URL"],
            Some(|_| Ok(vec![like(col("URL"), lit("%google%"))])),
        ),
        case(
            "hits_phrase",
            &["SearchPhrase", "UserID"],
            Some(|c| Ok(vec![c.text("SearchPhrase", not_eq, "")?])),
        ),
        case(
            "hits_adv",
            &["AdvEngineID", "RegionID"],
            Some(|c| Ok(vec![c.i32("AdvEngineID", gt, 0)?])),
        ),
        case(
            "hits_full",
            &["WatchID", "CounterID", "URL", "RegionID"],
            None,
        ),
    ]
}

impl Case {
    pub fn filter(
        &self,
        dtype: &DType,
        session: &VortexSession,
    ) -> VortexResult<Option<BoundExpression>> {
        let Some(filter) = self.filter else {
            return Ok(None);
        };
        let filter = and_collect(filter(&Columns { dtype, session })?)
            .ok_or_else(|| vortex_err!("no conjunct"))?;
        filter.bind(dtype).map(Some)
    }

    pub fn columns(&self, dtype: &DType) -> VortexResult<Vec<usize>> {
        let fields = dtype.as_struct_fields();
        let mut columns = vec![];
        for name in self.columns {
            columns.push(
                fields
                    .find(name)
                    .ok_or_else(|| vortex_err!("no column {name}"))?,
            );
        }
        // The old engine returns columns in file order.
        columns.sort_unstable();
        Ok(columns)
    }
}
