//! Bind an entire Polars operator before replacing any part of its plan.
use std::sync::Arc;

use arrow_schema::Schema;
use scandal::fields::Path;
use scandal::kernel::group_by::group_by_field_names;
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, Emit, FieldOrdinal, FloatOrder, IntegerSum, SumWidth,
};
use scandal::scan::{OrderKey, Query, TopN, Wanted};
use serde::Deserialize;
use vortex_array::aggregate_fn::NumericalAggregateOpts;
use vortex_array::aggregate_fn::fns::{count::Count, max::Max, min::Min};
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_arrow::ArrowSessionExt;
use vortex_error::VortexResult;
use vortex_expr::col;

use crate::{Batches, Table, predicate};

#[derive(Deserialize)]
struct Request {
    filter: Option<String>,
    operation: Operation,
}

#[derive(Deserialize)]
enum Operation {
    Aggregate {
        keys: Vec<String>,
        measures: Vec<(String, Option<String>)>,
    },
    Top {
        columns: Vec<String>,
        keys: Vec<(String, bool, bool)>,
        offset: u64,
        limit: u64,
        stable: bool,
    },
}

pub struct Prepared {
    table: Arc<Table>,
    query: Query,
    pub schema: Schema,
}

impl Prepared {
    pub fn start(self) -> VortexResult<Batches> {
        self.table.start(self.query, self.schema, vec![], None)
    }
}

impl Table {
    pub fn prepare(self: &Arc<Self>, request: &str) -> Option<Prepared> {
        let req: Request = serde_json::from_str(request).ok()?;
        let dtype = self.bound.dtype();
        let filter = match req.filter {
            None => None,
            Some(term) => Some(
                predicate::bind(
                    &[Some(term)],
                    dtype,
                    &self.host.session,
                    self.host.decode_list,
                )
                .0?,
            ),
        };
        let (emit, wanted, schema, ordered) = match req.operation {
            Operation::Aggregate { keys, measures } => {
                let keys = keys
                    .into_iter()
                    .map(|name| col(name).bind(dtype).ok())
                    .collect::<Option<Vec<_>>>()?;
                let measures = measures
                    .into_iter()
                    .map(|(kind, name)| {
                        if kind == "len" {
                            return Some(AggRequest::row_count());
                        }
                        let input = col(name?).bind(dtype).ok()?;
                        let func = match kind.as_str() {
                            "count" => Count.bind(NumericalAggregateOpts { skip_nans: false }),
                            "min" => Min.bind(NumericalAggregateOpts::skip_nans()),
                            "max" => Max.bind(NumericalAggregateOpts::skip_nans()),
                            "sum" if input.dtype().is_int() => IntegerSum.bind(SumWidth::Wrapping),
                            _ => return None,
                        };
                        Some(AggRequest::expr(input, func))
                    })
                    .collect::<Option<Vec<_>>>()?;
                let names = group_by_field_names(keys.len(), measures.len());
                let types = keys
                    .iter()
                    .map(|e| Some(e.dtype().clone()))
                    .chain(measures.iter().map(AggRequest::partial_dtype))
                    .collect::<Option<Vec<_>>>()?;
                let partials =
                    DType::Struct(StructFields::new(names, types), Nullability::NonNullable);
                let schema = self.host.session.arrow().to_arrow_schema(&partials).ok()?;
                (
                    Emit::Aggregate { keys, measures },
                    Wanted::All,
                    schema,
                    false,
                )
            }
            Operation::Top {
                columns,
                keys,
                limit,
                offset,
                stable,
            } => {
                let indices = columns
                    .iter()
                    .map(|name| self.schema.index_of(name).ok())
                    .collect::<Option<Vec<_>>>()?;
                let schema = self.schema.project(&indices).ok()?;
                let paths = indices
                    .into_iter()
                    .map(|i| FieldOrdinal(i).into())
                    .collect();
                let emit = Path::project(dtype, paths).ok()?;
                let keys = keys
                    .into_iter()
                    .map(|(name, descending, nulls_last)| {
                        let key = OrderKey {
                            expr: col(name).bind(dtype).ok()?,
                            descending,
                            nulls_first: !nulls_last,
                        };
                        key.supported().then_some(key)
                    })
                    .collect::<Option<Vec<_>>>()?;
                if keys.is_empty() {
                    return None;
                }
                // A stable sort has an implicit final key, the input ordinal.
                let wanted = Wanted::TopN(TopN {
                    keys,
                    limit,
                    offset,
                    complete: !stable,
                    float_order: FloatOrder::Canonical,
                });
                (emit, wanted, schema, stable)
            }
        };
        Some(Prepared {
            table: Arc::clone(self),
            query: Query {
                rows: None,
                filter,
                emit,
                ordered,
                wanted,
            },
            schema,
        })
    }
}
