//! Bind an entire Polars operator before replacing any part of its plan.
use std::sync::Arc;

use arrow_schema::Schema;
use scandal::condition::Advice;
use scandal::fields::Path;
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, Emit, FieldOrdinal, FloatOrder, IntegerSum, NullableSum,
    RowSet, SumWidth, UnnestNullHandling, UnnestSpec,
};
use scandal::scan::{OrderKey, Query, TopN, Wanted};
use scandal_vortex_kernels::group_by::group_by_field_names;
use serde::Deserialize;
use serde_json::Value;
use vortex_array::aggregate_fn::NumericalAggregateOpts;
use vortex_array::aggregate_fn::fns::{count::Count, max::Max, min::Min};
use vortex_array::dtype::{DType, FieldName, FieldPath, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_arrow::ArrowSessionExt;
use vortex_error::VortexResult;
use vortex_expr::{col, lit, pack};
use vortex_functions::expr::case_when;

use crate::{Batches, Job, Table, predicate, source::Bound};

#[derive(Deserialize)]
struct Request {
    filter: Option<String>,
    operation: Operation,
    columns: Option<Vec<String>>,
}

#[derive(Deserialize)]
enum Operation {
    Gather {
        columns: Vec<String>,
        positions: Vec<i64>,
    },
    Project(Vec<(String, Value)>),
    Explode {
        columns: Vec<String>,
        name: String,
        empty: bool,
        nulls: bool,
    },
    Aggregate {
        keys: Vec<Value>,
        wanted: Option<Rows>,
        measures: Vec<(String, Option<Value>)>,
    },
    Rows {
        columns: Vec<String>,
        wanted: Rows,
    },
}

#[derive(Deserialize)]
enum Rows {
    Slice(i64, u64),
    First(u64),
    All,
    Top {
        keys: Vec<(Value, bool, bool)>,
        offset: u64,
        limit: u64,
        stable: bool,
    },
}

pub struct Prepared {
    table: Arc<Table>,
    job: Job,
    columns: Option<Vec<String>>,
    pub schema: Schema,
}

impl Prepared {
    /// The host rechecks every match. Missing or unbindable bounds leave all rows eligible.
    pub fn advise(&mut self, predicates: &[Option<String>]) {
        let Job::Scan(query) = &mut self.job else {
            return;
        };
        if !matches!(query.wanted, Wanted::All) || !matches!(query.emit, Emit::Project(_)) {
            return;
        }
        let table = &self.table;
        let (filter, _) = predicate::bind(
            predicates,
            table.bound.dtype(),
            &table.host.session,
            table.host.decode_list,
        );
        if let Some(expr) = filter
            && let Ok(hint) = Advice::new(expr)
        {
            query.wanted = Wanted::Candidates(vec![hint]);
        }
    }

    pub fn start(self) -> VortexResult<Batches> {
        self.table
            .start(self.job, self.schema, vec![], None, self.columns)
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
        let mut rows = None;
        let top = |keys: Vec<(Value, bool, bool)>, limit, offset, stable: bool| {
            let keys = keys
                .into_iter()
                .map(|(expr, descending, nulls_last)| {
                    let key = OrderKey {
                        expr: self.output(&expr)?.bind(dtype).ok()?,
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
            Some(wanted)
        };
        let (emit, wanted, schema, ordered) = match req.operation {
            Operation::Gather { columns, positions } => {
                // Polars indexes visible rows. Only a proven dense prefix has
                // the same ordinals as the pinned physical plan.
                let Bound::Files(_, plan, _) = &self.bound else {
                    return None;
                };
                if filter.is_some() {
                    return None;
                }
                let prefix = plan.dense_prefix()?;
                let positions = positions
                    .into_iter()
                    .map(|i| {
                        let pos = if i < 0 && plan.is_dense() {
                            prefix.checked_sub(i.unsigned_abs())?
                        } else {
                            u64::try_from(i).ok()?
                        };
                        (pos < prefix).then_some(pos)
                    })
                    .collect::<Option<Vec<_>>>()?;
                let indices = columns
                    .iter()
                    .map(|n| self.schema.index_of(n).ok())
                    .collect::<Option<Vec<_>>>()?;
                return Some(Prepared {
                    columns: req.columns,
                    table: Arc::clone(self),
                    schema: self.schema.project(&indices).ok()?,
                    job: Job::Take(indices, positions),
                });
            }
            Operation::Project(entries) => {
                let fields = entries
                    .into_iter()
                    .map(|(name, value)| Some((FieldName::from(name), self.output(&value)?)))
                    .collect::<Option<Vec<_>>>()?;
                let projection = pack(fields, Nullability::NonNullable).bind(dtype).ok()?;
                let schema = self
                    .host
                    .session
                    .arrow()
                    .to_arrow_schema(projection.dtype())
                    .ok()?;
                (Emit::Project(projection), Wanted::All, schema, true)
            }
            Operation::Explode {
                columns,
                name,
                empty,
                nulls,
            } => {
                let policy = match (empty, nulls) {
                    (false, false) => UnnestNullHandling::Drop,
                    (false, true) => UnnestNullHandling::PreserveNulls,
                    (true, true) => UnnestNullHandling::PreserveNullsAndEmpty,
                    (true, false) => return None,
                };
                let path = FieldPath::from_name(name);
                let row = UnnestSpec::virtual_row_dtype(dtype, &path, policy).ok()?;
                let fields = columns
                    .into_iter()
                    .map(|name| (FieldName::from(name.clone()), col(name)));
                let projection = pack(fields, Nullability::NonNullable).bind(&row).ok()?;
                let schema = self
                    .host
                    .session
                    .arrow()
                    .to_arrow_schema(projection.dtype())
                    .ok()?;
                let spec = UnnestSpec::new(path, projection).with_null_handling(policy);
                (Emit::unnest(spec), Wanted::All, schema, true)
            }
            Operation::Aggregate {
                keys,
                measures,
                wanted,
            } => {
                let keys = keys
                    .into_iter()
                    .map(|expr| self.output(&expr)?.bind(dtype).ok())
                    .collect::<Option<Vec<_>>>()?;
                let measures = measures
                    .into_iter()
                    .map(|(kind, value)| {
                        if kind == "len" {
                            return Some(AggRequest::row_count());
                        }
                        let value = value?;
                        let input = if let Some(filter) = value.get("Filter") {
                            let test = self.output(&filter["by"])?;
                            let input = self.output(&filter["input"])?;
                            let ty = input.return_dtype(dtype).ok()?.as_nullable();
                            case_when(test, input, lit(Scalar::null(ty)))
                        } else {
                            self.output(&value)?
                        };
                        let input = input.bind(dtype).ok()?;
                        let func = match kind.as_str() {
                            "count" => Count.bind(NumericalAggregateOpts { skip_nans: false }),
                            "min" => Min.bind(NumericalAggregateOpts::skip_nans()),
                            "max" => Max.bind(NumericalAggregateOpts::skip_nans()),
                            "sum" if input.dtype().is_int() => IntegerSum.bind(SumWidth::Wrapping),
                            "sum" if input.dtype().is_float() => {
                                return Some(
                                    AggRequest::expr(
                                        input,
                                        NullableSum.bind(NumericalAggregateOpts::include_nans()),
                                    )
                                    .with_float_reassociation(),
                                );
                            }
                            "sum" if matches!(input.dtype(), DType::Decimal(d, _) if d.precision() <= 18) =>
                            {
                                let req = AggRequest::expr(
                                    input,
                                    NullableSum.bind(NumericalAggregateOpts::default()),
                                );
                                if !matches!(req.partial_dtype(), Some(DType::Decimal(d, _)) if d.precision() <= 38)
                                {
                                    return None;
                                }
                                return Some(req);
                            }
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
                    match wanted {
                        Some(Rows::Top {
                            keys,
                            limit,
                            offset,
                            stable,
                        }) => top(keys, limit, offset, stable)?,
                        None => Wanted::All,
                        _ => return None,
                    },
                    schema,
                    false,
                )
            }
            Operation::Rows { columns, wanted } => {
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
                let (wanted, ordered) = match wanted {
                    Rows::Slice(offset, length) => {
                        let Bound::Files(_, plan, _) = &self.bound else {
                            return None;
                        };
                        if filter.is_some() || !plan.is_dense() {
                            return None;
                        }
                        let start = if offset < 0 {
                            plan.rows().checked_sub(offset.unsigned_abs())?
                        } else {
                            (offset as u64).min(plan.rows())
                        };
                        let end = start.saturating_add(length).min(plan.rows());
                        rows = Some(RowSet::from_range(start..end));
                        (Wanted::All, true)
                    }
                    Rows::First(n) => (Wanted::First(n), true),
                    Rows::All => (Wanted::All, true),
                    Rows::Top {
                        keys,
                        limit,
                        offset,
                        stable,
                    } => {
                        let wanted = top(keys, limit, offset, stable)?;
                        (wanted, stable)
                    }
                };
                (emit, wanted, schema, ordered)
            }
        };
        Some(Prepared {
            columns: req.columns,
            table: Arc::clone(self),
            job: Job::Scan(Query {
                rows,
                filter,
                emit,
                ordered,
                wanted,
            }),
            schema,
        })
    }
}
