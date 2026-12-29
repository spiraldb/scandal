//! Bind an entire Polars operator before replacing any part of its plan.
use std::sync::Arc;

use arrow_schema::Schema;
use scandal::fields::Path;
use scandal::plan::{FieldOrdinal, FloatOrder};
use scandal::scan::{OrderKey, Query, TopN, Wanted};
use serde::Deserialize;
use vortex_error::VortexResult;
use vortex_expr::col;

use crate::{Batches, Table, predicate};

#[derive(Deserialize)]
struct Request {
    columns: Vec<String>,
    filter: Option<String>,
    operation: Operation,
}

#[derive(Deserialize)]
enum Operation {
    Top {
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
        let indices = req
            .columns
            .iter()
            .map(|name| self.schema.index_of(name).ok())
            .collect::<Option<Vec<_>>>()?;
        let schema = self.schema.project(&indices).ok()?;
        let paths = indices
            .into_iter()
            .map(|i| FieldOrdinal(i).into())
            .collect();
        let emit = Path::project(dtype, paths).ok()?;
        let wanted = match req.operation {
            Operation::Top {
                keys,
                limit,
                offset,
                stable,
            } => {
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
                Wanted::TopN(TopN {
                    keys,
                    limit,
                    offset,
                    complete: !stable,
                    float_order: FloatOrder::Canonical,
                })
            }
        };
        Some(Prepared {
            table: Arc::clone(self),
            query: Query {
                rows: None,
                filter,
                emit,
                ordered: true,
                wanted,
            },
            schema,
        })
    }
}
