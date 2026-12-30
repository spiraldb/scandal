//! Bind every consumer to the same fields and physical columns at scan open.

use std::sync::Arc;

use crate::fields::ScanMasks;
use crate::kernel::unnest::Expansion;
use crate::kernel::{AccumulatorSet, RowSet};
use crate::plan::{AggRequest, BoundFieldExt, Decode, Emit, UnnestSpec};
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::pack::Pack;
use vortex_functions::like::Like;
use vortex_session::VortexSession;

use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::dtype::{DType, FieldMask, Nullability, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_expr::{col, eq, lit};

use crate::condition::{Conditions, Proofs, Reading, Snapshot, is_dynamic, may_fail};
use crate::fields::{Field, Fields, Input};
use crate::scan::{Query, Wanted};
use vortex_expr::bound::{and_collect, or_collect};

pub(crate) enum Output {
    Project(BoundExpression),
    Unnest(Arc<Expansion>),
    Aggregate {
        keys: Vec<BoundExpression>,
        requests: Vec<AggRequest>,
    },
}

/// A single reading of all expressions in a strip or an independent
/// output batch. Defer errors until the guard admits a row to that use.
pub(crate) struct Frozen {
    pub tests: Vec<Option<VortexResult<Proofs>>>,
    output: VortexResult<Output>,
}

impl Frozen {
    pub(crate) fn output(&self) -> VortexResult<&Output> {
        self.output.as_ref().map_err(Clone::clone)
    }
}

impl Output {
    fn live(&self) -> bool {
        match self {
            Self::Project(expr) => is_dynamic(expr),
            Self::Unnest(e) => e.dynamic,
            Self::Aggregate { keys, requests } => keys
                .iter()
                .chain(requests.iter().filter_map(AggRequest::input))
                .any(is_dynamic),
        }
    }

    fn freeze(&self, snapshot: &mut Snapshot) -> VortexResult<Self> {
        Ok(match self {
            Self::Project(expr) => Self::Project(snapshot.freeze(expr)?),
            Self::Unnest(e) => Self::Unnest(Arc::new(e.snapshot(snapshot))),
            Self::Aggregate { keys, requests } => Self::Aggregate {
                keys: keys
                    .iter()
                    .map(|e| snapshot.freeze(e))
                    .collect::<VortexResult<_>>()?,
                requests: requests
                    .iter()
                    .map(|r| {
                        Ok(match r.input() {
                            None => AggRequest::row_count(),
                            Some(e) => AggRequest::expr(snapshot.freeze(e)?, r.func().clone()),
                        })
                    })
                    .collect::<VortexResult<_>>()?,
            },
        })
    }
}

pub(crate) enum Template {
    Fixed(Arc<Frozen>),
    Live(Output),
}

pub(crate) struct BoundQuery {
    pub groups: Option<Arc<crate::execution::topn::GroupOrder>>,
    pub top: Option<Arc<crate::execution::topn::Order>>,
    pub(crate) rows: Option<RowSet>,
    pub(crate) conditions: Conditions,
    pub(crate) input: Input,
    pub(crate) template: Template,
    /// Scalar slots only, when zone answers can make their input rows differ.
    pub(crate) measures: Vec<Input>,
    pub(crate) columns: Vec<Arc<Field>>,
    pub(crate) projected: usize,
    /// The last column flags the rows that are gone, and the first condition drops them.
    pub(crate) deletes: bool,
    /// How the scan evaluates UNNEST.
    pub(crate) unnest: Option<crate::execution::evaluation::unnest::Unnest>,
}

impl BoundQuery {
    pub(crate) fn order(&self) -> Option<&crate::execution::topn::Order> {
        self.top
            .as_deref()
            .or_else(|| self.groups.as_ref().map(|g| g.order.as_ref()))
    }

    pub(crate) fn freeze(&self) -> Arc<Frozen> {
        let mut snapshot = Snapshot::default();
        let tests = self
            .conditions
            .iter()
            .map(|c| c.local().then(|| c.freeze(&mut snapshot)))
            .collect();
        Arc::new(Frozen {
            tests,
            output: self.output().freeze(&mut snapshot),
        })
    }

    /// Shape and dependencies for planning. Execution takes a Frozen.
    pub(crate) fn output(&self) -> &Output {
        match &self.template {
            Template::Fixed(frozen) => frozen.output().unwrap(),
            Template::Live(out) => out,
        }
    }

    pub(crate) fn live(&self) -> bool {
        matches!(self.template, Template::Live(_))
    }

    /// One more required test, for a plan that may mark rows as deleted.
    pub(crate) fn drop_deleted(&mut self) -> VortexResult<()> {
        let flag = StructFields::new(
            ["deleted"].into(),
            vec![DType::Bool(Nullability::NonNullable)],
        );
        let root = DType::Struct(flag, Nullability::NonNullable);
        let mut fields = Fields::new(&root);
        fields.columns = std::mem::take(&mut self.columns);
        self.conditions
            .precede(&mut fields, eq(col("deleted"), lit(false)).bind(&root)?)?;
        self.columns = fields.columns;
        self.deletes = true;
        Ok(())
    }

    pub(crate) fn is_aggregate(&self) -> bool {
        matches!(self.output(), Output::Aggregate { .. })
    }

    pub(crate) fn expands(&self) -> bool {
        matches!(self.output(), Output::Unnest(_))
    }

    // Rows outside every measure contribute nothing. With one common
    // predicate the scan also discharges the guard for every reduction.
    fn measure_filter(requests: &mut [AggRequest]) -> Option<BoundExpression> {
        let mut tests = Vec::new();
        for req in requests.iter() {
            let (test, _, zero) = req.conditional()?;
            if zero || may_fail(test) {
                return None;
            }
            if !tests.contains(test) {
                tests.push(test.clone());
            }
        }
        // Opposite comparisons on the same operands cover every present row.
        if let [a, b] = tests.as_slice()
            && a.children() == b.children()
            && let (Some(x), Some(y)) = (a.as_opt::<Compare>(), b.as_opt::<Compare>())
            && x.operator().inverse() == y.operator()
        {
            return None;
        }
        if tests.len() == 1 {
            for req in requests {
                let plain = AggRequest::expr(req.input()?.child(1).clone(), req.func().clone());
                if plain.partial_dtype() == req.partial_dtype() {
                    *req = plain;
                }
            }
        }
        or_collect(tests)
    }

    pub(crate) fn bind(root: &DType, mut query: Query) -> VortexResult<(Self, u64)> {
        vortex_ensure!(
            root.is_struct() && !root.is_nullable(),
            "a scan needs a non-nullable struct root"
        );
        let mut top = None;
        let mut groups = None;
        let (limit, mut advice) = match query.wanted {
            Wanted::TopN(mut request) if let Emit::Aggregate { keys, measures } = &query.emit => {
                let indices = request
                    .keys
                    .iter()
                    .map_while(|order| {
                        let path = order.expr.pure_field_path()?;
                        if order.expr.dtype().is_float() || !order.supported() {
                            return None;
                        }
                        keys.iter()
                            .position(|key| key.pure_field_path().as_ref() == Some(&path))
                    })
                    .collect::<Vec<_>>();
                request.keys.truncate(indices.len());
                if indices.is_empty()
                    || !measures.iter().all(AggRequest::permits_reordered_partials)
                    || query
                        .filter
                        .iter()
                        .chain(keys)
                        .chain(measures.iter().filter_map(AggRequest::input))
                        .any(may_fail)
                {
                    (u64::MAX, vec![])
                } else {
                    let (order, cut) = crate::execution::topn::Order::bind(request, root, true)?;
                    groups = Some(Arc::new(crate::execution::topn::GroupOrder {
                        order,
                        indices,
                        best: Default::default(),
                    }));
                    (u64::MAX, cut)
                }
            }
            Wanted::TopN(request) => {
                vortex_ensure!(
                    matches!(query.emit, Emit::Project(_)),
                    "Top-N needs a projection"
                );
                // A cutoff applied at the catalog can hide errors in WHERE.
                // Still rank the survivors, but publish no bound in that case.
                let prune = !query.filter.as_ref().is_some_and(may_fail);
                let (order, cut) = crate::execution::topn::Order::bind(request, root, prune)?;
                top = Some(order);
                (u64::MAX, cut)
            }
            Wanted::All => (u64::MAX, vec![]),
            Wanted::First(rows) => (rows, vec![]),
            Wanted::Candidates(advice) => (u64::MAX, advice),
        };
        let mut fields = Fields::new(root);
        let mut measures = vec![];
        let (input, output) = match query.emit {
            Emit::Project(expr) => {
                vortex_ensure!(
                    expr.is_root_bound_to(root),
                    "projection is bound to a different root dtype"
                );
                (fields.projection(&expr)?, Output::Project(expr))
            }
            Emit::Unnest(spec) => {
                let list = fields.named(spec.list_path.parts())?;
                let element = UnnestSpec::element(&list.dtype)?;
                let row = UnnestSpec::virtual_row_dtype(root, &spec.list_path, spec.null_handling)?;
                for (filter, dtype) in [(&spec.element_filter, &element), (&spec.post_filter, &row)]
                {
                    if let Some(expr) = filter {
                        vortex_ensure!(
                            expr.is_root_bound_to(dtype) && matches!(expr.dtype(), DType::Bool(_)),
                            "invalid UNNEST filter"
                        );
                    }
                }
                vortex_ensure!(
                    spec.projection.is_root_bound_to(&row),
                    "invalid UNNEST projection"
                );
                let (masks, paths) = ScanMasks::split_unnest_masks(&spec);
                let dependencies = fields.read(
                    paths
                        .into_iter()
                        .chain([FieldMask::Exact(spec.list_path.clone())]),
                )?;
                let root_expr = BoundExpression::new_root(root.clone());
                let input = fields.input(&dependencies, &root_expr)?;
                let expansion = Expansion::bind(*spec, masks, &row, &element, &mut fields, &list)?;
                (input, Output::Unnest(Arc::new(expansion)))
            }
            Emit::Aggregate {
                keys,
                measures: mut requests,
            } => {
                advice.retain(|hint| hint.on_keys(&keys));
                for expr in keys
                    .iter()
                    .chain(requests.iter().filter_map(AggRequest::input))
                {
                    vortex_ensure!(
                        expr.is_root_bound_to(root),
                        "aggregate bound to a different root dtype"
                    );
                }
                if keys.is_empty()
                    && limit == u64::MAX
                    && !query.filter.as_ref().is_some_and(may_fail)
                    && let Some(test) = Self::measure_filter(&mut requests)
                {
                    query.filter = and_collect(query.filter.into_iter().chain([test]));
                }
                for req in &mut requests {
                    if req.func().is::<Count>()
                        && (req.top_field_ordinal().is_some()
                            || req.input().is_some_and(|e| e.is::<Literal>()))
                        && !req.input_dtype().is_nullable()
                        && !req.input_dtype().is_float()
                    {
                        *req = AggRequest::row_count();
                    }
                }
                vortex_ensure!(
                    AccumulatorSet::expected_partial_dtypes(&requests).is_some(),
                    "aggregate has no partial state"
                );
                let mut masks = keys
                    .iter()
                    .flat_map(ScanMasks::referenced_field_masks)
                    .collect::<Vec<_>>();
                let zones = keys.is_empty() && requests.iter().any(crate::aggregate::uses_stats);
                let root_expr = BoundExpression::new_root(root.clone());
                for req in &requests {
                    let refs = req.referenced_field_masks();
                    if zones {
                        let dependencies = fields.read(refs.iter().cloned())?;
                        measures.push(fields.input(&dependencies, &root_expr)?);
                    }
                    masks.extend(refs);
                }
                let dependencies = fields.read(masks)?;
                let input = fields.input(&dependencies, &root_expr)?;
                (input, Output::Aggregate { keys, requests })
            }
        };
        let projected = fields.columns.len();
        let shared = output.live() || query.filter.as_ref().is_some_and(is_dynamic);
        let reading = if shared {
            Reading::Strip
        } else {
            Reading::Advice
        };
        let conditions = Conditions::build(&mut fields, query.filter.as_ref(), &advice, reading)?;
        let rows = if top.as_ref().is_some_and(|order| order.k() == 0) {
            Some(RowSet::empty())
        } else {
            query.rows
        };
        Ok((
            Self {
                top,
                groups,
                rows,
                conditions,
                input,
                template: if shared {
                    Template::Live(output)
                } else {
                    Template::Fixed(Arc::new(Frozen {
                        output: Ok(output),
                        tests: vec![],
                    }))
                },
                measures,
                columns: fields.columns,
                projected,
                deletes: false,
                unnest: None,
            },
            limit,
        ))
    }
}

// Integer storage, including dates and timestamps. The encoding is
// injective here. A scheduling prefix is not enough to prove a tie.
pub(crate) fn integer_storage(dtype: &DType) -> bool {
    dtype.is_int()
        || dtype
            .as_extension_opt()
            .is_some_and(|ext| ext.storage_dtype().is_int())
}

impl BoundQuery {
    pub(crate) fn decodes(&self, session: &VortexSession) -> Vec<Decode> {
        // Each projected expression has the same shape for every input column.
        let direct_pack = matches!(self.output(), Output::Project(e) if e.is::<Pack>() && e.children().iter().all(|f| f.pure_field_path().is_some()));
        (0..self.columns.len())
            .map(|i| self.decode(i, session, direct_pack))
            .collect()
    }

    /// Bind once per column. A domain predicate needs codes, a row comparison
    /// shares values across lanes, and a projection can wait for export.
    fn decode(&self, i: usize, session: &VortexSession, direct_pack: bool) -> Decode {
        let column = &self.columns[i];
        let tests = self
            .conditions
            .iter()
            .filter(|t| t.input.columns.contains(&i));
        let output = self.output();
        if matches!(column.dtype, DType::Utf8(_) | DType::Binary(_))
            && (matches!(output, Output::Project(e) if column.reads_byte_length(e))
                || tests.clone().any(|test| {
                    let expr = test.expr();
                    expr.as_opt::<Like>().is_some_and(|options| {
                        column.matches(expr.child(0))
                            && expr
                                .child(1)
                                .as_opt::<Literal>()
                                .and_then(|lit| lit.as_utf8().value())
                                .is_some_and(|text| {
                                    crate::expr::like_substring(*options, text.as_str()).is_some()
                                })
                    })
                }))
        {
            return Decode::Bytes;
        }
        if i >= self.projected || self.top.is_some() {
            return Decode::Default;
        }
        let mut direct = Decode::Projected;
        for t in tests {
            let expr = t.expr();
            if !expr.is::<Compare>()
                || t.input.columns.len() != 2
                || !expr
                    .children()
                    .iter()
                    .all(|e| e.pure_field_path().is_some())
                || !integer_storage(&column.dtype)
            {
                return Decode::Default;
            }
            direct = Decode::Values;
        }
        match output {
            Output::Project(e) if e.is_root() => direct,
            Output::Project(e)
                if direct_pack
                    && e.children().iter().filter(|f| column.matches(f)).count() == 1 =>
            {
                direct
            }
            Output::Aggregate { keys, requests }
                if keys.is_empty()
                    && requests
                        .iter()
                        .all(|r| r.is_row_count() || r.pure_field_path().is_some()) =>
            {
                let mut uses = requests
                    .iter()
                    .filter(|r| r.input().is_some_and(|e| column.matches(e)));
                match (uses.next(), uses.next()) {
                    (Some(r), None) if r.consumes_values(session) => Decode::Values,
                    _ => Decode::Default,
                }
            }
            _ => Decode::Default,
        }
    }
}
