//! Split a sole use of a list into an element predicate and the expression
//! above membership. The page then supplies one boolean per parent.
use super::lists::element_pages;
use super::*;
use crate::DynamicExprUpdates;
use crate::condition::{Conditions, may_fail};
use crate::query::BoundQuery;
use scandal_next_list::Resolved;
use vortex_array::dtype::{DType, FieldMask, Nullability::NonNullable, StructFields};
use vortex_array::expr::BoundExpression as Expr;
use vortex_array::scalar_fn::builtin::{literal::Literal, not::Not, pack::Pack};
use vortex_array::{
    ExecutionCtx, IntoArray,
    arrays::{BoolArray, StructArray},
    validity::Validity,
};
use vortex_expr::{col, eq, lit};
use vortex_functions::{
    list_contains::{InList, ListContains},
    list_transform::{ListTransform, ListTransformOptions},
};

pub(crate) struct Membership {
    test: Conditions,
    args: StructFields,
    positive: bool,
    whole: Expr,
    pub residual: Expr,
}

impl Membership {
    pub(crate) fn bind(query: &BoundQuery) -> Option<Self> {
        let (input, Output::Project(expr)) = query.projection.as_ref()? else {
            return None;
        };
        if input.columns.as_slice() != [0]
            || query
                .conditions
                .iter()
                .any(|c| c.input.columns.contains(&0))
        {
            return None;
        }
        let field = &query.columns[0];
        let element = field.dtype.as_list_element_opt()?;
        if field.path.len() != 1 || field.dtype.is_nullable() || element.is_nullable() {
            return None;
        }
        let mut op = expr;
        let mut wrappers = vec![];
        while (op.is::<Pack>() || op.is::<Not>()) && op.children().len() == 1 {
            wrappers.push(op);
            op = op.child(0);
        }
        let i = if op.is::<InList>() {
            1
        } else if op.is::<ListContains>() {
            0
        } else {
            return None;
        };
        let needle = op.child(1 - i).as_opt::<Literal>()?;
        let list = op.child(i);
        // A WHERE mask collapses null and false. Keep three-valued tests
        // on their original arrays.
        if needle.is_null() || op.dtype().is_nullable() {
            return None;
        }
        let (args, body, positive) =
            if let Some(ListTransformOptions::Bound(lambda)) = list.as_opt::<ListTransform>() {
                if !field.matches(list.child(0)) || !lambda.dtype().is_boolean() {
                    return None;
                }
                (
                    lambda.params().clone(),
                    lambda.body().clone(),
                    needle.as_bool().value()?,
                )
            } else {
                if !field.matches(list) || !element.is_int() {
                    return None;
                }
                let args = StructFields::new(["item"].into(), vec![element.as_ref().clone()]);
                let body = eq(col("item"), lit(needle.clone()))
                    .bind(&DType::Struct(args.clone(), NonNullable))
                    .ok()?;
                (args, body, true)
            };
        if body.dtype().is_nullable() || may_fail(&body) || DynamicExprUpdates::new(&body).is_some()
        {
            return None;
        }
        let test = Conditions::compile(&DType::Struct(args.clone(), NonNullable), Some(&body), &[])
            .ok()?;
        if test.len() != 1 || test.iter().next()?.decided_by()?.len() > 2 {
            return None;
        }
        let root = DType::Struct(
            StructFields::new([field.name.clone()].into(), vec![op.dtype().clone()]),
            NonNullable,
        );
        let mut residual = col(field.name.clone()).bind(&root).ok()?;
        for wrapper in wrappers.into_iter().rev() {
            residual = wrapper.clone().with_children([residual]).ok()?
        }
        Some(Self {
            test,
            args,
            positive,
            whole: op.clone(),
            residual,
        })
    }

    /// Unsplit encodings still evaluate the original member test.
    pub(super) fn whole(
        &self,
        q: &BoundQuery,
        array: ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let input = &q.projection.as_ref().unwrap().0;
        crate::recipes::apply(
            &input.build(array.len(), |_| Ok(array.clone()))?,
            &self.whole,
            ctx,
        )
    }

    pub(crate) fn evaluate<W>(
        &self,
        at: &crate::decode::Arrived<'_, W>,
        elements: &Arc<ColumnPlan>,
        map: &Resolved<'_, u64>,
        masks: Vec<FieldMask>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let test = self.test.iter().next().unwrap();
        let Some((mut hits, unknown)) =
            at.element_proofs(elements, map, &self.test, Some(self.positive), ctx)?
        else {
            return Ok(None);
        };
        let mut live = unknown.clone();
        for page in element_pages(elements, &unknown, true) {
            if live.is_empty() {
                break;
            }
            let rows = page.intersect(&live);
            if rows.is_empty() {
                continue;
            }
            let Some(values) = at.elements(elements, &rows, masks.clone(), ctx)? else {
                return Ok(None);
            };
            let args = StructArray::try_new(
                self.args.names().clone(),
                vec![values],
                rows.len() as usize,
                Validity::NonNullable,
            )?
            .into_array();
            let passed = rows.try_intersect_by_rank(&test.filter(&args, ctx)?)?;
            let found = if self.positive {
                passed
            } else {
                rows.difference(&passed)
            };
            live = live.difference(&rows);
            if !found.is_empty() {
                hits = hits.union(&found);
                live = live.intersect(&unwitnessed(map, &hits));
            }
        }
        Ok(Some(
            BoolArray::from_iter(map.spans().map(|l| hits.overlaps_range(l.elements())))
                .into_array(),
        ))
    }
}

fn unwitnessed(map: &Resolved<'_, u64>, hits: &RowSet) -> RowSet {
    RowSet::from_ranges(
        map.spans()
            .map(|l| l.elements())
            .filter(|r| !hits.overlaps_range(r.clone())),
    )
}

impl<W> crate::decode::Arrived<'_, W> {
    /// A membership witness settles a parent. UNNEST needs every occurrence,
    /// so only a rejection removes element demand there.
    pub(crate) fn element_proofs(
        &self,
        elements: &Arc<ColumnPlan>,
        map: &Resolved<'_, u64>,
        tests: &Conditions,
        positive: Option<bool>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<(RowSet, RowSet)>> {
        let at = self;
        // A membership lambda has one argument enclosing the element.
        // A single enumeration keeps a purchased map's index stable on resume.
        let mut cells = vec![];
        let mut inputs = vec![];
        for test in tests.iter() {
            let Some(path) = test.decided_by() else {
                continue;
            };
            let rest = &path[usize::from(positive.is_some())..];
            let bind = |(_, cell)| (test, path, cell);
            cells.extend(elements.zone_cells(rest, false).map(bind));
            let child = if let [field, ..] = rest
                && matches!(elements.shape(), Shape::Struct { .. })
            {
                let child = elements.field(field.0)?;
                cells.extend(child.zone_cells(&rest[1..], false).map(bind));
                child
            } else {
                elements.clone()
            };
            if !inputs.iter().any(|c| Arc::ptr_eq(c, &child)) {
                inputs.push(child);
            }
        }
        let mut cold = vec![];
        let mut pending = at.probe.take();
        let mut hits = RowSet::empty();
        let mut unknown = map.rows().clone();
        for (i, (test, path, cell)) in cells.into_iter().enumerate() {
            if unknown.is_empty() {
                break;
            }
            let start = at.missing.borrow().len();
            let clock = at.scope.clock;
            let bought = pending.as_ref().is_some_and(|p| p.index == i);
            let began = if bought { clock() } else { 0 };
            let value = at.value(&cell);
            let spans = at.missing.borrow_mut().split_off(start);
            if matches!(value, Ok(None)) {
                if bought {
                    at.probe.set(pending);
                    at.missing.borrow_mut().extend(spans);
                    return Ok(None);
                }
                cold.push((i, spans));
                continue;
            }
            let before = unknown.len();
            if let Ok(Some(value)) = value
                && let Some(table) = value.downcast_ref::<ZoneTable>()
                && table.covers(elements.rows())
                && let Ok(proof) = test.prove(0..elements.rows(), &[(path, table)], ctx)
            {
                let (yes, no) = if positive.unwrap_or(true) {
                    (proof.accept, proof.reject)
                } else {
                    (proof.reject, proof.accept)
                };
                unknown = unknown.difference(&no);
                if positive.is_some() {
                    hits = hits.union(&unknown.intersect(&yes));
                    unknown = unknown.intersect(&unwitnessed(map, &hits));
                }
            }
            if bought {
                let saved = (before - unknown.len()) as f64 / before as f64;
                pending
                    .take()
                    .unwrap()
                    .finish(saved, 0., clock().saturating_sub(began), None);
            }
        }
        // All resident witnesses have spoken. A cold map competes only
        // with the pages that can still change an unanswered list.
        if !unknown.is_empty()
            && !cold.is_empty()
            && let Some((io, (workers, spans), maps)) = at.offers
        {
            let mut data = vec![];
            let mut shared = vec![];
            if inputs.iter().all(|child| {
                crate::decode::page_inputs(
                    child,
                    &unknown,
                    at.scope,
                    &mut data,
                    &mut shared,
                    &mut vec![],
                )
                .is_ok()
            }) {
                data.extend(shared);
                let quote = scheduler::Price::of(io, workers, spans);
                if let Some((buy, args)) =
                    quote.alternatives(at.scope, &at.scope.keyed(data).0, cold.into_iter(), maps)
                {
                    at.probe.set(Some(buy));
                    at.missing
                        .borrow_mut()
                        .extend(args.into_iter().map(|(a, _)| a));
                    return Ok(None);
                }
            }
        }
        Ok(Some((hits, unknown)))
    }
}
