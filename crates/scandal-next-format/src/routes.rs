use std::sync::Arc;
use vortex_error::VortexExpect;

use scandal_next::plan::{ColumnPlan, Plan, Span, Step};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use crate::node::Edge;
use crate::{Cell, Count, File, Input, Node, Parse, Rows};

type Later<const R: bool> = Box<dyn FnOnce(Edge) -> Cell<Arc<Plan<R>>> + Send + Sync>;

pub struct Route<const R: bool = false>(Kind<R>);

enum Kind<const R: bool> {
    Direct(Node<R>),
    Payload(Later<R>),
    Metadata(Later<R>),
    Guard(Cell<bool>, Node<R>),
}

impl<const R: bool> From<Node<R>> for Route<R> {
    fn from(node: Node<R>) -> Self {
        Self(Kind::Direct(node))
    }
}

impl<const R: bool, I: Input> From<Parse<I, Node<R>>> for Route<R> {
    fn from(p: Parse<I, Node<R>>) -> Self {
        p.with_hints(Vec::<Cell<()>>::new())
    }
}

impl<I: Input, const R: bool> Parse<I, Node<R>> {
    /// Until the planner can see guarded dependencies.
    pub fn with_hints<T: Send + Sync + 'static>(self, cells: Vec<Cell<T>>) -> Route<R> {
        self.route(cells, |_| None)
    }

    /// Metadata retained by the resulting description, measured before consuming the input.
    pub fn retaining(self, size: impl Fn(&I::Value) -> usize + Send + Sync + 'static) -> Route<R> {
        self.route(Vec::<Cell<()>>::new(), move |input| Some(size(input)))
    }

    fn route<T: Send + Sync + 'static>(
        self,
        cells: Vec<Cell<T>>,
        retained: impl Fn(&I::Value) -> Option<usize> + Send + Sync + 'static,
    ) -> Route<R> {
        let p = self;
        let make: Later<R> = Box::new(move |e| {
            Cell::read_likely(p.input.lower(), cells, move |raw| {
                let input = I::value(raw);
                let weight = retained(&input);
                let value = (p.read)(input).map_err(|err| err.with_context(e.path.clone()))?;
                let weight = weight.unwrap_or_else(|| (p.weight)(&value));
                Ok(Step::Ready(Arc::new(value.bind(e.clone())?), weight))
            })
        });
        Route(if I::PAYLOAD {
            Kind::Payload(make)
        } else {
            Kind::Metadata(make)
        })
    }
}

/// Exclusive arms. The engine can see the tag, but not the guarded dependencies.
pub fn when<T: Eq + Send + Sync + 'static>(tag: Cell<T>, value: T, node: Node) -> Route {
    let matches = match tag.resident() {
        Some(t) => Cell::ready(t == &value),
        None => Cell::read(tag, move |t| Ok(Step::Ready(*t == value, 0))),
    };
    Route(Kind::Guard(matches, node))
}

/// Today's coarse and refined representations are identified by operands, never position.
pub fn any_of(routes: impl IntoIterator<Item = Route>) -> Node {
    let routes = routes.into_iter().collect::<Vec<_>>();
    Node::new(move |e| {
        let (mut base, mut finer) = (None, None);
        let mut arms = vec![];
        for Route(kind) in routes {
            let plan = match kind {
                Kind::Direct(n) => n.bind(e.clone())?,
                Kind::Payload(make) => {
                    ColumnPlan::packed(e.rows()?, e.dtype.clone(), make(e.clone()))
                }
                Kind::Metadata(make) => {
                    vortex_ensure!(
                        finer.is_none(),
                        "any_of accepts one metadata route. Combine index cells in a single parse"
                    );
                    finer = Some(make(e.clone()));
                    continue;
                }
                Kind::Guard(test, node) => {
                    arms.push((test, node));
                    continue;
                }
            };
            vortex_ensure!(
                base.is_none(),
                "any_of accepts one payload route. Use one node or byte parse and a cell parse for the index"
            );
            base = Some(plan);
        }
        if !arms.is_empty() {
            vortex_ensure!(
                base.is_none() && finer.is_none(),
                "mixed routes in any_of. Use when for every arm or none"
            );
            return guarded(arms, e);
        }
        match (base, finer) {
            (Some(plan), Some(cell)) => plan.with_refine(cell).map_err(|_| {
                vortex_err!(
                    "pair a metadata route with a leaf, array, dict or byte parse in any_of"
                )
            }),
            (Some(plan), None) => Ok(plan),
            (None, Some(cell)) => Ok(ColumnPlan::unopened(e.rows()?, e.dtype, cell)),
            (None, None) => vortex_bail!("empty any_of. Supply at least one node or parse route"),
        }
    })
}

fn guarded(arms: Vec<(Cell<bool>, Node)>, e: Edge) -> VortexResult<ColumnPlan> {
    let mut plans = vec![];
    let mut tests = vec![];
    for (test, node) in arms {
        tests.push(test);
        plans.push(node.bind(e.clone())?);
    }
    let path = e.path.clone();
    let choose = move |hits: Vec<bool>| {
        let mut found = hits.iter().enumerate().filter(|(_, hit)| **hit);
        let (i, _) = found.next().ok_or_else(|| {
            vortex_err!("{path} unmatched tag. Add the missing when arm or reject the file tag")
        })?;
        vortex_ensure!(
            found.next().is_none(),
            "{path} ambiguous tag. Make the when arms mutually exclusive"
        );
        Ok(i)
    };
    if let Some(hits) = tests.iter().map(|t| t.resident().copied()).collect() {
        return Ok(plans.swap_remove(choose(hits)?));
    }
    let plans = plans.into_iter().map(Arc::new).collect::<Vec<_>>();
    let cell = Cell::read(tests, move |hits| {
        let i = choose(hits.map(|v| *v).collect())?;
        Ok(Step::Ready(Arc::clone(&plans[i]), 0))
    });
    Ok(ColumnPlan::packed(e.rows()?, e.dtype, cell))
}

impl Rows {
    pub fn any_of(routes: impl IntoIterator<Item = Route<true>>) -> Node<true> {
        let routes = routes.into_iter().collect::<Vec<_>>();
        Node::new(move |e| {
            vortex_ensure!(
                routes.len() == 1,
                "Rows::any_of takes one route. Return the table from a single parse"
            );
            match routes
                .into_iter()
                .next()
                .vortex_expect("exactly one route")
                .0
            {
                Kind::Direct(node) => node.bind(e),
                Kind::Payload(make) | Kind::Metadata(make) => {
                    let n = match e.count {
                        Count::Exact(n) => n,
                        Count::Unknown => u64::MAX,
                    };
                    Ok(Plan::unopened(n, e.dtype.clone(), make(e)))
                }
                Kind::Guard(..) => {
                    vortex_bail!("use when on columns. Choose the table inside a parse")
                }
            }
        })
    }
}

impl File {
    /// Pass exactly the final width bytes to length and the preceding footer alone to describe.
    pub fn trailer(
        self,
        width: usize,
        length: impl Fn(&[u8]) -> VortexResult<u64> + Send + Sync + 'static,
        describe: impl Fn(&[u8]) -> VortexResult<Node<true>> + Send + Sync + 'static,
    ) -> VortexResult<Node<true>> {
        vortex_ensure!(
            width > 0 && width <= (64 << 10) && self.len >= width as u64,
            "object {} missing trailer. Use a width from 1 to 65536 that fits the file",
            self.object
        );
        Ok(Node::new(move |e| {
            let dtype = e.dtype.clone();
            let limit = match e.count {
                Count::Exact(n) => n,
                Count::Unknown => u64::MAX,
            };
            let cell = Cell::trailer(self.object, self.len, move |(tail, prefix)| {
                let end = tail.len().checked_sub(width).ok_or_else(|| {
                    vortex_err!("{} short trailer. Check the file length and width", e.path)
                })?;
                let len = length(&tail[end..]).map_err(|err| err.with_context(e.path.clone()))?;
                let start = self.len - width as u64;
                vortex_ensure!(
                    len <= start && len <= u32::MAX as u64,
                    "{} invalid footer length {len}. Return the preceding byte count excluding the trailer",
                    e.path
                );
                let result = if len <= end as u64 {
                    describe(&tail[end - usize::try_from(len)?..end])
                } else if let Some(prefix) = prefix {
                    describe(&[&prefix[..], &tail[..end]].concat())
                } else {
                    return Ok(Step::More(Span {
                        object: self.object,
                        offset: start - len,
                        len: u32::try_from(len - end as u64)?,
                    }));
                };
                let node = result.map_err(|err| err.with_context(format!("{} footer", e.path)))?;
                let plan = node.bind(e.clone())?.holding_bytes(
                    self.object,
                    self.len - tail.len() as u64,
                    tail.clone(),
                );
                Ok(Step::Ready(
                    Arc::new(plan),
                    tail.len() + prefix.map_or(0, |p| p.len()),
                ))
            });
            Ok(Plan::unopened(limit, dtype, cell))
        }))
    }
}
