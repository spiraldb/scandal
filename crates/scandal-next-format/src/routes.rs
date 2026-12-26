use std::sync::Arc;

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
    fn from(node: Node<R>) -> Self { Self(Kind::Direct(node)) }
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

    fn route<T: Send + Sync + 'static>(self, cells: Vec<Cell<T>>,
        retained: impl Fn(&I::Value) -> Option<usize> + Send + Sync + 'static) -> Route<R> {
        let p = self;
        let make: Later<R> = Box::new(move |e| Cell::read_likely(p.input.lower(), cells, move |raw| {
            let input = I::value(raw);
            let weight = retained(&input);
            let value = (p.read)(input).map_err(|err| err.with_context(e.path.clone()))?;
            let weight = weight.unwrap_or_else(|| (p.weight)(&value));
            Ok(Step::Ready(Arc::new(value.bind(e.clone())?), weight))
        }));
        Route(if I::PAYLOAD { Kind::Payload(make) } else { Kind::Metadata(make) })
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
                Kind::Payload(make) => ColumnPlan::packed(e.rows()?, e.dtype.clone(), make(e.clone())),
                Kind::Metadata(make) => {
                    vortex_ensure!(finer.is_none(), "engine supports only one metadata alternative");
                    finer = Some(make(e.clone()));
                    continue
                }
                Kind::Guard(test, node) => {
                    arms.push((test, node));
                    continue
                }
            };
            vortex_ensure!(base.is_none(), "engine supports only one payload alternative");
            base = Some(plan);
        }
        if !arms.is_empty() {
            vortex_ensure!(base.is_none() && finer.is_none(), "engine cannot mix guards and alternatives");
            return guarded(arms, e)
        }
        match (base, finer) {
            (Some(plan), Some(cell)) => plan.with_refine(cell),
            (Some(plan), None) => Ok(plan),
            (None, Some(cell)) => Ok(ColumnPlan::unopened(e.rows()?, e.dtype, cell)),
            (None, None) => vortex_bail!("empty any_of"),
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
        let (i, _) = found.next().ok_or_else(|| vortex_err!("{path} unmatched tag"))?;
        vortex_ensure!(found.next().is_none(), "{path} ambiguous tag");
        Ok(i)
    };
    if let Some(hits) = tests.iter().map(|t| t.resident().copied()).collect() {
        return Ok(plans.swap_remove(choose(hits)?))
    }
    let plans = plans.into_iter().map(Arc::new).collect::<Vec<_>>();
    let cell = Cell::read(tests, move |hits| {
        let i = choose(hits.map(|v| *v).collect())?;
        Ok(Step::Ready(plans[i].clone(), 0))
    });
    Ok(ColumnPlan::packed(e.rows()?, e.dtype, cell))
}

impl Rows {
    pub fn any_of(routes: impl IntoIterator<Item = Route<true>>) -> Node<true> {
        let routes = routes.into_iter().collect::<Vec<_>>();
        Node::new(move |e| {
            vortex_ensure!(routes.len() == 1, "rows require one route on this engine");
            match routes.into_iter().next().unwrap().0 {
                Kind::Direct(node) => node.bind(e),
                Kind::Payload(make) | Kind::Metadata(make) => {
                    let n = match e.count { Count::Exact(n) => n, Count::Unknown => u64::MAX };
                    Ok(Plan::unopened(n, e.dtype.clone(), make(e)))
                }
                Kind::Guard(..) => vortex_bail!("guarded rows unsupported"),
            }
        })
    }
}

impl File {
    /// Adapter for a final fixed-width field locating the preceding footer.
    /// Preserve the engine's suffix sizing and retain overread bytes at the file root.
    pub fn trailer(self, width: usize,
        length: impl Fn(&[u8]) -> VortexResult<u64> + Send + Sync + 'static,
        describe: impl Fn(&[u8]) -> VortexResult<Node<true>> + Send + Sync + 'static,
    ) -> VortexResult<Node<true>> {
        vortex_ensure!(width > 0 && width <= (64 << 10) && self.len >= width as u64,
            "object {} missing trailer", self.object);
        Ok(Node::new(move |e| {
            let dtype = e.dtype.clone();
            let limit = match e.count { Count::Exact(n) => n, Count::Unknown => u64::MAX };
            let cell = Cell::trailer(self.object, self.len, move |(tail, prefix)| {
                let end = tail.len().checked_sub(width).ok_or_else(|| vortex_err!("short trailer"))?;
                let len = length(&tail[end..]).map_err(|err| err.with_context(e.path.clone()))?;
                let start = self.len - width as u64;
                vortex_ensure!(len <= start && len <= u32::MAX as u64, "{} invalid footer length {len}", e.path);
                let result = if len <= end as u64 {
                    describe(&tail[end - len as usize..end])
                } else if let Some(prefix) = prefix {
                    describe(&[&prefix[..], &tail[..end]].concat())
                } else {
                    return Ok(Step::More(Span { object: self.object, offset: start - len, len: len as u32 - end as u32 }))
                };
                let node = result.map_err(|err| err.with_context(format!("{} footer", e.path)))?;
                let plan = node.bind(e.clone())?.holding_trailer(self.object, self.len - tail.len() as u64,
                    tail.clone(), len + width as u64);
                Ok(Step::Ready(Arc::new(plan), tail.len() + prefix.map_or(0, |p| p.len())))
            });
            Ok(Plan::unopened(limit, dtype, cell))
        }))
    }
}
