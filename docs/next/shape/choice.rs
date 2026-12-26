use super::*;
use smallvec::SmallVec;

pub(super) type Winner = (Goal,Option<Kind>,SmallVec<[usize;2]>,bool);

pub(super) fn check(f:&Facts, (goal,kind,edges,priced):Winner, (actual,price):&(Candidate,bool)) {
    assert_eq!((goal,kind,priced),(actual.goal,actual.kind,*price));
    assert!(edges.iter().flat_map(|&i| &f.sources[i].dependencies)
        .map(Arc::as_ptr).eq(actual.dependencies.iter().map(Arc::as_ptr)));
}

thread_local! {
    static WORKER: RefCell<Scratch> = RefCell::new(Scratch::default());
}

// A score refers back to the typed evidence edges in Facts. Joint offers
// retain the source indices in tie order. No plans, cells or masks copied.
struct Score {
    goal: Goal,
    kind: Option<Kind>,
    edges: SmallVec<[usize;2]>,
    generation: u64,
    tested: u64,
    cpu: f64,
    reject: f64,
    empty: f64,
    spans: Range<usize>,
}

impl Score {
    fn new(goal:Goal) -> Self {
        Self { goal,kind:None,edges:SmallVec::new(),generation:0,tested:0,cpu:0.,reject:0.,empty:0.,spans:0..0 }
    }

    fn winner(&self,priced:bool) -> Winner {
        (self.goal,self.kind,self.edges.clone(),priced)
    }

    fn legal(&self,l:&Lattice, exact:&[Self], paid:Option<Goal>) -> bool {
        let Goal::Test(id) = self.goal else { return true };
        let c = l.query.conditions.get(id);
        !c.can_fail() || exact.iter().all(|p| Some(p.goal) == paid || match p.goal {
            Goal::Visible(_) => false,
            Goal::Test(other) => !c.must_follow().contains(&other.0),
            _ => true,
        })
    }
}

type Union = SmallVec<[Span;8]>;

#[derive(Default)]
struct Scratch {
    exact: Vec<Score>,
    options: Vec<Score>,
    spans: Vec<Span>,
    quotes: RefCell<Vec<(Union,usize)>>,
}

pub(super) fn select(l:&Lattice,f:&Facts,span:Range<u64>,reduction:Option<&(&Output,Candidate)>,view:&dyn Standings) -> Winner {
    WORKER.with_borrow_mut(|scratch| l.compete(f,span,reduction,view,scratch))
}

impl Lattice {
    #[inline(never)]
    fn compete(&self,f:&Facts,span:Range<u64>,reduction:Option<&(&Output,Candidate)>,
               view:&dyn Standings,scratch:&mut Scratch) -> Winner {
        let Scratch { exact,options,spans,quotes } = scratch;
        exact.clear();
        options.clear();
        spans.clear();
        quotes.get_mut().clear();
        let group = f.path.last().unwrap();
        let fields = matches!(group.plan.shape(),Shape::Struct { .. });
        let live = f.rows.count(span.clone());
        for (i,g) in f.path.iter().enumerate() {
            if !g.pending.overlaps_range(span.clone()) { continue }
            let mut step = Score::new(Goal::Visible(i));
            step.tested = live;
            exact.push(step);
        }
        for c in self.query.conditions.iter().filter(|c| !c.is_advice()) {
            let n = f.rows.undecided(span.clone(),c.id());
            if n > 0 {
                let mut step = Score::new(Goal::Test(c.id()));
                step.tested = n;
                exact.push(step);
            }
        }
        let output = exact.is_empty();
        let emit = || Score::new(if reduction.is_some() { Goal::Reduce(0) } else { Goal::Emit(0) });
        if f.sources.is_empty() {
            if output { return emit().winner(false) }
            if exact.len() == 1 { return exact[0].winner(false) }
        }
        if output && reduction.is_none() && self.direct() && self.order.is_none()
            && !self.query.conditions.iter().any(|c| c.is_advice() && c.is_usable()) {
            return emit().winner(false)
        }
        if output {
            for (i,field) in self.query.columns[..self.query.projected].iter().enumerate() {
                if reduction.is_some_and(|(agg,r)| !agg.needed(r,&field.path)) { continue }
                let goal = if reduction.is_some() { Goal::Reduce(i) } else { Goal::Emit(i) };
                let mut step = Score::new(goal);
                step.tested = live;
                exact.push(step);
            }
        }
        let overlap = |s:&Range<u64>| s.start.max(span.start)..s.end.min(span.end);
        // Establish actual competition before walking or quoting any exact inputs.
        for (index,source) in f.sources.iter().enumerate() {
            let (at,field,cell,_) = &*source.dependencies[0];
            let rows = overlap(&source.span);
            if rows.is_empty() || !f.rows.overlaps(&rows) { continue }
            // A dictionary competes only after its cardinality is known.
            // Avoid building and cloning a purchase just to discard it.
            let entries = if let Some((_,values)) = &source.dict {
                let Some(n) = f.slots.entries(values) else { continue };
                Some(n)
            } else { None };
            let zones = matches!(source.kind,Some(Kind::TreeZones | Kind::ColumnZones));
            let mut targets = smallvec::SmallVec::<[Goal;1]>::new();
            if zones && self.order.as_ref().is_some_and(|(p,_)| field == p) && (source.goal == Goal::Rank || cell.ready().is_some()) {
                targets.push(Goal::Rank);
            }
            for &id in &source.targets {
                let c = self.query.conditions.get(id);
                if source.kind == Some(Kind::Membership) && c.membership().is_none() { continue }
                if !c.is_usable() || !f.rows.relevant(rows.clone(),c,field) { continue }
                if source.kind == Some(Kind::Refinement) && (f.slots.decoded(&at.own,view)
                    || f.rows.undecided(source.span.clone(),id) == source.span.end-source.span.start) { continue }
                targets.push(if c.is_advice() { Goal::Advice(id) } else { Goal::Test(id) });
            }
            if output && source.dict.is_some() && source.targets.is_empty()
                && let Some(i) = self.query.columns[..self.query.projected].iter().position(|f| f.path == *field) {
                targets.push(Goal::Emit(i));
            }
            if zones {
                for step in exact.iter() {
                    match step.goal {
                        Goal::Visible(i) if field.is_empty() && f.path[i].children[0].1.contains(&at.own) => targets.push(step.goal),
                        Goal::Reduce(i) if self.query.columns[i].path == *field &&
                            reduction.is_some_and(|(agg,r)| {
                                if r.goal != Goal::Groups { return agg.uses_table(field) }
                                // Until every key is constant, a measure's zones
                                // alone cannot replace a grouped reduction.
                                let Output::Aggregate { key_fields,.. } = agg else { return false };
                                field.len() == 1 && key_fields.contains(&Some(field[0]))
                            }) => targets.push(step.goal),
                        _ => {}
                    }
                }
            }
            if targets.is_empty() { continue }
            let start = spans.len();
            if f.slots.outstanding(cell,view) { f.slots.unpaid(f.slots.home(at,cell),f.slots.inputs(cell),spans,view); }
            let inputs = start..spans.len();
            for goal in targets {
                if zones && let Some(step) = options.iter_mut().find(|s| s.goal == goal
                    && f.sources[s.edges[0]].span == source.span && spans[s.spans.clone()] == spans[inputs.clone()]
                    && matches!(s.kind,Some(Kind::TreeZones | Kind::ColumnZones | Kind::Joint))) {
                    step.edges.push(index);
                    step.kind = Some(Kind::Joint);
                    continue
                }
                let mut step = Score::new(goal);
                step.kind = source.kind;
                step.edges.push(index);
                step.tested = match goal {
                    Goal::Advice(id) | Goal::Test(id) => {
                        step.generation = self.query.conditions.get(id).generation();
                        f.rows.undecided(rows.clone(),id)
                    }
                    _ => f.rows.count(rows.clone()),
                };
                if let Some(entries) = entries {
                    let future = match goal {
                        Goal::Test(id) => f.rows.undecided(at.rows.clone(),id),
                        Goal::Emit(_) => f.rows.count(at.rows.clone()).min(f.remaining()),
                        _ => continue,
                    };
                    let rate = self.ledger.filter(goal,step.generation).0.unwrap_or(3.);
                    if !Self::share(future,entries,rate,1.) { continue }
                    step.cpu += (entries as f64 * rate + future as f64) * step.tested as f64 / future as f64;
                }
                step.spans = inputs.clone();
                options.push(step);
            }
        }
        // Learn once per joint offer, before touching exact byte ranges.
        // A trial can revive a spent offer. Otherwise it cannot change the winner.
        options.retain_mut(|step| {
            let kind = step.kind.unwrap();
            let source = &f.sources[step.edges[0]];
            (step.reject,step.empty) = self.ledger.quote(step.goal,step.generation,&source.dependencies[0].1,kind,source.dependencies[0].0.own);
            if kind == Kind::Refinement && let Goal::Test(id) = step.goal {
                let at = &source.dependencies[0].0;
                step.empty = 1. - f.rows.undecided(at.rows.clone(),id) as f64 / (at.rows.end-at.rows.start) as f64;
            }
            step.reject > 0. || step.empty > 0. || matches!(kind,Kind::Refinement | Kind::Dictionary)
        });
        if options.is_empty() {
            if output { return emit().winner(false) }
            let mut legal = exact.iter().enumerate().filter(|(_,s)| s.legal(self,exact,None));
            if let Some((i,_)) = legal.next() && legal.next().is_none() { return exact[i].winner(false) }
        }
        for step in exact.iter_mut() {
            let start = spans.len();
            let (rate,reject,empty) = self.ledger.filter(step.goal,0);
            let mut unit = 3.;
            if !output { step.reject = reject; step.empty = empty; }
            match step.goal {
                Goal::Visible(i) => {
                    let g = &f.path[i];
                    f.slots.demand(&g.children[0].1,&|col| g.pending.overlaps_range(overlap(&col.at.rows)),
                        spans,view);
                }
                Goal::Test(id) => {
                    let c = self.query.conditions.get(id);
                    unit *= c.fields().len().max(1) as f64;
                    for path in c.fields().filter(|_| fields) {
                        f.slots.demand(group.column(path[0].0),&|col| {
                            let rows = overlap(&col.at.rows);
                            !rows.is_empty() && f.rows.lacks(rows,&id) && col.path.as_ref()
                                .is_none_or(|p| p.starts_with(path) || path.starts_with(p))
                        },spans,view);
                    }
                }
                Goal::Emit(i) | Goal::Reduce(i) if fields => {
                    let path = &self.query.columns[i].path;
                    f.slots.demand(group.column(path[0].0),&|col| !overlap(&col.at.rows).is_empty()
                        && col.path.as_ref().is_none_or(|p| path.starts_with(p) || p.starts_with(path)),spans,view);
                }
                _ => {}
            }
            step.spans = start..spans.len();
            step.cpu = rate.unwrap_or(unit) * step.tested as f64;
        }
        let later = |id,end| if end <= group.at.rows.end && end > span.end {
            f.rows.undecided(span.end..end,id)
        } else { 0 };
        self.score_edges(f,scratch,output,live,emit().goal,later,view)
    }

    #[inline(never)]
    fn score_edges(&self,f:&Facts,scratch:&Scratch,output:bool,live:u64,emit:Goal,
                   later:impl Fn(ConditionId,u64)->u64,view:&dyn Standings) -> Winner {
        let Scratch { exact,options,spans,quotes } = scratch;
        let needs = |s:&Score| &spans[s.spans.clone()];
        let demands = exact.iter().chain(options).flat_map(needs).cloned().collect::<Union>();
        let estimate = if demands.is_empty() {
            scandal_next_core::Estimate { latency_ns:0, bytes_per_s:0 }
        } else {
            view.prepare(&demands);
            view.link()
        };
        let link = Link {latency:estimate.latency_ns,bandwidth:estimate.bytes_per_s as f64/1e9,consumption:1.};
        // Even erasing *all* remaining work cannot repay a quote if
        // the sum of unjoined reads and exact CPU is below its cost.
        // Keep resident proofs and rank decisions independent of the link.
        if !output && options.iter().all(|s| !s.spans.is_empty()) {
            let ceiling = exact.iter().map(|s| s.cpu + needs(s).iter().map(|b| {
                link.time(b.len() as usize, b.len() as f64 * 0.5, true)
            }).sum::<f64>()).sum::<f64>();
            if ceiling < 100. && exact.iter().any(|s| !s.spans.is_empty())
                && let Some(i) = exact.iter().position(|s| s.legal(self,exact,None)) {
                return exact[i].winner(false)
            }
        }
        // Standings is a snapshot for this call. A later Made can change
        // both paid extents and exposed delay.
        let bytes = |spans:&[Span]| {
            if spans.is_empty() { return 0 }
            let mut key: Union = spans.iter().cloned().collect();
            key.sort_unstable_by_key(|s| (s.source,s.bytes.start,s.bytes.end));
            key.dedup();
            if let Some((_,cost)) = quotes.borrow().iter().find(|(k,_)| k==&key) { return *cost }
            let cost = view.cost(&key).max(0) as usize;
            quotes.borrow_mut().push((key,cost));
            cost
        };
        let read = |n:usize| link.time(n,n as f64 * 0.5,true);
        let union = |steps:&[&Score]| steps.iter().flat_map(|s| needs(s)).cloned().collect::<Union>();
        // Price a legal prefix against the actual union of earlier inputs.
        // An empty batch erases a later transfer. Partial rejection saves CPU.
        let cost = |s:&Score, paid:&[&Score]| {
            let mut spans = union(paid);
            let before = bytes(&spans);
            spans.extend(needs(s).iter().cloned());
            let additional = bytes(&spans).saturating_sub(before);
            let mut io = read(additional);
            let mut cpu = s.cpu;
            for p in paid { io *= 1.-p.empty; cpu *= 1.-p.reject; }
            io+cpu
        };
        let all = exact.iter().flat_map(needs).cloned().collect::<Union>();
        let total = bytes(&all);
        let mut best = f64::INFINITY;
        let mut index = 0;
        // All projected fields feed the same emit. There is no second
        // ordering decision between arguments of that recipe.
        if output { best = read(total) + exact.iter().map(|s| s.cpu).sum::<f64>(); }
        for (i,a) in exact.iter().enumerate().filter(|(_,s)| !output && s.legal(self,exact,None)) {
            let rest = || exact.iter().filter(|b| b.goal != a.goal);
            let next = rest().filter(|b| b.legal(self,exact,Some(a.goal))).map(|b| {
                cost(b,&[a]) + rest().filter(|c| c.goal != b.goal).map(|c| cost(c,&[a,b])).sum::<f64>()
            }).reduce(f64::min).unwrap_or(0.);
            let price = cost(a,&[]) + next;
            if price < best || price == best && cost(a,&[]) < cost(&exact[index],&[]) { index = i; best = price; }
        }

        let mut winner = None;
        let mut gain = 0.;
        for step in options {
            let kind = step.kind.unwrap();
            let (mut fraction,mut full) = (step.reject,step.empty);
            let affects = |s:&Score| s.goal == step.goal || matches!(step.goal,Goal::Advice(_))
                || matches!(s.goal,Goal::Test(id) if step.edges.iter().any(|&j| f.sources[j].targets.contains(&id)));
            let rest = exact.iter().filter(|s| !affects(s)).flat_map(needs).cloned().collect::<Union>();
            let freed = total.saturating_sub(bytes(&rest));
            let mut wave = all.clone();
            wave.extend(needs(step).iter().cloned());
            let added = bytes(&wave).saturating_sub(total);
            let cpu = step.cpu + bytes(needs(step)) as f64 / 16.;
            if kind == Kind::Refinement {
                if !matches!(step.goal,Goal::Test(_)) { continue }
                full = step.empty;
                fraction = 0.;
            }
            if kind == Kind::Dictionary {
                fraction = 1.;
                if matches!(step.goal,Goal::Emit(_)) { full = 0.; }
            }
            let mut saved = 0.;
            let mut complete = true;
            for s in exact.iter().filter(|s| affects(s)) {
                if step.tested < s.tested { complete = false; }
                saved += s.cpu * fraction * (step.tested as f64/s.tested.max(1) as f64).min(1.);
            }
            if complete { saved += read(freed) * full; }
            // Advice purchased once can save later independent projections
            // across the same table. Estimate those at this piece's density.
            if output && complete && let Goal::Advice(id) = step.goal && step.tested > 0 {
                saved *= 1. + later(id,f.sources[step.edges[0]].span.end) as f64 / step.tested as f64;
            }
            // Ordering alone can use already materialized bounds, never buy a read.
            if step.goal == Goal::Rank {
                let cost = if best.is_finite() { best } else { live as f64 * 3. };
                saved = cost * fraction * step.tested as f64 / live.max(1) as f64;
            }
            let price = link.time(added,cpu,true);
            // A different first obligation can erase even a profitable
            // purchase. Compare the saving with the same purchase after it.
            let deferred = exact.get(index).filter(|a| !output && !affects(a)).map_or(0.,|a| {
                let io = if complete { read(freed)*full } else { 0. };
                (saved-io)*a.reject + io*a.empty
            });
            let net = saved - price - deferred;
            if net > gain {
                gain = net;
                winner = Some(step);
            }
        }
        if let Some(w) = winner { w.winner(true) }
        else if output { Score::new(emit).winner(true) }
        else { exact[index].winner(true) }
    }
}
