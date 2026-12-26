use super::*;
use smallvec::SmallVec;

impl Facts {
    pub(super) fn remove(&mut self, step:&Candidate) {
        Arc::make_mut(&mut self.sources).retain(|s| {
            let (at,path,cell,_) = &*s.dependencies[0];
            if s.dict.is_some() && s.targets != step.targets { return true }
            !step.dependencies.iter().any(|d| at.own == d.0.own && path == &d.1 && Arc::ptr_eq(cell,&d.2))
        });
    }
}

impl Lattice {
    pub(super) fn resume(&self,rates:&Book, r:&Region, f:&mut Facts, made:&[Made<'_,Engine>],
                         ctx:&mut ExecutionCtx) -> VortexResult<Option<Ask<Engine>>> {
        let start = r.rows.start;
        let mut changed = false;
        let mut opened = vec![];
        // A notification wakes its consumers only. A synchronous
        // reuse (no Enter) can already have all its inputs.
        let mut ready = SmallVec::<[_;1]>::new();
        for id in Arc::make_mut(&mut f.slots).ready.drain(..).chain(made.iter().map(|m| (m.scope,m.slot))) {
            if let Some(steps) = f.pending.remove(&id) { ready.push((id,steps)); }
        }
        // Reprice on the first fixed projection open. The other slots
        // remain dependencies of their own decodes in both children.
        if ready.iter().any(|(_, (steps,_))| steps.iter().any(|s| matches!(s.goal,Goal::Open(_)))) {
            f.pending.retain(|_,(steps,fields)| {
                steps.retain(|s| !matches!(s.goal,Goal::Open(_)));
                !steps.is_empty() || !fields.is_empty()
            });
        }
        for (wake,(steps,fields)) in ready {
            if !fields.is_empty() {
                if f.slots.failures.contains(&wake) { return Ok(Some(Ask::Close(Rows::empty(),Some(wake)))) }
                let group = Arc::make_mut(&mut f.path).last_mut().unwrap();
                let more = Arc::make_mut(&mut f.slots).extend(wake,&group.at)?;
                for (route,decl,span,under) in fields {
                    if !more {
                        let col = group.follow(&route)?;
                        vortex_ensure!(col.at.own == decl,"description changed occurrence");
                        self.describe(col,Arc::make_mut(&mut f.slots),Arc::make_mut(&mut f.sources),wake)?;
                    }
                    opened.push((route,span,under));
                }
            }
            for step in steps {
                let id = step.parts.last().copied().unwrap_or(wake);
                if let Some(&bad) = std::iter::once(&id).chain(&step.parts).find(|k| f.slots.failures.contains(k)) {
                    if step.kind.is_none() { return Ok(Some(Ask::Close(Rows::empty(),Some(bad)))) }
                    f.remove(&step);
                } else if let Some(&wait) = std::iter::once(&id).chain(&step.parts).find(|&&k| f.slots.value(k).is_none()) {
                    f.pending.entry(wait).or_default().0.push(step);
                } else {
                    changed |= !step.output() && !matches!(step.prerequisite.unwrap_or(step.goal),Goal::Field(_) | Goal::Open(_) | Goal::Entries);
                    if let Goal::Advice(c) = step.prerequisite.unwrap_or(step.goal)
                        && step.kind.is_none()
                        && self.query.conditions.get(c).input.columns.iter().all(|&i| i < self.query.projected) {
                        // Its projected key is paid for either way. Charge only
                        // the selection recipe, excluding its dependencies.
                        Arc::make_mut(&mut f.slots).ns = made.iter()
                            .find(|m| (m.scope,m.slot) == id).map_or(0, |m| m.ns);
                    }
                    self.learn(rates,f,step,id,ctx)?;
                }
            }
        }
        if !f.pending.is_empty() {
            if changed && self.query.aggregate().is_none() {
                if let Some(ask) = f.unlock(self,start..f.end)? { return Ok(Some(ask)) }
            } else if !opened.is_empty() {
                // Only already covered selections were subscribed.
                // A description does not change sibling coverage.
                let needed = |p:&Path| self.query.columns[..self.query.projected].iter().any(|f| f.path.starts_with(p));
                let mut lay = Arc::make_mut(&mut f.slots).layout(self,start)?;
                for (mut route,range,under) in opened {
                    let col = Arc::make_mut(&mut f.path).last_mut().unwrap().follow(&route)?;
                    let ready = col.visit(self,&needed,range.clone(),&|r| under.as_set().first_at_or_after(r),lay.slots,Arc::make_mut(&mut f.sources))?;
                    // The whole argument is now known. Wire it once, even
                    // when several output names use the same field.
                    if ready && let [edge] = route.as_slice()
                        && let Some(positions) = f.waiting.remove(edge) {
                        let root = &self.pack.as_ref().unwrap()[positions[0]].1;
                        let id = lay.output_column(col,&mut f.expressions,root,&range,&under)?.continue_value().expect("direct field");
                        for i in positions { f.inputs[i] = Some(id); }
                        continue
                    }
                    col.release(&mut lay,&mut f.pending,&needed,&under,&range,&RowSet::empty(),&mut route)?;
                }
                if let Some(ask) = lay.enter() { return Ok(Some(ask)) }
            }
            if !f.slots.ready.is_empty() { return Ok(None) }
            if self.query.aggregate().is_none() && !self.query.expands() && f.end < r.rows.end
                && f.emitting() { return Ok(Some(Ask::Cut(f.end))) }
            return Ok(Some(Ask::Wait))
        }
        Arc::make_mut(&mut f.slots).ns = 0;
        Ok(None)
    }

    fn describe(&self,col:&mut Placed<false>,slots:&mut Slots,sources:&mut Vec<Candidate>,id:Id) -> VortexResult<()> {
        let plan = held(slots.value(id))?.downcast::<Arc<Plan<false>>>().map_err(|_| vortex_err!("expected column"))?;
        let mut child = col.opened(plan.as_ref().clone())?;
        // A required description can consume the same refinement as an
        // optional proof. The old occurrence will no longer be in the tree.
        child.path = col.path.take();
        if col.plan.refinement().is_some() {
            sources.retain(|s| s.kind != Some(Kind::Refinement) || !col.contains(&s.dependencies[0].0.own));
        }
        *col = child;
        #[cfg(any(test, feature = "planner-work"))]
        work::count(|t| t.leaves += usize::from(matches!(col.plan.shape(),Shape::Leaf(_))));
        slots.hold(&col.at,col.plan.held());
        if col.path.is_some() { self.collect(&col.at,&col.plan,col.path.as_ref(),sources); }
        Ok(())
    }

    pub(super) fn learn(&self,rates:&Book,f:&mut Facts,step:Candidate,id:Id,ctx:&mut ExecutionCtx) -> VortexResult<()> {
        let start = step.span.start;
        let action = step.prerequisite.unwrap_or(step.goal);
        if let Goal::Open(decl) = action {
            let col = Arc::make_mut(&mut f.path).iter_mut().rev().flat_map(|g| &mut g.children)
                .find_map(|(_,c)| c.find(&decl)).ok_or_else(|| vortex_err!("missing open"))?;
            let Shape::Leaf(leaf) = col.plan.shape() else { vortex_bail!("expected leaf") };
            col.price.take();
            return Arc::make_mut(&mut f.slots).resume_open(&mut col.at,leaf,id)
        }
        if !step.output() {
            let slots = Arc::make_mut(&mut f.slots);
            let at = &f.path.last().unwrap().at;
            let mut more = slots.extend(id,at)?;
            if step.kind == Some(Kind::Joint) {
                for &part in &step.parts {
                    if part != id { more |= slots.extend(part,at)?; }
                }
            }
            if more { return Ok(()) }
        }
        if step.kind.is_some() {
            // A dynamic prerequisite has finished. The new closure competes
            // again before binding the consumer.
            if step.prerequisite.is_some() { return Ok(()) }
            f.remove(&step);
            return self.proof(rates,f,step,ctx)
        }
        let value = |id| held(f.slots.value(id));
        let under = step.under;
        match action {
            Goal::Groups | Goal::Distinct(..) => unreachable!("unbound aggregate"),
            Goal::Elements | Goal::Open(_) | Goal::Entries | Goal::Rank => {}
            Goal::Describe => {
                let group = f.path.last().unwrap();
                let plan = value(id)?.downcast::<Arc<Plan>>().map_err(|_| vortex_err!("expected plan"))?;
                let plan = group.plan.refined(plan.as_ref().clone())?;
                if let Shape::Unopened(cell) = group.plan.shape() && let Some(tail) = cell.suffix() {
                    let width = plan.held().iter().find_map(|c| c.ready()?.downcast::<crate::plan::Retained>().ok()?.trailer);
                    let prefix = match f.slots.inputs(&cell.erase()) {
                        [_,crate::plan::Need::Bytes(b)] if b.object == tail.object
                            && b.offset.checked_add(b.len.into()) == Some(tail.offset) => b.len,
                        _ => 0,
                    };
                    f.feedback.push(Sample::Trailer(width.unwrap_or(u64::from(tail.len)+u64::from(prefix))));
                }
                let base = group.at.rows.start;
                let end = base+plan.rows();
                f.rows.settle(end..group.at.rows.end,None,&RowSet::from_range(end..group.at.rows.end),&RowSet::empty());
                if end > start {
                    let child = group.below(0,plan,base)?;
                    f.visit(self,child);
                }
            }
            Goal::Field(decl) => {
                let col = Arc::make_mut(&mut f.path).iter_mut().rev().flat_map(|g| &mut g.children)
                    .find_map(|(_,c)| c.find(&decl)).ok_or_else(|| vortex_err!("missing column"))?;
                self.describe(col,Arc::make_mut(&mut f.slots),Arc::make_mut(&mut f.sources),id)?;
            }
            Goal::Visible(index) => {
                let array = f.slots.value(id).and_then(Value::downcast_ref::<vortex_array::ArrayRef>)
                    .ok_or_else(|| vortex_err!("expected flags"))?;
                let gone = array.clone().execute::<BoolArray>(ctx)?.to_mask_fill_null_false(ctx)?;
                let pass = under.as_set().try_intersect_by_rank(&!&gone)?;
                f.rows.settle(step.span.clone(),None,under.as_set(),&pass);
                f.feedback.push(Sample::Filter((step.goal,0),under.count(),under.count()-pass.len(),std::mem::take(&mut Arc::make_mut(&mut f.slots).ns)));
                Arc::make_mut(&mut f.path)[index].pending = f.path[index].pending.difference(&RowSet::from_range(step.span.clone()));
            }
            Goal::Test(c) | Goal::Advice(c) => {
                let pass = f.slots.value(id).and_then(Value::downcast_ref::<Rows>).ok_or_else(|| vortex_err!("expected survivors"))?;
                let inside = pass.as_set().bounds().is_none_or(|p| under.as_set().bounds().is_some_and(|u|
                    u.end-u.start == under.count() && u.start <= p.start && p.end <= u.end));
                vortex_ensure!(inside || pass.as_set().difference(under.as_set()).is_empty(),"filter added rows");
                // A passing advisory row is never a proof. Its evaluation
                // slot alone records the work done for this generation.
                let required = matches!(action,Goal::Test(_)).then_some(c);
                f.rows.settle(step.span.clone(),required,under.as_set(),pass.as_set());
                f.feedback.push(Sample::Filter((step.goal,step.generation),under.count(),under.count()-pass.count(),std::mem::take(&mut Arc::make_mut(&mut f.slots).ns)));
            }
            Goal::Emit(_) | Goal::Reduce(_) => {
                f.feedback.push(Sample::Filter((step.goal,0),under.count(),0,std::mem::take(&mut Arc::make_mut(&mut f.slots).ns)));
                if let Some(agg) = self.query.aggregate() {
                    f.observe(agg,&f.slots.value(id).unwrap().clone(),ctx)?;
                }
                if self.query.expands() {
                    let Some(array) = f.slots.value(id).and_then(Value::downcast_ref::<vortex_array::ArrayRef>) else {
                        f.closed = Some((Rows::empty(),None));
                        return Ok(())
                    };
                    f.reserve(array.len() as u64);
                }
                f.closed = Some((under,Some(id)));
            }
        }
        Ok(())
    }

    fn proof(&self,rates:&Book,f:&mut Facts,step:Candidate,ctx:&mut ExecutionCtx) -> VortexResult<()> {
        // A shared output expression saves computation only. No truth
        // about root rows follows from evaluating dictionary entries.
        if step.dict.is_some() && matches!(step.goal,Goal::Emit(_)) { return Ok(()) }
        let first = &step.dependencies[0].1;
        let kind = step.kind.unwrap();
        let mut decided = 0;
        for (dependency,&id) in step.dependencies.iter().zip(&step.parts) {
            let (at,field,_,map) = &**dependency;
            let Ok(v) = held(f.slots.value(id)) else { continue };
            if kind == Kind::Refinement {
                if v.is::<Arc<Plan<false>>>() {
                    self.learn(rates,f,Candidate::new(Goal::Field(at.own),step.span.clone()),id,ctx)?;
                }
                return Ok(())
            }
            let span = at.rows.clone();

            let runs = if let Some(table) = v.downcast_ref::<ZoneTable>() {
                if !table.covers(span.end-span.start) { continue }
                if field.is_empty() && table.dtype().is_boolean() {
                    let Some(g) = Arc::make_mut(&mut f.path).iter_mut().find_map(|g| g.children.iter_mut().any(|(_,c)| c.find(&at.own).is_some()).then_some(g)) else { continue };
                    let runs = map.get_or_init(|| Runs::map(field.clone(),span.start,
                        v.clone().downcast::<ZoneTable>().unwrap(),ctx));
                    let Ok((deleted,clear)) = runs.visibility(ctx) else { continue };
                    let resolved = deleted.union(&clear);
                    decided += f.rows.selected_in(span.clone(),None).intersect(&resolved).len();
                    f.rows.settle(span,None,&deleted,&RowSet::empty());
                    g.pending = g.pending.difference(&resolved);
                    continue
                }
                if !crate::fields::Fields::new(self.plan.dtype()).get(field)?.dtype.eq_ignore_nullability(table.dtype()) { continue }
                if self.query.aggregate().is_some() {
                    Arc::make_mut(&mut f.tables).push((field.clone(),span.clone(),v.clone().downcast::<ZoneTable>().unwrap()));
                    if step.targets.is_empty() && step.goal != Goal::Rank { continue }
                }
                // All regions use the same occurrence and original zone counts.
                map.get_or_init(|| Runs::map(field.clone(),span.start,
                    v.clone().downcast::<ZoneTable>().unwrap(),ctx)).clone()
            } else {
                let c = self.query.conditions.get(step.targets[0]);
                let Some(dict) = v.downcast_ref::<Dictionary>() else { continue };
                let mut masks = SmallVec::<[Mask;1]>::new();
                for &key in &step.parts[1..] {
                    let Some(array) = f.slots.value(key).and_then(crate::recipes::entry_array) else { break };
                    masks.push(array.clone().execute::<BoolArray>(ctx)?.to_mask_fill_null_false(ctx)?);
                }
                // The usual single range already owns exactly the bitmap we need.
                if masks.iter().map(Mask::len).sum::<usize>() != dict.array.len() { continue }
                let hits = if masks.len() == 1 { masks.pop().unwrap() } else { Mask::concat(masks.iter())? };
                let dict = Dictionary::keyed(dict.array.clone(),c.id(),step.generation,hits,ctx)?;
                Runs::values(field.clone(),span.end,dict)
            };
            for (id,_,n) in f.rows.learn(span,&runs,None,&self.query.conditions,ctx) {
                if matches!(step.goal,Goal::Test(i) | Goal::Advice(i) if id == i) { decided += n; }
            }
        }
        if let Goal::Reduce(_) = step.goal && let Some(agg) = self.query.aggregate() {
            let (_,r) = agg.cover(rates,self,f,step.span.clone(),ctx);
            if !agg.needed(&r,first) { decided = step.tested; }
        }
        if step.goal == Goal::Rank && let Some((path,desc)) = &self.order {
            // An orderable range can guide scheduling. It never certifies
            // that a row will be among the final candidates.
            let range = f.rows.view(step.span.clone());
            if range.rank(path,*desc,rank::encode) != u64::MAX { decided = step.tested; }
        }
        f.feedback.push(Sample::Evidence((step.goal,step.generation),first.clone(),kind,step.tested,decided.min(step.tested)));
        Ok(())
    }
}
