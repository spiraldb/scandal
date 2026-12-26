use super::*;

impl Facts {
    pub(super) fn remove(&mut self, maps:&[Map]) {
        self.sources.retain(|s| !maps.iter().any(|m| m.at.own == s.at.own && s.field == m.field
            && Arc::ptr_eq(&s.cell,&m.cell) && s.targets == m.targets));
    }
}

impl Lattice {
    pub(super) fn learn(&self,f:&mut Facts,step:Candidate,id:Id,ctx:&mut ExecutionCtx) -> VortexResult<()> {
        let group = f.path.last().unwrap();
        let start = step.span.start;
        if let Goal::Open(decl) = step.goal {
            let col = f.path.iter_mut().rev().flat_map(|g| &mut g.columns)
                .find_map(|(_,c)| c.find(&decl)).ok_or_else(|| vortex_err!("missing open"))?;
            let Shape::Leaf(leaf) = col.plan.shape() else { vortex_bail!("expected leaf") };
            col.price.take();
            return f.slots.resume_open(&mut col.at,leaf,id)
        }
        if f.slots.extend(id,&group.at)? { return Ok(()) }
        if !step.maps.is_empty() {
            // A dynamic prerequisite has finished. The new closure competes
            // again before binding the consumer.
            if step.parts.is_empty() { return Ok(()) }
            f.remove(&step.maps);
            return self.proof(f,step,ctx)
        }
        let value = |id| held(f.slots.value(id));
        let under = step.under;
        match step.goal {
            Goal::Open(_) | Goal::Entries | Goal::Rank | Goal::Advice(_) => {}
            Goal::Describe => {
                let plan = value(id)?.downcast::<Arc<Plan>>().map_err(|_| vortex_err!("expected plan"))?;
                let plan = group.plan.refined(plan.as_ref().clone())?;
                let base = group.at.rows.start;
                let end = base+plan.rows();
                f.rows.settle(end..group.at.rows.end,None,&RowSet::from_range(end..group.at.rows.end),&RowSet::empty());
                if end > start {
                    let at = group.at.child(0,base..end)?;
                    f.visit(self,at,plan);
                }
            }
            Goal::Field(decl) => {
                let plan = value(id)?.downcast::<Arc<Plan<false>>>().map_err(|_| vortex_err!("expected column"))?;
                let col = f.path.iter_mut().rev().flat_map(|g| &mut g.columns)
                    .find_map(|(_,c)| c.find(&decl)).ok_or_else(|| vortex_err!("missing column"))?;
                col.plan = col.plan.refined(plan.as_ref().clone())?;
                col.pages.clear();
                col.price.take();
                col.at = col.at.child(0,col.at.rows.clone())?;
                f.slots.hold(&col.at,col.plan.held());
                if col.path.is_some() { self.collect(&col.at,&col.plan,col.path.as_ref(),&mut f.sources); }
            }
            Goal::Visible(index) => {
                let array = f.slots.value(id).and_then(Value::downcast_ref::<vortex_array::ArrayRef>)
                    .ok_or_else(|| vortex_err!("expected flags"))?;
                let gone = array.clone().execute::<BoolArray>(ctx)?.to_mask_fill_null_false(ctx)?;
                let pass = under.as_set().try_intersect_by_rank(&!&gone)?;
                f.rows.settle(step.span.clone(),None,under.as_set(),&pass);
                self.ledger.filtered((step.goal,0),under.count(),under.count()-pass.len(),f.slots.ns);
                f.path[index].pending = f.path[index].pending.difference(&RowSet::from_range(step.span.clone()));
            }
            Goal::Test(c) => {
                let pass = f.slots.value(id).and_then(Value::downcast_ref::<Rows>).ok_or_else(|| vortex_err!("expected survivors"))?;
                vortex_ensure!(pass.as_set().difference(under.as_set()).is_empty(),"filter added rows");
                f.rows.settle(step.span.clone(),Some(c),under.as_set(),pass.as_set());
                self.ledger.filtered((step.goal,step.generation),under.count(),under.count()-pass.count(),f.slots.ns);
            }
            Goal::Emit(_) | Goal::Reduce(_) => {
                if let Some(agg) = &self.aggregate {
                    self.ledger.filtered((step.goal,0),under.count(),0,f.slots.ns);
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

    fn proof(&self,f:&mut Facts,step:Candidate,ctx:&mut ExecutionCtx) -> VortexResult<()> {
        // A shared output expression saves computation only. No truth
        // about root rows follows from evaluating dictionary entries.
        if matches!(step.goal,Goal::Emit(_)) { return Ok(()) }
        let first = &step.maps[0];
        let kind = if step.maps.len()>1 {Kind::Joint} else {first.kind};
        let mut decided = 0;
        for (s,&id) in step.maps.iter().zip(&step.parts) {
            let Ok(v) = held(f.slots.value(id)) else { continue };
            if s.kind == Kind::Refinement {
                if v.is::<Arc<Plan<false>>>() {
                    self.learn(f,Candidate::new(Goal::Field(s.at.own),step.span.clone()),id,ctx)?;
                }
                return Ok(())
            }
            let span = s.at.rows.clone();

            let runs = if let Some(table) = v.downcast_ref::<ZoneTable>() {
                if !table.covers(span.end-span.start) { continue }
                if s.field.is_empty() && table.dtype().is_boolean() {
                    let Some(g) = f.path.iter_mut().find_map(|g| g.columns.iter_mut().any(|(_,c)| c.find(&s.at.own).is_some()).then_some(g)) else { continue };
                    for i in table.overlapping(span.start,f.rows.span()) {
                        let from = i.checked_sub(1).map_or(0,|j| table.row_ends()[j]);
                        let zone = span.start+from..span.start+table.row_ends()[i];
                        let Ok(z) = table.claim(i,ctx) else { continue };
                        let all = z.min.is_some_and(|v| v.as_bool().value() == Some(true));
                        if all || z.upper.is_some_and(|v| v.0.as_bool().value() == Some(false)) {
                            let rows = RowSet::from_range(zone.clone());
                            decided += f.rows.count(zone.clone());
                            if all { f.rows.settle(zone.clone(),None,&rows,&RowSet::empty()); }
                            g.pending = g.pending.difference(&rows);
                        }
                    }
                    continue
                }
                if !crate::fields::Fields::new(self.plan.dtype()).get(&s.field)?.dtype.eq_ignore_nullability(table.dtype()) { continue }
                if self.aggregate.is_some() {
                    f.tables.push((s.field.clone(),span.clone(),v.clone().downcast::<ZoneTable>().unwrap()));
                    if s.targets.is_empty() && step.goal != Goal::Rank { continue }
                }
                let Ok(runs) = Runs::zones_in(s.field.clone(),span.start,table,f.rows.span(),ctx) else { continue };
                runs
            } else {
                let c = self.query.conditions.get(s.targets[0]);
                let Some(dict) = v.downcast_ref::<Dictionary>() else { continue };
                let mut hits = vec![];
                for &key in &step.parts[1..] {
                    let Some(array) = f.slots.value(key).and_then(crate::recipes::entry_array) else { break };
                    hits.extend(array.clone().execute::<BoolArray>(ctx)?.to_mask_fill_null_false(ctx)?.iter());
                }
                if hits.len() != dict.array.len() { continue }
                let dict = Dictionary::keyed(dict.array.clone(),c.id(),step.generation,Mask::from_iter(hits),ctx)?;
                Runs::values(s.field.clone(),span.end,dict)
            };
            for (id,_,n) in f.rows.learn(span,&runs,None,&self.query.conditions,ctx) {
                if matches!(step.goal,Goal::Test(i) | Goal::Advice(i) if id == i) { decided += n; }
            }
        }
        if let Goal::Reduce(_) = step.goal && let Some(agg) = &self.aggregate {
            let (_,r) = agg.cover(self,f,step.span.clone(),ctx);
            if !agg.needed(&r,&first.field) { decided = step.tested; }
        }
        if step.goal == Goal::Rank && let Some((path,desc)) = &self.order {
            // An orderable range can guide scheduling. It never certifies
            // that a row will be among the final candidates.
            let range = f.rows.view(step.span.clone());
            if range.rank(path,*desc,rank::encode) != u64::MAX { decided = step.tested; }
        }
        self.ledger.observed((step.goal,step.generation),&first.field,kind,step.tested,decided.min(step.tested));
        Ok(())
    }
}
