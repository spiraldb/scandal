//! Visit each file or row group only on its planning turn.
use super::*;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::{IntoArray, arrays::{ConstantArray,StructArray}, validity::Validity};
use crate::lattice::rank;
use std::sync::Weak;
use pages::{Arrived,Found,Shared};
use crate::condition::Runs;
use crate::ledger::Kind;
use crate::plan::{AnyCell,Children,Need,Retained};

type Keys = FxHashMap<Span, Weak<Slot<Bytes,Box<dyn FnOnce()+Send>>>>;

/// The keyed bytes and cells below one node: of a file, and above it of the whole table. What a node
/// holds stays as long as its scope, everything else as long as somebody uses it.
#[derive(Default)]
pub(crate) struct Scope {
    pub(super) names:Sources, keys:Mutex<Keys>, made:Mutex<FxHashMap<usize,Weak<Shared>>>,
    held:Vec<Arc<Shared>>, lent:Vec<Retained>, above:Option<Arc<Scope>>,
}

impl Scope {
    pub(super) fn below(above:&Arc<Self>) -> Self {
        Self { names:above.names.clone(),above:Some(above.clone()),..Self::default() }
    }

    /// Cells that a node holds, and the bytes that came with it.
    pub(super) fn hold(&mut self,cells:Vec<Arc<dyn AnyCell>>) {
        for cell in cells {
            if let Some(value) = cell.ready() { self.lent.extend(value.downcast_ref::<Retained>().cloned()); continue }
            // The scopes below find the bytes of a held cell here too.
            for need in cell.inputs() { if let Need::Bytes(span) = need { self.keys.lock().entry(*span).or_default(); } }
            let shared = self.share(vec![cell]);
            self.held.extend(shared);
        }
    }

    pub(in crate::lattice::cursor) fn find(&self,cell:&Arc<dyn AnyCell>) -> Option<Arc<Shared>> {
        self.above.as_ref().and_then(|a|a.find(cell))
            .or_else(|| self.made.lock().get(&(Arc::as_ptr(cell).cast::<()>() as usize))?.upgrade())
    }

    pub(in crate::lattice::cursor) fn lend(&self,span:Span) -> Option<Bytes> {
        self.lent.iter().find_map(|r|r.lend(span)).map(Bytes).or_else(|| self.parent(span)?.lend(span))
    }

    fn parent(&self,span:Span) -> Option<&Scope> {
        let parent = self.above.as_deref()?;
        (parent.names.object(span.object)==self.names.object(span.object)).then_some(parent)
    }

    // A held input uses the names of its declaration, even if a file shadows them.
    pub(super) fn offer(&self,queue:&Wants,(mut args,page):(Args,u64)) {
        if let Some(parent) = &self.above && !self.names.same(&parent.names) {
            let keys = parent.keys.lock();
            let inherited = args.extract_if(..,|(s,slot)| keys.get(s).is_some_and(|k|k.as_ptr()==Arc::as_ptr(slot))).collect();
            drop(keys);
            io::offer(queue,&parent.names,(inherited,page));
        }
        io::offer(queue,&self.names,(args,page));
    }

    /// The part that nobody lends: a span can end in bytes that came with a node.
    fn short(&self,span:Span) -> Span {
        let end = span.offset+u64::from(span.len);
        let head = self.lent.iter().find(|r|r.object==span.object && (span.offset+1..end).contains(&r.offset) && r.offset+r.bytes.len() as u64>=end);
        match (head,self.parent(span)) {
            (Some(r),_) => Span { len:(r.offset-span.offset) as u32,..span },
            (None,Some(above)) => above.short(span),
            _ => span,
        }
    }

    pub(in crate::lattice::cursor) fn extend(&self,span:Span,read:impl Fn(Span)->Option<ByteBuffer>) -> Option<Bytes> {
        let head = self.short(span);
        let rest = self.lend(Span { offset:span.offset+u64::from(head.len),len:span.len-head.len,..span }).filter(|_|head!=span)?;
        Some(Bytes([read(head)?.as_slice(),rest.0.as_slice()].concat().into()))
    }

    /// Only the maker of a keyed input pays for its bytes, even on admission retry.
    pub(super) fn keyed(&self,spans:Vec<Span>) -> (Args,usize) {
        let mut new_bytes = 0;
        let args = spans.into_iter().map(|s|self.short(s)).map(|s| {
            let above = self.above.as_ref().map(|a|a.keys.lock()).filter(|keys|keys.contains_key(&s));
            let mut keys = above.unwrap_or_else(|| self.keys.lock());
            let slot = keys.entry(s).or_default();
            let cell = slot.upgrade().unwrap_or_else(|| {
                let cell = Arc::new(Slot::new(s.offset..s.offset+u64::from(s.len)));
                match self.lend(s) {
                    Some(bytes) => cell.land(bytes,|_| unreachable!()),
                    None => new_bytes += s.len as usize,
                }
                *slot = Arc::downgrade(&cell);
                cell
            });
            (s,cell)
        }).collect();
        (args,new_bytes)
    }

    /// Pages that need one cell find it here while one of them, or a node, holds it.
    pub(super) fn share(&self,cells:Vec<Arc<dyn AnyCell>>) -> Vec<Arc<Shared>> {
        cells.into_iter().map(|cell| self.find(&cell).unwrap_or_else(|| {
            let shared = Arc::new((cell.clone(),Mutex::default()));
            self.made.lock().insert(Arc::as_ptr(&cell).cast::<()>() as usize,Arc::downgrade(&shared));
            shared
        })).collect()
    }
}

/// A child of the root, its addresses, and its place among those visited.
pub(super) type Group = (usize,Range<u64>,u64);

pub(super) type Cold = Vec<(Range<u64>,usize,Kind,Arc<dyn AnyCell>)>;

pub(super) type Tables = Vec<(Range<u64>, Vec<(usize, Arc<ZoneTable>)>)>;

impl Lattice {
    /// The files, or the groups of the only one, with their addresses and where they stand in the
    /// order of visits. A heap takes those with the best known keys first.
    pub(super) fn enter(&mut self,ordered:bool,named:bool,scope:&mut Scope,catalog:&mut crate::condition::Facts) -> VortexResult<Vec<Group>> {
        let mut keys = None;
        // A catalog over one file or directory adds no rows of its own.
        while let Shape::Concat { row_ends,.. } = self.plan.shape() {
            if named { scope.names.add(self.plan.objects().iter().cloned()) }
            scope.hold(self.plan.held().to_vec());
            let tested = |i:&usize|self.query.conditions.iter().any(|c|c.input.columns.contains(i));
            for column in (0..self.query.columns.len()).filter(tested).map(|i|&self.query.columns[i]) {
                let at = Arrived::new(&|_|None,&self.ctx,scope);
                for table in self.plan.zone_cells(&column.path,true).filter_map(|(_,cell)|self.table(&cell,&at)) {
                    if !table.dtype().eq_ignore_nullability(&column.dtype) { continue }
                    let known = Runs::zones(column.path.clone(),0,&table,&mut self.ctx.clone())?;
                    catalog.meet(0..self.plan.rows(),&known,None);
                }
            }
            if let Some((path,_)) = &self.order && keys.is_none() {
                let at = Arrived::new(&|_|None,&self.ctx,scope);
                keys = self.plan.zone_cells(path,false).find_map(|(_,cell)|self.table(&cell,&at));
            }
            if row_ends.len()!=1 { break }
            let inner = self.plan.get(0)?;
            if inner.is_dense() && keys.is_none() || !matches!(inner.shape(),Shape::Concat { .. }) { break }
            self.plan = inner;
        }
        // Tables below a table become one list of their files.
        if let Shape::Concat { children:Children::Resident(nodes),.. } = self.plan.shape()
            && nodes.iter().any(|n|!n.is_dense() && matches!(n.shape(),Shape::Concat { .. })) {
            let (mut start,mut ends,mut files) = (0,vec![],vec![]);
            for node in nodes.iter() {
                match node.shape() {
                    Shape::Concat { row_ends,.. } if !node.is_dense() => {
                        if named { scope.names.add(node.objects().iter().cloned()) }
                        scope.hold(node.held().to_vec());
                        for (i,end) in row_ends.iter().enumerate() { ends.push(start+end); files.push((node.clone(),Some(i))) }
                    }
                    _ => { ends.push(start+node.rows()); files.push((node.clone(),None)) }
                }
                start += node.rows();
            }
            let get = move |i:usize| match &files[i] { (node,Some(i)) => node.get(*i), (node,None) => Ok(node.clone()) };
            self.plan = Arc::new(Plan::lazy(self.plan.dtype().clone(),ends.into(),get)?);
        }
        let mut groups:Vec<Group> = match self.plan.shape() {
            Shape::Concat { row_ends,.. } => (0..row_ends.len())
                .map(|i|(i,if i==0 { 0 } else { row_ends[i-1] }..row_ends[i],0)).filter(|g|!g.1.is_empty()).collect(),
            _ => vec![(0,0..self.plan.rows(),0)],
        };
        if let Some((_,descending)) = &self.order && let Some(table) = keys && !ordered && self.limit==u64::MAX {
            let mut ctx = self.ctx.clone();
            let ends = table.row_ends().clone();
            groups.sort_by_cached_key(|(_,rows,_)| {
                let zones = ends.partition_point(|&e|e<=rows.start)..ends.len();
                zones.take_while(|&i|i==0 || ends[i-1]<rows.end).filter_map(|i| {
                    let zone = table.claim(i,&mut ctx).ok()?;
                    let key = rank::encode(&if *descending { zone.upper?.0 } else { zone.min? })?;
                    Some(if *descending { !key } else { key })
                }).min().unwrap_or(u64::MAX)
            });
        }
        let mut start = 0;
        for (_,rows,at) in &mut groups { *at = start; start += rows.end-rows.start; }
        Ok(groups)
    }

    /// Tables at hand and optional evidence for tests still undecided. None if no row can
    /// pass, which is asked before layouts are read and before any of those tables is.
    pub(in crate::lattice::cursor) fn zone_inputs(&self,rows:u64,found:Found,at:&Arrived<'_>,early:bool) -> VortexResult<Option<(Tables,Cold)>> {
        let (mut tables,mut cold) = (vec![],vec![]);
        for (range,cells) in found {
            let whole = range==(0..rows);
            let mut warm = vec![];
            for (i,kind,cell) in cells {
                let mut spans = vec![];
                pages::needs(cell.inputs(),at.scope,&mut spans,&mut vec![]);
                // The parts of a file repeat what its own table says
                // unless they came with a layout.
                if !whole && kind!=Kind::Membership && cell.ready().is_none() && spans.is_empty() { continue }
                match self.table(&cell,at) {
                    Some(table) => warm.push((i,table)),
                    None if (whole || kind==Kind::Membership) && !at.missing.take().is_empty() => cold.push((range.clone(),i,kind,cell)),
                    None => { at.missing.take(); }
                }
            }
            if !warm.is_empty() { tables.push((range,warm)) }
        }
        // The footer can already settle a test, or another test can
        // reject the entire file. Never subscribe to a map for those rows.
        if early || !cold.is_empty() {
            let proofs = self.judge(&tables)?;
            let live = proofs.iter().fold(RowSet::from_range(0..rows),
                |rows,(_,_,reject)| rows.difference(reject));
            if live.is_empty() { return Ok(None) }
            cold.retain(|(range,i,kind,_)| self.query.uses_zone(*i) && *kind!=Kind::Membership || proofs.iter().any(|(id,accept,_)| {
                let test = self.query.conditions.get(*id);
                test.is_usable() && test.input.columns.contains(i) && (*kind!=Kind::Membership || test.membership().is_some())
                    && live.difference(accept).overlaps_range(range.clone())
            }));
        }
        Ok(Some((tables,cold)))
    }

    /// The partial answer of a whole file, where every row counts and the zones at hand are exact.
    pub(super) fn answer(&self,rows:u64,tables:&Tables,cols:&[Column],at:&Arrived<'_>) -> VortexResult<Option<ArrayRef>> {
        let Some(Output::Aggregate { keys,requests,.. }) = self.query.aggregate() else { return Ok(None) };
        if rows==0 || self.judge(tables)?.iter().any(|(_,accept,_)|accept.len()!=rows) { return Ok(None) }
        let mut ctx = self.ctx.clone();
        let names = group_by_field_names(keys.len(),requests.len());
        let mut columns = vec![];
        for key in keys {
            let Some(col) = self.query.columns.iter().position(|f|f.matches(key)) else { return Ok(None) };
            let field = &self.query.columns[col];
            if field.path.len()!=1 || !field.dtype.is_int() { return Ok(None) }
            let Some(zone) = tables.iter().filter(|(r,_)|*r==(0..rows)).flat_map(|(_,t)|t)
                .find_map(|(i,t)| (*i==col && t.row_ends().as_ref()==[rows] && t.dtype().eq_ignore_nullability(&field.dtype))
                    .then(||t.claim(0,&mut ctx).ok()).flatten()) else { return Ok(None) };
            // With no nulls, as many distinct values as entries proves every
            // entry occurs exactly once in the set of groups. Codes add nothing.
            if keys.len()==1 && requests.is_empty() && zone.null_count==Some(0)
                && let Shape::Dict { values,.. } = cols[col].1.shape()
                && let Some(count) = zone.distinct_count
                && let Some(dict) = at.value(&values.entries().erase()).ok().flatten().and_then(|v|v.downcast::<Dictionary>().ok())
                && dict.array.len() as u64==count {
                let array = dict.array.as_ref().clone().cast(field.dtype.clone())?;
                return Ok(Some(StructArray::try_new(names,vec![array],count as usize,Validity::NonNullable)?.into_array()))
            }
            let Some(value) = zone.key(&field.dtype,rows) else { return Ok(None) };
            columns.push(ConstantArray::new(value,1).into_array());
        }
        let mut state = AccumulatorSet::try_new(requests)?;
        state.add_row_count(rows)?;
        let mut direct = vec![];
        for (slot,req) in requests.iter().enumerate().filter(|(_,r)|!r.is_row_count()) {
            let Some(field) = req.top_field_ordinal() else { return Ok(None) };
            if !req.input_dtype().is_nullable() && let Some(value) = crate::condition::Zone::default().partial(req,rows,self.plan.rows()) {
                state.merge_partial(slot,&value)?;
                continue
            }
            // The table of the file, or else those of its parts one after the other.
            let mut through = 0;
            for (range,tables) in tables {
                let table = tables.iter().find(|(i,_)|*self.query.columns[*i].path==[field]);
                let Some((_,table)) = table.filter(|(_,t)|range.start==through && t.dtype().eq_ignore_nullability(&req.input_dtype())) else { continue };
                let ends = table.row_ends();
                let known:Option<Vec<_>> = (0..ends.len()).filter(|&i|table.zone_len(i)>0)
                    .map(|i|table.claim(i,&mut ctx).ok()?.partial(req,table.zone_len(i),self.plan.rows())).collect();
                // A checked sum proved by one zone is already the final partial.
                // It cannot be appended to an accumulator in arbitrary order.
                if !req.permits_reordered_partials() {
                    let Some(values) = known.as_ref() else { continue };
                    if range.end!=rows || through!=0 || values.len()!=1 { continue }
                    direct.push((slot,values[0].clone()));
                } else {
                    for value in known.iter().flatten() { state.merge_partial(slot,value)?; }
                }
                if known.is_some() { through = range.end }
            }
            if through!=rows { return Ok(None) }
        }
        if keys.is_empty() && direct.is_empty() { return state.flush_partials(names).map(Some) }
        let mut values = state.export_partials()?;
        for (slot,value) in direct { values[slot] = Some(value) }
        columns.extend(values.into_iter().map(|v|ConstantArray::new(v.unwrap(),1).into_array()));
        Ok(Some(StructArray::try_new(names,columns,1,Validity::NonNullable)?.into_array()))
    }

    pub(super) fn judge(&self,tables:&Tables) -> VortexResult<Tests> {
        let mut ctx = self.ctx.clone();
        self.query.conditions.iter().map(|c| {
            let (mut accept,mut reject) = (RowSet::empty(),RowSet::empty());
            for (range,tables) in tables {
                let zones:Vec<_> = tables.iter().filter(|(i,_)|c.input.columns.contains(i))
                    .map(|(i,table)|(&self.query.columns[*i].path,&**table)).collect();
                if zones.is_empty() { continue }
                let proof = c.prove(0..range.end-range.start,&zones,&mut ctx)?;
                accept = accept.union(&proof.accept.shifted_forward(range.start)?);
                reject = reject.union(&proof.reject.shifted_forward(range.start)?);
            }
            Ok((c.id(),accept,reject))
        }).collect()
    }
}
#[derive(Clone,Default)]
pub struct Sources(pub(crate) Option<Arc<rustc_hash::FxHashMap<u32,Object>>>);

impl Sources {
    pub(crate) fn add(&mut self, objects:impl IntoIterator<Item=(u32,Object)>) {
        let mut objects = objects.into_iter().peekable();
        if self.0.is_none() || objects.peek().is_some() {
            Arc::make_mut(self.0.get_or_insert_with(Default::default)).extend(objects);
        }
    }


    pub(crate) fn object(&self, n:u32) -> Option<&Object> { self.0.as_ref()?.get(&n) }

    pub(crate) fn number(&self, name:scandal_next_core::seam::Name<'_>) -> Option<u32> {
        self.0.as_ref()?.iter().find(|(_,o)| o.name == name.object && o.revision == name.revision).map(|(n,_)| *n)
    }

    pub(crate) fn same(&self, other:&Self) -> bool {
        match (&self.0,&other.0) { (Some(a),Some(b)) => Arc::ptr_eq(a,b), (None,None) => true, _ => false }
    }

}
