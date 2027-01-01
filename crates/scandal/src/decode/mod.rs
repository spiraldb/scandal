//! Synchronous resolution and decoding within one pinned description.
pub(crate) mod backing;
pub(crate) mod lists;
pub(crate) mod prepare;
pub(crate) mod scope;
use crate::condition::Dictionary;
use crate::kernel::RowSet;
use crate::plan::{ColumnPlan, Shape, Span};
use crate::seam::Bytes;
use scandal_core::work::{Charge, Slot};
use scope::{Address, Scope, Source};
use smallvec::SmallVec;
use std::borrow::Cow;
use std::ops::Range;
use std::sync::Arc;
use vortex_array::ArrayRef;
use vortex_error::VortexResult;
type Flags<'a> = dyn Fn(&Arc<ColumnPlan>, usize) -> Arc<ColumnPlan> + 'a;
type Read<'a> = dyn Fn(&Address) -> Option<VortexResult<Bytes>> + 'a;

use crate::fields::all_valid;
use crate::ledger::Kind;
use crate::plan::FieldOrdinal;
use crate::plan::{self, AnyCell, Cuts, Input, Inputs, Need, Piece, Plan, Step};
use std::cell::RefCell;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ChunkedArray, PrimitiveArray};
use vortex_array::dtype::DType;
use vortex_array::dtype::FieldMask;
use vortex_array::{Canonical, ExecutionCtx, IntoArray};
use vortex_error::{vortex_bail, vortex_ensure, vortex_err};
/// A cell that several pages use, and its value once one of them has made it.
pub(crate) type Shared = (Arc<dyn AnyCell>, Slot<plan::Value>);

// Only intern on a hit when pricing. A declined cold offer owns nothing.
fn reuse(
    cache: Option<(&Arc<crate::values::Store>, crate::values::Key)>,
    slot: impl FnOnce() -> Arc<Shared>,
) -> Option<Arc<Shared>> {
    let (store, key) = cache?;
    let value = store.get(&key)?;
    let slot = slot();
    let Ok(_) = slot.1.try_make(|| {
        crate::scan::profile::Event::store_hits.add(1);
        Ok::<_, std::convert::Infallible>(Some(value))
    });
    Some(slot)
}

/// A keyed conversion owns the cost of its reads. An indexed plan may
/// use a bound reader, so only its physical inputs travel between scans.
#[derive(Default)]
enum Reuse {
    #[default]
    Local,
    Indexed,
    Parsed {
        bytes: usize,
        trips: f64,
        cpu: u64,
    },
}

/// What a take can see. It collects the spans it lacks, and the take runs again when they are there.
pub(crate) struct Arrived<'a, W> {
    read: &'a Read<'a>,
    ctx: &'a ExecutionCtx,
    // Gather can keep a resolved cell across turns. The shared slot
    // owns that charge. Unshared opens last through the codec call.
    pub offers: Option<(
        &'a crate::reads::Reads<W>,
        (usize, usize),
        &'a crate::ledger::Ledger,
    )>,
    /// The entries selected by the codes, if the final page still uses them.
    pub dictionary: std::cell::Cell<Option<Arc<Dictionary>>>,
    pub probe: std::cell::Cell<Option<Arc<crate::ledger::Purchase>>>,
    pub storage: Option<&'a dyn Fn(usize) -> VortexResult<Charge>>,
    opened: RefCell<Vec<Charge>>,
    pub scope: &'a Scope<W>,
    pub(crate) cells: RefCell<Vec<Arc<Shared>>>,
    pub parsing: std::cell::Cell<Option<u32>>,
    resolving: RefCell<Vec<usize>>,
    pub missing: RefCell<Vec<Address>>,
    /// Of nodes that reach past the rows taken, so that a neighbour may need them.
    pub edges: RefCell<Vec<Address>>,
    pub edge_cells: RefCell<Vec<Arc<Shared>>>,
    /// What the nodes visited hold.
    pub held: RefCell<Vec<Arc<dyn AnyCell>>>,
}

/// A page of a column and the flags in whose coordinates it lives.
/// Splitting a page moves its origin in the flags, never the flags themselves.
#[derive(Clone)]
pub(crate) struct Page {
    pub values: Arc<ColumnPlan>,
    flags: Option<(Arc<ColumnPlan>, u64)>,
}

impl Page {
    pub fn new(plan: Arc<ColumnPlan>) -> Self {
        match plan.shape() {
            Shape::Validity { child, .. } => Self {
                values: child.clone(),
                flags: Some((plan, 0)),
            },
            _ => Self {
                values: plan,
                flags: None,
            },
        }
    }

    #[cfg(feature = "gather")]
    pub fn descend(&self, values: Arc<ColumnPlan>, start: u64) -> Self {
        match &self.flags {
            Some((p, offset)) => Self {
                values,
                flags: Some((p.clone(), offset + start)),
            },
            None => Self::new(values),
        }
    }

    #[cfg(feature = "gather")]
    pub fn guarded(&self) -> bool {
        self.flags.is_some()
    }

    #[cfg(feature = "gather")]
    pub fn independent(&self) -> bool {
        !self.guarded()
            && matches!(self.values.shape(), Shape::Leaf(_))
            && self.values.refinement().is_none()
    }
}

impl<'a, W> Arrived<'a, W> {
    pub fn new(read: &'a Read<'a>, ctx: &'a ExecutionCtx, scope: &'a Scope<W>) -> Self {
        Self {
            read,
            ctx,
            scope,
            offers: None,
            dictionary: Default::default(),
            probe: Default::default(),
            storage: None,
            opened: Default::default(),
            cells: Default::default(),
            parsing: Default::default(),
            resolving: Default::default(),
            missing: Default::default(),
            edges: Default::default(),
            edge_cells: Default::default(),
            held: Default::default(),
        }
    }

    pub fn hold<const R: bool>(&self, plan: &Plan<R>) {
        self.held.borrow_mut().extend(plan.held().iter().cloned())
    }

    fn bytes(&self, scope: &Scope<W>, addr: &Address) -> VortexResult<Option<Bytes>> {
        let span = addr.span;
        (self.read)(addr)
            .transpose()?
            .or_else(|| scope.lend(addr))
            .or_else(|| {
                self.held
                    .borrow()
                    .iter()
                    .find_map(|c| c.ready()?.downcast_ref::<plan::Retained>()?.lend(span))
                    .map(|b| Bytes::new(b, 0.))
                    .filter(|_| self.scope.bind(span) == *addr)
            })
            .map(Ok)
            .or_else(|| scope.extend(addr, self.read))
            .transpose()
    }

    // An indexed reader binds its own session and schema. Share only the
    // physical spans that it asks for, using the same keys as Cell::bytes.
    fn indexed_bytes(&self, scope: &Scope<W>, addr: &Address) -> VortexResult<Option<Input>> {
        if let (Source::Named(object, _), Some(store), Some(link)) =
            (&addr.source, &scope.store, &scope.link)
            && !object.revision.is_empty()
        {
            let key = (Arc::clone(object), crate::values::Recipe::bytes(addr.span));
            if let Some(hit) = store.get(&key) {
                crate::scan::profile::Event::store_hits.add(1);
                let data = hit
                    .downcast_ref::<vortex_buffer::ByteBuffer>()
                    .expect("indexed bytes");
                return Ok(Some(Input::Bytes(data.clone())));
            }
            let Some(bytes) = self.bytes(scope, addr)? else {
                return Ok(None);
            };
            let cost = link.estimate().cost_ns(bytes.len() as f64, bytes.1, 0, 0.);
            let input = bytes.input(true);
            if let Input::Bytes(data) = &input {
                store.insert(key, Arc::new(data.clone()), data.len(), cost, None);
            }
            return Ok(Some(input));
        }
        Ok(self.bytes(scope, addr)?.map(|b| b.input(false)))
    }

    fn inputs(
        &self,
        scope: &Scope<W>,
        needs: &[Need],
        args: &mut SmallVec<[Input; 2]>,
        reuse: &mut Reuse,
    ) -> VortexResult<bool> {
        let mut all = true;
        for need in needs {
            let input = match need {
                Need::Bytes(span) => {
                    let mut addr = scope.bind(*span);
                    addr.shared = !matches!(reuse, Reuse::Local);
                    match reuse {
                        Reuse::Local => self.bytes(scope, &addr)?.map(|b| b.input(false)),
                        Reuse::Indexed => self.indexed_bytes(scope, &addr)?,
                        Reuse::Parsed { bytes, trips, .. } => self.bytes(scope, &addr)?.map(|b| {
                            if b.1 > 0. {
                                *bytes += b.len();
                                *trips += b.1;
                            }
                            b.input(true)
                        }),
                    }
                    .or_else(|| {
                        self.missing.borrow_mut().push(addr);
                        None
                    })
                }
                Need::Value(cell) => self
                    .resolve(scope, cell, matches!(reuse, Reuse::Indexed))?
                    .map(Input::Value),
            };
            all &= input.is_some();
            args.extend(input);
        }
        Ok(all)
    }

    fn make(
        &self,
        scope: &Scope<W>,
        needs: &[Need],
        parse: impl Fn(&Inputs) -> VortexResult<Step<plan::Value>>,
    ) -> VortexResult<Option<plan::Value>> {
        let (mut args, mut more) = (SmallVec::new(), Cow::Borrowed(needs));
        while self.inputs(scope, &more, &mut args, &mut Reuse::Local)? {
            match parse(&Inputs(&args))? {
                Step::Ready(value, weight) => {
                    if let Some(bill) = self.storage
                        && weight != 0
                    {
                        // A codec can simply open a paid byte slice.
                        let borrowed = value.downcast_ref::<bytes::Bytes>().is_some_and(|b| {
                            args.iter().any(|a| {
                                matches!(a, Input::Bytes(src)
                                if src.as_ptr() == b.as_ptr() && b.len() <= src.len())
                            })
                        });
                        if !borrowed {
                            self.opened.borrow_mut().push(bill(weight)?);
                        }
                    }
                    return Ok(Some(value));
                }
                Step::More(next) if next.is_empty() => {
                    vortex_bail!("a parser asked for more and named nothing")
                }
                Step::More(next) => more = Cow::Owned(next),
            }
        }
        Ok(None)
    }

    pub fn value(&self, cell: &Arc<dyn AnyCell>) -> VortexResult<Option<plan::Value>> {
        self.resolve(self.scope, cell, false)
    }

    fn resolve(
        &self,
        scope: &Scope<W>,
        cell: &Arc<dyn AnyCell>,
        indexed: bool,
    ) -> VortexResult<Option<plan::Value>> {
        if let Some(value) = cell.ready() {
            return Ok(Some(value));
        }
        let (owner, shared) = match scope.find(cell) {
            Some(found) if self.storage.is_none() && cell.recipe().is_none() => found,
            // Another gather block may release its last reference before
            // our children finish using this layout.
            found => {
                let pair = found.unwrap_or_else(|| (scope, scope.intern(cell.clone())));
                self.cells.borrow_mut().push(pair.1.clone());
                pair
            }
        };
        if let Some(value) = shared.1.get() {
            return Ok(Some(value.clone()));
        }
        let key = Arc::as_ptr(cell).cast::<()>() as usize;
        vortex_ensure!(
            !self.resolving.borrow().contains(&key),
            "cyclic cell dependency"
        );
        self.resolving.borrow_mut().push(key);
        // Resolve prerequisites outside the maker lock. Even two concurrent
        // walks entering a cycle from opposite ends must be able to report it.
        let answer = (|| {
            let mut args = SmallVec::new();
            let cache = owner.store.as_ref().zip(owner.key(cell));
            let (inputs, is_index) = cell.requests();
            let mut needs = Cow::Borrowed(inputs);
            let mut reuse_inputs = if cell.recipe().is_some() {
                Reuse::Parsed {
                    bytes: 0,
                    trips: 0.,
                    cpu: 0,
                }
            } else if indexed || is_index {
                Reuse::Indexed
            } else {
                Reuse::Local
            };
            loop {
                let hit = || {
                    shared
                        .1
                        .get()
                        .cloned()
                        .or_else(|| reuse(cache.clone(), || shared.clone())?.1.get().cloned())
                };
                if let Some(value) = hit() {
                    return Ok(Some(value));
                }
                if !self.inputs(owner, &needs, &mut args, &mut reuse_inputs)? {
                    break;
                }
                if let Some(value) = hit() {
                    return Ok(Some(value));
                }
                let mut made = None;
                let start = matches!(reuse_inputs, Reuse::Parsed { .. }).then(|| (owner.clock)());
                self.parsing.set(needs.iter().find_map(|n| match n {
                    Need::Bytes(s) => Some(s.object),
                    Need::Value(child) => child.recipe().map(|(object, _)| object),
                }));
                let value = shared.1.try_make(|| {
                    match cell.parse_in(&Inputs(&args), Some(self.ctx.session()))? {
                        Step::Ready(value, weight) => {
                            made = Some(weight);
                            Ok(Some(value))
                        }
                        Step::More(next) => {
                            vortex_ensure!(
                                !next.is_empty(),
                                "a parser asked for more and named nothing"
                            );
                            needs = Cow::Owned(next);
                            Ok(None)
                        }
                    }
                })?;
                if let (Some(start), Reuse::Parsed { cpu, .. }) = (start, &mut reuse_inputs) {
                    *cpu = cpu.saturating_add((owner.clock)().saturating_sub(start));
                }
                if let Some(value) = value {
                    // The store budgets shared values. A gather worker may
                    // park for private buffers, never for a published slot.
                    if let Some(weight) = made
                        && let Reuse::Parsed { bytes, trips, cpu } = reuse_inputs
                        && let Some((store, key)) = cache
                        && let Some(link) = &owner.link
                    {
                        let estimate = link.estimate();
                        let remake = estimate.cost_ns(bytes as f64, trips, 0, cpu as f64);
                        let shared_wait =
                            (bytes == 0).then(|| link.gap(link.flying().saturating_add(1)));
                        store.insert(key, value.clone(), weight, remake, shared_wait);
                    }
                    return Ok(Some(value.clone()));
                }
                if is_index {
                    let Input::Value(file) = &args[1] else {
                        unreachable!()
                    };
                    self.hold(file.downcast_ref::<Arc<Plan>>().expect("index file"));
                }
            }
            Ok(None)
        })();
        self.resolving.borrow_mut().pop();
        answer
    }

    fn edge(
        &self,
        range: Range<u64>,
        rows: &RowSet,
        inputs: &[Need],
        whole: Option<&plan::Cell<ArrayRef>>,
    ) {
        let taken = rows.bounds().unwrap();
        if range.start < taken.start || range.end > taken.end {
            needs(
                inputs,
                self.scope,
                &mut *self.edges.borrow_mut(),
                &mut vec![],
            );
            // A list can discover this leaf only after its offsets land.
            // Keep the result alive across the handoff to the adjacent page.
            if let Some(cell) = whole {
                self.edge_cells
                    .borrow_mut()
                    .push(self.scope.intern(cell.erase()));
            }
        }
    }

    pub fn plan(
        &self,
        cell: &crate::plan::Cell<Arc<ColumnPlan>>,
    ) -> VortexResult<Option<Arc<ColumnPlan>>> {
        Ok(self
            .value(&cell.erase())?
            .map(|v| v.downcast_ref::<Arc<ColumnPlan>>().unwrap().clone()))
    }

    /// The column at a path below this one, or the flags of a struct. Child zones
    /// describe the child alone. Conditions add nulls from its parents separately.
    pub(crate) fn reach(
        &self,
        plan: &Arc<ColumnPlan>,
        path: &[FieldOrdinal],
        dtype: &DType,
        flags: &Flags<'_>,
        validity_only: bool,
        mut zones: Option<&mut Vec<(Kind, Arc<dyn AnyCell>)>>,
    ) -> VortexResult<Option<Arc<ColumnPlan>>> {
        self.hold(plan);
        if let Some(zones) = &mut zones {
            // A miss on a whole dictionary does not price a map that can
            // also split the stream into independently skippable pages.
            let stream = match plan.shape() {
                Shape::Validity { child, .. } => child,
                _ => plan,
            };
            for (kind, cell) in plan.zone_cells(path, true) {
                if zones.iter().any(|(_, c)| Arc::ptr_eq(c, &cell)) {
                    continue;
                }
                let kind = if kind == Kind::ColumnZones
                    && stream.refinement().is_some()
                    && !matches!(stream.shape(), Shape::Unopened(_))
                {
                    Kind::Refinement
                } else {
                    kind
                };
                zones.push((kind, cell));
            }
        }
        let inner = plan.dtype().is_struct();
        let descend = |p: &Arc<ColumnPlan>, path, zones| {
            self.reach(p, path, dtype, flags, validity_only, zones)
        };
        match plan.shape() {
            Shape::Unopened(cell) | Shape::Packed(cell)
                if inner || matches!(plan.shape(), Shape::Unopened(_)) =>
            {
                match self.plan(cell)? {
                    Some(finer) => descend(&plan.refined(finer)?, path, zones),
                    None => Ok(None),
                }
            }
            // A single part speaks of all the rows too.
            Shape::Concat { row_ends, .. } if row_ends.len() == 1 => {
                descend(&plan.get(0)?, path, zones)
            }
            Shape::Concat { row_ends, .. } if inner => {
                let parts = (0..row_ends.len())
                    .map(|i| descend(&plan.get(i)?, path, None))
                    .collect::<VortexResult<Vec<_>>>()?;
                parts
                    .into_iter()
                    .collect::<Option<_>>()
                    .map(|parts| ColumnPlan::concat(dtype.clone(), parts).map(Arc::new))
                    .transpose()
            }
            Shape::Validity { valid, .. } if inner && path.is_empty() => {
                self.reach(&flags(valid, 0), path, dtype, flags, false, None)
            }
            Shape::Validity { child, valid } if inner => {
                Ok(descend(child, path, zones)?
                    .map(|field| field.under(|| flags(valid, path.len()))))
            }
            // Keep the field's own validity, including below nullable structs.
            // Its value stream is unnecessary even when the flags have pages.
            Shape::Validity { child, valid } if validity_only => {
                let placeholder = ColumnPlan::resident(lists::unread(child.dtype(), child.rows()));
                Ok(Some(plan.with_validity(placeholder, valid.clone())))
            }
            Shape::Struct { .. } => match path.split_first() {
                Some((field, rest)) => descend(&plan.field(field.0)?, rest, zones),
                None => Ok(Some(all_valid(plan.rows()))),
            },
            _ => Ok(Some(plan.clone())),
        }
    }

    /// The selected rows of a column. None if an input is missing.
    pub(crate) fn chunk(
        &self,
        plan: &Arc<ColumnPlan>,
        base: u64,
        rows: &RowSet,
        wanted: &lists::Wanted<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        if !rows.overlaps_range(base..base + plan.rows()) {
            return Ok(Some(lists::empty(plan.dtype())));
        }
        let mut parts = SmallVec::new();
        let mut all = self.parts(plan, base, rows, &mut parts)?;
        let mut arrays = SmallVec::<[_; 1]>::new();
        for run in parts.chunk_by(|(_, a), (_, b)| alike(a, b)) {
            match self.run(run, rows, wanted, ctx, all)? {
                Some(array) => arrays.push(array),
                None => all = false,
            }
        }
        if !all || arrays.len() == 1 {
            return Ok(if all { arrays.pop() } else { None });
        }
        Ok(Some(
            ChunkedArray::try_new(arrays.into_vec(), plan.dtype().clone())?.into_array(),
        ))
    }

    pub(crate) fn flags(
        &self,
        page: &Page,
        rows: &RowSet,
        visible: Option<&RowSet>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let Some((parent, offset)) = &page.flags else {
            return Ok(None);
        };
        let Shape::Validity { valid, .. } = parent.shape() else {
            unreachable!()
        };
        self.hold(parent);
        let visible = visible.map(|r| r.shifted_forward(*offset)).transpose()?;
        let mut whole: lists::Wanted = vec![FieldMask::All].into();
        whole.visible = visible.as_ref();
        self.chunk(valid, 0, &rows.shifted_forward(*offset)?, &whole, ctx)
    }

    /// Select visible rows before crossing into a child domain. The flags
    /// can span several independently scheduled gather pages. A physical
    /// child under a nullable struct needs placeholders of its original type.
    pub(crate) fn page(
        &self,
        page: &Page,
        rows: &RowSet,
        wanted: &lists::Wanted<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let child = &page.values;
        let Some((parent, _)) = &page.flags else {
            return self.chunk(child, 0, rows, wanted, ctx);
        };
        let flags = self.flags(page, rows, wanted.visible, ctx)?;
        // Keep physical parent positions until an offset or code changes
        // domains. A missing mask permits input discovery but no dereference.
        let local;
        let mut guarded;
        let mut demand = wanted;
        if !matches!(child.shape(), Shape::Leaf(_)) {
            local = match &flags {
                Some(flags) => {
                    let mask = flags
                        .clone()
                        .execute::<BoolArray>(ctx)?
                        .to_mask_fill_null_false(ctx)?;
                    let live = rows.try_intersect_by_rank(&mask)?;
                    if live.is_empty() {
                        return Ok(Some(lists::unread(parent.dtype(), rows.len())));
                    }
                    match wanted.visible {
                        Some(outer) => live.intersect(outer),
                        None => live,
                    }
                }
                None => RowSet::empty(),
            };
            guarded = wanted.clone();
            guarded.visible = Some(&local);
            demand = &guarded;
        }
        let array = self.chunk(child, 0, rows, demand, ctx)?;
        match array.zip(flags) {
            Some((a, f)) if parent.dtype() != child.dtype() => {
                ColumnPlan::mask(a, f, ctx).map(Some)
            }
            pair => Ok(pair.map(|(a, _)| a)),
        }
    }

    /// The nodes that hold the selected rows, with their first rows. False if a layout is missing.
    fn parts(
        &self,
        plan: &Arc<ColumnPlan>,
        base: u64,
        rows: &RowSet,
        out: &mut SmallVec<[(u64, Arc<ColumnPlan>); 1]>,
    ) -> VortexResult<bool> {
        match plan.shape() {
            Shape::Packed(cell) | Shape::Unopened(cell) => {
                self.edge(
                    base..base + plan.rows(),
                    rows,
                    &[Need::Value(cell.erase())],
                    None,
                );
                match self.plan(cell)? {
                    Some(plan) => {
                        // A deferred description can bring a retained tail that
                        // also covers the selected pages.
                        self.hold(&plan);
                        self.parts(&plan, base, rows, out)
                    }
                    None => Ok(false),
                }
            }
            Shape::Concat { row_ends, .. } => {
                let mut all = true;
                for (i, start) in selected_children(row_ends, base, rows) {
                    all &= self.parts(&plan.get(i)?, start, rows, out)?
                }
                Ok(all)
            }
            _ => {
                out.push((base, plan.clone()));
                Ok(true)
            }
        }
    }

    /// One codec call for consecutive leaves, so what follows does not have to join their values.
    fn run(
        &self,
        run: &[(u64, Arc<ColumnPlan>)],
        rows: &RowSet,
        wanted: &lists::Wanted<'_>,
        ctx: &mut ExecutionCtx,
        ready: bool,
    ) -> VortexResult<Option<ArrayRef>> {
        let (base, plan) = &run[0];
        Ok(match plan.shape() {
            Shape::Dict { codes, values } => {
                let entries = self.value(&values.entries().erase())?;
                let encoded;
                let demand = if wanted.histogram.is_some() && !wanted.prefer_encoded {
                    encoded = lists::Wanted {
                        prefer_encoded: true,
                        ..wanted.clone()
                    };
                    &encoded
                } else {
                    wanted
                };
                let codes = if matches!(codes.shape(), Shape::Leaf(_)) {
                    let codes: SmallVec<[_; 1]> = run
                        .iter()
                        .map(|(base, plan)| {
                            (
                                *base,
                                match plan.shape() {
                                    Shape::Dict { codes, .. } => codes.clone(),
                                    _ => unreachable!(),
                                },
                            )
                        })
                        .collect();
                    self.run(&codes, rows, demand, ctx, ready && entries.is_some())?
                } else {
                    self.chunk(codes, *base, rows, demand, ctx)?
                };
                let Some((mut codes, entries)) = codes.zip(entries) else {
                    return Ok(None);
                };
                let dict = entries.downcast::<Dictionary>().unwrap();
                // Keep codes in the physical child type. Only visible
                // codes can be used as placeholders under a null.
                if let Some(active) = wanted.visible {
                    let (end, last) = run.last().unwrap();
                    let selected = rows.intersect(&RowSet::from_range(*base..end + last.rows()));
                    let mask = selected.subset_positional_mask(&selected.intersect(active));
                    let Some(first) = mask.first() else {
                        return Ok(Some(lists::unread(plan.dtype(), codes.len() as u64)));
                    };
                    if !mask.all_true() {
                        let indices = mask
                            .iter()
                            .enumerate()
                            .map(|(i, ok)| if ok { i as u64 } else { first as u64 });
                        codes = codes.take(PrimitiveArray::from_iter(indices).into_array())?;
                    }
                }
                let selected = dict.bind_for_page(
                    codes,
                    wanted.histogram,
                    wanted.prefer_encoded && wanted.histogram.is_none(),
                    ctx,
                )?;
                self.dictionary.set(Some(dict));
                Some(selected)
            }
            Shape::Validity { .. } => {
                let span = RowSet::from_range(*base..*base + plan.rows());
                let local = |set: &RowSet| set.intersect(&span).shifted_back(*base);
                let outer = wanted.visible.map(local);
                let mut demand = wanted.clone();
                demand.visible = outer.as_ref();
                self.page(&Page::new(plan.clone()), &local(rows), &demand, ctx)?
            }
            Shape::Leaf(first) => {
                let (mut pieces, mut anywhere, mut count) = (SmallVec::<[_; 1]>::new(), true, 0);
                for (base, plan) in run {
                    let Shape::Leaf(leaf) = plan.shape() else {
                        unreachable!("alike")
                    };
                    let whole = leaf.codec().array_cell();
                    self.edge(*base..*base + plan.rows(), rows, leaf.inputs(), whole);
                    // Gather missing prerequisites together, but don't inflate
                    // pages that cannot contribute to a result this turn.
                    if !ready && whole.is_none() {
                        self.inputs(
                            self.scope,
                            leaf.inputs(),
                            &mut SmallVec::new(),
                            &mut Reuse::Local,
                        )?;
                        continue;
                    }
                    let opened = match whole {
                        Some(cell) => self.value(&cell.erase())?,
                        None => self.make(self.scope, leaf.inputs(), |args| leaf.open(args))?,
                    };
                    let Some(opened) = opened else { continue };
                    let mut span = *base..*base + plan.rows();
                    if leaf.cuts(Some(&opened)) == Cuts::Anywhere {
                        let b = rows.bounds().unwrap();
                        span = span.start.max(b.start)..span.end.min(b.end);
                    } else {
                        anywhere = false
                    }
                    let mask = rows
                        .intersect(&RowSet::from_range(span.clone()))
                        .shifted_back(*base);
                    count += mask.len() as usize;
                    pieces.push(Piece {
                        opened,
                        rows: span.start - base..span.end - base,
                        mask,
                    });
                }
                if pieces.len() < run.len() {
                    return Ok(None);
                }
                #[cfg(feature = "counters")]
                crate::counters::codec();
                let array = first.codec().decode_erased_with_preference(
                    &pieces,
                    wanted.prefer_encoded,
                    ctx,
                )?;
                vortex_ensure!(
                    array.dtype() == plan.dtype() && array.len() == count,
                    "invalid decoded page"
                );
                Some(
                    if anywhere || wanted.validity_only || wanted.prefer_encoded {
                        array
                    } else {
                        array.execute::<Canonical>(ctx)?.into_array()
                    },
                )
            }
            Shape::List { .. } => self.lists(plan, *base, rows, wanted, ctx)?,
            Shape::Struct { .. } => self.fields(plan, *base, rows, wanted, ctx)?,
            _ => unreachable!("column parts"),
        })
    }
}

/// Walk neighbours directly. On a hole seek to the next selected
/// position, even if a fixed-width column has a child per record.
fn selected_children<'a>(
    ends: &'a [u64],
    base: u64,
    rows: &'a RowSet,
) -> impl Iterator<Item = (usize, u64)> + 'a {
    let mut i = 0;
    let mut start = base;
    std::iter::from_fn(move || {
        let end = base + *ends.get(i)?;
        if !rows.overlaps_range(start..end) {
            let next = rows.first_at_or_after(end)?;
            i += ends[i..].partition_point(|&e| base + e <= next);
            if i == ends.len() {
                return None;
            }
            start = base + ends[i - 1];
        }
        let child = (i, start);
        start = base + ends[i];
        i += 1;
        Some(child)
    })
}

/// Whether one codec call can decode both, with the same entries.
fn alike(a: &Arc<ColumnPlan>, b: &Arc<ColumnPlan>) -> bool {
    match (a.shape(), b.shape()) {
        (Shape::Leaf(a), Shape::Leaf(b)) => Arc::ptr_eq(a.codec(), b.codec()),
        (
            Shape::Dict {
                codes: a,
                values: x,
            },
            Shape::Dict {
                codes: b,
                values: y,
            },
        ) => {
            matches!(a.shape(), Shape::Leaf(_))
                && alike(a, b)
                && Arc::ptr_eq(&x.entries().erase(), &y.entries().erase())
        }
        _ => false,
    }
}

pub(crate) fn needs<W>(
    inputs: &[Need],
    scope: &Scope<W>,
    spans: &mut (impl Extend<Address> + AsMut<[Address]>),
    cells: &mut (impl Extend<Arc<dyn AnyCell>> + AsRef<[Arc<dyn AnyCell>]>),
) {
    for input in inputs {
        match input {
            Need::Bytes(span) => spans.extend([scope.bind(*span)]),
            Need::Value(cell)
                if let Err(owner) = scope.available(cell)
                    && !cells.as_ref().iter().any(|c| Arc::ptr_eq(c, cell)) =>
            {
                cells.extend([cell.clone()]);
                let before = spans.as_mut().len();
                needs(cell.inputs(), owner, spans, cells);
                if cell.recipe().is_some() {
                    for addr in &mut spans.as_mut()[before..] {
                        addr.shared = true;
                    }
                }
            }
            Need::Value(_) => (),
        }
    }
}

/// The nodes under a page, in the coordinates of the column. A lazy child is visited here only, and
/// the later decode uses the same description.
pub(crate) fn page_inputs<W>(
    plan: &Arc<ColumnPlan>,
    rows: &RowSet,
    scope: &Scope<W>,
    spans: &mut Vec<Address>,
    shared: &mut Vec<Address>,
    cells: &mut Vec<Arc<dyn AnyCell>>,
) -> VortexResult<Arc<ColumnPlan>> {
    let own = |cell: Arc<dyn AnyCell>, spans: &mut Vec<Address>, cells: &mut Vec<_>| {
        needs(&[Need::Value(cell)], scope, spans, cells)
    };
    match plan.shape() {
        Shape::Concat { row_ends, .. } => {
            let mut parts = vec![];
            for (i, start) in selected_children(row_ends, 0, rows) {
                let local = if row_ends[i] - start == 1 {
                    RowSet::from_range(0..1)
                } else {
                    rows.intersect(&RowSet::from_range(start..row_ends[i]))
                        .shifted_back(start)
                };
                let child = page_inputs(&plan.get(i)?, &local, scope, spans, shared, cells)?;
                parts.push((i, child));
            }
            return ColumnPlan::lazy(plan.dtype().clone(), row_ends.clone(), move |i| {
                let j = parts
                    .binary_search_by_key(&i, |p| p.0)
                    .expect("selection only shrinks");
                Ok(parts[j].1.clone())
            })
            .map(Arc::new);
        }
        Shape::Dict { codes, values } => {
            let selected = page_inputs(codes, rows, scope, spans, shared, cells)?;
            own(values.entries().erase(), shared, cells);
            if !Arc::ptr_eq(codes, &selected) {
                return ColumnPlan::dict(selected, values.clone()).map(Arc::new);
            }
        }
        Shape::Validity { child, valid } => {
            return Ok(plan.with_validity(
                page_inputs(child, rows, scope, spans, shared, cells)?,
                page_inputs(valid, rows, scope, spans, shared, cells)?,
            ));
        }
        Shape::Leaf(leaf) => match leaf.codec().array_cell() {
            Some(cell) => own(cell.erase(), spans, cells),
            None => needs(leaf.inputs(), scope, spans, cells),
        },
        Shape::Packed(cell) | Shape::Unopened(cell) => own(cell.erase(), spans, cells),
        // The elements are known when the offsets are here.
        Shape::List {
            offsets,
            elements,
            sizes,
        } => {
            let at = if sizes.is_some() {
                rows.clone()
            } else {
                scandal_list::boundaries(rows).map_err(|e| vortex_err!("offsets: {e:?}"))?
            };
            let offsets = page_inputs(offsets, &at, scope, spans, shared, cells)?;
            let sizes = sizes
                .as_ref()
                .map(|s| page_inputs(s, rows, scope, spans, shared, cells))
                .transpose()?;
            return ColumnPlan::list(plan.dtype().clone(), offsets, elements.clone(), sizes)
                .map(Arc::new);
        }
        _ => vortex_bail!("unsupported scan input: {plan:?} in a page"),
    }
    Ok(plan.clone())
}

#[test]
fn sparse_children_match_a_linear_walk() {
    let ends = [0, 1, 1, 2, 5, 5, 6, 7, 9, 9];
    let base = 3;
    for bits in 0..1_u64 << 13 {
        let selected: Vec<_> = (0..13).filter(|i| bits & (1 << i) != 0).collect();
        let expected: Vec<_> = ends
            .iter()
            .enumerate()
            .filter_map(|(i, &end)| {
                let start = base + if i == 0 { 0 } else { ends[i - 1] };
                selected
                    .iter()
                    .any(|row| (start..base + end).contains(row))
                    .then_some((i, start))
            })
            .collect();
        let rows = RowSet::from_indices(selected).unwrap();
        assert_eq!(
            selected_children(&ends, base, &rows).collect::<Vec<_>>(),
            expected
        );
    }
}
