//! Writes down what a scan is made of: docs/next/duel-record.md. One thread opens and decodes each unit through
//! the format's own codecs, with no engine.
//!
//! Every time is the lesser of two runs.
use hashbrown::{HashMap, hash_map::Entry};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use datafusion::common::{DataFusionError, Result};
use datafusion::physical_expr::PhysicalExpr;
use scandal::compile::ScanMasks;
use scandal::kernel::group_by::{
    GroupScratch, PartialMerger, eval_grouped_partials, group_by_field_names,
};
use scandal::kernel::{AccumulatorSet, eval_codes_mask, project::execute_projected_array};
use scandal::plan::{AggRequest, Emit, FieldOrdinal};
use scandal_next::condition::{Advice, Condition, Conditions, ZoneTable};
use scandal_next::fields::Path;
use scandal_next::plan::{
    AnyCell, ColumnPlan, Cuts, Evidence, Input, Inputs, Leaf, Need, Opened, Piece, Plan, Shape,
    Step, Value,
};
use scandal_next::scan::{Engine, Wanted};
use scandal_next_datafusion::{Files, NextExec};
use vortex_array::arrays::{DictArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{Field, FieldMask};
use vortex_array::expr::BoundExpression;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::ArrayExprExt;
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::advice::Tip;
use crate::cases::{Case, OUT};

/// CPU of the new core for each visit to its locks beyond the first engine's, over the cases with many at one
/// worker (docs/next/duel/real.md). It is not measured here, and not a cost of the lock itself.
const CORE_VISIT_NS: u64 = 10_000;
/// The longest stretch of rows.
const STRETCH: u64 = 8192;
/// Every so many stretches the fixed costs are measured again, and the least is taken.
const PROBE: usize = 16;

fn timed<T>(mut run: impl FnMut() -> VortexResult<T>) -> VortexResult<(T, u64)> {
    let mut best = u64::MAX;
    for _ in 0..2 {
        let from = Instant::now();
        let value = run()?;
        best = best.min(from.elapsed().as_nanos() as u64);
        if best > 50_000_000 {
            return Ok((value, best));
        }
        std::hint::black_box(&value);
    }
    let from = Instant::now();
    let value = run()?;
    Ok((value, best.min(from.elapsed().as_nanos() as u64)))
}

/// One thing that is read, opened or decoded once.
struct Unit {
    column: String,
    kind: &'static str,
    span: Option<(u32, u64, u64)>,
    rows: Range<u64>,
    open_ns: u64,
    bytes: usize,
    cut: Cuts,
    needs: Vec<usize>,
}

#[expect(
    clippy::type_complexity,
    reason = "Keep the fixture and its expected values together."
)]
struct Reader<'a> {
    files: &'a Files,
    session: VortexSession,
    units: Vec<Unit>,
    /// By address, which stays theirs because the owner is kept.
    cells: HashMap<*const (), (Arc<dyn AnyCell>, Value, Option<usize>)>,
    values: HashMap<*const ColumnPlan, (Arc<ColumnPlan>, ArrayRef, Vec<usize>)>,
    /// With a filter, a finer plan is worth its reads.
    refine: bool,
}

/// Rows of one column that lie in one leaf, below whatever wraps it.
#[derive(Clone)]
struct Seg {
    rows: Range<u64>,
    node: Node,
    units: Vec<usize>,
    cuts: Cuts,
}

#[derive(Clone)]
enum Node {
    Leaf {
        start: u64,
        leaf: Leaf,
        opened: Opened,
    },
    Dict {
        codes: Box<Node>,
        values: ArrayRef,
    },
    Valid {
        child: Box<Node>,
        valid: Box<Node>,
    },
}

/// A zone table and the rows it is about.
struct Facts {
    field: usize,
    rows: Range<u64>,
    table: Arc<ZoneTable>,
    unit: Option<usize>,
}

struct Group {
    start: u64,
    plan: Arc<Plan>,
}

impl Reader<'_> {
    fn ctx(&self) -> ExecutionCtx {
        ExecutionCtx::new(self.session.clone())
    }

    fn unit(
        &mut self,
        column: &str,
        kind: &'static str,
        rows: &Range<u64>,
        span: Option<(u32, u64, u64)>,
    ) -> usize {
        self.units.push(Unit {
            column: column.into(),
            kind,
            span,
            rows: rows.clone(),
            open_ns: 0,
            bytes: 0,
            cut: Cuts::Whole,
            needs: vec![],
        });
        self.units.len() - 1
    }

    /// Reads and resolves until `open` has all it asks for, and writes the unit.
    fn resolve<T>(
        &mut self,
        column: &str,
        kind: &'static str,
        rows: &Range<u64>,
        first: &[Need],
        mut open: impl FnMut(&Inputs) -> VortexResult<Step<T>>,
    ) -> VortexResult<(T, usize)> {
        let unit = self.unit(column, kind, rows, None);
        let (mut inputs, mut spans, mut wave, mut spent) = (vec![], vec![], first.to_vec(), 0);
        loop {
            for need in &wave {
                match need {
                    Need::Bytes(span) => {
                        inputs.push(Input::Bytes(self.files.read_blocking(*span)?));
                        spans.push((span.object, span.offset, u64::from(span.len)));
                    }
                    Need::Value(cell) => {
                        let (value, needs) = self.cell(
                            column,
                            if kind == "zone" { "zone" } else { "meta" },
                            rows,
                            cell,
                        )?;
                        inputs.push(Input::Value(value));
                        self.units[unit].needs.extend(needs);
                    }
                }
            }
            let from = Instant::now();
            let step = open(&Inputs(&inputs))?;
            let once = from.elapsed().as_nanos() as u64;
            match step {
                Step::More(more) => {
                    wave = more;
                    spent += once
                }
                Step::Ready(..) => {
                    drop(step);
                    let (step, ns) = timed(|| open(&Inputs(&inputs)))?;
                    let Step::Ready(value, weight) = step else {
                        vortex_bail!("it asked for more the second time")
                    };
                    // One read for neighbours, and a unit of its own for every other span.
                    spans.sort_unstable();
                    let mut joined: Vec<(u32, u64, u64)> = vec![];
                    for (object, offset, len) in spans {
                        match joined.last_mut() {
                            Some(last) if last.0 == object && last.1 + last.2 == offset => {
                                last.2 += len
                            }
                            _ => joined.push((object, offset, len)),
                        }
                    }
                    let mut joined = joined.into_iter();
                    self.units[unit].span = joined.next();
                    for span in joined {
                        let other = self.unit(column, kind, rows, Some(span));
                        self.units[unit].needs.push(other);
                    }
                    (self.units[unit].open_ns, self.units[unit].bytes) = (spent + ns, weight);
                    return Ok((value, unit));
                }
            }
        }
    }

    fn cell(
        &mut self,
        column: &str,
        kind: &'static str,
        rows: &Range<u64>,
        cell: &Arc<dyn AnyCell>,
    ) -> VortexResult<(Value, Option<usize>)> {
        if let Some(value) = cell.ready() {
            return Ok((value, None));
        }
        let key = Arc::as_ptr(cell) as *const ();
        if let Some((_, value, unit)) = self.cells.get(&key) {
            return Ok((Arc::clone(value), *unit));
        }
        let session = self.session.clone();
        let (value, unit) = self.resolve(column, kind, rows, cell.inputs(), |inputs| {
            cell.parse_in(inputs, Some(&session))
        })?;
        self.cells
            .insert(key, (Arc::clone(cell), Arc::clone(&value), Some(unit)));
        Ok((value, Some(unit)))
    }

    /// The structs of rows, in order, at dense row numbers.
    fn groups(
        &mut self,
        plan: &Arc<Plan>,
        wanted: &[(usize, String)],
        at: &mut u64,
        facts: &mut Vec<Facts>,
        out: &mut Vec<Group>,
    ) -> VortexResult<()> {
        if let Shape::Unopened(cell) = plan.shape() {
            let (value, _) = self.cell("", "meta", &(*at..*at), &cell.erase())?;
            let next = Arc::clone(
                value
                    .downcast_ref::<Arc<Plan>>()
                    .ok_or_else(|| vortex_err!("not a plan"))?,
            );
            return self.groups(&next, wanted, at, facts, out);
        }
        if plan.is_dense() || matches!(plan.shape(), Shape::Struct { .. }) {
            let rows = *at..*at + plan.rows();
            for (i, (field, name)) in wanted.iter().enumerate() {
                self.facts(
                    name,
                    i,
                    plan.evidence(),
                    &[FieldOrdinal(*field)],
                    &rows,
                    facts,
                )?;
            }
        }
        match plan.shape() {
            Shape::Concat { row_ends, .. } => {
                for i in 0..row_ends.len() {
                    self.groups(&plan.get(i)?, wanted, at, facts, out)?
                }
            }
            Shape::Struct { .. } => {
                out.push(Group {
                    start: *at,
                    plan: Arc::clone(plan),
                });
                *at += plan.rows()
            }
            _ => vortex_bail!("rows with deletes are not recorded"),
        }
        Ok(())
    }

    fn facts(
        &mut self,
        name: &str,
        field: usize,
        evidence: &[Evidence],
        path: &[FieldOrdinal],
        rows: &Range<u64>,
        out: &mut Vec<Facts>,
    ) -> VortexResult<()> {
        for kind in evidence {
            let cell = match kind {
                Evidence::Zones(get) => get(path),
                Evidence::Membership(get) => get(path),
                _ => None,
            };
            let Some(cell) = cell else { continue };
            // A catalog of statistics that nobody has filled in has nothing to say.
            let Ok((value, unit)) = self.cell(name, "zone", rows, &cell.erase()) else {
                continue;
            };
            let table = value
                .downcast::<ZoneTable>()
                .map_err(|_| vortex_err!("not zones"))?;
            out.push(Facts {
                field,
                rows: rows.clone(),
                table,
                unit,
            });
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Keep the inputs to a single turn explicit."
    )]
    fn segs(
        &mut self,
        name: &str,
        field: usize,
        plan: &Arc<ColumnPlan>,
        rows: Range<u64>,
        zones: bool,
        facts: &mut Vec<Facts>,
        needs: &[usize],
    ) -> VortexResult<Vec<Seg>> {
        if zones {
            self.facts(name, field, plan.evidence(), &[], &rows, facts)?
        }
        let finer = plan
            .refinement()
            .filter(|_| self.refine || matches!(plan.shape(), Shape::Unopened(_)))
            .map(|cell| cell.erase());
        if let Some(cell) = finer {
            let (value, unit) = self.cell(name, "meta", &rows, &cell)?;
            let next = Arc::clone(
                value
                    .downcast_ref::<Arc<ColumnPlan>>()
                    .ok_or_else(|| vortex_err!("not a column"))?,
            );
            let needs: Vec<_> = needs.iter().copied().chain(unit).collect();
            return self.segs(name, field, &next, rows, zones, facts, &needs);
        }
        Ok(match plan.shape() {
            Shape::Packed(cell) => {
                let (value, unit) = self.cell(name, "page", &rows, &cell.erase())?;
                let next = Arc::clone(
                    value
                        .downcast_ref::<Arc<ColumnPlan>>()
                        .ok_or_else(|| vortex_err!("not a column"))?,
                );
                let needs: Vec<_> = needs.iter().copied().chain(unit).collect();
                self.segs(name, field, &next, rows, zones, facts, &needs)?
            }
            Shape::Concat { row_ends, .. } => {
                let (mut out, mut from) = (vec![], 0);
                for (i, &end) in row_ends.iter().enumerate() {
                    if end > from {
                        out.extend(self.segs(
                            name,
                            field,
                            &plan.get(i)?,
                            rows.start + from..rows.start + end,
                            zones,
                            facts,
                            needs,
                        )?)
                    }
                    from = end;
                }
                out
            }
            Shape::Leaf(leaf) => {
                let kind = if name.is_empty() { "dict" } else { "page" };
                let (opened, unit) =
                    self.resolve(name, kind, &rows, leaf.inputs(), |inputs| leaf.open(inputs))?;
                let cuts = leaf.cuts(Some(&opened));
                self.units[unit].cut = cuts.clone();
                self.units[unit].needs.extend(needs);
                vec![Seg {
                    rows: rows.clone(),
                    node: Node::Leaf {
                        start: rows.start,
                        leaf: leaf.clone(),
                        opened,
                    },
                    units: vec![unit],
                    cuts,
                }]
            }
            Shape::Dict { codes, values } => {
                let (values, used) = self.values(name, values, &rows)?;
                let mut out = self.segs(name, field, codes, rows, false, facts, needs)?;
                for seg in &mut out {
                    let codes = Box::new(seg.node.clone());
                    seg.node = Node::Dict {
                        codes,
                        values: values.clone(),
                    };
                    let first = seg.units[0];
                    for unit in &used {
                        if !self.units[first].needs.contains(unit) {
                            self.units[first].needs.push(*unit)
                        }
                    }
                }
                out
            }
            Shape::Validity { child, valid } => {
                let (left, right) = (
                    self.segs(name, field, child, rows.clone(), false, facts, needs)?,
                    self.segs(name, field, valid, rows, false, facts, needs)?,
                );
                let mut out = vec![];
                for l in &left {
                    for r in right
                        .iter()
                        .filter(|r| r.rows.start < l.rows.end && l.rows.start < r.rows.end)
                    {
                        let whole = [&l.cuts, &r.cuts]
                            .into_iter()
                            .find(|c| matches!(c, Cuts::Whole | Cuts::Unknown))
                            .unwrap_or(&l.cuts)
                            .clone();
                        out.push(Seg {
                            rows: l.rows.start.max(r.rows.start)..l.rows.end.min(r.rows.end),
                            cuts: whole,
                            node: Node::Valid {
                                child: Box::new(l.node.clone()),
                                valid: Box::new(r.node.clone()),
                            },
                            units: l.units.iter().chain(&r.units).copied().collect(),
                        });
                    }
                }
                out
            }
            _ => vortex_bail!("a column of this shape is not recorded"),
        })
    }

    /// The entries of a dictionary, decoded whole, which its unit counts as opening.
    fn values(
        &mut self,
        name: &str,
        plan: &Arc<ColumnPlan>,
        rows: &Range<u64>,
    ) -> VortexResult<(ArrayRef, Vec<usize>)> {
        let key = Arc::as_ptr(plan);
        if let Some((_, array, units)) = self.values.get(&key) {
            return Ok((array.clone(), units.clone()));
        }
        let from = self.units.len();
        let segs = self.segs("", 0, plan, 0..plan.rows(), false, &mut vec![], &[])?;
        let mut ctx = self.ctx();
        let mut arrays = vec![];
        for seg in &segs {
            // Entries of a dictionary that nobody counted before it was opened.
            if plan.rows() == u64::MAX
                && let Node::Leaf { opened, .. } = &seg.node
            {
                arrays.push(
                    opened
                        .downcast_ref::<ArrayRef>()
                        .ok_or_else(|| vortex_err!("entries of unknown number"))?
                        .clone(),
                );
                continue;
            }
            let (array, ns) = timed(|| {
                Ok(seg
                    .node
                    .decode(&seg.rows, None, &mut ctx)?
                    .execute::<Canonical>(&mut ctx)?
                    .into_array())
            })?;
            self.units[seg.units[0]].open_ns += ns;
            self.units[seg.units[0]].bytes += array.nbytes() as usize;
            arrays.push(array);
        }
        for unit in &mut self.units[from..] {
            (unit.column, unit.rows, unit.kind) = (name.into(), rows.clone(), "dict")
        }
        let array = if arrays.len() == 1 {
            arrays.remove(0)
        } else {
            vortex_array::arrays::ChunkedArray::try_new(arrays, plan.dtype().clone())?.into_array()
        };
        let units: Vec<_> = segs.iter().flat_map(|seg| seg.units.clone()).collect();
        self.values
            .insert(key, (Arc::clone(plan), array.clone(), units.clone()));
        Ok((array, units))
    }
}

impl Node {
    /// The rows of the table, or those of them that `mask` keeps.
    fn decode(
        &self,
        rows: &Range<u64>,
        mask: Option<&Mask>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        Ok(match self {
            Self::Leaf {
                start,
                leaf,
                opened,
            } => {
                let mask = mask
                    .cloned()
                    .unwrap_or_else(|| Mask::new_true((rows.end - rows.start) as usize));
                leaf.codec().decode_erased(
                    &[Piece {
                        opened: Arc::clone(opened),
                        rows: rows.start - start..rows.end - start,
                        mask,
                    }],
                    ctx,
                )?
            }
            Self::Dict { codes, values } => {
                let codes = codes.decode(rows, mask, ctx)?;
                DictArray::try_new(codes, values.clone())?.into_array()
            }
            Self::Valid { child, valid } => {
                let (child, valid) = (
                    child.decode(rows, mask, ctx)?,
                    valid.decode(rows, mask, ctx)?,
                );
                child.mask(valid)?
            }
        })
    }
}

/// One column of the scan.
struct Column {
    name: String,
    call: u64,
    segs: Vec<Seg>,
    zones: Vec<usize>,
    at: usize,
    whole: Option<(usize, Option<usize>, ArrayRef, u64)>,
}

impl Column {
    /// The segment that holds the stretch.
    fn seek(&mut self, rows: &Range<u64>) -> usize {
        while self.segs[self.at].rows.end <= rows.start {
            self.at += 1
        }
        self.at
    }

    /// What it costs to decode one row, and so to ask at all. Unknown for a unit that is decoded whole.
    fn probe(&mut self, rows: &Range<u64>, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let at = self.seek(rows);
        let seg = &self.segs[at];
        if matches!(seg.cuts, Cuts::Whole | Cuts::Unknown) {
            return Ok(());
        }
        self.call = self.call.min(
            timed(|| {
                canonical(
                    seg.node.decode(&(rows.start..rows.start + 1), None, ctx)?,
                    ctx,
                )
            })?
            .1,
        );
        Ok(())
    }

    /// The values and the time of decoding them. A unit that can't be cut is decoded once, and each stretch has
    /// its share by rows.
    fn decode(
        &mut self,
        rows: &Range<u64>,
        keep: Option<&Marks>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<(ArrayRef, u64)> {
        let at = self.seek(rows);
        let seg = &self.segs[at];
        if !matches!(seg.cuts, Cuts::Whole | Cuts::Unknown) {
            let mask = keep.map(|keep| keep.mask(rows));
            return timed(|| canonical(seg.node.decode(rows, mask.as_ref(), ctx)?, ctx));
        }
        let marks = keep.map(|_| 1);
        if self
            .whole
            .as_ref()
            .is_none_or(|(known, kept, ..)| *known != at || *kept != marks)
        {
            let mask = keep.map(|keep| keep.mask(&seg.rows));
            let (array, ns) =
                timed(|| canonical(seg.node.decode(&seg.rows, mask.as_ref(), ctx)?, ctx))?;
            self.whole = Some((at, marks, array, ns));
        }
        let (_, _, array, ns) = self.whole.as_ref().unwrap();
        let (from, to, all) = match keep {
            None => (
                rows.start - seg.rows.start,
                rows.end - seg.rows.start,
                seg.rows.end - seg.rows.start,
            ),
            Some(keep) => (
                keep.count(&(seg.rows.start..rows.start)),
                keep.count(&(seg.rows.start..rows.end)),
                keep.count(&seg.rows),
            ),
        };
        Ok((
            array.slice(from as usize..to as usize)?,
            (u128::from(*ns) * u128::from(to - from) / u128::from(all.max(1))) as u64,
        ))
    }
}

fn canonical(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    Ok(array.execute::<Canonical>(ctx)?.into_array())
}

/// Which rows of the whole table are left.
struct Marks {
    bits: Vec<bool>,
    before: Vec<u32>,
}

impl Marks {
    fn new(bits: Vec<bool>) -> Self {
        let mut sum = 0;
        let before = std::iter::once(0)
            .chain(bits.iter().map(|&b| {
                sum += u32::from(b);
                sum
            }))
            .collect();
        Self { bits, before }
    }
    fn count(&self, rows: &Range<u64>) -> u64 {
        u64::from(self.before[rows.end as usize] - self.before[rows.start as usize])
    }
    fn mask(&self, rows: &Range<u64>) -> Mask {
        Mask::from_iter(
            self.bits[rows.start as usize..rows.end as usize]
                .iter()
                .copied(),
        )
    }
}

fn names(masks: Vec<FieldMask>, all: &[String]) -> Vec<String> {
    let mut out = BTreeSet::new();
    for mask in masks {
        let first = match &mask {
            FieldMask::Exact(path) | FieldMask::Prefix(path) => path.parts().first().cloned(),
            FieldMask::All => None,
        };
        match first {
            Some(Field::Name(name)) => {
                out.insert(name.to_string());
            }
            _ => out.extend(all.iter().cloned()),
        }
    }
    out.into_iter().collect()
}

fn structure(columns: Vec<(String, ArrayRef)>, rows: usize) -> VortexResult<ArrayRef> {
    let (names, arrays): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    Ok(StructArray::try_new(
        names.into_iter().collect(),
        arrays,
        rows,
        Validity::NonNullable,
    )?
    .into_array())
}

/// One conjunct, or the sum of what a tip says.
struct Filter<'a> {
    name: String,
    call: u64,
    conditions: Vec<&'a Condition>,
    columns: Vec<String>,
}

#[derive(Default)]
struct Row {
    rows: Range<u64>,
    decode: BTreeMap<String, u64>,
    test: BTreeMap<String, u64>,
    encoded: BTreeMap<String, u64>,
    pass: BTreeMap<String, u64>,
    zone: BTreeMap<String, &'static str>,
    answered: BTreeSet<String>,
    select: BTreeMap<String, u64>,
    called: BTreeSet<String>,
    emit: u64,
    out_rows: u64,
    out_bytes: u64,
    groups: u64,
    plan: u64,
}

fn map<V: std::fmt::Display>(values: &BTreeMap<String, V>, quoted: bool) -> String {
    let quote = if quoted { "\"" } else { "" };
    format!(
        "{{{}}}",
        values
            .iter()
            .map(|(k, v)| format!("{k:?}:{quote}{v}{quote}"))
            .collect::<Vec<_>>()
            .join(",")
    )
}

pub fn record(case: &Case, leaf: &NextExec, tips: &[Tip]) -> Result<()> {
    let still = leaf.replay(Engine::Present, case.ordered, vec![]);
    let mut advice = vec![];
    for tip in tips {
        let told = crate::advice::Replay::new(&[Tip {
            after: 0,
            ..tip.clone()
        }]);
        told.handed(0);
        let now: Vec<Arc<dyn PhysicalExpr>> = told.filters.clone();
        let (_, query, _) = leaf.replay(Engine::Present, case.ordered, now).asks()?;
        advice.push(match query.wanted {
            Wanted::Candidates(advice) => advice,
            _ => vec![],
        });
    }
    write(case, &still, tips, advice).map_err(|e| DataFusionError::External(e.into()))
}

fn write(case: &Case, leaf: &NextExec, tips: &[Tip], advice: Vec<Vec<Advice>>) -> VortexResult<()> {
    let (plan, query, session) = leaf.asks().map_err(|e| vortex_err!("{e}"))?;
    let root = plan.dtype().clone();
    let all: Vec<String> = root
        .as_struct_fields()
        .names()
        .iter()
        .map(|n| n.to_string())
        .collect();
    let conditions = Conditions::compile(&root, query.filter.as_ref(), &[], &session)?;
    let told: Vec<Conditions> = advice
        .iter()
        .map(|advice| Conditions::compile(&root, None, advice, &session))
        .collect::<VortexResult<_>>()?;
    let of = |expr: &BoundExpression| names(ScanMasks::referenced_field_masks(expr), &all);
    let mut filters: Vec<Filter> = conditions
        .iter()
        .enumerate()
        .map(|(i, c)| Filter {
            name: format!("f{i}"),
            call: u64::MAX,
            conditions: vec![c],
            columns: of(c.expr()),
        })
        .collect();
    let required = filters.len();
    for (i, conditions) in told.iter().enumerate() {
        let conditions: Vec<_> = conditions.iter().filter(|c| c.is_usable()).collect();
        let columns = conditions
            .iter()
            .flat_map(|c| of(c.expr()))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        filters.push(Filter {
            name: format!("a{i}"),
            call: u64::MAX,
            conditions,
            columns,
        });
    }
    let output: Vec<String> = match &query.emit {
        Emit::Project(expr) => of(expr),
        Emit::Aggregate { keys, measures } => keys
            .iter()
            .chain(measures.iter().filter_map(AggRequest::input))
            .flat_map(&of)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect(),
        Emit::Unnest(_) => vortex_bail!("an unnest is not recorded"),
    };
    let mut wanted: Vec<String> = filters
        .iter()
        .flat_map(|f| f.columns.clone())
        .chain(output.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    // A count of rows needs no column.
    if wanted.is_empty() {
        wanted.push(all[0].clone())
    }
    let ordinals: Vec<(usize, String)> = wanted
        .iter()
        .map(|name| (all.iter().position(|n| n == name).unwrap(), name.clone()))
        .collect();
    let is_filter = |name: &String| filters.iter().any(|f| f.columns.contains(name));
    let scalar = matches!(&query.emit, Emit::Aggregate { keys, .. } if keys.is_empty());

    let mut reader = Reader {
        files: leaf.files(),
        session,
        units: vec![],
        cells: HashMap::new(),
        values: HashMap::new(),
        refine: query.filter.is_some() || !tips.is_empty(),
    };
    let (mut rows, mut groups, mut facts) = (0, vec![], vec![]);
    let zoned: Vec<_> = ordinals
        .iter()
        .map(|(i, name)| (*i, name.clone()))
        .collect();
    let planning = Instant::now();
    reader.groups(&plan, &zoned, &mut rows, &mut facts, &mut groups)?;
    let mut columns = vec![];
    for (i, (ordinal, name)) in ordinals.iter().enumerate() {
        let mut segs = vec![];
        for group in &groups {
            let part = group.plan.field(*ordinal)?;
            segs.extend(reader.segs(
                name,
                i,
                &part,
                group.start..group.start + part.rows(),
                is_filter(name) || scalar,
                &mut facts,
                &[],
            )?);
        }
        let zones = facts
            .iter()
            .enumerate()
            .filter(|(_, f)| f.field == i)
            .map(|(at, _)| at)
            .collect();
        columns.push(Column {
            name: name.clone(),
            call: u64::MAX,
            segs,
            zones,
            at: 0,
            whole: None,
        });
    }
    let opened_ns: u64 = reader.units.iter().map(|u| u.open_ns).sum();
    eprintln!(
        "{}: {rows} rows, {} groups, {} units, {} zone tables, opened in {:?} of which {} us are units",
        case.name,
        groups.len(),
        reader.units.len(),
        facts.len(),
        planning.elapsed(),
        opened_ns / 1000
    );

    // Where a stretch may end.
    let mut ends: BTreeSet<u64> = (1..=rows / STRETCH)
        .map(|i| i * STRETCH)
        .chain([rows])
        .collect();
    for group in &groups {
        ends.extend((1..=group.plan.rows() / STRETCH).map(|i| group.start + i * STRETCH));
        ends.insert(group.start + group.plan.rows());
    }
    for seg in columns.iter().flat_map(|c| &c.segs) {
        ends.insert(seg.rows.end);
        if let Cuts::At(at) = &seg.cuts {
            ends.extend(at.iter().map(|end| seg.rows.start + end))
        }
    }
    for fact in &facts {
        ends.extend(
            fact.table
                .row_ends()
                .iter()
                .map(|end| fact.rows.start + end)
                .filter(|end| *end < rows),
        )
    }
    let mut from = 0;
    let stretches: Vec<Range<u64>> = ends
        .into_iter()
        .filter(|end| *end > 0)
        .map(|end| {
            let range = from..end;
            from = end;
            range
        })
        .collect();

    let mut ctx = reader.ctx();
    // What zones say about each filter, over the rows of each table.
    let mut out: Vec<Row> = stretches
        .iter()
        .map(|rows| Row {
            rows: rows.clone(),
            ..Row::default()
        })
        .collect();
    let planning = Instant::now();
    for filter in &filters {
        let mut verdict = vec!["some"; out.len()];
        for condition in &filter.conditions {
            for fact in facts
                .iter()
                .filter(|f| filter.columns.contains(&columns[f.field].name))
            {
                let path = Path::from(FieldOrdinal(ordinals[fact.field].0));
                let conclusion =
                    condition.prove(fact.rows.clone(), &[(&path, &fact.table)], &mut ctx)?;
                let first = stretches.partition_point(|r| r.start < fact.rows.start);
                for (i, stretch) in stretches
                    .iter()
                    .enumerate()
                    .skip(first)
                    .take_while(|(_, r)| r.start < fact.rows.end)
                {
                    if !conclusion.permits(stretch.start, true) {
                        verdict[i] = "none"
                    } else if verdict[i] == "some"
                        && filter.conditions.len() == 1
                        && !conclusion.permits(stretch.start, false)
                    {
                        verdict[i] = "all"
                    }
                }
            }
        }
        for (row, verdict) in out.iter_mut().zip(verdict) {
            row.zone.insert(filter.name.clone(), verdict);
        }
    }
    let proof_ns = planning.elapsed().as_nanos() as u64 / out.len() as u64;
    for row in &mut out {
        row.plan = proof_ns
    }

    // The filters over every row, whatever zones say.
    let tested: BTreeSet<String> = filters.iter().flat_map(|f| f.columns.clone()).collect();
    let mut masks: Vec<Vec<bool>> = vec![vec![]; filters.len()];
    let mut entries: HashMap<(usize, usize), Mask> = HashMap::new();
    let mut pages: HashMap<usize, (usize, u64)> = HashMap::new();
    for (i, row) in out.iter_mut().enumerate() {
        let is_probe = i % PROBE == 0;
        let len = (row.rows.end - row.rows.start) as usize;
        let mut decoded: BTreeMap<String, ArrayRef> = BTreeMap::new();
        for column in columns.iter_mut().filter(|c| tested.contains(&c.name)) {
            if is_probe {
                column.probe(&row.rows, &mut ctx)?
            }
            let (array, ns) = column.decode(&row.rows, None, &mut ctx)?;
            row.decode.insert(column.name.clone(), ns);
            decoded.insert(column.name.clone(), array);
        }
        for (f, filter) in filters.iter_mut().enumerate() {
            let input = structure(
                filter
                    .columns
                    .iter()
                    .map(|name| (name.clone(), decoded[name].clone()))
                    .collect(),
                len,
            )?;
            let conditions = &filter.conditions;
            let test = |input: &ArrayRef, ctx: &mut ExecutionCtx| -> VortexResult<Mask> {
                let mut mask = Mask::new_true(input.len());
                for condition in conditions {
                    mask = &mask & &condition.filter(input, ctx)?;
                }
                Ok(mask)
            };
            if is_probe {
                let one = input.slice(0..1)?;
                filter.call = filter.call.min(timed(|| test(&one, &mut ctx))?.1)
            }
            let (mask, ns) = timed(|| test(&input, &mut ctx))?;
            row.test.insert(filter.name.clone(), ns);
            row.pass
                .insert(filter.name.clone(), mask.true_count() as u64);
            masks[f].extend(mask.iter());
            // The whole of it on what the codec returns, and on the codes of a dictionary whose entries are tested once.
            let [name] = &filter.columns[..] else {
                continue;
            };
            let column = columns.iter_mut().find(|c| c.name == *name).unwrap();
            let at = column.seek(&row.rows);
            let seg = &column.segs[at];
            let is_whole = matches!(seg.cuts, Cuts::Whole | Cuts::Unknown);
            let share = |ns: u64| {
                (u128::from(ns) * len as u128 / u128::from(seg.rows.end - seg.rows.start)) as u64
            };
            if let Some((_, ns)) = pages.get(&f).filter(|(known, _)| is_whole && *known == at) {
                row.encoded.insert(filter.name.clone(), share(*ns));
                continue;
            }
            let rows = if is_whole {
                seg.rows.clone()
            } else {
                row.rows.clone()
            };
            let encoded = match (&seg.node, &filter.conditions[..]) {
                (Node::Dict { codes, values }, [condition]) => {
                    let key = (f, values.addr());
                    let mut first = 0;
                    if let Entry::Vacant(slot) = entries.entry(key) {
                        let input = structure(vec![(name.clone(), values.clone())], values.len())?;
                        let (mask, ns) = timed(|| condition.filter(&input, &mut ctx))?;
                        slot.insert(mask);
                        first = ns;
                    }
                    let known = &entries[&key];
                    let (_, ns) = timed(|| {
                        let codes = codes.decode(&rows, None, &mut ctx)?;
                        eval_codes_mask(&codes, known, &mut ctx)
                    })?;
                    ns + first
                }
                _ => {
                    timed(|| {
                        let input = structure(
                            vec![(name.clone(), seg.node.decode(&rows, None, &mut ctx)?)],
                            (rows.end - rows.start) as usize,
                        )?;
                        test(&input, &mut ctx)
                    })?
                    .1
                }
            };
            if is_whole {
                pages.insert(f, (at, encoded));
            }
            row.encoded.insert(
                filter.name.clone(),
                if is_whole { share(encoded) } else { encoded },
            );
            if !is_whole {
                row.called.insert(filter.name.clone());
            }
        }
    }
    // The filter, and what the host said last before the first row was handed over.
    let mut known: Vec<usize> = (0..required).collect();
    let first: BTreeMap<usize, usize> = tips
        .iter()
        .enumerate()
        .filter(|(_, tip)| tip.after == 0)
        .map(|(i, tip)| (tip.filter, required + i))
        .collect();
    known.extend(first.into_values());
    let marks = Marks::new(
        (0..rows as usize)
            .map(|i| known.iter().all(|f| masks[*f][i]))
            .collect(),
    );

    // The output of the rows that are left.
    let (mut partial, mut batch, mut probes) = (0, u64::MAX, 0);
    let mut scratch = GroupScratch::default();
    for column in &mut columns {
        (column.at, column.whole) = (0, None)
    }
    for row in &mut out {
        row.out_rows = marks.count(&row.rows);
        let mut arrays = vec![];
        for column in columns.iter_mut().filter(|c| output.contains(&c.name)) {
            if !row.decode.contains_key(&column.name)
                && row.out_rows > 0
                && row.out_rows < row.rows.end - row.rows.start
            {
                let whole = column.whole.take();
                let ns = column.decode(&row.rows, None, &mut ctx)?.1;
                row.decode.insert(column.name.clone(), ns);
                column.whole = whole;
            }
            if row.out_rows == 0 {
                continue;
            }
            if probes % PROBE == 0 {
                column.probe(&row.rows, &mut ctx)?
            }
            let (array, ns) = column.decode(&row.rows, Some(&marks), &mut ctx)?;
            row.select.insert(column.name.clone(), ns);
            row.decode.entry(column.name.clone()).or_insert(ns);
            row.out_bytes += array.nbytes();
            arrays.push((column.name.clone(), array));
        }
        if row.out_rows == 0 {
            continue;
        }
        let input = structure(arrays, row.out_rows as usize)?;
        let mut emit = |input: &ArrayRef, ctx: &mut ExecutionCtx| -> VortexResult<ArrayRef> {
            Ok(match &query.emit {
                Emit::Project(expr) => canonical(
                    execute_projected_array(input.clone().apply_bound(expr)?, ctx)?,
                    ctx,
                )?,
                Emit::Aggregate { keys, measures } if keys.is_empty() => {
                    let mut state = AccumulatorSet::try_new(measures)?;
                    state.accumulate_batch(input, ctx)?;
                    state.flush_partials(group_by_field_names(0, measures.len()))?
                }
                Emit::Aggregate { keys, measures } => {
                    eval_grouped_partials(input, keys, measures, &mut scratch, ctx)?
                }
                Emit::Unnest(_) => unreachable!(),
            })
        };
        if probes % PROBE == 0 {
            let one = input.slice(0..1)?;
            batch = batch.min(timed(|| emit(&one, &mut ctx))?.1)
        }
        probes += 1;
        let (emitted, ns) = timed(|| emit(&input, &mut ctx))?;
        row.emit = ns;
        if let Emit::Aggregate { keys, measures } = &query.emit {
            if keys.is_empty() && partial == 0 {
                let mut merger = PartialMerger::new(measures, |_| true)?;
                partial = timed(|| merger.merge(&emitted, &mut ctx))?.1;
            }
            row.groups = emitted.len() as u64;
            row.out_bytes = emitted.nbytes();
            // Columns of which the zones already have the sum, the count or the bounds.
            for column in columns.iter().filter(|c| {
                keys.is_empty()
                    && row.out_rows == row.rows.end - row.rows.start
                    && output.contains(&c.name)
            }) {
                let asked: Vec<_> = measures
                    .iter()
                    .filter(|m| m.input().is_some_and(|e| of(e).contains(&column.name)))
                    .collect();
                let answered = column.zones.iter().map(|at| &facts[*at]).any(|fact| {
                    if !(fact.rows.start <= row.rows.start && row.rows.end <= fact.rows.end) {
                        return false;
                    }
                    let (from, to) = (
                        row.rows.start - fact.rows.start,
                        row.rows.end - fact.rows.start,
                    );
                    let zone = fact.table.row_ends().partition_point(|end| *end <= from);
                    let start = zone.checked_sub(1).map_or(0, |i| fact.table.row_ends()[i]);
                    let end = fact.table.row_ends()[zone];
                    let Ok(claim) = fact.table.claim(zone, &mut ctx) else {
                        return false;
                    };
                    from >= start
                        && to <= end
                        && asked.iter().all(|m| {
                            m.pure_field_path().is_some_and(|p| p.parts().len() == 1)
                                && claim.partial(m, end - start, rows).is_some()
                        })
                });
                if answered {
                    row.answered.insert(column.name.clone());
                }
            }
        }
    }

    // The fixed costs go where they can be told apart.
    if batch == u64::MAX {
        batch = 0
    }
    for call in columns
        .iter_mut()
        .map(|c| &mut c.call)
        .chain(filters.iter_mut().map(|f| &mut f.call))
    {
        if *call == u64::MAX {
            *call = 0
        }
    }
    for column in &mut columns {
        column.at = 0
    }
    for row in &mut out {
        row.emit = row.emit.saturating_sub(batch);
        for filter in &filters {
            if let Some(ns) = row.test.get_mut(&filter.name) {
                *ns = ns.saturating_sub(filter.call)
            }
            if row.called.contains(&filter.name)
                && let Some(ns) = row.encoded.get_mut(&filter.name)
            {
                *ns = ns.saturating_sub(filter.call)
            }
        }
        for column in &mut columns {
            let at = column.seek(&row.rows);
            if matches!(column.segs[at].cuts, Cuts::Whole | Cuts::Unknown) {
                continue;
            }
            for times in [&mut row.decode, &mut row.select] {
                if let Some(ns) = times.get_mut(&column.name) {
                    *ns = ns.saturating_sub(column.call)
                }
            }
        }
    }

    let limit = match case.check {
        crate::cases::Check::Limit(n) => n as u64,
        _ => u64::MAX,
    };
    let need = needs(
        &out,
        &columns,
        &filters,
        required,
        tips,
        &masks,
        limit,
        &output,
        &reader.units,
        &facts,
    );
    files(
        case,
        rows,
        &query.ordered,
        &out,
        &columns,
        &filters,
        required,
        &output,
        tips,
        &masks,
        &reader.units,
        need,
        partial,
        batch,
    )
}

struct Need_ {
    cpu: u64,
    longest: u64,
    waves: u64,
    bytes: u64,
    reads: u64,
}

/// The least that a scan of these rows has to do, taking them in order: the cheapest order of the filters on
/// every stretch, each only for the rows that are left to it, the tips that apply after what was handed over so
/// far, output of what is left, each unit that takes part opened once, and no more once the limit is reached.
/// The fixed costs of calls, batches and partials aren't in it.
#[expect(clippy::too_many_arguments)]
fn needs(
    rows: &[Row],
    columns: &[Column],
    all: &[Filter],
    required: usize,
    tips: &[Tip],
    masks: &[Vec<bool>],
    limit: u64,
    output: &[String],
    units: &[Unit],
    facts: &[Facts],
) -> Need_ {
    let (mut cpu, mut touched, mut pieces) = (0, BTreeSet::new(), BTreeMap::<usize, u64>::new());
    let mut at = vec![0; columns.len()];
    let whole = |unit: usize| matches!(units[unit].cut, Cuts::Whole | Cuts::Unknown);
    let (mut handed, mut last) = (0, 0);
    for row in rows {
        if handed >= limit {
            break;
        }
        last = row.rows.end;
        let mut told: BTreeMap<usize, usize> = BTreeMap::new();
        for (i, tip) in tips
            .iter()
            .enumerate()
            .filter(|(_, tip)| tip.after <= handed)
        {
            told.insert(tip.filter, required + i);
        }
        let filters: Vec<(usize, &Filter)> = (0..required)
            .chain(told.into_values())
            .map(|f| (f, &all[f]))
            .collect();
        let mut used: BTreeMap<&String, u64> = BTreeMap::new();
        cpu += row.plan;
        if filters.iter().any(|(_, f)| row.zone[&f.name] == "none") {
            continue;
        }
        let len = row.rows.end - row.rows.start;
        let mut rest = vec![true; len as usize];
        let mut open: Vec<(usize, &Filter)> = filters
            .iter()
            .copied()
            .filter(|(_, f)| row.zone[&f.name] == "some")
            .collect();
        let cost = |f: &Filter, used: &BTreeMap<&String, u64>, rows: u64| {
            let plain = row.test[&f.name] * rows / len
                + f.columns
                    .iter()
                    .filter(|c| !used.contains_key(c))
                    .map(|c| row.decode[c])
                    .sum::<u64>();
            row.encoded
                .get(&f.name)
                .copied()
                .filter(|e| *e < plain && !used.contains_key(&f.columns[0]))
                .map_or((plain, false), |e| (e, true))
        };
        let mut left = len;
        while left > 0 && !open.is_empty() {
            let rank = |(_, f): &(usize, &Filter)| {
                cost(f, &used, left).0 as f64
                    / (1.0 - row.pass[&f.name] as f64 / len as f64).max(1e-6)
            };
            let best = (0..open.len())
                .min_by(|a, b| rank(&open[*a]).total_cmp(&rank(&open[*b])))
                .unwrap();
            let (at, filter) = open.swap_remove(best);
            let (ns, encoded) = cost(filter, &used, left);
            cpu += ns;
            for name in &filter.columns {
                used.entry(name)
                    .or_insert(if encoded { 0 } else { row.decode[name] });
            }
            // Its values are at hand for the output only where they were decoded.
            for (rest, pass) in rest
                .iter_mut()
                .zip(&masks[at][row.rows.start as usize..row.rows.end as usize])
            {
                *rest &= pass
            }
            left = rest.iter().filter(|b| **b).count() as u64;
        }
        handed += left;
        if left > 0 {
            // What was measured is for the tips of the start. Later ones leave fewer rows.
            let part = |ns: u64| ns * left / row.out_rows.max(left);
            for name in output.iter().filter(|name| !row.answered.contains(*name)) {
                let had = used.get(name).copied().unwrap_or(0) > 0;
                if !had {
                    let ns = part(row.select[name]);
                    cpu += ns;
                    used.insert(name, ns);
                }
            }
            if output.iter().any(|name| !row.answered.contains(name)) {
                cpu += part(row.emit)
            }
        }
        for (i, column) in columns.iter().enumerate() {
            while column.segs[at[i]].rows.end <= row.rows.start {
                at[i] += 1
            }
            let Some(ns) = used.get(&column.name) else {
                continue;
            };
            for unit in &column.segs[at[i]].units {
                touched.insert(*unit);
                if whole(*unit) {
                    *pieces.entry(*unit).or_default() += ns
                }
            }
        }
    }
    touched.extend(
        facts
            .iter()
            .filter(|f| f.rows.start < last)
            .filter_map(|f| f.unit),
    );
    let mut queue: Vec<_> = touched.iter().copied().collect();
    while let Some(unit) = queue.pop() {
        for need in &units[unit].needs {
            if touched.insert(*need) {
                queue.push(*need)
            }
        }
    }
    let open: u64 = touched.iter().map(|u| units[*u].open_ns).sum();
    // The longest chain of a unit and what it waits for, with its decode when that is in one piece.
    fn chain(unit: usize, units: &[Unit]) -> u64 {
        units[unit].open_ns
            + units[unit]
                .needs
                .iter()
                .map(|n| chain(*n, units))
                .max()
                .unwrap_or(0)
    }
    let longest = touched
        .iter()
        .map(|u| chain(*u, units) + pieces.get(u).copied().unwrap_or(0))
        .max()
        .unwrap_or(0);
    // Reads that can only be asked for after others came, one after the other.
    fn waves(unit: usize, units: &[Unit]) -> u64 {
        u64::from(units[unit].span.is_some())
            + units[unit]
                .needs
                .iter()
                .map(|n| waves(*n, units))
                .max()
                .unwrap_or(0)
    }
    let waves = touched.iter().map(|u| waves(*u, units)).max().unwrap_or(0);
    let spans: Vec<_> = touched.iter().filter_map(|u| units[*u].span).collect();
    Need_ {
        cpu: cpu + open,
        longest,
        waves,
        bytes: spans.iter().map(|s| s.2).sum(),
        reads: spans.len() as u64,
    }
}

#[expect(clippy::too_many_arguments)]
fn files(
    case: &Case,
    rows: u64,
    ordered: &bool,
    out: &[Row],
    columns: &[Column],
    filters: &[Filter],
    required: usize,
    output: &[String],
    tips: &[Tip],
    masks: &[Vec<bool>],
    units: &[Unit],
    need: Need_,
    partial: u64,
    batch: u64,
) -> VortexResult<()> {
    let dir = format!("{OUT}/{}", case.name);
    std::fs::create_dir_all(&dir)?;
    let role = |name: &String| match (
        filters.iter().any(|f| f.columns.contains(name)),
        output.contains(name),
    ) {
        (true, true) => "both",
        (true, false) => "filter",
        _ => "output",
    };
    let list: Vec<_> = columns
        .iter()
        .map(|c| {
            format!(
                "{{\"name\":{:?},\"role\":\"{}\",\"call_ns\":{}}}",
                c.name,
                role(&c.name),
                c.call
            )
        })
        .collect();
    let tests: Vec<_> = filters
        .iter()
        .map(|f| {
            format!(
                "{{\"name\":\"{}\",\"call_ns\":{},\"advice\":{},\"columns\":{:?},\"expr\":{:?}}}",
                f.name,
                f.call,
                f.name.starts_with('a'),
                f.columns,
                f.conditions
                    .iter()
                    .map(|c| c.expr().to_string())
                    .collect::<Vec<_>>()
                    .join(" and ")
                    .chars()
                    .take(400)
                    .collect::<String>()
            )
        })
        .collect();
    let (latency, rate) = device(case);
    let limit = match case.check {
        crate::cases::Check::Limit(n) => n.to_string(),
        _ => "null".into(),
    };
    let rank = match case.check {
        crate::cases::Check::Top(n) => n.to_string(),
        _ => "null".into(),
    };
    let device_ns =
        latency * need.waves + (need.bytes as u128 * 1_000_000_000 / rate as u128) as u64;
    let host = host();
    let text = format!(
        "{{\"case\":\"{}\",\"rows\":{rows},\"ordered\":{ordered},\"limit\":{limit},\"rank\":{rank},\n\"columns\":[{}],\n\"filters\":[{}],\n\"device\":{{\"latency_ns\":{latency},\"bytes_per_s\":{rate},\"slots\":8}},\"memory\":1073741824,\n\"host\":{{\"take_ns\":{},\"wake_ns\":{},\"partial_ns\":{},\"tell_ns\":{},\"fault_ns\":{},\"batch_ns\":{batch},\"core_visit_ns\":{CORE_VISIT_NS}}},\n\"needs_cpu_ns\":{},\"longest_ns\":{},\"device_ns\":{device_ns},\"needs_bytes\":{},\"needs_reads\":{}}}\n",
        case.name,
        list.join(","),
        tests.join(","),
        host.take,
        host.wake,
        partial,
        host.tell,
        host.fault,
        need.cpu,
        need.longest,
        need.bytes,
        need.reads
    );
    std::fs::write(format!("{dir}/scan.json"), text)?;
    let mut text = String::new();
    for (id, unit) in units.iter().enumerate() {
        let (object, offset, len) = unit.span.unwrap_or((0, 0, 0));
        let cut = match &unit.cut {
            _ if !matches!(unit.kind, "page" | "segment") => "\"whole\"".into(),
            Cuts::Anywhere => "\"anywhere\"".into(),
            Cuts::At(at) => format!(
                "{:?}",
                at.iter()
                    .map(|end| unit.rows.start + end)
                    .collect::<Vec<_>>()
            ),
            Cuts::Whole | Cuts::Unknown => "\"whole\"".to_string(),
        };
        let kind = if case.vortex && unit.kind == "page" {
            "segment"
        } else {
            unit.kind
        };
        let needs: Vec<_> = unit
            .needs
            .iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        writeln!(text, "{{\"id\":{id},\"column\":{:?},\"kind\":\"{kind}\",\"object\":{object},\"offset\":{offset},\"len\":{len},\"rows\":[{},{}],\"open_ns\":{},\"bytes_open\":{},\"cut\":{cut},\"needs\":{needs:?}}}", unit.column, unit.rows.start, unit.rows.end, unit.open_ns, unit.bytes).unwrap();
    }
    std::fs::write(format!("{dir}/units.jsonl"), text)?;
    let mut text = String::new();
    for row in out {
        writeln!(text, "{{\"rows\":[{},{}],\"decode_ns\":{},\"test_ns\":{},\"encoded_ns\":{},\"pass\":{},\"zone\":{},\"answered\":{:?},\"select_ns\":{},\"emit_ns\":{},\"out_rows\":{},\"out_bytes\":{},\"groups\":{},\"plan_ns\":{}}}",
            row.rows.start, row.rows.end, map(&row.decode, false), map(&row.test, false), map(&row.encoded, false), map(&row.pass, false), map(&row.zone, true),
            row.answered.iter().collect::<Vec<_>>(), map(&row.select, false), row.emit, row.out_rows, row.out_bytes, row.groups, row.plan).unwrap();
    }
    std::fs::write(format!("{dir}/rows.jsonl"), text)?;
    let mut text = String::new();
    for (i, tip) in tips.iter().enumerate() {
        let mask = &masks[required + i];
        let pass: Vec<_> = out
            .iter()
            .map(|row| {
                mask[row.rows.start as usize..row.rows.end as usize]
                    .iter()
                    .filter(|b| **b)
                    .count()
            })
            .collect();
        writeln!(
            text,
            "{{\"after_rows\":{},\"filter\":\"a{i}\",\"of\":{},\"pass_from\":0,\"pass\":{pass:?}}}",
            tip.after, tip.filter
        )
        .unwrap();
    }
    if !tips.is_empty() {
        std::fs::write(format!("{dir}/advice.jsonl"), text)?
    }
    println!(
        "{} recorded: {rows} rows, {} stretches, {} units, needs {:.1} ms of cpu, longest {:.2} ms, {} reads of {:.1} MB",
        case.name,
        out.len(),
        units.len(),
        need.cpu as f64 / 1e6,
        need.longest as f64 / 1e6,
        need.reads,
        need.bytes as f64 / 1e6
    );
    Ok(())
}

/// Latency and rate of a read that is in the page cache, or the delay of the case.
fn device(case: &Case) -> (u64, u64) {
    use std::os::unix::fs::FileExt;
    let path = case
        .tables()
        .into_iter()
        .find(|(name, _)| *name == case.table())
        .unwrap()
        .1
        .remove(0);
    let file = std::fs::File::open(path).unwrap();
    let mut buffer = vec![0; 1 << 20];
    let mut time = |len: usize| {
        (0..9)
            .map(|_| {
                let from = Instant::now();
                file.read_at(&mut buffer[..len], 0).unwrap();
                from.elapsed().as_nanos() as u64
            })
            .min()
            .unwrap()
    };
    let len = file.metadata().unwrap().len().min(1 << 20) as usize;
    let (small, large) = (time(4096), time(len));
    (
        small + case.delay_ns,
        len as u64 * 1_000_000_000 / large.saturating_sub(small).max(1),
    )
}

struct Host {
    take: u64,
    wake: u64,
    tell: u64,
    fault: u64,
}

/// A lock that nobody else wants, a sleeping thread from the word to its first instruction, the word itself for
/// who gives it, and the first touch of a page.
fn host() -> Host {
    let (to, from) = std::sync::mpsc::channel::<Instant>();
    let sleeper = std::thread::spawn(move || {
        let mut waits: Vec<_> = from
            .iter()
            .map(|sent| sent.elapsed().as_nanos() as u64)
            .collect();
        waits.sort_unstable();
        waits[waits.len() / 2]
    });
    let mut tells: Vec<_> = (0..200)
        .map(|_| {
            std::thread::sleep(std::time::Duration::from_micros(200));
            let from = Instant::now();
            to.send(from).unwrap();
            from.elapsed().as_nanos() as u64
        })
        .collect();
    tells.sort_unstable();
    drop(to);
    let lock = parking_lot::Mutex::new(0u64);
    let start = Instant::now();
    for _ in 0..10_000 {
        *lock.lock() += 1;
    }
    let take = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX) / 10_000;
    const PAGES: usize = 4096;
    // SAFETY: a fresh private mapping, written within its length and unmapped once.
    let fault = unsafe {
        let page = 4096;
        let at = libc::mmap(
            std::ptr::null_mut(),
            PAGES * page,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        );
        assert_ne!(at, libc::MAP_FAILED);
        libc::madvise(at, PAGES * page, libc::MADV_NOHUGEPAGE);
        let start = Instant::now();
        for i in 0..PAGES {
            at.cast::<u8>().add(i * page).write_volatile(1);
        }
        let spent = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        libc::munmap(at, PAGES * page);
        spent / PAGES as u64
    };
    Host {
        take,
        wake: sleeper.join().unwrap(),
        tell: tells[tells.len() / 2],
        fault,
    }
}
