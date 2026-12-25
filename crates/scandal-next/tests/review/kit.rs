//! Small in-memory plans for the review tests. Object `f` holds column `f`, eight bytes a row.
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::*};

use scandal::plan::FieldOrdinal;
use scandal_next::condition::{Conditions, Zone, ZoneTable};
use scandal_next::plan::*;
use scandal_next::scan::*;
use smallvec::smallvec;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, Nullability, PType, StructFields};
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_expr::{Expression, col, compare_with_mode, lit};
use vortex_session::VortexSession;

pub fn session() -> VortexSession {
    static SESSION: std::sync::LazyLock<VortexSession> = std::sync::LazyLock::new(scandal::session::new_scan_session);
    SESSION.clone()
}
pub fn ctx() -> ExecutionCtx { ExecutionCtx::new(session()) }
pub fn int() -> DType { DType::Primitive(PType::I64, Nullability::NonNullable) }
pub fn root(fields: usize) -> DType {
    let names: Vec<String> = (0..fields).map(|f| format!("c{f}")).collect();
    DType::Struct(StructFields::new(names.iter().map(|s| s.as_str()).collect(), vec![int(); fields]), Nullability::NonNullable)
}
/// c0 ascends, c1 cycles through ten values, others descend.
pub fn value(field: usize, row: u64) -> i64 {
    match field { 0 => row as i64, 1 => (row % 10) as i64, _ => -(row as i64) - field as i64 }
}
pub fn cmp(op: CompareOperator, field: usize, v: i64) -> Expression { compare_with_mode(op, CompareMode::TOTAL_ORDER, col(format!("c{field}").as_str()), lit(v)) }
pub fn lt(field: usize, v: i64) -> Expression { cmp(CompareOperator::Lt, field, v) }
pub fn gte(field: usize, v: i64) -> Expression { cmp(CompareOperator::Gte, field, v) }

/// `inflate` multiplies the reported weight, `opens` counts calls.
#[derive(Default)]
pub struct Plain { pub inflate: usize, pub opens: AtomicUsize, pub decodes: AtomicUsize, pub spin: usize, pub panic_at: Option<u64> }
impl Codec for Plain {
    fn open(&self, _: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        self.opens.fetch_add(1, Relaxed);
        for _ in 0..self.spin { std::hint::spin_loop() }
        let values: Vec<i64> = inputs.bytes(0).chunks_exact(8).map(|v| i64::from_le_bytes(v.try_into().unwrap())).collect();
        if let Some(at) = self.panic_at { assert!(!values.contains(&(at as i64)), "codec panic") }
        let weight = values.len() * 8 * self.inflate.max(1);
        Ok(Step::Ready(Arc::new(values), weight))
    }
    fn decode(&self, run: &[Piece], _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        self.decodes.fetch_add(1, Relaxed);
        let mut out = vec![];
        for piece in run {
            let values = piece.opened.downcast_ref::<Vec<i64>>().unwrap();
            let rows = piece.rows.start as usize..piece.rows.end as usize;
            out.extend(values[rows].iter().zip(piece.mask.iter()).filter(|(_, keep)| *keep).map(|(v, _)| *v));
        }
        Ok(PrimitiveArray::from_iter(out).into_array())
    }
}

pub fn node(rows: u64, dtype: DType, shape: Option<Shape>) -> Plan { Plan { rows, dtype, shape, evidence: vec![], refine: None, deletes: None } }
pub fn span(field: usize, start: u64, rows: u64) -> Span { Span { object: field as u32, offset: start * 8, len: (rows * 8) as u32 } }
pub fn leaf(codec: &Arc<Plain>, field: usize, start: u64, rows: u64) -> Plan {
    let codec: Arc<dyn Codec> = Arc::<Plain>::clone(codec);
    node(rows, int(), Some(Shape::Leaf(Leaf { part: 0, inputs: smallvec![Need::Bytes(span(field, start, rows))], likely: smallvec![], codec })))
}
/// Pages cut at `offset + i * page`.
pub fn pages(codec: &Arc<Plain>, field: usize, start: u64, rows: u64, page: u64, offset: u64) -> Plan {
    let mut ends = vec![];
    let mut at = if offset == 0 { page } else { offset };
    while at < rows { ends.push(at); at += page }
    ends.push(rows);
    let (codec, cuts) = (Arc::clone(codec), ends.clone());
    let children = Children::new(move |i| {
        let from = if i == 0 { 0 } else { cuts[i - 1] };
        Ok(Arc::new(leaf(&codec, field, start + from, cuts[i] - from)))
    });
    node(rows, int(), Some(Shape::Concat { row_ends: ends.into(), children }))
}
pub fn structure(rows: u64, fields: Vec<Plan>) -> Plan {
    let n = fields.len();
    node(rows, root(n), Some(Shape::Struct { fields: Children::resident(fields.into_iter().map(Arc::new).collect()) }))
}
pub fn concat(plans: Vec<Plan>) -> Plan {
    let dtype = plans[0].dtype.clone();
    let mut end = 0;
    let row_ends: Vec<u64> = plans.iter().map(|p| { end += p.rows; end }).collect();
    node(end, dtype, Some(Shape::Concat { row_ends: row_ends.into(), children: Children::resident(plans.into_iter().map(Arc::new).collect()) }))
}
pub fn table(field: usize, start: u64, ends: Vec<u64>) -> ZoneTable {
    let mut from = 0;
    let zones: Vec<_> = ends.iter().map(|&end| {
        let v = (std::mem::replace(&mut from, end)..end).map(|r| value(field, start + r));
        Zone { min: v.clone().min().map(Into::into), max: v.max().map(Into::into), null_count: Some(0), min_exact: true, max_exact: true, ..Default::default() }
    }).collect();
    ZoneTable::from_zones(int(), ends.into(), &zones, &mut ctx()).unwrap()
}
pub fn zones(cells: Vec<(usize, Cell<ZoneTable>)>) -> Evidence {
    Evidence::Zones(Arc::new(move |f| cells.iter().find(|(g, _)| *g == f.0).map(|(_, c)| c.clone())))
}

pub struct Setup { pub filter: Option<Expression>, pub projection: Vec<usize>, pub ordered: bool, pub limit: Option<u64>, pub workers: usize, pub memory: usize, pub lookahead: Lookahead }
impl Default for Setup {
    fn default() -> Self { Self { filter: None, projection: vec![0], ordered: true, limit: None, workers: 1, memory: 1 << 30, lookahead: Lookahead::Adaptive } }
}
pub fn open(plan: Plan, s: Setup) -> Scan {
    let filter = s.filter.map(|f| f.bind(&plan.dtype).unwrap());
    let conditions = Arc::new(Conditions::compile(&plan.dtype, filter.as_ref(), &session()).unwrap());
    let query = Query { conditions, projection: s.projection.into_iter().map(FieldOrdinal).collect(), ordered: s.ordered, limit: s.limit };
    let start = std::time::Instant::now();
    let clock = Arc::new(move || start.elapsed().as_nanos() as u64);
    Scan::open(Arc::new(plan), query, Config { workers: s.workers, memory: s.memory, lookahead: s.lookahead, clock, retainer: None, link: None }).unwrap()
}
pub fn answer(read: Read) -> ByteBuffer {
    let first = read.span.offset / 8;
    let field = read.span.object as usize;
    ByteBuffer::from((first..first + u64::from(read.span.len) / 8).flat_map(|r| value(field, r).to_le_bytes()).collect::<Vec<u8>>())
}
pub fn values(array: &ArrayRef) -> Vec<Vec<i64>> {
    let mut c = ctx();
    let array = array.clone().execute::<StructArray>(&mut c).unwrap();
    array.iter_unmasked_fields().map(|f| f.clone().execute::<PrimitiveArray>(&mut c).unwrap().as_slice::<i64>().to_vec()).collect()
}
/// First projected column, batches and every read.
pub fn drain(scan: &Scan) -> VortexResult<(Vec<i64>, usize, Vec<Read>)> {
    let (mut c, mut out, mut batches, mut all) = (ctx(), vec![], 0, vec![]);
    loop {
        let progress = scan.step(&mut c)?;
        let reads = scan.take_reads(64);
        assert!(!matches!(progress, Progress::Idle) || !reads.is_empty(), "stalled");
        for read in reads { all.push(read); scan.complete(read.id, Ok(answer(read))) }
        match progress {
            Progress::Batch(b) => { batches += 1; if let Some(first) = values(&b.array).into_iter().next() { out.extend(first) } }
            Progress::Done => return Ok((out, batches, all)),
            _ => {}
        }
    }
}
pub fn touching(reads: &[Read], object: u32, bytes: Range<u64>) -> usize {
    reads.iter().filter(|r| r.span.object == object && r.span.offset < bytes.end && bytes.start < r.span.offset + u64::from(r.span.len)).count()
}
